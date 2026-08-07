// Package ohlcv agrega trades em velas (Open, High, Low, Close, Volume) por
// janelas fixas de tempo.
//
// Duas decisões definem o comportamento:
//
//   - As janelas são calculadas sobre **event time** (o carimbo da bolsa), não
//     sobre o relógio do servidor. Usar o relógio local colocaria um trade das
//     10:59:59.9 na vela das 11:00 sempre que a rede engasgasse.
//   - O fechamento é governado por um watermark derivado do próprio stream, não
//     por wall clock. Isso é o que permite reprocessar horas de dados do
//     Kinesis após um incidente e obter exatamente as mesmas velas.
package ohlcv

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jonhjinkins/quotestream/internal/market"
)

// Bar é uma vela fechada ou em construção.
type Bar struct {
	Symbol   string    `json:"symbol"`
	Interval string    `json:"interval"`
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
	Open     float64   `json:"open"`
	High     float64   `json:"high"`
	Low      float64   `json:"low"`
	Close    float64   `json:"close"`
	Volume   uint64    `json:"volume"`
	Trades   int       `json:"trades"`
	VWAP     float64   `json:"vwap"`

	// Corrected marca uma vela reemitida após a chegada de um evento atrasado.
	// O cliente precisa saber que este payload substitui um anterior com o
	// mesmo Start, e não é uma vela nova.
	Corrected bool `json:"corrected,omitempty"`
	// Revision incrementa a cada correção da mesma vela.
	Revision int `json:"revision,omitempty"`

	notional float64   // Σ preço×tamanho, base do VWAP
	firstAt  time.Time // carimbo do primeiro trade — define o Open
	lastAt   time.Time // carimbo do último trade — define o Close
}

// Config parametriza o agregador.
type Config struct {
	// Intervals são as janelas calculadas em paralelo (1m, 5m, 1h).
	Intervals []time.Duration

	// Watermark é a tolerância para eventos atrasados. A vela só fecha quando
	// o stream já avançou esse tanto além do fim da janela.
	Watermark time.Duration

	// IdleGrace fecha a última vela quando o stream para de avançar — sem
	// isso, a vela do fim do pregão ficaria aberta até o dia seguinte.
	IdleGrace time.Duration

	// DedupWindow é a memória de trade IDs já vistos. O Kinesis entrega
	// "at least once" e o produtor reenvia lotes rejeitados; sem deduplicação,
	// o volume das velas sai inflado.
	DedupWindow time.Duration

	// CorrectionWindow é por quanto tempo uma vela já fechada continua em
	// memória aceitando correção. Um trade que chega depois do fechamento não
	// pode ser perdido: dentro desta janela a vela é recalculada e reemitida
	// com versão maior, que sobrescreve a anterior no Timestream.
	//
	// Zero desativa a correção — os eventos atrasados passam a ser apenas
	// contabilizados.
	CorrectionWindow time.Duration

	// MaxSymbols limita o uso de memória caso o feed envie símbolos inesperados.
	MaxSymbols int
}

// DefaultConfig traz os valores usados em produção.
func DefaultConfig() Config {
	return Config{
		Intervals:        []time.Duration{time.Minute, 5 * time.Minute, time.Hour},
		Watermark:        2 * time.Second,
		IdleGrace:        30 * time.Second,
		DedupWindow:      5 * time.Minute,
		CorrectionWindow: 15 * time.Minute,
		MaxSymbols:       20_000,
	}
}

// Stats expõe contadores para as métricas do CloudWatch.
type Stats struct {
	Trades    uint64
	Duplicate uint64
	Late      uint64
	// Corrected conta velas reemitidas com sucesso após evento atrasado.
	Corrected uint64
	// Lost conta eventos atrasados além da janela de correção: perda
	// definitiva, porque a vela já saiu da memória.
	Lost     uint64
	Closed   uint64
	Symbols  int
	OpenBars int
}

type symbolState struct {
	open       map[time.Duration]*Bar
	lastClosed map[time.Duration]time.Time
	// recent guarda velas já fechadas, indexadas pelo início da janela, para
	// que um evento atrasado possa corrigi-las.
	recent      map[time.Duration]map[int64]*Bar
	seen        map[uint64]time.Time
	lastEventAt time.Time
}

// Aggregator mantém as janelas abertas de todos os símbolos.
//
// Não é seguro para uso concorrente. O consumer garante que cada símbolo é
// processado sempre pela mesma goroutine (particionamento por shard do
// Kinesis, que por sua vez é particionado por ticker), então um mutex aqui
// seria contenção sem benefício.
type Aggregator struct {
	cfg    Config
	states map[string]*symbolState

	// maxEvent é o relógio do stream: o maior event time já observado.
	maxEvent    time.Time
	lastAdvance time.Time

	// OnLate recebe eventos que chegaram depois do fechamento da sua janela.
	// A vela correspondente é corrigida automaticamente quando ainda está na
	// janela de correção; o callback existe para observabilidade e para o caso
	// irrecuperável, sinalizado por corrigido=false.
	OnLate func(ev market.Event, interval string, corrigido bool)

	stats Stats
}

func New(cfg Config) *Aggregator {
	if len(cfg.Intervals) == 0 {
		cfg.Intervals = DefaultConfig().Intervals
	}
	if cfg.MaxSymbols <= 0 {
		cfg.MaxSymbols = DefaultConfig().MaxSymbols
	}
	return &Aggregator{cfg: cfg, states: make(map[string]*symbolState)}
}

// Add incorpora um evento e devolve as velas fechadas por ele.
//
// Uma vela fecha quando chega um trade pertencente à janela seguinte — é o
// caminho normal em mercado líquido. O Flush cobre o caso oposto, de um ticker
// que para de negociar.
func (a *Aggregator) Add(ev market.Event, now time.Time) []Bar {
	if ev.Type != market.EventTrade || ev.Symbol == "" || ev.Price <= 0 {
		return nil
	}

	st, ok := a.states[ev.Symbol]
	if !ok {
		if len(a.states) >= a.cfg.MaxSymbols {
			return nil // teto de memória atingido: símbolo inesperado é ignorado
		}
		st = &symbolState{
			open:       make(map[time.Duration]*Bar, len(a.cfg.Intervals)),
			lastClosed: make(map[time.Duration]time.Time, len(a.cfg.Intervals)),
			recent:     make(map[time.Duration]map[int64]*Bar, len(a.cfg.Intervals)),
			seen:       make(map[uint64]time.Time),
		}
		a.states[ev.Symbol] = st
	}

	// Deduplicação por trade ID. IDs zerados (quotes convertidas, provedores
	// que não fornecem o campo) passam direto — deduplicar por preço+tempo
	// descartaria trades legítimos idênticos no mesmo instante.
	if ev.TradeID != 0 {
		if _, dup := st.seen[ev.TradeID]; dup {
			a.stats.Duplicate++
			return nil
		}
		st.seen[ev.TradeID] = ev.ExchangeTime
	}

	a.stats.Trades++
	st.lastEventAt = ev.ExchangeTime
	if ev.ExchangeTime.After(a.maxEvent) {
		a.maxEvent = ev.ExchangeTime
		a.lastAdvance = now
	}

	var closed []Bar
	for _, iv := range a.cfg.Intervals {
		start := ev.ExchangeTime.Truncate(iv)

		// Evento posterior ao fechamento da sua janela. A vela não pode ser
		// reaberta, mas pode ser recalculada e reemitida com versão maior — é
		// o que impede que um trade atrasado simplesmente desapareça.
		janelaFechada := false
		if lc, ok := st.lastClosed[iv]; ok && !start.After(lc) {
			janelaFechada = true
		} else if bar := st.open[iv]; bar != nil && start.Before(bar.Start) {
			janelaFechada = true
		}

		if janelaFechada {
			if corrigida, ok := a.correct(st, iv, start, ev); ok {
				closed = append(closed, corrigida)
			}
			continue
		}

		bar := st.open[iv]
		if bar != nil && !bar.Start.Equal(start) {
			closed = append(closed, a.close(st, iv, bar))
			bar = nil
		}

		if bar == nil {
			bar = &Bar{
				Symbol:   ev.Symbol,
				Interval: Label(iv),
				Start:    start,
				End:      start.Add(iv),
				Open:     ev.Price,
				High:     ev.Price,
				Low:      ev.Price,
				firstAt:  ev.ExchangeTime,
			}
			st.open[iv] = bar
		}

		// Open e Close seguem a ordem cronológica dos trades, não a ordem de
		// chegada: dentro de uma janela, eventos podem vir fora de ordem sem
		// serem "atrasados" no sentido do watermark.
		if ev.ExchangeTime.Before(bar.firstAt) {
			bar.firstAt = ev.ExchangeTime
			bar.Open = ev.Price
		}
		if bar.lastAt.IsZero() || !ev.ExchangeTime.Before(bar.lastAt) {
			bar.lastAt = ev.ExchangeTime
		} else {
			// Trade fora de ordem dentro da janela: entra no volume e nas
			// extremidades, mas não redefine o fechamento.
			bar.High = max(bar.High, ev.Price)
			bar.Low = min(bar.Low, ev.Price)
			bar.Volume += ev.Size
			bar.Trades++
			bar.notional += ev.Price * float64(ev.Size)
			continue
		}

		bar.Close = ev.Price
		bar.High = max(bar.High, ev.Price)
		bar.Low = min(bar.Low, ev.Price)
		bar.Volume += ev.Size
		bar.Trades++
		bar.notional += ev.Price * float64(ev.Size)
	}

	return closed
}

// Flush fecha as janelas cujo fim já ficou para trás do watermark.
//
// Deve ser chamado periodicamente (a cada ~1s). Sem ele, um ticker que parou
// de negociar manteria sua última vela aberta indefinidamente.
func (a *Aggregator) Flush(now time.Time) []Bar {
	if a.maxEvent.IsZero() {
		return nil
	}

	// O watermark vem do stream, não do relógio local: durante um
	// reprocessamento do Kinesis, o wall clock está horas à frente dos dados e
	// fecharia todas as velas vazias de uma vez.
	wm := a.maxEvent.Add(-a.cfg.Watermark)

	// Exceção: se o stream parou de avançar de verdade — nenhum evento novo
	// por IdleGrace — as velas abertas são liberadas. É o caso do fim de
	// pregão, em que a última vela ficaria aberta até o dia seguinte.
	idle := !a.lastAdvance.IsZero() && now.Sub(a.lastAdvance) > a.cfg.IdleGrace

	var closed []Bar
	for _, st := range a.states {
		for _, iv := range a.cfg.Intervals {
			bar := st.open[iv]
			if bar != nil && (idle || !bar.End.After(wm)) {
				closed = append(closed, a.close(st, iv, bar))
			}
		}
		a.evictSeen(st)
		a.evictRecent(st)
	}

	// Ordem estável: velas mais antigas primeiro, para que o consumidor as
	// receba em sequência cronológica.
	sort.Slice(closed, func(i, j int) bool {
		if closed[i].Start.Equal(closed[j].Start) {
			return closed[i].Symbol < closed[j].Symbol
		}
		return closed[i].Start.Before(closed[j].Start)
	})
	return closed
}

// FlushAll fecha tudo que está aberto, independentemente do watermark.
// Usado no shutdown: uma vela parcial entregue vale mais que uma vela perdida.
func (a *Aggregator) FlushAll() []Bar {
	var closed []Bar
	for _, st := range a.states {
		for _, iv := range a.cfg.Intervals {
			if bar := st.open[iv]; bar != nil {
				closed = append(closed, a.close(st, iv, bar))
			}
		}
	}
	sort.Slice(closed, func(i, j int) bool { return closed[i].Start.Before(closed[j].Start) })
	return closed
}

func (a *Aggregator) close(st *symbolState, iv time.Duration, bar *Bar) Bar {
	bar.VWAP = vwap(bar)

	// lastClosed só avança: velas de janelas anteriores podem ser fechadas
	// fora de ordem pelo Flush, e recuar aqui reabriria janelas antigas.
	if lc, ok := st.lastClosed[iv]; !ok || bar.Start.After(lc) {
		st.lastClosed[iv] = bar.Start
	}
	delete(st.open, iv)
	a.stats.Closed++

	// Guarda para correção posterior. Sem isso, um trade atrasado só poderia
	// ser contabilizado como perda.
	if a.cfg.CorrectionWindow > 0 {
		if st.recent[iv] == nil {
			st.recent[iv] = make(map[int64]*Bar, 8)
		}
		st.recent[iv][bar.Start.UnixNano()] = bar
	}

	return *bar
}

// correct reprocessa uma vela já fechada com um evento atrasado.
//
// A vela reemitida carrega Corrected e uma Revision maior; no Timestream, a
// Version derivada do instante da escrita faz o registro novo sobrescrever o
// anterior. O cliente recebe o mesmo Start com dados atualizados.
//
// Devolve ok=false quando a vela já saiu da janela de correção — aí o dado é
// perda definitiva e entra em Stats.Lost.
func (a *Aggregator) correct(st *symbolState, iv time.Duration, start time.Time, ev market.Event) (Bar, bool) {
	a.stats.Late++

	bar := st.recent[iv][start.UnixNano()]
	if bar == nil {
		a.stats.Lost++
		if a.OnLate != nil {
			a.OnLate(ev, Label(iv), false)
		}
		return Bar{}, false
	}

	bar.Revision++
	bar.Corrected = true
	bar.Trades++
	bar.Volume += ev.Size
	bar.notional += ev.Price * float64(ev.Size)
	bar.High = max(bar.High, ev.Price)
	bar.Low = min(bar.Low, ev.Price)

	// Abertura e fechamento seguem o carimbo da bolsa: um trade atrasado só
	// redefine o Open se for anterior ao primeiro já visto, e só redefine o
	// Close se for posterior ao último.
	if ev.ExchangeTime.Before(bar.firstAt) {
		bar.firstAt = ev.ExchangeTime
		bar.Open = ev.Price
	}
	if ev.ExchangeTime.After(bar.lastAt) {
		bar.lastAt = ev.ExchangeTime
		bar.Close = ev.Price
	}
	bar.VWAP = vwap(bar)

	a.stats.Corrected++
	if a.OnLate != nil {
		a.OnLate(ev, Label(iv), true)
	}
	return *bar, true
}

func vwap(bar *Bar) float64 {
	if bar.Volume == 0 {
		return bar.Close
	}
	return bar.notional / float64(bar.Volume)
}

// evictRecent descarta velas fora da janela de correção.
//
// O corte usa o relógio do stream, não o local: durante um reprocessamento o
// wall clock está horas à frente e expulsaria imediatamente todas as velas,
// tornando qualquer evento atrasado irrecuperável.
func (a *Aggregator) evictRecent(st *symbolState) {
	if a.cfg.CorrectionWindow <= 0 {
		return
	}
	limite := a.maxEvent.Add(-a.cfg.CorrectionWindow)

	for iv, porInicio := range st.recent {
		for chave, bar := range porInicio {
			if bar.End.Before(limite) {
				delete(porInicio, chave)
			}
		}
		if len(porInicio) == 0 {
			delete(st.recent, iv)
		}
	}
}

// evictSeen limpa trade IDs mais antigos que a janela de deduplicação.
func (a *Aggregator) evictSeen(st *symbolState) {
	if len(st.seen) == 0 || a.cfg.DedupWindow <= 0 {
		return
	}
	limite := st.lastEventAt.Add(-a.cfg.DedupWindow)
	for id, ts := range st.seen {
		if ts.Before(limite) {
			delete(st.seen, id)
		}
	}
}

// Snapshot devolve as velas em construção — usado pela API para responder
// "como está a vela atual" sem esperar o fechamento.
func (a *Aggregator) Snapshot(symbol string) []Bar {
	st, ok := a.states[symbol]
	if !ok {
		return nil
	}
	out := make([]Bar, 0, len(st.open))
	for _, bar := range st.open {
		b := *bar
		if b.Volume > 0 {
			b.VWAP = b.notional / float64(b.Volume)
		}
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Interval < out[j].Interval })
	return out
}

func (a *Aggregator) Stats() Stats {
	s := a.stats
	s.Symbols = len(a.states)
	for _, st := range a.states {
		s.OpenBars += len(st.open)
	}
	return s
}

// Label converte a duração no rótulo usado na API e no Timestream.
func Label(d time.Duration) string {
	switch {
	case d >= 24*time.Hour && d%(24*time.Hour) == 0:
		return fmt.Sprintf("%dd", int(d.Hours()/24))
	case d >= time.Hour && d%time.Hour == 0:
		return fmt.Sprintf("%dh", int(d.Hours()))
	case d >= time.Minute:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	default:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
}

// ErrInvalidInterval permite à borda HTTP classificar o erro como do cliente
// sem inspecionar o texto da mensagem.
var ErrInvalidInterval = errors.New("intervalo não suportado")

// ParseInterval é o inverso de Label, com lista branca de intervalos aceitos.
// A API não pode aceitar qualquer duração: intervalos arbitrários gerariam
// consultas ilimitadas no Timestream, que cobra por byte varrido.
func ParseInterval(s string) (time.Duration, error) {
	for _, iv := range []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour, 24 * time.Hour} {
		if Label(iv) == s {
			return iv, nil
		}
	}
	return 0, fmt.Errorf("%w: %q (use 1m, 5m, 15m, 1h ou 1d)", ErrInvalidInterval, s)
}
