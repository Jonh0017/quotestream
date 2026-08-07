// Package indicators implementa indicadores técnicos de forma incremental.
//
// Todo indicador aqui atualiza em O(1) por novo preço, mantendo apenas o
// estado mínimo necessário. Recalcular sobre a janela inteira a cada tick — o
// caminho ingênuo — custaria O(n) por evento e não sobrevive ao volume de
// abertura de pregão com milhares de tickers.
//
// Nenhum tipo aqui é seguro para uso concorrente; o Engine serializa o acesso
// por símbolo.
package indicators

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// resyncEvery força a recomposição da soma deslizante da SMA de tempos em
// tempos. Somar e subtrair float64 milhões de vezes acumula erro de
// arredondamento; recompor a soma da janela zera essa deriva a um custo
// desprezível (a janela tem no máximo algumas centenas de elementos).
const resyncEvery = 4096

// SMA é a média móvel simples sobre uma janela circular.
type SMA struct {
	period  int
	window  []float64
	idx     int
	count   int
	sum     float64
	updates int
}

func NewSMA(period int) *SMA {
	return &SMA{period: period, window: make([]float64, period)}
}

// Update incorpora um novo valor e devolve (média, pronto). O segundo retorno
// é falso enquanto a janela não estiver cheia — publicar uma média parcial
// como se fosse definitiva geraria sinal falso.
func (s *SMA) Update(v float64) (float64, bool) {
	// Período não configurado desativa o indicador em vez de derrubar o
	// processo. Uma variável de ambiente esquecida não pode matar o consumer.
	if s.period <= 0 {
		return 0, false
	}
	if s.count == s.period {
		s.sum -= s.window[s.idx]
	} else {
		s.count++
	}
	s.window[s.idx] = v
	s.sum += v
	s.idx = (s.idx + 1) % s.period

	if s.updates++; s.updates%resyncEvery == 0 {
		s.sum = 0
		for _, w := range s.window[:s.count] {
			s.sum += w
		}
	}

	if s.count < s.period {
		return 0, false
	}
	return s.sum / float64(s.period), true
}

func (s *SMA) Ready() bool { return s.period > 0 && s.count >= s.period }

// EMA é a média móvel exponencial.
//
// Só precisa do valor anterior — é o que a torna barata o bastante para rodar
// em tempo real sobre todos os tickers. A semente é a SMA dos primeiros
// `period` valores, convenção usada por praticamente toda plataforma de
// análise técnica; iniciar com o primeiro preço produziria valores
// divergentes dos gráficos que o usuário compara.
type EMA struct {
	period int
	k      float64
	value  float64
	seed   *SMA
	ready  bool
}

func NewEMA(period int) *EMA {
	return &EMA{
		period: period,
		k:      2 / (float64(period) + 1),
		seed:   NewSMA(period),
	}
}

func (e *EMA) Update(v float64) (float64, bool) {
	if e.period <= 0 {
		return 0, false
	}
	if !e.ready {
		s, ok := e.seed.Update(v)
		if !ok {
			return 0, false
		}
		e.value, e.ready, e.seed = s, true, nil
		return e.value, true
	}
	e.value = v*e.k + e.value*(1-e.k)
	return e.value, true
}

func (e *EMA) Ready() bool    { return e.ready }
func (e *EMA) Value() float64 { return e.value }

// RSI usa o alisamento de Wilder (não uma média simples de ganhos/perdas),
// que é a definição original e a adotada pelas corretoras.
type RSI struct {
	period           int
	prev             float64
	hasPrev          bool
	warmGain         float64
	warmLoss         float64
	warmN            int
	avgGain, avgLoss float64
	ready            bool
}

func NewRSI(period int) *RSI { return &RSI{period: period} }

func (r *RSI) Update(v float64) (float64, bool) {
	if r.period <= 0 {
		return 0, false
	}
	if !r.hasPrev {
		r.prev, r.hasPrev = v, true
		return 0, false
	}

	change := v - r.prev
	r.prev = v

	var gain, loss float64
	if change > 0 {
		gain = change
	} else {
		loss = -change
	}

	if !r.ready {
		r.warmGain += gain
		r.warmLoss += loss
		if r.warmN++; r.warmN < r.period {
			return 0, false
		}
		r.avgGain = r.warmGain / float64(r.period)
		r.avgLoss = r.warmLoss / float64(r.period)
		r.ready = true
	} else {
		p := float64(r.period)
		r.avgGain = (r.avgGain*(p-1) + gain) / p
		r.avgLoss = (r.avgLoss*(p-1) + loss) / p
	}

	// Sem perdas na janela, RS é infinito e o RSI satura em 100. Tratar
	// explicitamente evita divisão por zero virar NaN no payload do cliente.
	if r.avgLoss == 0 {
		return 100, true
	}
	rs := r.avgGain / r.avgLoss
	return 100 - 100/(1+rs), true
}

func (r *RSI) Ready() bool { return r.ready }

// MACD é a diferença entre duas EMAs, com uma terceira EMA como linha de sinal.
type MACD struct {
	fast, slow *EMA
	signal     *EMA
}

func NewMACD(fast, slow, signal int) *MACD {
	return &MACD{fast: NewEMA(fast), slow: NewEMA(slow), signal: NewEMA(signal)}
}

// Update devolve (linha MACD, linha de sinal, histograma, pronto).
// A linha existe assim que a EMA lenta amadurece; o sinal, só depois que a
// própria linha alimentou a EMA de sinal por período suficiente.
func (m *MACD) Update(v float64) (macd, sig, hist float64, ready bool) {
	f, fok := m.fast.Update(v)
	s, sok := m.slow.Update(v)
	if !fok || !sok {
		return 0, 0, 0, false
	}

	macd = f - s
	sig, sigReady := m.signal.Update(macd)
	if !sigReady {
		return macd, 0, 0, true
	}
	return macd, sig, macd - sig, true
}

// ---------------------------------------------------------------------------
// Engine
// ---------------------------------------------------------------------------

// Config define quais indicadores são calculados para todo ticker.
type Config struct {
	SMAPeriods []int
	EMAPeriods []int
	RSIPeriod  int
	MACDFast   int
	MACDSlow   int
	MACDSignal int
}

// DefaultConfig usa os períodos convencionais do mercado.
func DefaultConfig() Config {
	return Config{
		SMAPeriods: []int{20, 50, 200},
		EMAPeriods: []int{9, 21},
		RSIPeriod:  14,
		MACDFast:   12,
		MACDSlow:   26,
		MACDSignal: 9,
	}
}

// MinBars informa quantas velas são necessárias para que todos os indicadores
// fiquem prontos. É o tamanho do warm-up a ser lido do histórico no restart.
func (c Config) MinBars() int {
	longest := c.RSIPeriod + 1
	longest = max(longest, c.MACDSlow+c.MACDSignal)
	for _, p := range c.SMAPeriods {
		longest = max(longest, p)
	}
	for _, p := range c.EMAPeriods {
		longest = max(longest, p)
	}
	return longest
}

// Snapshot é o conjunto de indicadores de um ticker num instante.
//
// Values só contém o que já está pronto: um indicador ainda em aquecimento é
// omitido em vez de aparecer como zero, que o cliente leria como valor real.
type Snapshot struct {
	Symbol   string             `json:"symbol"`
	Interval string             `json:"interval"`
	Time     time.Time          `json:"time"`
	Close    float64            `json:"close"`
	Values   map[string]float64 `json:"values"`
}

// Names devolve as chaves em ordem estável (útil para escrita e testes).
func (s Snapshot) Names() []string {
	out := make([]string, 0, len(s.Values))
	for k := range s.Values {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// series é o estado dos indicadores de um par (símbolo, intervalo).
type series struct {
	cfg  Config
	smas map[int]*SMA
	emas map[int]*EMA
	rsi  *RSI
	macd *MACD
}

func newSeries(cfg Config) *series {
	s := &series{
		cfg:  cfg,
		smas: make(map[int]*SMA, len(cfg.SMAPeriods)),
		emas: make(map[int]*EMA, len(cfg.EMAPeriods)),
		rsi:  NewRSI(cfg.RSIPeriod),
		macd: NewMACD(cfg.MACDFast, cfg.MACDSlow, cfg.MACDSignal),
	}
	for _, p := range cfg.SMAPeriods {
		s.smas[p] = NewSMA(p)
	}
	for _, p := range cfg.EMAPeriods {
		s.emas[p] = NewEMA(p)
	}
	return s
}

func (s *series) update(closePrice float64) map[string]float64 {
	values := make(map[string]float64, 8)

	for p, sma := range s.smas {
		if v, ok := sma.Update(closePrice); ok {
			values[fmt.Sprintf("sma_%d", p)] = v
		}
	}
	for p, ema := range s.emas {
		if v, ok := ema.Update(closePrice); ok {
			values[fmt.Sprintf("ema_%d", p)] = v
		}
	}
	if v, ok := s.rsi.Update(closePrice); ok {
		values[fmt.Sprintf("rsi_%d", s.cfg.RSIPeriod)] = v
	}
	if macd, sig, hist, ok := s.macd.Update(closePrice); ok {
		values["macd"] = macd
		if s.macd.signal.Ready() {
			values["macd_signal"] = sig
			values["macd_hist"] = hist
		}
	}
	return values
}

// Engine mantém o estado de todos os pares (símbolo, intervalo).
//
// Não é seguro para uso concorrente: o consumer da Fase 3 processa cada
// símbolo sempre na mesma goroutine, então um mutex aqui seria contenção pura.
type Engine struct {
	cfg    Config
	states map[string]*series
}

func NewEngine(cfg Config) *Engine {
	return &Engine{cfg: cfg, states: make(map[string]*series)}
}

func (e *Engine) key(symbol, interval string) string { return symbol + "|" + interval }

// Update processa o fechamento de uma vela e devolve o snapshot resultante.
func (e *Engine) Update(symbol, interval string, ts time.Time, closePrice float64) Snapshot {
	k := e.key(symbol, interval)
	s, ok := e.states[k]
	if !ok {
		s = newSeries(e.cfg)
		e.states[k] = s
	}

	return Snapshot{
		Symbol:   symbol,
		Interval: interval,
		Time:     ts,
		Close:    closePrice,
		Values:   s.update(closePrice),
	}
}

// WarmUp reprocessa fechamentos históricos sem emitir snapshots.
//
// É o que torna um restart seguro: sem aquecimento, o primeiro RSI publicado
// sairia de estado zerado e o cliente veria um sinal de compra/venda que não
// existe. Os fechamentos devem vir em ordem cronológica crescente.
func (e *Engine) WarmUp(symbol, interval string, closes []float64) {
	k := e.key(symbol, interval)
	s, ok := e.states[k]
	if !ok {
		s = newSeries(e.cfg)
		e.states[k] = s
	}
	for _, c := range closes {
		s.update(c)
	}
}

// Tracked informa quantos pares estão em memória (métrica de capacidade).
func (e *Engine) Tracked() int { return len(e.states) }

// Round arredonda para uma casa decimal significativa antes da serialização.
// Sem isso, o JSON carrega ruído de ponto flutuante (74.99999999999999).
func Round(v float64, places int) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	p := math.Pow10(places)
	return math.Round(v*p) / p
}
