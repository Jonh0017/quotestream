package ohlcv

import (
	"math"
	"testing"
	"time"

	"github.com/jonhjinkins/quotestream/internal/market"
)

var base = time.Date(2026, 8, 6, 14, 30, 0, 0, time.UTC)

func trade(sym string, ts time.Time, price float64, size, id uint64) market.Event {
	return market.Event{
		Type:         market.EventTrade,
		Symbol:       sym,
		ExchangeTime: ts,
		Price:        price,
		Size:         size,
		TradeID:      id,
	}
}

func oneMinute() Config {
	c := DefaultConfig()
	c.Intervals = []time.Duration{time.Minute}
	return c
}

func TestVelaBasica(t *testing.T) {
	a := New(oneMinute())
	wall := time.Now()

	a.Add(trade("AAPL", base, 100, 10, 1), wall)
	a.Add(trade("AAPL", base.Add(10*time.Second), 105, 20, 2), wall)
	a.Add(trade("AAPL", base.Add(20*time.Second), 95, 30, 3), wall)
	closed := a.Add(trade("AAPL", base.Add(30*time.Second), 102, 40, 4), wall)

	if len(closed) != 0 {
		t.Fatalf("nenhuma vela deveria fechar dentro da mesma janela: %v", closed)
	}

	// O trade da janela seguinte é o que fecha a anterior.
	closed = a.Add(trade("AAPL", base.Add(61*time.Second), 110, 5, 5), wall)
	if len(closed) != 1 {
		t.Fatalf("esperava 1 vela fechada, obteve %d", len(closed))
	}

	b := closed[0]
	if b.Open != 100 || b.High != 105 || b.Low != 95 || b.Close != 102 {
		t.Errorf("OHLC incorreto: O=%v H=%v L=%v C=%v", b.Open, b.High, b.Low, b.Close)
	}
	if b.Volume != 100 {
		t.Errorf("volume=%d, esperava 100", b.Volume)
	}
	if b.Trades != 4 {
		t.Errorf("trades=%d, esperava 4", b.Trades)
	}
	if !b.Start.Equal(base) || !b.End.Equal(base.Add(time.Minute)) {
		t.Errorf("janela incorreta: %v → %v", b.Start, b.End)
	}
	if b.Interval != "1m" {
		t.Errorf("intervalo=%q, esperava 1m", b.Interval)
	}

	// VWAP = Σ(preço×tamanho)/Σtamanho
	want := (100*10 + 105*20 + 95*30 + 102*40) / 100.0
	if math.Abs(b.VWAP-want) > 1e-9 {
		t.Errorf("VWAP=%v, esperava %v", b.VWAP, want)
	}
}

// A janela é definida pelo carimbo da bolsa. Se usássemos o relógio local, um
// engasgo de rede jogaria o trade das 10:59:59.9 na vela das 11:00.
func TestJanelaUsaEventTimeNaoWallClock(t *testing.T) {
	a := New(oneMinute())

	// Wall clock avançando de forma completamente descolada do event time.
	a.Add(trade("AAPL", base.Add(59*time.Second), 100, 1, 1), time.Now())
	closed := a.Add(trade("AAPL", base.Add(60*time.Second), 200, 1, 2), time.Now().Add(time.Hour))

	if len(closed) != 1 {
		t.Fatalf("esperava fechamento por rollover de event time, obteve %d", len(closed))
	}
	if closed[0].Close != 100 {
		t.Errorf("o trade dos 60s pertence à vela seguinte; close=%v, esperava 100", closed[0].Close)
	}
}

func TestMultiplosIntervalosSimultaneos(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Intervals = []time.Duration{time.Minute, 5 * time.Minute}
	a := New(cfg)
	wall := time.Now()

	for i := 0; i < 5; i++ {
		a.Add(trade("AAPL", base.Add(time.Duration(i)*time.Minute), 100+float64(i), 10, uint64(i+1)), wall)
	}

	// Aos 5 minutos, fecham juntas a vela de 1m e a de 5m.
	closed := a.Add(trade("AAPL", base.Add(5*time.Minute), 200, 10, 99), wall)
	if len(closed) != 2 {
		t.Fatalf("esperava 2 velas (1m e 5m), obteve %d: %+v", len(closed), closed)
	}

	porIntervalo := map[string]Bar{}
	for _, b := range closed {
		porIntervalo[b.Interval] = b
	}

	if b := porIntervalo["5m"]; b.Open != 100 || b.Close != 104 || b.Volume != 50 {
		t.Errorf("vela de 5m incorreta: %+v", b)
	}
	if b := porIntervalo["1m"]; b.Open != 104 || b.Volume != 10 {
		t.Errorf("vela de 1m incorreta: %+v", b)
	}
}

// O Kinesis entrega "at least once" e o produtor reenvia lotes rejeitados.
// Sem deduplicação o volume das velas sai inflado.
func TestDeduplicacaoPorTradeID(t *testing.T) {
	a := New(oneMinute())
	wall := time.Now()

	ev := trade("AAPL", base, 100, 10, 42)
	a.Add(ev, wall)
	a.Add(ev, wall)
	a.Add(ev, wall)

	closed := a.Add(trade("AAPL", base.Add(61*time.Second), 110, 1, 43), wall)
	if len(closed) != 1 {
		t.Fatalf("esperava 1 vela, obteve %d", len(closed))
	}
	if closed[0].Volume != 10 || closed[0].Trades != 1 {
		t.Errorf("duplicatas contabilizadas: volume=%d trades=%d", closed[0].Volume, closed[0].Trades)
	}
	if s := a.Stats(); s.Duplicate != 2 {
		t.Errorf("duplicatas detectadas=%d, esperava 2", s.Duplicate)
	}
}

// Provedores que não fornecem trade ID não podem ter seus trades legítimos
// descartados como duplicata.
func TestSemTradeIDNaoDeduplica(t *testing.T) {
	a := New(oneMinute())
	wall := time.Now()

	for i := 0; i < 3; i++ {
		a.Add(trade("AAPL", base, 100, 10, 0), wall)
	}

	closed := a.Add(trade("AAPL", base.Add(61*time.Second), 110, 1, 0), wall)
	if len(closed) != 1 || closed[0].Trades != 3 {
		t.Errorf("esperava 3 trades na vela, obteve %+v", closed)
	}
}

// Evento atrasado dentro da janela de correção recalcula a vela já fechada e
// a reemite — o trade não pode simplesmente desaparecer da série.
func TestEventoAtrasadoCorrigeAVelaFechada(t *testing.T) {
	a := New(oneMinute())
	wall := time.Now()

	var corrigidos, perdidos int
	a.OnLate = func(_ market.Event, _ string, corrigido bool) {
		if corrigido {
			corrigidos++
		} else {
			perdidos++
		}
	}

	a.Add(trade("AAPL", base, 100, 10, 1), wall)
	a.Add(trade("AAPL", base.Add(30*time.Second), 105, 10, 2), wall)
	fechadas := a.Add(trade("AAPL", base.Add(61*time.Second), 110, 10, 3), wall)
	if len(fechadas) != 1 || fechadas[0].Volume != 20 {
		t.Fatalf("vela original inesperada: %+v", fechadas)
	}

	// Trade que pertencia à primeira janela chega atrasado.
	corrigida := a.Add(trade("AAPL", base.Add(40*time.Second), 130, 50, 4), wall)
	if len(corrigida) != 1 {
		t.Fatalf("esperava a vela corrigida reemitida, obteve %d", len(corrigida))
	}

	b := corrigida[0]
	if !b.Corrected || b.Revision != 1 {
		t.Errorf("marcação de correção ausente: corrected=%v revision=%d", b.Corrected, b.Revision)
	}
	if !b.Start.Equal(base) {
		t.Errorf("a correção deve manter o mesmo início de janela: %v", b.Start)
	}
	if b.Volume != 70 {
		t.Errorf("volume=%d, esperava 70 (20 + 50 do atrasado)", b.Volume)
	}
	if b.Trades != 3 {
		t.Errorf("trades=%d, esperava 3", b.Trades)
	}
	if b.High != 130 {
		t.Errorf("máxima=%v, esperava 130 (veio do trade atrasado)", b.High)
	}
	// O atrasado é o mais recente da janela: passa a definir o fechamento.
	if b.Close != 130 {
		t.Errorf("fechamento=%v, esperava 130", b.Close)
	}
	if b.Open != 100 {
		t.Errorf("abertura=%v, esperava 100 (inalterada)", b.Open)
	}

	if corrigidos != 1 || perdidos != 0 {
		t.Errorf("callbacks: corrigidos=%d perdidos=%d", corrigidos, perdidos)
	}
	if s := a.Stats(); s.Late != 1 || s.Corrected != 1 || s.Lost != 0 {
		t.Errorf("stats inesperadas: %+v", s)
	}
}

// Um trade atrasado anterior ao primeiro da janela corrige a abertura, não o
// fechamento.
func TestCorrecaoDeAbertura(t *testing.T) {
	a := New(oneMinute())
	wall := time.Now()

	a.Add(trade("AAPL", base.Add(30*time.Second), 100, 10, 1), wall)
	a.Add(trade("AAPL", base.Add(61*time.Second), 110, 10, 2), wall) // fecha

	corrigida := a.Add(trade("AAPL", base.Add(5*time.Second), 90, 10, 3), wall)
	if len(corrigida) != 1 {
		t.Fatalf("esperava correção, obteve %d", len(corrigida))
	}
	if corrigida[0].Open != 90 {
		t.Errorf("abertura=%v, esperava 90 (trade mais antigo da janela)", corrigida[0].Open)
	}
	if corrigida[0].Close != 100 {
		t.Errorf("fechamento=%v, esperava 100 (inalterado)", corrigida[0].Close)
	}
	if corrigida[0].Low != 90 {
		t.Errorf("mínima=%v, esperava 90", corrigida[0].Low)
	}
}

// Fora da janela de correção a vela já saiu da memória: o dado é perda
// definitiva e precisa ser contabilizado como tal, não escondido.
func TestEventoAlemDaJanelaDeCorrecaoEhPerdaDeclarada(t *testing.T) {
	cfg := oneMinute()
	cfg.CorrectionWindow = 2 * time.Minute
	a := New(cfg)
	wall := time.Now()

	var perdidos int
	a.OnLate = func(_ market.Event, _ string, corrigido bool) {
		if !corrigido {
			perdidos++
		}
	}

	a.Add(trade("AAPL", base, 100, 10, 1), wall)

	// O stream avança 10 minutos, muito além da janela de correção.
	for i := 1; i <= 10; i++ {
		a.Add(trade("AAPL", base.Add(time.Duration(i)*time.Minute+time.Second), 110, 10, uint64(i+1)), wall)
	}
	a.Flush(wall) // dispara a expulsão das velas antigas

	corrigida := a.Add(trade("AAPL", base.Add(30*time.Second), 999, 10, 99), wall)
	if len(corrigida) != 0 {
		t.Errorf("vela expirada não deveria ser corrigível: %+v", corrigida)
	}
	if perdidos != 1 {
		t.Errorf("perdas declaradas=%d, esperava 1", perdidos)
	}
	if s := a.Stats(); s.Lost != 1 {
		t.Errorf("Stats.Lost=%d, esperava 1", s.Lost)
	}
}

// CorrectionWindow=0 desliga o mecanismo: todo atrasado vira perda.
func TestCorrecaoDesativada(t *testing.T) {
	cfg := oneMinute()
	cfg.CorrectionWindow = 0
	a := New(cfg)
	wall := time.Now()

	a.Add(trade("AAPL", base, 100, 10, 1), wall)
	a.Add(trade("AAPL", base.Add(61*time.Second), 110, 10, 2), wall)

	if corrigida := a.Add(trade("AAPL", base.Add(30*time.Second), 999, 10, 3), wall); len(corrigida) != 0 {
		t.Errorf("correção deveria estar desativada: %+v", corrigida)
	}
	if s := a.Stats(); s.Lost != 1 || s.Corrected != 0 {
		t.Errorf("stats inesperadas: %+v", s)
	}
}

// Trade fora de ordem DENTRO da janela ainda aberta não é evento atrasado:
// entra normalmente, mas não pode redefinir o fechamento.
func TestTradeForaDeOrdemNaJanelaAberta(t *testing.T) {
	a := New(oneMinute())
	wall := time.Now()

	a.Add(trade("AAPL", base.Add(30*time.Second), 100, 10, 1), wall)
	a.Add(trade("AAPL", base.Add(10*time.Second), 90, 10, 2), wall) // chegou depois, ocorreu antes

	fechadas := a.Add(trade("AAPL", base.Add(61*time.Second), 110, 10, 3), wall)
	if len(fechadas) != 1 {
		t.Fatalf("esperava 1 vela, obteve %d", len(fechadas))
	}

	b := fechadas[0]
	if b.Open != 90 {
		t.Errorf("abertura=%v, esperava 90 (trade cronologicamente anterior)", b.Open)
	}
	if b.Close != 100 {
		t.Errorf("fechamento=%v, esperava 100 (trade cronologicamente posterior)", b.Close)
	}
	if b.Volume != 20 || b.Trades != 2 {
		t.Errorf("volume=%d trades=%d, esperava 20 e 2", b.Volume, b.Trades)
	}
	if s := a.Stats(); s.Late != 0 {
		t.Errorf("trade dentro da janela aberta não é atrasado: Late=%d", s.Late)
	}
}

// Durante um reprocessamento do Kinesis o wall clock está horas à frente dos
// dados. Um watermark baseado no relógio local fecharia todas as velas vazias.
// Ao reprocessar horas de dados do Kinesis, o wall clock está muito à frente
// do event time. Um watermark baseado no relógio local fecharia todas as
// janelas de uma vez, produzindo velas vazias.
func TestFlushNaoFechaPrematuramenteEmReprocessamento(t *testing.T) {
	a := New(oneMinute())

	// `base` é uma data fixa; time.Now() está a muito tempo de distância dela.
	wall := time.Now()
	a.Add(trade("AAPL", base, 100, 10, 1), wall)

	if closed := a.Flush(wall.Add(time.Second)); len(closed) != 0 {
		t.Fatalf("vela fechada prematuramente: %+v", closed)
	}

	// O stream avança em event time: a vela anterior fecha por rollover, mas a
	// nova continua aberta porque o próprio stream ainda não passou dela.
	a.Add(trade("AAPL", base.Add(90*time.Second), 110, 10, 2), wall.Add(time.Second))
	if closed := a.Flush(wall.Add(2 * time.Second)); len(closed) != 0 {
		t.Fatalf("a vela em curso não deveria fechar: %+v", closed)
	}
	if s := a.Stats(); s.Closed != 1 {
		t.Errorf("a primeira vela deveria ter fechado por rollover, closed=%d", s.Closed)
	}
}

// Um ticker ilíquido pode passar minutos sem negociar. Quem fecha a vela dele
// é o relógio do stream — alimentado pelos outros símbolos — e não o rollover,
// que nunca chegaria.
func TestWatermarkFechaVelaDeSimboloParado(t *testing.T) {
	a := New(oneMinute())
	wall := time.Now()

	a.Add(trade("ILIQ", base, 100, 10, 1), wall)

	// AAPL segue negociando e empurra o relógio do stream adiante.
	a.Add(trade("AAPL", base.Add(65*time.Second), 200, 10, 2), wall.Add(time.Second))
	a.Add(trade("AAPL", base.Add(120*time.Second), 201, 10, 3), wall.Add(2*time.Second))

	// Watermark = 14:32:00 − 2s = 14:31:58; a vela da ILIQ terminou às 14:31.
	closed := a.Flush(wall.Add(3 * time.Second))
	if len(closed) != 1 {
		t.Fatalf("esperava a vela da ILIQ fechada pelo watermark, obteve %d: %+v", len(closed), closed)
	}
	if closed[0].Symbol != "ILIQ" || closed[0].Close != 100 {
		t.Errorf("vela incorreta: %+v", closed[0])
	}
}

// Fim de pregão: o stream para e a última vela precisa ser liberada.
func TestIdleGraceFechaUltimaVela(t *testing.T) {
	cfg := oneMinute()
	cfg.IdleGrace = 30 * time.Second
	a := New(cfg)

	wall := time.Now()
	a.Add(trade("AAPL", base, 100, 10, 1), wall)

	if closed := a.Flush(wall.Add(10 * time.Second)); len(closed) != 0 {
		t.Fatalf("ainda dentro da tolerância de ociosidade: %+v", closed)
	}

	closed := a.Flush(wall.Add(31 * time.Second))
	if len(closed) != 1 {
		t.Fatalf("esperava a última vela liberada, obteve %d", len(closed))
	}
	if closed[0].Close != 100 {
		t.Errorf("close=%v, esperava 100", closed[0].Close)
	}
}

// No shutdown, uma vela parcial entregue vale mais que uma vela perdida.
func TestFlushAllNoShutdown(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Intervals = []time.Duration{time.Minute, time.Hour}
	a := New(cfg)

	a.Add(trade("AAPL", base, 100, 10, 1), time.Now())
	a.Add(trade("MSFT", base, 400, 5, 2), time.Now())

	closed := a.FlushAll()
	if len(closed) != 4 { // 2 símbolos × 2 intervalos
		t.Fatalf("esperava 4 velas parciais, obteve %d", len(closed))
	}
	if len(a.FlushAll()) != 0 {
		t.Error("segunda chamada deveria vir vazia")
	}
}

func TestIgnoraNaoTrades(t *testing.T) {
	a := New(oneMinute())
	wall := time.Now()

	a.Add(market.Event{Type: market.EventQuote, Symbol: "AAPL", ExchangeTime: base, BidPrice: 100}, wall)
	a.Add(market.Event{Type: market.EventTrade, Symbol: "", ExchangeTime: base, Price: 100}, wall)
	a.Add(market.Event{Type: market.EventTrade, Symbol: "AAPL", ExchangeTime: base, Price: 0}, wall)

	if s := a.Stats(); s.Trades != 0 || s.Symbols != 0 {
		t.Errorf("eventos inválidos criaram estado: %+v", s)
	}
}

// Um feed defeituoso enviando símbolos inventados não pode consumir toda a
// memória da task.
func TestTetoDeSimbolos(t *testing.T) {
	cfg := oneMinute()
	cfg.MaxSymbols = 3
	a := New(cfg)
	wall := time.Now()

	for _, s := range []string{"A", "B", "C", "D", "E"} {
		a.Add(trade(s, base, 100, 1, 1), wall)
	}

	if got := a.Stats().Symbols; got != 3 {
		t.Errorf("símbolos=%d, esperava o teto de 3", got)
	}
}

func TestEvictSeenLimitaMemoriaDeDeduplicacao(t *testing.T) {
	cfg := oneMinute()
	cfg.DedupWindow = time.Minute
	a := New(cfg)
	wall := time.Now()

	for i := 0; i < 100; i++ {
		a.Add(trade("AAPL", base.Add(time.Duration(i)*time.Second), 100, 1, uint64(i+1)), wall)
	}
	a.Flush(wall)

	st := a.states["AAPL"]
	if len(st.seen) >= 100 {
		t.Errorf("nenhum trade ID foi expirado: %d retidos", len(st.seen))
	}
}

func TestLabelEParseInterval(t *testing.T) {
	casos := map[time.Duration]string{
		time.Minute:      "1m",
		5 * time.Minute:  "5m",
		time.Hour:        "1h",
		24 * time.Hour:   "1d",
		30 * time.Second: "30s",
	}
	for d, want := range casos {
		if got := Label(d); got != want {
			t.Errorf("Label(%v)=%q, esperava %q", d, got, want)
		}
	}

	for _, s := range []string{"1m", "5m", "15m", "1h", "1d"} {
		if _, err := ParseInterval(s); err != nil {
			t.Errorf("ParseInterval(%q) falhou: %v", s, err)
		}
	}

	// Intervalo arbitrário geraria consulta ilimitada no Timestream, que cobra
	// por byte varrido.
	for _, s := range []string{"7m", "1y", "", "'; DROP"} {
		if _, err := ParseInterval(s); err == nil {
			t.Errorf("ParseInterval(%q) deveria falhar", s)
		}
	}
}

func TestSnapshotDaVelaEmConstrucao(t *testing.T) {
	a := New(oneMinute())
	wall := time.Now()

	a.Add(trade("AAPL", base, 100, 10, 1), wall)
	a.Add(trade("AAPL", base.Add(10*time.Second), 110, 10, 2), wall)

	snap := a.Snapshot("AAPL")
	if len(snap) != 1 {
		t.Fatalf("esperava 1 vela em construção, obteve %d", len(snap))
	}
	if snap[0].High != 110 || snap[0].Volume != 20 {
		t.Errorf("snapshot incorreto: %+v", snap[0])
	}
	if len(a.Snapshot("NVDA")) != 0 {
		t.Error("símbolo desconhecido deveria devolver vazio")
	}
}
