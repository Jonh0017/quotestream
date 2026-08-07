package indicators

import (
	"math"
	"testing"
	"time"
)

func aprox(t *testing.T, got, want, tol float64, msg string) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Errorf("%s: got %.6f, want %.6f", msg, got, want)
	}
}

func TestSMA(t *testing.T) {
	s := NewSMA(3)

	// Enquanto a janela não enche, o indicador não pode se declarar pronto.
	for i, v := range []float64{1, 2} {
		if _, ok := s.Update(v); ok {
			t.Fatalf("SMA declarou-se pronta com apenas %d valores", i+1)
		}
	}

	casos := []struct{ in, want float64 }{
		{3, 2}, // (1+2+3)/3
		{4, 3}, // (2+3+4)/3
		{5, 4}, // (3+4+5)/3
	}
	for _, c := range casos {
		v, ok := s.Update(c.in)
		if !ok {
			t.Fatalf("SMA deveria estar pronta em %v", c.in)
		}
		aprox(t, v, c.want, 1e-9, "SMA")
	}
}

// A soma deslizante acumula erro de arredondamento ao longo de milhões de
// atualizações; o resync periódico precisa manter a média exata.
func TestSMASemDerivaEmLongaExecucao(t *testing.T) {
	s := NewSMA(20)
	var last float64
	for i := 0; i < 50_000; i++ {
		last, _ = s.Update(0.1)
	}
	aprox(t, last, 0.1, 1e-12, "SMA após 50k atualizações")
}

func TestEMASementeEhSMA(t *testing.T) {
	e := NewEMA(3)

	if _, ok := e.Update(1); ok {
		t.Fatal("EMA não pode estar pronta no primeiro valor")
	}
	e.Update(2)

	// Terceiro valor completa a semente: SMA(1,2,3) = 2.
	v, ok := e.Update(3)
	if !ok {
		t.Fatal("EMA deveria estar pronta ao completar o período")
	}
	aprox(t, v, 2, 1e-9, "semente da EMA")

	// k = 2/(3+1) = 0.5 → 4*0.5 + 2*0.5 = 3
	v, _ = e.Update(4)
	aprox(t, v, 3, 1e-9, "EMA após 4")

	// 5*0.5 + 3*0.5 = 4
	v, _ = e.Update(5)
	aprox(t, v, 4, 1e-9, "EMA após 5")
}

func TestEMAConvergeEmSerieConstante(t *testing.T) {
	e := NewEMA(10)
	var v float64
	for i := 0; i < 200; i++ {
		v, _ = e.Update(42)
	}
	aprox(t, v, 42, 1e-9, "EMA de série constante")
}

// Alisamento de Wilder, verificado à mão com período 2:
//
//	10 → 11 (+1) → 10 (-1): avgGain=avgLoss=0.5 → RS=1 → RSI=50
//	           → 12 (+2): avgGain=1.25, avgLoss=0.25 → RS=5 → RSI=83.33
func TestRSIWilder(t *testing.T) {
	r := NewRSI(2)

	if _, ok := r.Update(10); ok {
		t.Fatal("RSI não pode estar pronto sem variação anterior")
	}
	if _, ok := r.Update(11); ok {
		t.Fatal("RSI ainda em aquecimento")
	}

	v, ok := r.Update(10)
	if !ok {
		t.Fatal("RSI deveria estar pronto")
	}
	aprox(t, v, 50, 1e-9, "RSI equilibrado")

	v, _ = r.Update(12)
	aprox(t, v, 83.333333, 1e-6, "RSI após alta")
}

func TestRSISaturaSemPerdas(t *testing.T) {
	r := NewRSI(14)
	var v float64
	var ok bool
	for i := 1; i <= 30; i++ {
		v, ok = r.Update(float64(100 + i))
	}
	if !ok {
		t.Fatal("RSI deveria estar pronto")
	}
	// Sem nenhuma perda, RS é infinito. O valor precisa saturar em 100, não
	// virar NaN no payload do cliente.
	if v != 100 {
		t.Errorf("RSI em alta contínua = %v, esperava 100", v)
	}
	if math.IsNaN(v) {
		t.Error("RSI produziu NaN")
	}
}

func TestRSIZeraSemGanhos(t *testing.T) {
	r := NewRSI(14)
	var v float64
	for i := 1; i <= 30; i++ {
		v, _ = r.Update(float64(200 - i))
	}
	aprox(t, v, 0, 1e-9, "RSI em queda contínua")
}

func TestMACDSerieConstante(t *testing.T) {
	m := NewMACD(12, 26, 9)

	var macd, sig, hist float64
	var ok bool
	for i := 0; i < 100; i++ {
		macd, sig, hist, ok = m.Update(50)
	}
	if !ok {
		t.Fatal("MACD deveria estar pronto após 100 valores")
	}
	// Duas EMAs sobre a mesma constante convergem ao mesmo valor.
	aprox(t, macd, 0, 1e-6, "linha MACD")
	aprox(t, sig, 0, 1e-6, "linha de sinal")
	aprox(t, hist, 0, 1e-6, "histograma")
}

func TestMACDLinhaAntesDoSinal(t *testing.T) {
	m := NewMACD(3, 5, 4)

	// A linha existe assim que a EMA lenta amadurece; o sinal exige que a
	// própria linha alimente a EMA de sinal por período suficiente.
	var linhaSemSinal bool
	for i := 1; i <= 6; i++ {
		_, _, _, ok := m.Update(float64(i))
		if ok && !m.signal.Ready() {
			linhaSemSinal = true
		}
	}
	if !linhaSemSinal {
		t.Error("esperava um estágio com linha MACD pronta e sinal ainda aquecendo")
	}
}

// Indicador em aquecimento precisa ser omitido, não publicado como zero — o
// cliente leria 0 como valor real.
func TestSnapshotOmiteIndicadorNaoPronto(t *testing.T) {
	e := NewEngine(Config{SMAPeriods: []int{3, 100}, RSIPeriod: 2, MACDFast: 2, MACDSlow: 3, MACDSignal: 2})

	var snap Snapshot
	for i := 1; i <= 5; i++ {
		snap = e.Update("AAPL", "1m", time.Now(), float64(i))
	}

	if _, ok := snap.Values["sma_3"]; !ok {
		t.Error("sma_3 deveria estar pronta após 5 valores")
	}
	if _, ok := snap.Values["sma_100"]; ok {
		t.Error("sma_100 não pode aparecer com apenas 5 valores")
	}
	for _, v := range snap.Values {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			t.Errorf("valor não finito no snapshot: %v", v)
		}
	}
}

// Sem warm-up, o primeiro RSI após um restart sairia de estado zerado e
// produziria um sinal de compra/venda inexistente.
func TestWarmUpDeixaIndicadoresProntos(t *testing.T) {
	cfg := Config{SMAPeriods: []int{20}, EMAPeriods: []int{9}, RSIPeriod: 14, MACDFast: 12, MACDSlow: 26, MACDSignal: 9}

	frio := NewEngine(cfg)
	quente := NewEngine(cfg)

	closes := make([]float64, 0, cfg.MinBars())
	for i := 0; i < cfg.MinBars(); i++ {
		closes = append(closes, 100+float64(i%7))
	}
	quente.WarmUp("AAPL", "1m", closes)

	agora := time.Now()
	snapFrio := frio.Update("AAPL", "1m", agora, 105)
	snapQuente := quente.Update("AAPL", "1m", agora, 105)

	if len(snapFrio.Values) != 0 {
		t.Errorf("engine frio não deveria publicar nada: %v", snapFrio.Values)
	}
	for _, nome := range []string{"sma_20", "ema_9", "rsi_14", "macd", "macd_signal"} {
		if _, ok := snapQuente.Values[nome]; !ok {
			t.Errorf("%s deveria estar pronto após o warm-up", nome)
		}
	}
}

// MinBars dimensiona quantas velas históricas ler no restart. Subestimar
// significa publicar indicador imaturo.
func TestMinBarsCobreOIndicadorMaisLento(t *testing.T) {
	cfg := DefaultConfig()
	if got, want := cfg.MinBars(), 200; got != want {
		t.Errorf("MinBars=%d, esperava %d (SMA de 200 períodos)", got, want)
	}

	curto := Config{SMAPeriods: []int{5}, RSIPeriod: 14, MACDFast: 12, MACDSlow: 26, MACDSignal: 9}
	if got, want := curto.MinBars(), 35; got != want { // MACDSlow + MACDSignal
		t.Errorf("MinBars=%d, esperava %d", got, want)
	}
}

func TestEngineIsolaSimbolosEIntervalos(t *testing.T) {
	e := NewEngine(Config{SMAPeriods: []int{2}})

	e.Update("AAPL", "1m", time.Now(), 10)
	snapMSFT := e.Update("MSFT", "1m", time.Now(), 10)
	if _, ok := snapMSFT.Values["sma_2"]; ok {
		t.Error("estado da AAPL vazou para a MSFT")
	}

	snapAAPL5m := e.Update("AAPL", "5m", time.Now(), 10)
	if _, ok := snapAAPL5m.Values["sma_2"]; ok {
		t.Error("estado de 1m vazou para 5m do mesmo símbolo")
	}

	if e.Tracked() != 3 {
		t.Errorf("Tracked=%d, esperava 3 pares", e.Tracked())
	}
}

// Config incompleta (períodos zerados) é erro de operação, não motivo para
// derrubar o consumer: os indicadores afetados apenas não são publicados.
func TestPeriodoZeradoDesativaSemPanico(t *testing.T) {
	e := NewEngine(Config{SMAPeriods: []int{2}}) // RSI, MACD e EMAs sem período

	var snap Snapshot
	for i := 1; i <= 50; i++ {
		snap = e.Update("AAPL", "1m", time.Now(), float64(i))
	}

	if _, ok := snap.Values["sma_2"]; !ok {
		t.Error("o indicador configurado deveria continuar funcionando")
	}
	for nome := range snap.Values {
		if nome != "sma_2" {
			t.Errorf("indicador sem período configurado foi publicado: %s", nome)
		}
	}
}

func TestRound(t *testing.T) {
	aprox(t, Round(74.99999999999999, 4), 75, 1e-9, "ruído de ponto flutuante")
	if got := Round(math.NaN(), 2); got != 0 {
		t.Errorf("NaN deveria virar 0, obteve %v", got)
	}
	if got := Round(math.Inf(1), 2); got != 0 {
		t.Errorf("Inf deveria virar 0, obteve %v", got)
	}
}
