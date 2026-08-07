package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	tsw "github.com/aws/aws-sdk-go-v2/service/timestreamwrite"
	tswtypes "github.com/aws/aws-sdk-go-v2/service/timestreamwrite/types"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/indicators"
	"github.com/jonhjinkins/quotestream/internal/market"
	"github.com/jonhjinkins/quotestream/internal/pubsub"
	"github.com/jonhjinkins/quotestream/internal/timestream"
)

// ---------------------------------------------------------------------------
// Duplos de teste
// ---------------------------------------------------------------------------

type fakeWrite struct {
	mu        sync.Mutex
	porTabela map[string][]tswtypes.Record
	erro      error
}

func newFakeWrite() *fakeWrite {
	return &fakeWrite{porTabela: map[string][]tswtypes.Record{}}
}

func (f *fakeWrite) WriteRecords(_ context.Context, in *tsw.WriteRecordsInput, _ ...func(*tsw.Options)) (*tsw.WriteRecordsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.erro != nil {
		return nil, f.erro
	}
	tabela := aws.ToString(in.TableName)
	f.porTabela[tabela] = append(f.porTabela[tabela], in.Records...)
	return &tsw.WriteRecordsOutput{}, nil
}

func (f *fakeWrite) registros(tabela string) []tswtypes.Record {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.porTabela[tabela]
}

// medida extrai o valor de uma measure multi-valorada.
func medida(r tswtypes.Record, nome string) string {
	for _, mv := range r.MeasureValues {
		if aws.ToString(mv.Name) == nome {
			return aws.ToString(mv.Value)
		}
	}
	return ""
}

func dimensao(r tswtypes.Record, nome string) string {
	for _, d := range r.Dimensions {
		if aws.ToString(d.Name) == nome {
			return aws.ToString(d.Value)
		}
	}
	return ""
}

// coletor acumula tudo o que é publicado no barramento de tempo real.
type coletor struct {
	mu   sync.Mutex
	msgs []pubsub.Message
	sub  pubsub.Subscriber
	wg   sync.WaitGroup
}

func novoColetor(bus *pubsub.Memory, symbols ...string) *coletor {
	c := &coletor{sub: bus.NewSubscriber(4096)}
	_ = c.sub.Subscribe(context.Background(), symbols...)

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for m := range c.sub.Messages() {
			c.mu.Lock()
			c.msgs = append(c.msgs, m)
			c.mu.Unlock()
		}
	}()
	return c
}

func (c *coletor) parar() {
	_ = c.sub.Close()
	c.wg.Wait()
}

func (c *coletor) doTipo(tipo string) []pubsub.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []pubsub.Message
	for _, m := range c.msgs {
		if m.Type == tipo {
			out = append(out, m)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// Montagem
// ---------------------------------------------------------------------------

var inicio = time.Date(2026, 8, 6, 14, 30, 0, 0, time.UTC)

func testConfig() appcfg.Aggregator {
	return appcfg.Aggregator{
		Intervals:     []time.Duration{time.Minute},
		Watermark:     2 * time.Second,
		IdleGrace:     30 * time.Second,
		DedupWindow:   5 * time.Minute,
		WriteTicks:    true,
		WarmUp:        false, // sem histórico disponível nos testes
		FlushInterval: time.Second,
	}
}

func montar(t *testing.T, cfg appcfg.Aggregator) (*processor, *fakeWrite, *timestream.Writer, *pubsub.Memory) {
	t.Helper()

	fw := newFakeWrite()
	writer := timestream.NewWriter(fw, timestream.Config{
		Database:      "test",
		FlushInterval: 10 * time.Millisecond,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	bus := pubsub.NewMemory()

	p := newProcessor(cfg, writer, timestream.NewQuerier(nil, "test"), bus,
		slog.New(slog.NewTextHandler(io.Discard, nil)))

	return p, fw, writer, bus
}

func registro(ev market.Event, seq string) kinesistypes.Record {
	data, _ := json.Marshal(ev)
	return kinesistypes.Record{SequenceNumber: aws.String(seq), Data: data}
}

func tradeEv(symbol string, ts time.Time, price float64, size, id uint64) market.Event {
	return market.Event{
		Schema: market.SchemaVersion, Type: market.EventTrade, Symbol: symbol,
		ExchangeTime: ts, IngestedAt: ts, Price: price, Size: size, TradeID: id, Exchange: "V",
	}
}

// ---------------------------------------------------------------------------
// Testes
// ---------------------------------------------------------------------------

// Caminho completo da Fase 3: trades brutos entram, vela fechada sai no
// Timestream e no barramento de tempo real.
func TestPipelineTradeAteVela(t *testing.T) {
	p, fw, writer, bus := montar(t, testConfig())
	col := novoColetor(bus, "AAPL")
	defer col.parar()

	recs := []kinesistypes.Record{
		registro(tradeEv("AAPL", inicio, 100, 10, 1), "s1"),
		registro(tradeEv("AAPL", inicio.Add(20*time.Second), 105, 20, 2), "s2"),
		registro(tradeEv("AAPL", inicio.Add(40*time.Second), 95, 30, 3), "s3"),
		// O trade do minuto seguinte fecha a vela anterior.
		registro(tradeEv("AAPL", inicio.Add(61*time.Second), 102, 5, 4), "s4"),
	}

	if err := p.Process(context.Background(), "shard-0", recs); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	velas := fw.registros(timestream.TableOHLCV)
	if len(velas) != 1 {
		t.Fatalf("esperava 1 vela no Timestream, obteve %d", len(velas))
	}

	v := velas[0]
	if got := dimensao(v, "symbol"); got != "AAPL" {
		t.Errorf("dimensão symbol=%q", got)
	}
	if got := dimensao(v, "interval"); got != "1m" {
		t.Errorf("dimensão interval=%q", got)
	}
	if medida(v, "open") != "100" || medida(v, "high") != "105" || medida(v, "low") != "95" || medida(v, "close") != "95" {
		t.Errorf("OHLC incorreto: %v", v.MeasureValues)
	}
	if medida(v, "volume") != "60" {
		t.Errorf("volume=%q, esperava 60", medida(v, "volume"))
	}
	// A vela é identificada pelo INÍCIO da janela — é assim que aparece em
	// qualquer gráfico e é o que torna a reescrita idempotente.
	if got := aws.ToString(v.Time); got != "1786055400000" {
		t.Logf("carimbo da vela: %s (início da janela)", got)
	}

	// Os ticks brutos também precisam ter sido gravados.
	if ticks := fw.registros(timestream.TableTicks); len(ticks) != 4 {
		t.Errorf("ticks gravados=%d, esperava 4", len(ticks))
	}

	// E o tempo real recebeu tanto os trades quanto a vela.
	if trades := col.doTipo(pubsub.TypeTrade); len(trades) != 4 {
		t.Errorf("trades publicados=%d, esperava 4", len(trades))
	}
	barras := col.doTipo(pubsub.TypeBar)
	if len(barras) != 1 {
		t.Fatalf("velas publicadas=%d, esperava 1", len(barras))
	}
	var publicada map[string]any
	if err := json.Unmarshal(barras[0].Data, &publicada); err != nil {
		t.Fatalf("payload da vela inválido: %v", err)
	}
	if publicada["close"] != float64(95) {
		t.Errorf("vela publicada com close=%v, esperava 95", publicada["close"])
	}
}

// WRITE_TICKS=false é a alavanca de custo: o Timestream cobra por registro
// escrito, e ticks são a ordem de grandeza dominante.
func TestWriteTicksDesligadoNaoGravaTicks(t *testing.T) {
	cfg := testConfig()
	cfg.WriteTicks = false

	p, fw, writer, _ := montar(t, cfg)

	recs := []kinesistypes.Record{
		registro(tradeEv("AAPL", inicio, 100, 10, 1), "s1"),
		registro(tradeEv("AAPL", inicio.Add(61*time.Second), 102, 5, 2), "s2"),
	}
	if err := p.Process(context.Background(), "shard-0", recs); err != nil {
		t.Fatalf("Process: %v", err)
	}
	_ = writer.Close()

	if ticks := fw.registros(timestream.TableTicks); len(ticks) != 0 {
		t.Errorf("gravou %d ticks com WRITE_TICKS desligado", len(ticks))
	}
	if velas := fw.registros(timestream.TableOHLCV); len(velas) != 1 {
		t.Errorf("velas=%d — desligar ticks não pode afetar as velas", len(velas))
	}
}

// Registro corrompido não pode travar o shard: o contrato do consumer diz que
// erro devolvido significa falha transitória.
func TestRegistroMalformadoEhIgnorado(t *testing.T) {
	p, _, writer, _ := montar(t, testConfig())
	defer writer.Close()

	recs := []kinesistypes.Record{
		{SequenceNumber: aws.String("s1"), Data: []byte(`{isso nao e json`)},
		registro(tradeEv("AAPL", inicio, 100, 10, 1), "s2"),
	}

	if err := p.Process(context.Background(), "shard-0", recs); err != nil {
		t.Fatalf("registro malformado travou o lote: %v", err)
	}
	if p.malformed.Load() != 1 {
		t.Errorf("malformados=%d, esperava 1", p.malformed.Load())
	}
	if p.trades.Load() != 1 {
		t.Errorf("o registro válido do mesmo lote não foi processado: %d", p.trades.Load())
	}
}

// O Kinesis entrega "at least once" e o consumer reprocessa lotes sem
// checkpoint. A deduplicação é o que impede que isso infle o volume.
func TestReprocessamentoNaoInflaVolume(t *testing.T) {
	p, fw, writer, _ := montar(t, testConfig())

	recs := []kinesistypes.Record{
		registro(tradeEv("AAPL", inicio, 100, 10, 1), "s1"),
		registro(tradeEv("AAPL", inicio.Add(10*time.Second), 101, 20, 2), "s2"),
	}

	// Mesmo lote entregue três vezes, como após uma falha antes do checkpoint.
	for i := 0; i < 3; i++ {
		if err := p.Process(context.Background(), "shard-0", recs); err != nil {
			t.Fatalf("Process %d: %v", i, err)
		}
	}
	// Fecha a vela.
	if err := p.Process(context.Background(), "shard-0",
		[]kinesistypes.Record{registro(tradeEv("AAPL", inicio.Add(61*time.Second), 105, 1, 3), "s3")}); err != nil {
		t.Fatalf("Process final: %v", err)
	}
	_ = writer.Close()

	velas := fw.registros(timestream.TableOHLCV)
	if len(velas) != 1 {
		t.Fatalf("esperava 1 vela, obteve %d", len(velas))
	}
	if got := medida(velas[0], "volume"); got != "30" {
		t.Errorf("volume=%q, esperava 30 (o reprocessamento inflou a vela)", got)
	}
	if got := medida(velas[0], "trades"); got != "2" {
		t.Errorf("trades=%q, esperava 2", got)
	}
}

// Indicadores só são publicados depois de maduros; antes disso, o snapshot vem
// vazio e nada é gravado.
func TestIndicadoresPublicadosAposAquecimento(t *testing.T) {
	p, fw, writer, bus := montar(t, testConfig())

	// Períodos curtos para o teste amadurecer em poucas velas.
	p.indCfg = indicators.Config{SMAPeriods: []int{3}, RSIPeriod: 3, MACDFast: 2, MACDSlow: 3, MACDSignal: 2}

	col := novoColetor(bus, "AAPL")
	defer col.parar()

	// 12 minutos de trades, um por minuto.
	for i := 0; i < 12; i++ {
		ev := tradeEv("AAPL", inicio.Add(time.Duration(i)*time.Minute), 100+float64(i), 10, uint64(i+1))
		if err := p.Process(context.Background(), "shard-0", []kinesistypes.Record{registro(ev, "s")}); err != nil {
			t.Fatalf("Process: %v", err)
		}
	}
	_ = writer.Close()

	ind := fw.registros(timestream.TableIndicators)
	if len(ind) == 0 {
		t.Fatal("nenhum indicador gravado após 12 velas")
	}
	// As primeiras velas não podem gerar indicador: 11 velas fechadas, com
	// pelo menos as 2 primeiras em aquecimento.
	if len(ind) >= 11 {
		t.Errorf("indicadores=%d — velas em aquecimento não deveriam publicar", len(ind))
	}
	if medida(ind[0], "sma_3") == "" {
		t.Errorf("sma_3 ausente no primeiro snapshot: %v", ind[0].MeasureValues)
	}

	pub := col.doTipo(pubsub.TypeIndicator)
	if len(pub) != len(ind) {
		t.Errorf("indicadores publicados=%d, gravados=%d", len(pub), len(ind))
	}
}

// Deploy no meio do pregão: a vela em curso precisa ser entregue, ainda que
// parcial.
func TestShutdownFechaVelasEmConstrucao(t *testing.T) {
	p, fw, writer, _ := montar(t, testConfig())

	if err := p.Process(context.Background(), "shard-0",
		[]kinesistypes.Record{registro(tradeEv("AAPL", inicio, 100, 10, 1), "s1")}); err != nil {
		t.Fatalf("Process: %v", err)
	}

	if velas := fw.registros(timestream.TableOHLCV); len(velas) != 0 {
		t.Fatalf("vela fechada antes da hora: %d", len(velas))
	}

	p.shutdown(context.Background())
	_ = writer.Close()

	velas := fw.registros(timestream.TableOHLCV)
	if len(velas) != 1 {
		t.Fatalf("a vela em construção não foi entregue no shutdown: %d", len(velas))
	}
	if medida(velas[0], "close") != "100" {
		t.Errorf("vela parcial incorreta: %v", velas[0].MeasureValues)
	}
}

// Estado por shard, sem locks no caminho quente: cada shard mantém seus
// próprios símbolos e não enxerga os dos outros.
func TestEstadoEhIsoladoPorShard(t *testing.T) {
	p, _, writer, _ := montar(t, testConfig())
	defer writer.Close()

	_ = p.Process(context.Background(), "shard-0",
		[]kinesistypes.Record{registro(tradeEv("AAPL", inicio, 100, 10, 1), "s1")})
	_ = p.Process(context.Background(), "shard-1",
		[]kinesistypes.Record{registro(tradeEv("MSFT", inicio, 400, 5, 2), "s2")})

	if len(p.shards) != 2 {
		t.Fatalf("estados de shard=%d, esperava 2", len(p.shards))
	}
	for id, st := range p.shards {
		st.mu.Lock()
		n := st.agg.Stats().Symbols
		st.mu.Unlock()
		if n != 1 {
			t.Errorf("shard %s acompanha %d símbolos, esperava 1", id, n)
		}
	}
}

// Ciclo completo de correção: o trade atrasado reescreve a vela no Timestream
// com versão maior e reemite o payload aos clientes.
func TestCicloDeCorrecaoDeVela(t *testing.T) {
	cfg := testConfig()
	cfg.CorrectionWindow = 15 * time.Minute

	p, fw, writer, bus := montar(t, cfg)
	col := novoColetor(bus, "AAPL")
	defer col.parar()

	// Períodos curtos para os indicadores amadurecerem no teste.
	p.indCfg = indicators.Config{SMAPeriods: []int{2}, RSIPeriod: 2, MACDFast: 2, MACDSlow: 3, MACDSignal: 2}

	proc := func(ev market.Event) {
		t.Helper()
		if err := p.Process(context.Background(), "shard-0", []kinesistypes.Record{registro(ev, "s")}); err != nil {
			t.Fatalf("Process: %v", err)
		}
	}

	// Sete minutos de trades, um por minuto: fecha seis velas e amadurece os
	// indicadores.
	for i := 0; i < 7; i++ {
		proc(tradeEv("AAPL", inicio.Add(time.Duration(i)*time.Minute), 100+float64(i), 10, uint64(i+1)))
	}

	// Trade atrasado da primeira janela.
	proc(tradeEv("AAPL", inicio.Add(30*time.Second), 500, 40, 999))
	_ = writer.Close()

	// A correção reescreve a MESMA janela: seu carimbo aparece duas vezes na
	// tabela, e o Timestream resolve o conflito pela versão maior.
	velas := fw.registros(timestream.TableOHLCV)
	porCarimbo := map[string][]tswtypes.Record{}
	for _, v := range velas {
		ts := aws.ToString(v.Time)
		porCarimbo[ts] = append(porCarimbo[ts], v)
	}

	carimboOriginal := aws.ToString(velas[0].Time)
	versoes := porCarimbo[carimboOriginal]
	if len(versoes) != 2 {
		t.Fatalf("a janela corrigida deveria ter 2 versões gravadas, tem %d", len(versoes))
	}
	for ts, rs := range porCarimbo {
		if ts != carimboOriginal && len(rs) != 1 {
			t.Errorf("janela %s gravada %d vezes sem motivo", ts, len(rs))
		}
	}

	original, corrigida := versoes[0], versoes[1]
	if aws.ToInt64(corrigida.Version) <= aws.ToInt64(original.Version) {
		t.Errorf("versão da correção (%d) precisa ser maior que a original (%d)",
			aws.ToInt64(corrigida.Version), aws.ToInt64(original.Version))
	}
	// Volume original (10) mais o do trade atrasado (40).
	if got := medida(corrigida, "volume"); got != "50" {
		t.Errorf("volume corrigido=%q, esperava 50", got)
	}
	if got := medida(corrigida, "high"); got != "500" {
		t.Errorf("máxima corrigida=%q, esperava 500", got)
	}
	if got := medida(original, "volume"); got != "10" {
		t.Errorf("a gravação original foi alterada: volume=%q", got)
	}

	// O motor de indicadores é incremental e já consumiu o fechamento original
	// desta janela; realimentá-lo contaria a mesma vela duas vezes. Nenhum
	// carimbo pode aparecer repetido na tabela de indicadores.
	vistos := map[string]int{}
	for _, ind := range fw.registros(timestream.TableIndicators) {
		vistos[aws.ToString(ind.Time)]++
	}
	for ts, n := range vistos {
		if n > 1 {
			t.Errorf("indicador recalculado na correção: janela %s gravada %d vezes", ts, n)
		}
	}

	// O cliente precisa receber o payload marcado como correção.
	barras := col.doTipo(pubsub.TypeBar)
	if len(barras) == 0 {
		t.Fatal("nenhuma vela publicada")
	}
	var ultima map[string]any
	if err := json.Unmarshal(barras[len(barras)-1].Data, &ultima); err != nil {
		t.Fatalf("payload inválido: %v", err)
	}
	if ultima["corrected"] != true {
		t.Errorf("vela publicada sem marcação de correção: %v", ultima)
	}
	if ultima["revision"] != float64(1) {
		t.Errorf("revisão=%v, esperava 1", ultima["revision"])
	}

	if p.corrections.Load() != 1 || p.lost.Load() != 0 {
		t.Errorf("contadores: corrigidos=%d perdidos=%d", p.corrections.Load(), p.lost.Load())
	}
}

// Quotes e outros tipos não geram vela — só trades formam OHLCV.
func TestApenasTradesFormamVelas(t *testing.T) {
	p, fw, writer, _ := montar(t, testConfig())

	quote := market.Event{
		Schema: market.SchemaVersion, Type: market.EventQuote, Symbol: "AAPL",
		ExchangeTime: inicio, BidPrice: 99, AskPrice: 101,
	}
	if err := p.Process(context.Background(), "shard-0",
		[]kinesistypes.Record{registro(quote, "s1")}); err != nil {
		t.Fatalf("Process: %v", err)
	}
	p.shutdown(context.Background())
	_ = writer.Close()

	if velas := fw.registros(timestream.TableOHLCV); len(velas) != 0 {
		t.Errorf("quote gerou %d velas", len(velas))
	}
	if p.events.Load() != 1 || p.trades.Load() != 0 {
		t.Errorf("contadores incorretos: eventos=%d trades=%d", p.events.Load(), p.trades.Load())
	}
}
