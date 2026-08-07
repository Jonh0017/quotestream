package timestream

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	tsw "github.com/aws/aws-sdk-go-v2/service/timestreamwrite"
	"github.com/aws/aws-sdk-go-v2/service/timestreamwrite/types"
)

type fakeWriteAPI struct {
	mu        sync.Mutex
	chamada   int
	tabelas   []string
	lotes     [][]types.Record
	responder func(chamada int) error
}

func (f *fakeWriteAPI) WriteRecords(_ context.Context, in *tsw.WriteRecordsInput, _ ...func(*tsw.Options)) (*tsw.WriteRecordsOutput, error) {
	// Cópia obrigatória: o batcher reaproveita o array do lote depois que o
	// envio retorna (`recs[:0]`). Guardar a fatia por referência faria os
	// registros antigos serem sobrescritos e as asserções mentirem.
	copia := append([]types.Record(nil), in.Records...)

	f.mu.Lock()
	n := f.chamada
	f.chamada++
	f.tabelas = append(f.tabelas, aws.ToString(in.TableName))
	f.lotes = append(f.lotes, copia)
	responder := f.responder
	f.mu.Unlock()

	if responder != nil {
		if err := responder(n); err != nil {
			return nil, err
		}
	}
	return &tsw.WriteRecordsOutput{}, nil
}

func (f *fakeWriteAPI) chamadas() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.chamada
}

func (f *fakeWriteAPI) totalRegistros() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, l := range f.lotes {
		n += len(l)
	}
	return n
}

// snapshot devolve cópias para inspeção fora da seção crítica — chamar os
// demais auxiliares com o mutex já travado causaria deadlock.
func (f *fakeWriteAPI) snapshot() ([]string, [][]types.Record) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.tabelas...), append([][]types.Record(nil), f.lotes...)
}

func novoWriter(api WriteAPI, cfg Config) *Writer {
	if cfg.Database == "" {
		cfg.Database = "test"
	}
	if cfg.FlushInterval == 0 {
		cfg.FlushInterval = 5 * time.Millisecond
	}
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewWriter(api, cfg)
}

// Versão derivada só do milissegundo colidiria quando uma correção fosse
// escrita no mesmo instante da vela original — e o Timestream a rejeitaria
// como duplicata, perdendo justamente a correção.
func TestVersionEhEstritamenteCrescente(t *testing.T) {
	agora := time.Now()

	anterior := Version(agora)
	for i := 0; i < 1000; i++ {
		// Mesmo instante de parede, repetidamente.
		v := Version(agora)
		if v <= anterior {
			t.Fatalf("versão não avançou: %d após %d", v, anterior)
		}
		anterior = v
	}

	// Um instante muito posterior volta a ancorar no relógio.
	futuro := Version(agora.Add(time.Hour))
	if futuro <= anterior {
		t.Errorf("versão ancorada no futuro=%d, esperava maior que %d", futuro, anterior)
	}
}

func TestVersionEhSeguraSobConcorrencia(t *testing.T) {
	agora := time.Now()

	const goroutines, porGoroutine = 8, 500
	resultados := make(chan int64, goroutines*porGoroutine)

	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < porGoroutine; j++ {
				resultados <- Version(agora)
			}
		}()
	}
	wg.Wait()
	close(resultados)

	vistos := make(map[int64]bool, goroutines*porGoroutine)
	for v := range resultados {
		if vistos[v] {
			t.Fatalf("versão duplicada sob concorrência: %d", v)
		}
		vistos[v] = true
	}
}

// Lotes são separados por tabela: o WriteRecords aceita uma tabela por chamada.
func TestLotesSaoSeparadosPorTabela(t *testing.T) {
	api := &fakeWriteAPI{}
	w := novoWriter(api, Config{FlushInterval: time.Hour}) // só o Close dispara

	agora := time.Now()
	_ = w.Write(Point{Table: TableOHLCV, MeasureName: "ohlcv", Time: agora, Values: map[string]float64{"close": 1}})
	_ = w.Write(Point{Table: TableTicks, MeasureName: "trade", Time: agora, Values: map[string]float64{"price": 1}})
	_ = w.Write(Point{Table: TableOHLCV, MeasureName: "ohlcv", Time: agora, Values: map[string]float64{"close": 2}})

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	tabelas, lotes := api.snapshot()
	if len(tabelas) != 2 {
		t.Fatalf("esperava 2 chamadas (uma por tabela), obteve %d: %v", len(tabelas), tabelas)
	}

	porTabela := map[string]int{}
	for i, tabela := range tabelas {
		porTabela[tabela] += len(lotes[i])
	}
	if porTabela[TableOHLCV] != 2 {
		t.Errorf("registros em %s=%d, esperava 2", TableOHLCV, porTabela[TableOHLCV])
	}
	if porTabela[TableTicks] != 1 {
		t.Errorf("registros em %s=%d, esperava 1", TableTicks, porTabela[TableTicks])
	}
}

// Registro rejeitado é permanente (fora da retenção, versão menor): repetir
// não adianta e travaria o lote inteiro.
func TestRejeicaoNaoEhRepetida(t *testing.T) {
	api := &fakeWriteAPI{responder: func(int) error {
		return &types.RejectedRecordsException{
			RejectedRecords: []types.RejectedRecord{
				{RecordIndex: 0, Reason: aws.String("versão menor que a existente")},
			},
		}
	}}
	w := novoWriter(api, Config{FlushInterval: time.Hour, MaxRetries: 5})

	_ = w.Write(Point{Table: TableOHLCV, MeasureName: "ohlcv", Time: time.Now(), Values: map[string]float64{"close": 1}})
	_ = w.Close()

	if n := api.chamadas(); n != 1 {
		t.Errorf("chamadas=%d, esperava 1 (rejeição não deve ser repetida)", n)
	}
	if s := w.Stats(); s.Rejected != 1 {
		t.Errorf("rejeitados=%d, esperava 1", s.Rejected)
	}
}

// Erro de transporte é transitório: precisa ser repetido até o limite.
func TestErroTransitorioEhRepetido(t *testing.T) {
	api := &fakeWriteAPI{responder: func(chamada int) error {
		if chamada < 2 {
			return errors.New("connection reset")
		}
		return nil
	}}
	w := novoWriter(api, Config{FlushInterval: time.Hour, MaxRetries: 5})

	_ = w.Write(Point{Table: TableOHLCV, MeasureName: "ohlcv", Time: time.Now(), Values: map[string]float64{"close": 1}})
	_ = w.Close()

	if n := api.chamadas(); n != 3 {
		t.Errorf("chamadas=%d, esperava 3 (2 falhas + 1 sucesso)", n)
	}
	if s := w.Stats(); s.Written != 1 || s.Failed != 0 {
		t.Errorf("stats inesperadas: %+v", s)
	}
}

// Publicar não pode bloquear o consumer: com o buffer cheio, o descarte é
// imediato e contabilizado, e o chamador decide o que fazer.
func TestBufferCheioDescartaSemBloquear(t *testing.T) {
	bloqueio := make(chan struct{})
	api := &fakeWriteAPI{responder: func(int) error { <-bloqueio; return nil }}

	w := novoWriter(api, Config{BufferSize: 4, FlushInterval: time.Hour})

	var descartados int
	inicio := time.Now()
	for i := 0; i < 2000; i++ {
		if err := w.Write(Point{Table: TableTicks, MeasureName: "trade", Time: time.Now()}); errors.Is(err, ErrBufferFull) {
			descartados++
		}
	}
	decorrido := time.Since(inicio)

	if descartados == 0 {
		t.Error("esperava descartes com o buffer saturado")
	}
	if decorrido > 2*time.Second {
		t.Errorf("Write bloqueou por %s", decorrido)
	}
	close(bloqueio)
}

// O lote é fatiado no limite do WriteRecords; ultrapassá-lo faria a requisição
// inteira falhar.
func TestLoteRespeitaOLimiteDoWriteRecords(t *testing.T) {
	api := &fakeWriteAPI{}
	w := novoWriter(api, Config{BufferSize: 1000, FlushInterval: time.Hour})

	const total = 250
	for i := 0; i < total; i++ {
		_ = w.Write(Point{Table: TableTicks, MeasureName: "trade", Time: time.Now(), Values: map[string]float64{"price": 1}})
	}
	_ = w.Close()

	_, lotes := api.snapshot()
	enviados := 0
	for i, lote := range lotes {
		if len(lote) > maxRecordsPerWrite {
			t.Errorf("lote %d tem %d registros, acima do limite de %d", i, len(lote), maxRecordsPerWrite)
		}
		enviados += len(lote)
	}
	if enviados != total {
		t.Errorf("registros enviados=%d, esperava %d", enviados, total)
	}
}

// Shutdown precisa entregar o que já estava no buffer.
func TestCloseDrenaOBuffer(t *testing.T) {
	api := &fakeWriteAPI{}
	w := novoWriter(api, Config{FlushInterval: time.Hour})

	for i := 0; i < 10; i++ {
		_ = w.Write(Point{Table: TableOHLCV, MeasureName: "ohlcv", Time: time.Now(), Values: map[string]float64{"close": 1}})
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if api.totalRegistros() != 10 {
		t.Errorf("gravados=%d, esperava 10 após a drenagem", api.totalRegistros())
	}
	// Close duplo acontece no caminho de shutdown com erro.
	if err := w.Close(); err != nil {
		t.Errorf("segundo Close: %v", err)
	}
}

func TestPointViraRegistroMultiMedida(t *testing.T) {
	p := Point{
		Table:       TableOHLCV,
		MeasureName: "ohlcv",
		Dimensions:  map[string]string{"symbol": "AAPL", "interval": "1m"},
		Time:        time.Date(2026, 8, 6, 14, 30, 0, 0, time.UTC),
		Values:      map[string]float64{"close": 195.55},
		Longs:       map[string]int64{"volume": 1000},
		Version:     42,
	}

	r := toRecord(p)

	if r.MeasureValueType != types.MeasureValueTypeMulti {
		t.Errorf("tipo=%v, esperava MULTI", r.MeasureValueType)
	}
	if aws.ToInt64(r.Version) != 42 {
		t.Errorf("versão=%d", aws.ToInt64(r.Version))
	}
	if got, want := aws.ToString(r.Time), strconv.FormatInt(p.Time.UnixMilli(), 10); got != want {
		t.Errorf("carimbo=%q, esperava %q", got, want)
	}
	if len(r.Dimensions) != 2 {
		t.Errorf("dimensões=%d, esperava 2", len(r.Dimensions))
	}

	tipos := map[string]types.MeasureValueType{}
	for _, mv := range r.MeasureValues {
		tipos[aws.ToString(mv.Name)] = mv.Type
	}
	if tipos["close"] != types.MeasureValueTypeDouble {
		t.Errorf("close deveria ser DOUBLE, é %v", tipos["close"])
	}
	// Volume como BIGINT e não DOUBLE: número de ações é inteiro, e gravá-lo
	// como ponto flutuante perderia precisão em papéis de volume alto.
	if tipos["volume"] != types.MeasureValueTypeBigint {
		t.Errorf("volume deveria ser BIGINT, é %v", tipos["volume"])
	}
}
