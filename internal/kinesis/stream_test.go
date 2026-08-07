package kinesis

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

type fakeKinesis struct {
	mu    sync.Mutex
	calls [][]types.PutRecordsRequestEntry
	// respond decide o resultado de cada chamada, na ordem.
	respond func(call int, in []types.PutRecordsRequestEntry) (*awskinesis.PutRecordsOutput, error)
}

func (f *fakeKinesis) PutRecords(_ context.Context, in *awskinesis.PutRecordsInput, _ ...func(*awskinesis.Options)) (*awskinesis.PutRecordsOutput, error) {
	f.mu.Lock()
	n := len(f.calls)
	entries := append([]types.PutRecordsRequestEntry(nil), in.Records...)
	f.calls = append(f.calls, entries)
	f.mu.Unlock()
	return f.respond(n, entries)
}

func (f *fakeKinesis) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeKinesis) call(i int) []types.PutRecordsRequestEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[i]
}

func allOK(n int) *awskinesis.PutRecordsOutput {
	out := &awskinesis.PutRecordsOutput{FailedRecordCount: aws.Int32(0)}
	for i := 0; i < n; i++ {
		out.Records = append(out.Records, types.PutRecordsResultEntry{SequenceNumber: aws.String("seq")})
	}
	return out
}

func newTestProducer(api PutRecordsAPI) *StreamProducer {
	return NewStreamProducer(api, StreamConfig{
		StreamName:    "test-stream",
		BufferSize:    1000,
		FlushInterval: 20 * time.Millisecond,
		MaxRetries:    3,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func publishN(t *testing.T, p *StreamProducer, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if err := p.Publish(context.Background(), Record{PartitionKey: k, Data: []byte(`{"symbol":"` + k + `"}`)}); err != nil {
			t.Fatalf("publish %s: %v", k, err)
		}
	}
}

// PutRecords devolve HTTP 200 mesmo com registros individuais rejeitados.
// Ignorar FailedRecordCount é a causa clássica de perda silenciosa — este
// teste garante que só o subconjunto rejeitado é reenviado.
func TestFalhaParcialReenviaApenasOsRejeitados(t *testing.T) {
	api := &fakeKinesis{}
	api.respond = func(call int, in []types.PutRecordsRequestEntry) (*awskinesis.PutRecordsOutput, error) {
		if call == 0 {
			// Rejeita os índices 0 e 2.
			return &awskinesis.PutRecordsOutput{
				FailedRecordCount: aws.Int32(2),
				Records: []types.PutRecordsResultEntry{
					{ErrorCode: aws.String("ProvisionedThroughputExceededException")},
					{SequenceNumber: aws.String("seq-1")},
					{ErrorCode: aws.String("InternalFailure")},
				},
			}, nil
		}
		return allOK(len(in)), nil
	}

	p := newTestProducer(api)
	publishN(t, p, "AAPL", "MSFT", "NVDA")
	if err := p.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if got := api.callCount(); got != 2 {
		t.Fatalf("esperava 2 chamadas (envio + retry), obteve %d", got)
	}
	retry := api.call(1)
	if len(retry) != 2 {
		t.Fatalf("retry deveria conter 2 registros, contém %d", len(retry))
	}
	if aws.ToString(retry[0].PartitionKey) != "AAPL" || aws.ToString(retry[1].PartitionKey) != "NVDA" {
		t.Errorf("retry reenviou os registros errados: %s, %s",
			aws.ToString(retry[0].PartitionKey), aws.ToString(retry[1].PartitionKey))
	}

	s := p.Stats()
	if s.Delivered != 3 {
		t.Errorf("entregues=%d, esperava 3", s.Delivered)
	}
	if s.Failed != 0 {
		t.Errorf("failed=%d, esperava 0", s.Failed)
	}
}

// Erro de transporte reenvia o lote inteiro e desiste após MaxRetries,
// contabilizando a perda em vez de escondê-la.
func TestDesisteAposEsgotarRetentativas(t *testing.T) {
	api := &fakeKinesis{}
	api.respond = func(int, []types.PutRecordsRequestEntry) (*awskinesis.PutRecordsOutput, error) {
		return nil, errors.New("connection reset by peer")
	}

	p := newTestProducer(api)
	publishN(t, p, "AAPL")
	_ = p.Close()

	if got := api.callCount(); got != 4 { // 1 tentativa + 3 retries
		t.Errorf("esperava 4 chamadas, obteve %d", got)
	}
	if s := p.Stats(); s.Failed != 1 || s.Delivered != 0 {
		t.Errorf("stats inesperadas: %+v", s)
	}
}

// Publish jamais pode bloquear o laço de leitura do WebSocket: com o buffer
// cheio, o descarte é imediato e contabilizado.
func TestBufferCheioDescartaSemBloquear(t *testing.T) {
	bloqueio := make(chan struct{})
	api := &fakeKinesis{}
	api.respond = func(_ int, in []types.PutRecordsRequestEntry) (*awskinesis.PutRecordsOutput, error) {
		<-bloqueio // simula a AWS lenta/indisponível
		return allOK(len(in)), nil
	}

	p := NewStreamProducer(api, StreamConfig{
		StreamName:    "test-stream",
		BufferSize:    4,
		FlushInterval: time.Hour, // só o gatilho de tamanho importa aqui
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	var dropped int
	inicio := time.Now()
	for i := 0; i < 5000; i++ {
		err := p.Publish(context.Background(), Record{PartitionKey: "AAPL", Data: []byte(`{}`)})
		if errors.Is(err, ErrBufferFull) {
			dropped++
		}
	}
	decorrido := time.Since(inicio)

	if dropped == 0 {
		t.Fatal("esperava descartes com o buffer saturado")
	}
	if decorrido > 2*time.Second {
		t.Errorf("Publish bloqueou por %s: deveria retornar imediatamente", decorrido)
	}
	if s := p.Stats(); s.Dropped == 0 {
		t.Error("descartes não foram contabilizados nas métricas")
	}

	close(bloqueio)
}

// Registros acima de 1 MiB são rejeitados na origem: enviá-los faria o
// PutRecords inteiro falhar, derrubando junto os registros válidos do lote.
func TestRegistroAcimaDoLimiteEhRejeitado(t *testing.T) {
	api := &fakeKinesis{respond: func(_ int, in []types.PutRecordsRequestEntry) (*awskinesis.PutRecordsOutput, error) {
		return allOK(len(in)), nil
	}}
	p := newTestProducer(api)
	defer p.Close()

	err := p.Publish(context.Background(), Record{PartitionKey: "AAPL", Data: make([]byte, MaxRecordBytes+1)})
	if err == nil {
		t.Fatal("esperava erro para registro acima de 1 MiB")
	}
	if api.callCount() != 0 {
		t.Error("registro inválido não deveria chegar à AWS")
	}
}

// O shutdown precisa entregar o que já foi capturado: um deploy do ECS não
// pode custar os últimos ticks em memória.
func TestCloseDrenaOBuffer(t *testing.T) {
	api := &fakeKinesis{respond: func(_ int, in []types.PutRecordsRequestEntry) (*awskinesis.PutRecordsOutput, error) {
		return allOK(len(in)), nil
	}}

	p := NewStreamProducer(api, StreamConfig{
		StreamName:    "test-stream",
		BufferSize:    1000,
		FlushInterval: time.Hour, // garante que só o Close provoque o envio
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	publishN(t, p, "AAPL", "MSFT", "NVDA", "TSLA")
	if err := p.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if s := p.Stats(); s.Delivered != 4 {
		t.Errorf("entregues=%d, esperava 4 após a drenagem", s.Delivered)
	}
}
