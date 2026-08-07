package kinesis

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// Em produção, várias goroutines de decodificação publicam ao mesmo tempo
// enquanto o batcher envia e as métricas são lidas. Sem um caminho paralelo
// como este, o `-race` não avalia o produtor.
func TestProdutorSobEstresseConcorrente(t *testing.T) {
	api := &fakeKinesis{respond: func(_ int, in []types.PutRecordsRequestEntry) (*awskinesis.PutRecordsOutput, error) {
		return allOK(len(in)), nil
	}}

	p := NewStreamProducer(api, StreamConfig{
		StreamName:    "test-stream",
		BufferSize:    5000,
		FlushInterval: 5 * time.Millisecond,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	ctx := context.Background()
	fim := make(chan struct{})

	var publicadores, observadores sync.WaitGroup

	for i := 0; i < 8; i++ {
		publicadores.Add(1)
		go func() {
			defer publicadores.Done()
			for j := 0; j < 2000; j++ {
				_ = p.Publish(ctx, Record{PartitionKey: "AAPL", Data: []byte(`{"p":1}`)})
			}
		}()
	}

	// Observadores concorrentes: é o que reportMetrics e o shutdown fazem.
	observadores.Add(2)
	go func() {
		defer observadores.Done()
		for {
			select {
			case <-fim:
				return
			default:
				_ = p.Stats()
			}
		}
	}()
	go func() {
		defer observadores.Done()
		for {
			select {
			case <-fim:
				return
			default:
				_ = p.Flush(ctx)
			}
		}
	}()

	publicadores.Wait()
	close(fim)
	observadores.Wait()

	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s := p.Stats()
	// Nada pode desaparecer sem contabilização: tudo o que foi aceito tem de
	// aparecer como entregue, descartado ou falho.
	if s.Published != s.Delivered+s.Failed {
		t.Errorf("registros sumiram: publicados=%d entregues=%d falhos=%d", s.Published, s.Delivered, s.Failed)
	}
}

// Close concorrente com Publish acontece em todo SIGTERM.
func TestCloseConcorrenteComPublish(t *testing.T) {
	api := &fakeKinesis{respond: func(_ int, in []types.PutRecordsRequestEntry) (*awskinesis.PutRecordsOutput, error) {
		return allOK(len(in)), nil
	}}

	p := NewStreamProducer(api, StreamConfig{
		StreamName:    "test-stream",
		BufferSize:    100,
		FlushInterval: time.Millisecond,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	var wg sync.WaitGroup
	parar := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-parar:
				return
			default:
				_ = p.Publish(context.Background(), Record{PartitionKey: "AAPL", Data: []byte(`{}`)})
			}
		}
	}()

	time.Sleep(50 * time.Millisecond)
	close(parar)
	wg.Wait()

	// Chamar Close duas vezes é o caminho de um shutdown com erro no meio: não
	// pode entrar em pânico fechando um canal já fechado.
	if err := p.Close(); err != nil {
		t.Fatalf("primeiro Close: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("segundo Close: %v", err)
	}
}
