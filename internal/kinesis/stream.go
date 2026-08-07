package kinesis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// PutRecordsAPI é o subconjunto do cliente AWS que usamos. Depender da
// interface (e não do struct concreto) torna o batcher testável sem rede.
type PutRecordsAPI interface {
	PutRecords(ctx context.Context, in *awskinesis.PutRecordsInput, opts ...func(*awskinesis.Options)) (*awskinesis.PutRecordsOutput, error)
}

// StreamConfig parametriza o batcher.
type StreamConfig struct {
	StreamName string
	// BufferSize é a profundidade da fila em memória. Dimensione para o pico
	// de mensagens/s multiplicado pelo tempo tolerável de indisponibilidade do
	// Kinesis: 50k msg/s × 4s ≈ 200k registros.
	BufferSize int
	// FlushInterval força o envio mesmo com lote incompleto, limitando a
	// latência de ponta a ponta em horários de baixo volume.
	FlushInterval time.Duration
	// MaxRetries por lote antes de contabilizar perda definitiva.
	MaxRetries int
	Logger     *slog.Logger
}

func (c *StreamConfig) applyDefaults() {
	if c.BufferSize <= 0 {
		c.BufferSize = 200_000
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = 200 * time.Millisecond
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = 5
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// StreamProducer agrega registros em lotes de PutRecords.
//
// Três propriedades sustentam a premissa de "não perder dados na captura":
//
//  1. Publish nunca bloqueia — desacopla a velocidade da bolsa da velocidade
//     da AWS através de um buffer em memória.
//  2. Falhas parciais são reenviadas. PutRecords retorna HTTP 200 mesmo quando
//     registros individuais falham (ProvisionedThroughputExceededException);
//     ignorar FailedRecordCount é a causa nº 1 de perda silenciosa no Kinesis.
//  3. O shutdown drena o buffer antes de encerrar, para que um deploy ou um
//     scale-in do Fargate não descarte o que já estava capturado.
type StreamProducer struct {
	cfg StreamConfig
	api PutRecordsAPI
	in  chan Record

	wg       sync.WaitGroup
	closeOne sync.Once
	done     chan struct{}

	published, delivered, dropped, retried, failed atomic.Uint64
}

// NewStreamProducer inicia o batcher e sua goroutine de envio.
func NewStreamProducer(api PutRecordsAPI, cfg StreamConfig) *StreamProducer {
	cfg.applyDefaults()
	p := &StreamProducer{
		cfg:  cfg,
		api:  api,
		in:   make(chan Record, cfg.BufferSize),
		done: make(chan struct{}),
	}
	p.wg.Add(1)
	go p.run()
	return p
}

// Publish enfileira o registro. Devolve ErrBufferFull em vez de bloquear.
func (p *StreamProducer) Publish(ctx context.Context, rec Record) error {
	if len(rec.Data) > MaxRecordBytes {
		p.failed.Add(1)
		return fmt.Errorf("kinesis: registro de %d bytes excede o limite de 1MiB", len(rec.Data))
	}
	select {
	case p.in <- rec:
		p.published.Add(1)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		// Descarte controlado. Perder ticks recentes é preferível a travar o
		// leitor do WebSocket e ser desconectado pelo provedor.
		p.dropped.Add(1)
		return ErrBufferFull
	}
}

// run é o laço de agregação: acumula até o limite de tamanho/quantidade ou até
// o tick de flush, o que vier primeiro.
func (p *StreamProducer) run() {
	defer p.wg.Done()

	ticker := time.NewTicker(p.cfg.FlushInterval)
	defer ticker.Stop()

	batch := make([]types.PutRecordsRequestEntry, 0, MaxRecordsPerRequest)
	var bytes int

	flush := func() {
		if len(batch) == 0 {
			return
		}
		// Contexto próprio: o envio precisa terminar mesmo durante o shutdown.
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		p.send(ctx, batch)
		cancel()
		batch = batch[:0]
		bytes = 0
	}

	for {
		select {
		case rec, ok := <-p.in:
			if !ok {
				flush()
				return
			}
			if bytes+len(rec.Data) > SafeRequestBytes {
				flush()
			}
			batch = append(batch, types.PutRecordsRequestEntry{
				Data:         rec.Data,
				PartitionKey: aws.String(rec.PartitionKey),
			})
			bytes += len(rec.Data) + len(rec.PartitionKey)
			if len(batch) >= MaxRecordsPerRequest {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// send publica o lote e reenvia apenas os registros rejeitados.
func (p *StreamProducer) send(ctx context.Context, batch []types.PutRecordsRequestEntry) {
	pending := batch
	delay := 100 * time.Millisecond

	for attempt := 0; attempt <= p.cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				p.failed.Add(uint64(len(pending)))
				return
			case <-time.After(delay):
			}
			delay *= 2
		}

		out, err := p.api.PutRecords(ctx, &awskinesis.PutRecordsInput{
			StreamName: aws.String(p.cfg.StreamName),
			Records:    pending,
		})
		if err != nil {
			// Erro de transporte: o lote inteiro é candidato a retry. Registros
			// duplicados são aceitáveis porque a Fase 3 deduplica por TradeID.
			var thr *types.ProvisionedThroughputExceededException
			if errors.As(err, &thr) {
				p.cfg.Logger.Warn("kinesis throughput excedido", "tentativa", attempt, "registros", len(pending))
			} else {
				p.cfg.Logger.Error("PutRecords falhou", "erro", err, "tentativa", attempt)
			}
			p.retried.Add(uint64(len(pending)))
			continue
		}

		failedCount := aws.ToInt32(out.FailedRecordCount)
		if failedCount == 0 {
			p.delivered.Add(uint64(len(pending)))
			return
		}

		// Falha parcial: reconstrói o lote só com o que foi rejeitado.
		next := make([]types.PutRecordsRequestEntry, 0, failedCount)
		for i, res := range out.Records {
			if res.ErrorCode != nil && i < len(pending) {
				next = append(next, pending[i])
			}
		}
		p.delivered.Add(uint64(len(pending) - len(next)))
		p.retried.Add(uint64(len(next)))
		p.cfg.Logger.Warn("falha parcial no PutRecords",
			"rejeitados", len(next), "tentativa", attempt)
		pending = next
	}

	p.failed.Add(uint64(len(pending)))
	p.cfg.Logger.Error("registros descartados após esgotar retentativas", "quantidade", len(pending))
}

// Flush aguarda o esvaziamento do buffer (best effort, com timeout do ctx).
func (p *StreamProducer) Flush(ctx context.Context) error {
	for {
		if len(p.in) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Close fecha o canal e espera a goroutine drenar o que restou.
func (p *StreamProducer) Close() error {
	p.closeOne.Do(func() {
		close(p.in)
		close(p.done)
	})
	p.wg.Wait()
	return nil
}

func (p *StreamProducer) Stats() Stats {
	return Stats{
		Published:  p.published.Load(),
		Delivered:  p.delivered.Load(),
		Dropped:    p.dropped.Load(),
		Retried:    p.retried.Load(),
		Failed:     p.failed.Load(),
		BufferSize: len(p.in),
	}
}
