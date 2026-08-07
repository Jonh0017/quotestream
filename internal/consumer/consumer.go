// Package consumer implementa a leitura distribuída de um Kinesis Data Stream.
//
// A biblioteca oficial de consumo (KCL) só existe em Java, então este pacote
// reimplementa o essencial dela em Go: descoberta de shards, coordenação por
// leases no DynamoDB, checkpointing e retomada exata do ponto de parada.
//
// Garantia oferecida: cada shard tem no máximo um dono por vez, e o
// processamento é "at least once" — um registro pode ser reprocessado após uma
// queda entre o processamento e o checkpoint. Quem consome precisa ser
// idempotente (no nosso caso, a deduplicação por trade ID no agregador).
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/jonhjinkins/quotestream/internal/resilience"
)

// KinesisAPI é o subconjunto do cliente AWS usado aqui.
type KinesisAPI interface {
	ListShards(ctx context.Context, in *kinesis.ListShardsInput, opts ...func(*kinesis.Options)) (*kinesis.ListShardsOutput, error)
	GetShardIterator(ctx context.Context, in *kinesis.GetShardIteratorInput, opts ...func(*kinesis.Options)) (*kinesis.GetShardIteratorOutput, error)
	GetRecords(ctx context.Context, in *kinesis.GetRecordsInput, opts ...func(*kinesis.Options)) (*kinesis.GetRecordsOutput, error)
}

// Handler processa um lote de registros de um shard.
//
// Contrato importante: registros indecifráveis são responsabilidade do
// handler, que deve ignorá-los e seguir. Devolver erro sinaliza falha
// transitória (banco indisponível) e provoca reprocessamento do lote inteiro;
// um registro permanentemente ruim que devolvesse erro travaria o shard.
type Handler interface {
	Process(ctx context.Context, shardID string, records []types.Record) error
}

// HandlerFunc adapta uma função ao Handler.
type HandlerFunc func(ctx context.Context, shardID string, records []types.Record) error

func (f HandlerFunc) Process(ctx context.Context, shardID string, records []types.Record) error {
	return f(ctx, shardID, records)
}

// Config parametriza o consumer.
type Config struct {
	StreamName string
	WorkerID   string

	// LeaseDuration é quanto tempo o contador de um lease pode ficar parado
	// antes de ser considerado órfão. Curto demais causa roubo de shard de
	// workers saudáveis com GC longo; longo demais atrasa a recuperação.
	LeaseDuration time.Duration
	RenewInterval time.Duration

	// PollInterval espaça as chamadas GetRecords. O Kinesis permite 5 por
	// segundo por shard; ao alcançar a ponta do stream, esperar evita
	// throttling que atrapalharia os shards atrasados.
	PollInterval time.Duration
	MaxRecords   int32

	// StartPosition vale apenas na primeira execução, quando não há checkpoint.
	// TRIM_HORIZON reprocessa tudo o que está retido; LATEST começa do agora.
	StartPosition types.ShardIteratorType

	// MaxProcessRetries limita as tentativas de um lote antes de devolver o
	// shard ao pool.
	MaxProcessRetries int

	Logger *slog.Logger
}

func (c *Config) applyDefaults() {
	if c.LeaseDuration <= 0 {
		c.LeaseDuration = 30 * time.Second
	}
	if c.RenewInterval <= 0 {
		c.RenewInterval = c.LeaseDuration / 3
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 250 * time.Millisecond
	}
	if c.MaxRecords <= 0 {
		c.MaxRecords = 1000
	}
	if c.StartPosition == "" {
		c.StartPosition = types.ShardIteratorTypeTrimHorizon
	}
	if c.MaxProcessRetries <= 0 {
		c.MaxProcessRetries = 5
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// Stats alimenta as métricas do CloudWatch.
type Stats struct {
	OwnedShards   int
	Records       uint64
	Batches       uint64
	Checkpoints   uint64
	LeasesTaken   uint64
	LeasesLost    uint64
	ProcessErrors uint64
	MillisBehind  int64
}

// observation guarda o último contador visto de um lease e desde quando.
type observation struct {
	counter int64
	since   time.Time
}

// Consumer coordena a posse de shards e o loop de leitura.
type Consumer struct {
	cfg     Config
	kin     KinesisAPI
	leases  LeaseStore
	handler Handler

	mu       sync.Mutex
	owned    map[string]*ownedShard
	observed map[string]observation

	wg sync.WaitGroup

	records, batches, checkpoints atomic.Uint64
	taken, lost, procErrors       atomic.Uint64
	millisBehind                  atomic.Int64
}

type ownedShard struct {
	lease  Lease
	cancel context.CancelFunc
}

func New(kin KinesisAPI, leases LeaseStore, handler Handler, cfg Config) *Consumer {
	cfg.applyDefaults()
	return &Consumer{
		cfg:      cfg,
		kin:      kin,
		leases:   leases,
		handler:  handler,
		owned:    make(map[string]*ownedShard),
		observed: make(map[string]observation),
	}
}

// Run coordena descoberta, renovação e rebalanceamento até o contexto morrer.
func (c *Consumer) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.cfg.RenewInterval)
	defer ticker.Stop()

	c.cycle(ctx)

	for {
		select {
		case <-ctx.Done():
			c.shutdown()
			return nil
		case <-ticker.C:
			c.cycle(ctx)
		}
	}
}

func (c *Consumer) cycle(ctx context.Context) {
	// Encerramento em curso: assumir um shard agora significaria deixá-lo
	// órfão, e outro worker teria de esperar o lease expirar para retomá-lo.
	if ctx.Err() != nil {
		return
	}
	if err := c.discoverShards(ctx); err != nil {
		c.cfg.Logger.Warn("descoberta de shards falhou", "erro", err)
	}
	if err := c.rebalance(ctx); err != nil {
		c.cfg.Logger.Warn("rebalanceamento falhou", "erro", err)
	}
}

// discoverShards cria a linha de lease de shards ainda desconhecidos.
// O resharding do Kinesis (split/merge) aparece aqui como shards novos.
func (c *Consumer) discoverShards(ctx context.Context) error {
	existing, err := c.leases.List(ctx)
	if err != nil {
		return err
	}
	known := make(map[string]bool, len(existing))
	for _, l := range existing {
		known[l.ShardID] = true
	}

	var next *string
	for {
		in := &kinesis.ListShardsInput{}
		if next != nil {
			in.NextToken = next
		} else {
			in.StreamName = aws.String(c.cfg.StreamName)
		}

		out, err := c.kin.ListShards(ctx, in)
		if err != nil {
			return fmt.Errorf("ListShards: %w", err)
		}
		for _, sh := range out.Shards {
			id := aws.ToString(sh.ShardId)
			if known[id] {
				continue
			}
			if _, err := c.leases.Create(ctx, Lease{ShardID: id}); err != nil {
				c.cfg.Logger.Warn("criação de lease falhou", "shard", id, "erro", err)
			}
		}
		if out.NextToken == nil {
			return nil
		}
		next = out.NextToken
	}
}

// rebalance renova o que possuímos e toma no máximo um lease órfão por ciclo.
//
// Um por ciclo é deliberado: quando um worker morre e libera dez shards, um
// worker guloso os pegaria todos de uma vez e viraria o novo gargalo. Tomando
// devagar, a carga se distribui entre os sobreviventes.
func (c *Consumer) rebalance(ctx context.Context) error {
	// A renovação é dirigida pelo que ESTE worker acredita possuir, não pelo
	// que a tabela diz. Se outro worker tomou o shard, a condição de posse do
	// Renew falha — e é exatamente assim que a perda é detectada. Iterar pela
	// tabela deixaria um worker órfão processando em paralelo com o novo dono.
	c.renewAllOwned(ctx)

	all, err := c.leases.List(ctx)
	if err != nil {
		return err
	}

	agora := time.Now()
	var candidatos []Lease

	for _, l := range all {
		if l.Finished || c.isOwned(l.ShardID) {
			continue
		}

		// Rastreia o contador alheio: parado por LeaseDuration significa que o
		// dono não está mais renovando.
		obs, visto := c.observed[l.ShardID]
		if !visto || obs.counter != l.Counter {
			c.observed[l.ShardID] = observation{counter: l.Counter, since: agora}
			// Lease sem dono não tem ninguém para esperar — shard recém-criado
			// ou liberado por um worker que saiu graciosamente.
			if l.Owner == "" {
				candidatos = append(candidatos, l)
			}
			continue
		}
		if l.Owner == "" || agora.Sub(obs.since) > c.cfg.LeaseDuration {
			candidatos = append(candidatos, l)
		}
	}

	if len(candidatos) == 0 {
		return nil
	}

	alvo := candidatos[0]
	lease, err := c.leases.Take(ctx, alvo.ShardID, c.cfg.WorkerID, alvo.Counter)
	if err != nil {
		if errors.Is(err, ErrLeaseLost) {
			// Outro worker chegou primeiro: comportamento esperado em corrida.
			delete(c.observed, alvo.ShardID)
			return nil
		}
		return err
	}

	c.taken.Add(1)
	c.cfg.Logger.Info("shard assumido", "shard", lease.ShardID, "checkpoint", lease.Checkpoint)
	c.startShard(ctx, lease)
	return nil
}

func (c *Consumer) renewAllOwned(ctx context.Context) {
	c.mu.Lock()
	posses := make([]*ownedShard, 0, len(c.owned))
	for _, own := range c.owned {
		posses = append(posses, own)
	}
	c.mu.Unlock()

	for _, own := range posses {
		c.renewOwned(ctx, own)
	}
}

func (c *Consumer) renewOwned(ctx context.Context, own *ownedShard) {
	lease := c.currentLease(own)

	next, err := c.leases.Renew(ctx, lease)
	if err != nil {
		if errors.Is(err, ErrLeaseLost) {
			// Perder o lease exige parar o processamento na hora: dois donos
			// escrevendo as mesmas velas produziriam volume duplicado.
			c.lost.Add(1)
			c.cfg.Logger.Warn("lease perdido, encerrando shard", "shard", lease.ShardID)
			own.cancel()
			return
		}
		c.cfg.Logger.Warn("renovação falhou", "shard", lease.ShardID, "erro", err)
		return
	}

	c.mu.Lock()
	own.lease.Counter = next
	c.mu.Unlock()
}

func (c *Consumer) isOwned(shardID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.owned[shardID]
	return ok
}

func (c *Consumer) startShard(parent context.Context, lease Lease) {
	ctx, cancel := context.WithCancel(parent)

	own := &ownedShard{lease: lease, cancel: cancel}
	c.mu.Lock()
	c.owned[lease.ShardID] = own
	c.mu.Unlock()

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer cancel()

		c.processShard(ctx, own)

		// A liberação vive aqui, e não no shutdown, porque TODO caminho de
		// saída precisa devolver o shard ao pool: encerramento, shard fechado
		// por resharding ou lote irrecuperável. Se o lease já foi tomado por
		// outro worker, a condição de posse no store torna isto um no-op.
		releaseCtx, releaseCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := c.leases.Release(releaseCtx, c.currentLease(own)); err != nil {
			c.cfg.Logger.Warn("liberação de lease falhou", "shard", lease.ShardID, "erro", err)
		}
		releaseCancel()

		c.mu.Lock()
		delete(c.owned, lease.ShardID)
		c.mu.Unlock()
	}()
}

// processShard lê o shard do checkpoint até o fim (ou até perder o lease).
func (c *Consumer) processShard(ctx context.Context, own *ownedShard) {
	// Snapshot sob mutex: o ciclo de renovação escreve own.lease.Counter em
	// paralelo, e ler a struct direto seria corrida de dados.
	lease := c.currentLease(own)
	log := c.cfg.Logger.With("shard", lease.ShardID)

	iter, err := c.shardIterator(ctx, lease)
	if err != nil {
		log.Error("obtenção do iterador falhou", "erro", err)
		return
	}

	backoff := resilience.NewBackoff()

	for ctx.Err() == nil {
		out, err := c.kin.GetRecords(ctx, &kinesis.GetRecordsInput{
			ShardIterator: aws.String(iter),
			Limit:         aws.Int32(c.cfg.MaxRecords),
		})
		if err != nil {
			var expirado *types.ExpiredIteratorException
			if errors.As(err, &expirado) {
				// Iteradores valem 5 minutos. Recriar a partir do checkpoint é
				// o caminho normal após uma pausa longa, não um incidente.
				log.Info("iterador expirado, recriando a partir do checkpoint")
				if iter, err = c.shardIterator(ctx, c.currentLease(own)); err != nil {
					log.Error("recriação do iterador falhou", "erro", err)
					return
				}
				continue
			}

			var throttle *types.ProvisionedThroughputExceededException
			if errors.As(err, &throttle) {
				log.Warn("GetRecords throttled, recuando")
			} else {
				log.Error("GetRecords falhou", "erro", err)
			}
			if !backoff.Sleep(ctx) {
				return
			}
			continue
		}
		backoff.Reset()

		if n := len(out.Records); n > 0 {
			if !c.processBatch(ctx, own, out.Records, log) {
				return // lote irrecuperável: devolve o shard ao pool
			}
			c.records.Add(uint64(n))
			c.batches.Add(1)
		}

		c.millisBehind.Store(aws.ToInt64(out.MillisBehindLatest))

		// NextShardIterator nulo = shard encerrado por resharding. Marcar como
		// finished impede que qualquer worker volte a tentar lê-lo.
		if out.NextShardIterator == nil {
			log.Info("shard encerrado (resharding), marcando como concluído")
			c.finish(ctx, own)
			return
		}
		iter = *out.NextShardIterator

		// Alcançou a ponta do stream: espaçar as chamadas evita consumir o
		// limite de 5 GetRecords/s à toa.
		if len(out.Records) == 0 || aws.ToInt64(out.MillisBehindLatest) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(c.cfg.PollInterval):
			}
		}
	}
}

// processBatch entrega o lote ao handler e grava o checkpoint.
// Devolve false quando desiste, para que o shard volte ao pool.
func (c *Consumer) processBatch(ctx context.Context, own *ownedShard, recs []types.Record, log *slog.Logger) bool {
	espera := 200 * time.Millisecond

	for tentativa := 0; tentativa <= c.cfg.MaxProcessRetries; tentativa++ {
		err := c.handler.Process(ctx, own.lease.ShardID, recs)
		if err == nil {
			seq := aws.ToString(recs[len(recs)-1].SequenceNumber)
			if err := c.leases.Checkpoint(ctx, c.currentLease(own), seq, false); err != nil {
				if errors.Is(err, ErrLeaseLost) {
					c.lost.Add(1)
					log.Warn("lease perdido durante o checkpoint")
					return false
				}
				log.Warn("checkpoint falhou; o lote será reprocessado", "erro", err)
				return true // segue lendo; o checkpoint antigo garante a retomada
			}
			c.checkpoints.Add(1)
			return true
		}

		if ctx.Err() != nil {
			return false
		}
		c.procErrors.Add(1)
		log.Warn("processamento do lote falhou", "erro", err, "tentativa", tentativa+1, "registros", len(recs))

		select {
		case <-ctx.Done():
			return false
		case <-time.After(espera):
		}
		espera *= 2
	}

	// Sem checkpoint, o próximo dono retoma do mesmo ponto. Se a falha for
	// sistêmica, o alarme de IteratorAge dispara — melhor um shard parado e
	// visível do que dados descartados em silêncio.
	log.Error("lote irrecuperável, devolvendo o shard ao pool", "registros", len(recs))
	return false
}

func (c *Consumer) shardIterator(ctx context.Context, l Lease) (string, error) {
	in := &kinesis.GetShardIteratorInput{
		StreamName: aws.String(c.cfg.StreamName),
		ShardId:    aws.String(l.ShardID),
	}

	if l.Checkpoint != "" {
		// Retomar exatamente após o último registro confirmado é o que evita
		// tanto buraco quanto reprocessamento em massa.
		in.ShardIteratorType = types.ShardIteratorTypeAfterSequenceNumber
		in.StartingSequenceNumber = aws.String(l.Checkpoint)
	} else {
		in.ShardIteratorType = c.cfg.StartPosition
	}

	out, err := c.kin.GetShardIterator(ctx, in)
	if err != nil {
		return "", fmt.Errorf("GetShardIterator: %w", err)
	}
	return aws.ToString(out.ShardIterator), nil
}

func (c *Consumer) finish(ctx context.Context, own *ownedShard) {
	l := c.currentLease(own)
	if err := c.leases.Checkpoint(ctx, l, l.Checkpoint, true); err != nil {
		c.cfg.Logger.Warn("marcação de shard concluído falhou", "shard", l.ShardID, "erro", err)
	}
}

func (c *Consumer) currentLease(own *ownedShard) Lease {
	c.mu.Lock()
	defer c.mu.Unlock()
	return own.lease
}

// shutdown encerra o processamento de todos os shards e espera a liberação
// dos leases, feita por cada goroutine ao sair. Sem isso, o próximo worker
// esperaria o lease expirar para retomar — janela cega a cada deploy.
func (c *Consumer) shutdown() {
	c.mu.Lock()
	for _, own := range c.owned {
		own.cancel()
	}
	c.mu.Unlock()

	c.wg.Wait()
}

func (c *Consumer) Stats() Stats {
	c.mu.Lock()
	owned := len(c.owned)
	c.mu.Unlock()

	return Stats{
		OwnedShards:   owned,
		Records:       c.records.Load(),
		Batches:       c.batches.Load(),
		Checkpoints:   c.checkpoints.Load(),
		LeasesTaken:   c.taken.Load(),
		LeasesLost:    c.lost.Load(),
		ProcessErrors: c.procErrors.Load(),
		MillisBehind:  c.millisBehind.Load(),
	}
}
