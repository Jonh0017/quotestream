// Command aggregator é o serviço da Fase 3 (Compute Layer).
//
// Consome o stream bruto do Kinesis, monta velas OHLCV em múltiplas janelas,
// calcula os indicadores técnicos sobre cada fechamento e entrega o resultado
// em dois destinos com propósitos distintos:
//
//   - Timestream, para consulta histórica (Fase 2)
//   - Redis Pub/Sub, para o gateway WebSocket empurrar aos clientes (Fase 4)
//
// Estado por shard, sem locks no caminho quente: como o ingester particiona o
// Kinesis por ticker, todos os eventos de um símbolo caem sempre no mesmo
// shard, e cada shard tem uma única goroutine dona. O agregador e o motor de
// indicadores de um shard, portanto, nunca são tocados em paralelo.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	tsq "github.com/aws/aws-sdk-go-v2/service/timestreamquery"
	tsw "github.com/aws/aws-sdk-go-v2/service/timestreamwrite"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/consumer"
	"github.com/jonhjinkins/quotestream/internal/indicators"
	"github.com/jonhjinkins/quotestream/internal/market"
	"github.com/jonhjinkins/quotestream/internal/ohlcv"
	"github.com/jonhjinkins/quotestream/internal/pubsub"
	"github.com/jonhjinkins/quotestream/internal/timestream"
)

func main() {
	cfg, cfgErr := appcfg.LoadAggregator()
	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	if cfgErr != nil {
		logger.Error("configuração inválida", "erro", cfgErr)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	aws, err := awscfg.LoadDefaultConfig(ctx, awscfg.WithRegion(cfg.AWSRegion))
	if err != nil {
		logger.Error("credenciais AWS", "erro", err)
		os.Exit(1)
	}

	writer := timestream.NewWriter(tsw.NewFromConfig(aws), timestream.Config{
		Database: cfg.TimestreamDB,
		Logger:   logger,
	})
	querier := timestream.NewQuerier(tsq.NewFromConfig(aws), cfg.TimestreamDB)

	bus, err := newBus(ctx, cfg, logger)
	if err != nil {
		logger.Error("barramento de tempo real", "erro", err)
		os.Exit(1)
	}

	proc := newProcessor(cfg, writer, querier, bus, logger)

	cons := consumer.New(
		awskinesis.NewFromConfig(aws),
		consumer.NewDynamoLeaseStore(dynamodb.NewFromConfig(aws), cfg.LeaseTable),
		proc,
		consumer.Config{
			StreamName:    cfg.KinesisStream,
			WorkerID:      cfg.WorkerID,
			StartPosition: kinesistypes.ShardIteratorType(cfg.StartPosition),
			Logger:        logger,
		},
	)

	logger.Info("iniciando aggregator",
		"worker", cfg.WorkerID,
		"stream", cfg.KinesisStream,
		"intervalos", cfg.Intervals,
		"timestream", cfg.TimestreamDB,
		"ticks", cfg.WriteTicks,
		"tempo_real", busLabel(cfg),
	)

	go serveHealth(ctx, cfg, proc, cons, logger)
	go reportMetrics(ctx, cfg.MetricsInt, proc, cons, writer, logger)
	go proc.flushLoop(ctx)

	if err := cons.Run(ctx); err != nil {
		logger.Error("consumer encerrou com erro", "erro", err)
	}

	// Velas parciais entregues valem mais que velas perdidas: um deploy no meio
	// do pregão não pode custar o minuto em curso.
	logger.Info("encerrando: fechando velas em construção")
	proc.shutdown(context.Background())

	drainCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := writer.Flush(drainCtx); err != nil {
		logger.Warn("buffer do Timestream não drenou por completo", "erro", err)
	}
	_ = writer.Close()
	_ = bus.Close()

	s := writer.Stats()
	logger.Info("encerrado",
		"velas", proc.bars.Load(), "indicadores", proc.snapshots.Load(),
		"timestream_gravados", s.Written, "timestream_rejeitados", s.Rejected)
}

// ---------------------------------------------------------------------------
// Processador
// ---------------------------------------------------------------------------

type shardState struct {
	mu     sync.Mutex
	agg    *ohlcv.Aggregator
	eng    *indicators.Engine
	warmed map[string]bool
}

type processor struct {
	cfg     appcfg.Aggregator
	writer  *timestream.Writer
	querier *timestream.Querier
	bus     pubsub.Publisher
	log     *slog.Logger
	indCfg  indicators.Config

	mu     sync.Mutex
	shards map[string]*shardState

	events, trades, bars, snapshots atomic.Uint64
	malformed, late, publishErrs    atomic.Uint64
	corrections, lost               atomic.Uint64
}

func newProcessor(cfg appcfg.Aggregator, w *timestream.Writer, q *timestream.Querier, bus pubsub.Publisher, log *slog.Logger) *processor {
	return &processor{
		cfg:     cfg,
		writer:  w,
		querier: q,
		bus:     bus,
		log:     log,
		indCfg:  indicators.DefaultConfig(),
		shards:  map[string]*shardState{},
	}
}

func (p *processor) state(shardID string) *shardState {
	p.mu.Lock()
	defer p.mu.Unlock()

	st, ok := p.shards[shardID]
	if !ok {
		agg := ohlcv.New(ohlcv.Config{
			Intervals:        p.cfg.Intervals,
			Watermark:        p.cfg.Watermark,
			IdleGrace:        p.cfg.IdleGrace,
			DedupWindow:      p.cfg.DedupWindow,
			CorrectionWindow: p.cfg.CorrectionWindow,
		})
		agg.OnLate = func(ev market.Event, interval string, corrigido bool) {
			p.late.Add(1)
			if corrigido {
				p.corrections.Add(1)
				p.log.Debug("vela corrigida por evento atrasado",
					"simbolo", ev.Symbol, "intervalo", interval, "event_time", ev.ExchangeTime)
				return
			}
			// Fora da janela de correção a vela já saiu da memória: o dado é
			// perda definitiva e precisa aparecer no alarme, não em debug.
			p.lost.Add(1)
			p.log.Warn("evento atrasado além da janela de correção",
				"simbolo", ev.Symbol, "intervalo", interval, "event_time", ev.ExchangeTime)
		}
		st = &shardState{agg: agg, eng: indicators.NewEngine(p.indCfg), warmed: map[string]bool{}}
		p.shards[shardID] = st
	}
	return st
}

// Process implementa consumer.Handler.
//
// Registros indecifráveis são ignorados (contrato do consumer: erro devolvido
// significa falha transitória). Já a saturação do buffer do Timestream É
// transitória e devolve erro de propósito: sem checkpoint, o lote é
// reprocessado quando o banco voltar, e a deduplicação por trade ID impede que
// o reprocessamento infle o volume das velas.
func (p *processor) Process(ctx context.Context, shardID string, recs []kinesistypes.Record) error {
	st := p.state(shardID)
	st.mu.Lock()
	defer st.mu.Unlock()

	agora := time.Now().UTC()

	for _, rec := range recs {
		var ev market.Event
		if err := json.Unmarshal(rec.Data, &ev); err != nil {
			p.malformed.Add(1)
			continue
		}
		p.events.Add(1)

		if ev.Type != market.EventTrade {
			continue
		}
		p.trades.Add(1)

		p.publish(ctx, pubsub.TypeTrade, ev.Symbol, ev.ExchangeTime, ev)

		if p.cfg.WriteTicks {
			if err := p.writer.Write(timestream.TickPoint(ev)); err != nil {
				return fmt.Errorf("buffer do Timestream saturado: %w", err)
			}
		}

		if err := p.emit(ctx, st, st.agg.Add(ev, agora), agora); err != nil {
			return err
		}
	}
	return nil
}

// emit persiste e publica as velas fechadas e seus indicadores.
func (p *processor) emit(ctx context.Context, st *shardState, velas []ohlcv.Bar, agora time.Time) error {
	for _, bar := range velas {
		p.bars.Add(1)

		if err := p.writer.Write(timestream.BarPoint(bar, agora)); err != nil {
			return fmt.Errorf("buffer do Timestream saturado: %w", err)
		}
		p.publish(ctx, pubsub.TypeBar, bar.Symbol, bar.Start, bar)

		// Vela corrigida não realimenta os indicadores: o motor é incremental
		// e já consumiu o fechamento original desta janela. Reprocessá-la
		// contaria a mesma vela duas vezes na EMA e no RSI. Recomputar a série
		// exigiria replay de todas as velas seguintes; como EMA e RSI são
		// convergentes, o desvio de uma correção se dissolve em poucas janelas.
		if bar.Corrected {
			continue
		}

		p.warmUp(ctx, st, bar.Symbol, bar.Interval, bar.Start)

		snap := st.eng.Update(bar.Symbol, bar.Interval, bar.Start, bar.Close)
		if len(snap.Values) == 0 {
			continue // indicadores ainda em aquecimento
		}
		p.snapshots.Add(1)

		if err := p.writer.Write(timestream.IndicatorPoint(snap, agora)); err != nil {
			return fmt.Errorf("buffer do Timestream saturado: %w", err)
		}
		p.publish(ctx, pubsub.TypeIndicator, snap.Symbol, snap.Time, snap)
	}
	return nil
}

// warmUp carrega o histórico recente antes do primeiro cálculo de um par.
//
// Sem isso, o primeiro RSI publicado após um restart sairia de estado zerado —
// um sinal de compra ou venda que não existe. É feito uma única vez por par e
// nunca bloqueia o pipeline por muito tempo.
func (p *processor) warmUp(ctx context.Context, st *shardState, symbol, interval string, ate time.Time) {
	if !p.cfg.WarmUp {
		return
	}
	chave := symbol + "|" + interval
	if st.warmed[chave] {
		return
	}
	// Marca antes de tentar: se a consulta falhar, seguimos frios em vez de
	// repetir a consulta a cada vela.
	st.warmed[chave] = true

	iv, err := ohlcv.ParseInterval(interval)
	if err != nil {
		return
	}
	minBars := p.indCfg.MinBars()

	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// Janela generosa: pregões têm pausas, então `minBars` velas cobrem mais
	// tempo de calendário do que minBars×intervalo.
	desde := ate.Add(-time.Duration(minBars*4) * iv)
	velas, err := p.querier.Bars(qctx, symbol, interval, desde, ate, minBars)
	if err != nil {
		p.log.Warn("warm-up indisponível, indicadores começam frios",
			"simbolo", symbol, "intervalo", interval, "erro", err)
		return
	}
	if len(velas) == 0 {
		return
	}

	closes := make([]float64, 0, len(velas))
	for _, b := range velas {
		closes = append(closes, b.Close)
	}
	st.eng.WarmUp(symbol, interval, closes)
	p.log.Debug("warm-up concluído", "simbolo", symbol, "intervalo", interval, "velas", len(closes))
}

// publish envia ao barramento de tempo real. Falha aqui não é fatal: o dado já
// está a caminho do Timestream, e o cliente reconecta pedindo o histórico.
func (p *processor) publish(ctx context.Context, tipo, symbol string, ts time.Time, payload any) {
	msg, err := pubsub.NewMessage(tipo, symbol, ts, payload)
	if err != nil {
		p.publishErrs.Add(1)
		return
	}
	if err := p.bus.Publish(ctx, msg); err != nil {
		p.publishErrs.Add(1)
	}
}

// flushLoop fecha periodicamente as janelas que passaram do watermark — o
// caminho de um ticker que parou de negociar e nunca provocaria rollover.
func (p *processor) flushLoop(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			agora := time.Now().UTC()
			for _, st := range p.snapshotStates() {
				st.mu.Lock()
				err := p.emit(ctx, st, st.agg.Flush(agora), agora)
				st.mu.Unlock()
				if err != nil {
					p.log.Warn("flush periódico interrompido", "erro", err)
				}
			}
		}
	}
}

func (p *processor) shutdown(ctx context.Context) {
	agora := time.Now().UTC()
	for _, st := range p.snapshotStates() {
		st.mu.Lock()
		if err := p.emit(ctx, st, st.agg.FlushAll(), agora); err != nil {
			p.log.Warn("flush final incompleto", "erro", err)
		}
		st.mu.Unlock()
	}
}

func (p *processor) snapshotStates() []*shardState {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*shardState, 0, len(p.shards))
	for _, st := range p.shards {
		out = append(out, st)
	}
	return out
}

func (p *processor) aggregateStats() ohlcv.Stats {
	var total ohlcv.Stats
	for _, st := range p.snapshotStates() {
		st.mu.Lock()
		s := st.agg.Stats()
		st.mu.Unlock()
		total.Trades += s.Trades
		total.Duplicate += s.Duplicate
		total.Late += s.Late
		total.Corrected += s.Corrected
		total.Lost += s.Lost
		total.Closed += s.Closed
		total.Symbols += s.Symbols
		total.OpenBars += s.OpenBars
	}
	return total
}

// ---------------------------------------------------------------------------
// Infraestrutura de processo
// ---------------------------------------------------------------------------

// busLabel e newBus permitem rodar o serviço inteiro localmente sem Redis: sem
// REDIS_ADDR, o barramento vira in-process e o pipeline continua verificável.
func busLabel(cfg appcfg.Aggregator) string {
	if cfg.RedisAddr == "" {
		return "em memória (sem REDIS_ADDR)"
	}
	return "redis:" + cfg.RedisAddr
}

func newBus(ctx context.Context, cfg appcfg.Aggregator, log *slog.Logger) (pubsub.Publisher, error) {
	if cfg.RedisAddr == "" {
		log.Warn("REDIS_ADDR não configurado: o gateway WebSocket não receberá atualizações")
		return pubsub.NewMemory(), nil
	}

	bus := pubsub.NewRedis(pubsub.RedisConfig{Addr: cfg.RedisAddr, Password: cfg.RedisPass, Logger: log})
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := bus.Ping(pingCtx); err != nil {
		return nil, err
	}
	return bus, nil
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}

func reportMetrics(ctx context.Context, interval time.Duration, p *processor, c *consumer.Consumer, w *timestream.Writer, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cs, ws, as := c.Stats(), w.Stats(), p.aggregateStats()
			log.Info("metrics",
				"shards", cs.OwnedShards,
				"kinesis_registros", cs.Records,
				"kinesis_atraso_ms", cs.MillisBehind,
				"checkpoints", cs.Checkpoints,
				"leases_perdidos", cs.LeasesLost,
				"eventos", p.events.Load(),
				"trades", p.trades.Load(),
				"velas", p.bars.Load(),
				"indicadores", p.snapshots.Load(),
				"duplicatas", as.Duplicate,
				"atrasados", as.Late,
				"velas_corrigidas", as.Corrected,
				"eventos_perdidos", as.Lost,
				"simbolos", as.Symbols,
				"velas_abertas", as.OpenBars,
				"malformados", p.malformed.Load(),
				"falhas_publicacao", p.publishErrs.Load(),
				"timestream_gravados", ws.Written,
				"timestream_rejeitados", ws.Rejected,
				"timestream_descartados", ws.Dropped,
				"timestream_buffer", ws.Buffered,
			)
		}
	}
}

// serveHealth reporta degradação quando o serviço não possui nenhum shard: um
// processo vivo sem shard não está processando nada.
func serveHealth(ctx context.Context, cfg appcfg.Aggregator, p *processor, c *consumer.Consumer, log *slog.Logger) {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		cs := c.Stats()
		degradado := cs.OwnedShards == 0

		w.Header().Set("Content-Type", "application/json")
		if degradado {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":     map[bool]string{true: "degraded", false: "ok"}[degradado],
			"shards":     cs.OwnedShards,
			"atraso_ms":  cs.MillisBehind,
			"velas":      p.bars.Load(),
			"worker_id":  cfg.WorkerID,
			"indicators": p.snapshots.Load(),
		})
	})

	srv := &http.Server{Addr: cfg.HealthAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("servidor de health encerrou", "erro", err)
	}
}
