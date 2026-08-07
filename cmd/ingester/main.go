// Command ingester é o worker da Fase 1 (Data Ingestion Layer).
//
// Responsabilidade única: manter conexões WebSocket vivas com o provedor de
// dados de mercado, normalizar o stream e entregá-lo ao Amazon Kinesis Data
// Streams. Ele NÃO grava em banco, NÃO calcula indicadores e NÃO serve
// clientes — isso é das Fases 2, 3 e 4.
//
// Premissa de projeto: a captura é o único ponto do sistema onde o dado é
// irrecuperável. Um trade perdido no socket não existe em lugar nenhum. Por
// isso o laço de leitura tem prioridade absoluta e jamais bloqueia esperando a
// AWS — todo o restante (batching, retry, backpressure) acontece atrás de um
// buffer assíncrono.
//
// Execução local (imprime no console):
//
//	DRY_RUN=true ALPACA_API_KEY=... ALPACA_API_SECRET=... go run ./cmd/ingester
//
// Execução em produção (publica no Kinesis):
//
//	DRY_RUN=false KINESIS_STREAM_NAME=market-events-raw ./ingester
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/gorilla/websocket"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/kinesis"
	"github.com/jonhjinkins/quotestream/internal/market"
	"github.com/jonhjinkins/quotestream/internal/resilience"
)

// symbolsPerConnection limita quantos tickers cada WebSocket assina.
//
// Um único socket com milhares de símbolos vira ponto único de falha e satura
// o buffer de recepção do kernel em aberturas de mercado. Fatiar o universo em
// várias conexões (cada uma em sua goroutine) distribui a carga e transforma
// uma queda total em degradação parcial. Ajuste conforme o plano contratado —
// a Alpaca limita conexões simultâneas por conta.
const symbolsPerConnection = 250

// maxFrameBytes protege contra um payload anômalo estourar a memória da task.
const maxFrameBytes = 8 << 20

func main() {
	cfg, cfgErr := appcfg.LoadIngester()
	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	if cfgErr != nil {
		logger.Error("configuração inválida", "erro", cfgErr)
		os.Exit(1)
	}

	// SIGTERM é o que o ECS envia antes de matar a task (deploy, scale-in,
	// substituição de instância). Capturá-lo é o que permite drenar o buffer
	// em vez de perder o que já foi capturado.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	producer, err := newProducer(ctx, cfg, logger)
	if err != nil {
		logger.Error("falha ao inicializar o produtor", "erro", err)
		os.Exit(1)
	}

	m := &metrics{}
	shards := shardSymbols(cfg.Symbols, symbolsPerConnection)

	logger.Info("iniciando ingester",
		"simbolos", len(cfg.Symbols),
		"conexoes", len(shards),
		"feeds", cfg.Feeds,
		"destino", destinationLabel(cfg),
		"endpoint", cfg.StreamURL,
	)

	go serveHealth(ctx, cfg, m, producer, logger)
	go reportMetrics(ctx, cfg.MetricsInt, m, producer, logger)

	var fatal atomic.Bool
	var wg sync.WaitGroup
	for i, shard := range shards {
		wg.Add(1)
		go func(id int, symbols []string) {
			defer wg.Done()
			w := &worker{
				id:       id,
				cfg:      cfg,
				symbols:  symbols,
				producer: producer,
				metrics:  m,
				fatal:    &fatal,
				log:      logger.With("conexao", id),
			}
			w.run(ctx)
		}(i, shard)
	}

	wg.Wait()
	logger.Info("conexões encerradas, drenando buffer de saída")

	// Janela de drenagem menor que o stopTimeout do ECS (30s), para que o
	// flush termine antes do SIGKILL.
	drainCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := producer.Flush(drainCtx); err != nil {
		logger.Warn("buffer não drenou completamente", "erro", err)
	}
	if err := producer.Close(); err != nil {
		logger.Warn("erro ao fechar o produtor", "erro", err)
	}

	s := producer.Stats()
	logger.Info("encerrado",
		"publicados", s.Published, "entregues", s.Delivered,
		"descartados", s.Dropped, "falhas", s.Failed)

	// Saída não-zero em falha fatal. O ECS reinicia a task de qualquer forma,
	// mas o código de saída é o que diferencia "deploy planejado" de "credencial
	// revogada" nos alarmes — sem isso, uma chave inválida vira loop silencioso
	// de reinicialização.
	if fatal.Load() {
		os.Exit(1)
	}
}

// ---------------------------------------------------------------------------
// Worker: uma conexão WebSocket, sua reconexão e seu pipeline de decodificação
// ---------------------------------------------------------------------------

type worker struct {
	id       int
	cfg      appcfg.Ingester
	symbols  []string
	producer kinesis.Producer
	metrics  *metrics
	fatal    *atomic.Bool // compartilhado: sinaliza saída não-zero do processo
	log      *slog.Logger
}

// fatalError sinaliza condição que reconectar não resolve (credencial inválida,
// plano sem permissão). Repetir nesses casos só queima rate limit.
type fatalError struct{ error }

// run é o supervisor da conexão: reconecta indefinidamente com backoff até o
// contexto ser cancelado ou surgir um erro fatal.
func (w *worker) run(ctx context.Context) {
	backoff := resilience.NewBackoff()

	for ctx.Err() == nil {
		err := w.session(ctx, backoff)

		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			w.log.Info("sessão encerrada normalmente, reconectando")
		default:
			var fatal fatalError
			if errors.As(err, &fatal) {
				w.log.Error("erro fatal, encerrando worker", "erro", fatal.error)
				w.fatal.Store(true)
				return
			}
			w.metrics.reconnects.Add(1)
			w.log.Warn("sessão caiu, aplicando backoff",
				"erro", err, "tentativa", backoff.Attempt()+1)
		}

		if !backoff.Sleep(ctx) {
			return
		}
	}
}

// session executa um ciclo completo: conectar → autenticar → assinar → ler.
// Retorna quando a conexão morre, por qualquer motivo.
func (w *worker) session(ctx context.Context, backoff *resilience.Backoff) error {
	dialer := websocket.Dialer{
		HandshakeTimeout:  w.cfg.HandshakeTO,
		EnableCompression: true,
	}

	conn, resp, err := dialer.DialContext(ctx, w.cfg.StreamURL, nil)
	if err != nil {
		if resp != nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				return fatalError{fmt.Errorf("handshake rejeitado (HTTP %d): verifique as credenciais", resp.StatusCode)}
			}
		}
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	conn.SetReadLimit(maxFrameBytes)

	// Watchdog de silêncio: qualquer frame (dado, pong ou keepalive) renova o
	// deadline. Sem isso, um socket "meio aberto" — em que o TCP não sinaliza
	// a queda — congelaria a ingestão sem erro algum.
	touch := func() { _ = conn.SetReadDeadline(time.Now().Add(w.cfg.ReadTimeout)) }
	touch()
	conn.SetPongHandler(func(string) error { touch(); return nil })
	conn.SetPingHandler(func(data string) error {
		touch()
		return nil // a resposta de pong é enviada pelo writer, dono do lado de escrita
	})

	// --- Handshake ---------------------------------------------------------
	if err := w.await(conn, touch, market.ControlConnected); err != nil {
		return fmt.Errorf("aguardando 'connected': %w", err)
	}

	auth := map[string]string{
		"action": "auth",
		"key":    w.cfg.APIKey,
		"secret": w.cfg.APISecret,
	}
	if err := conn.WriteJSON(auth); err != nil {
		return fmt.Errorf("envio de auth: %w", err)
	}
	if err := w.await(conn, touch, market.ControlAuthenticated); err != nil {
		return fmt.Errorf("autenticação: %w", err)
	}
	w.log.Info("autenticado no provedor")

	// --- Assinatura --------------------------------------------------------
	sub := map[string]any{"action": "subscribe"}
	for _, feed := range w.cfg.Feeds {
		sub[feed] = w.symbols // ex.: {"trades":["AAPL","MSFT"]}
	}
	if err := conn.WriteJSON(sub); err != nil {
		return fmt.Errorf("envio de subscribe: %w", err)
	}
	if err := w.await(conn, touch, market.ControlSubscription); err != nil {
		return fmt.Errorf("assinatura: %w", err)
	}
	w.log.Info("assinatura confirmada", "simbolos", w.symbols, "feeds", w.cfg.Feeds)

	// A conexão só é considerada saudável aqui. Resetar o backoff antes disso
	// transformaria um servidor que aceita-e-derruba em loop de reconexão.
	backoff.Reset()
	w.metrics.connected.Add(1)
	defer w.metrics.connected.Add(-1)

	// --- Pipeline em regime ------------------------------------------------
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	writes := make(chan any, 8)
	dispatch := w.startDecoders(sessionCtx)

	var pipeline sync.WaitGroup
	pipeline.Add(1)
	go func() { defer pipeline.Done(); w.writePump(sessionCtx, conn, writes) }()

	err = w.readPump(sessionCtx, conn, touch, dispatch)

	cancel()
	dispatch.close()
	conn.Close() // desbloqueia o writePump preso em WriteMessage
	pipeline.Wait()
	dispatch.wait()

	return err
}

// await consome frames até encontrar o controle esperado, tolerando dados que
// já cheguem durante o handshake.
func (w *worker) await(conn *websocket.Conn, touch func(), want market.ControlKind) error {
	deadline := time.Now().Add(w.cfg.HandshakeTO)

	for time.Now().Before(deadline) {
		_ = conn.SetReadDeadline(deadline)
		_, payload, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		touch()

		frames, err := splitFrames(payload)
		if err != nil {
			return err
		}
		for _, raw := range frames {
			_, ctrl, err := market.DecodeAlpaca(raw, time.Now())
			if err != nil || ctrl == nil {
				continue
			}
			if ctrl.Kind == market.ControlError {
				return classifyProviderError(ctrl)
			}
			if ctrl.Kind == want {
				return nil
			}
		}
	}
	return errors.New("timeout aguardando resposta do provedor")
}

// readPump é o dono exclusivo do lado de leitura do socket.
//
// Ele faz o mínimo possível: lê, fatia o array e despacha. Toda a
// decodificação e a publicação acontecem em outras goroutines, para que o
// buffer de recepção nunca acumule e o provedor não nos derrube por consumo
// lento.
func (w *worker) readPump(ctx context.Context, conn *websocket.Conn, touch func(), d *decoderPool) error {
	for {
		if ctx.Err() != nil {
			return nil
		}

		_, payload, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil // encerramento solicitado
			}
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				return nil
			}
			return fmt.Errorf("leitura: %w", err)
		}
		touch()
		w.metrics.messages.Add(1)
		w.metrics.lastMessage.Store(time.Now().UnixNano())

		frames, err := splitFrames(payload)
		if err != nil {
			// Payload malformado não derruba a conexão: é registrado e ignorado.
			w.metrics.malformed.Add(1)
			w.log.Warn("payload ignorado", "erro", err)
			continue
		}
		for _, raw := range frames {
			d.dispatch(ctx, raw)
		}
	}
}

// writePump é o dono exclusivo do lado de escrita.
//
// gorilla/websocket não permite escritas concorrentes; centralizar aqui evita
// corrida entre o keepalive e eventuais comandos de assinatura dinâmica.
func (w *worker) writePump(ctx context.Context, conn *websocket.Conn, out <-chan any) {
	ticker := time.NewTicker(w.cfg.PingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			_ = conn.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
				time.Now().Add(2*time.Second))
			return

		case msg := <-out:
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteJSON(msg); err != nil {
				w.log.Warn("falha ao escrever comando", "erro", err)
				return
			}

		case <-ticker.C:
			// O ping é o que detecta a queda antes do watchdog: se a rede caiu,
			// a escrita falha em segundos em vez de esperar o READ_TIMEOUT.
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)); err != nil {
				w.log.Warn("ping falhou", "erro", err)
				return
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Pool de decodificação
// ---------------------------------------------------------------------------

// decoderPool decodifica frames e publica no produtor, em paralelo.
//
// O particionamento é por símbolo (hash FNV), não round-robin: todos os
// eventos de um ticker passam sempre pela mesma goroutine e, portanto,
// preservam a ordem cronológica de chegada. A Fase 3 depende disso para montar
// velas OHLCV corretas — um trade fora de ordem corrompe a vela.
type decoderPool struct {
	lanes   []chan json.RawMessage
	wg      sync.WaitGroup
	closing sync.Once
}

func (w *worker) startDecoders(ctx context.Context) *decoderPool {
	n := runtime.GOMAXPROCS(0)
	if n > 8 {
		n = 8
	}
	d := &decoderPool{lanes: make([]chan json.RawMessage, n)}

	for i := range d.lanes {
		lane := make(chan json.RawMessage, 4096)
		d.lanes[i] = lane
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			for raw := range lane {
				w.handleFrame(ctx, raw)
			}
		}()
	}
	return d
}

// dispatch roteia o frame para a lane do seu símbolo com uma escada de
// backpressure: tentativa imediata, breve espera e, em último caso, descarte
// contabilizado. Bloquear indefinidamente aqui congelaria o readPump.
func (d *decoderPool) dispatch(ctx context.Context, raw json.RawMessage) {
	lane := d.lanes[laneFor(peekSymbol(raw), len(d.lanes))]

	select {
	case lane <- raw:
		return
	default:
	}

	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case lane <- raw:
	case <-ctx.Done():
	case <-timer.C:
		droppedFrames.Add(1)
	}
}

func (d *decoderPool) close() {
	d.closing.Do(func() {
		for _, lane := range d.lanes {
			close(lane)
		}
	})
}

func (d *decoderPool) wait() { d.wg.Wait() }

// handleFrame normaliza um frame e o entrega ao produtor.
func (w *worker) handleFrame(ctx context.Context, raw json.RawMessage) {
	event, ctrl, err := market.DecodeAlpaca(raw, time.Now().UTC())
	if err != nil {
		w.metrics.malformed.Add(1)
		return
	}

	if ctrl != nil {
		if ctrl.Kind == market.ControlError {
			w.log.Error("erro do provedor em regime", "codigo", ctrl.Code, "mensagem", ctrl.Message)
		}
		return
	}
	if event == nil {
		return // tipo de mensagem desconhecido: ignorado por compatibilidade futura
	}

	w.metrics.events.Add(1)
	w.metrics.observeLatency(event.Latency())

	payload, err := event.MarshalRecord()
	if err != nil {
		w.metrics.malformed.Add(1)
		return
	}

	// Ponto de entrega para a Fase 2/3. Em DRY_RUN isto imprime no console; com
	// KINESIS_STREAM_NAME configurado, entra no batcher do PutRecords. O laço
	// de leitura não sabe (nem precisa saber) qual dos dois está ativo.
	if err := w.producer.Publish(ctx, kinesis.Record{
		PartitionKey: event.PartitionKey(),
		Data:         payload,
	}); err != nil {
		if errors.Is(err, kinesis.ErrBufferFull) {
			w.metrics.dropped.Add(1)
			return
		}
		w.log.Warn("falha ao publicar", "erro", err, "simbolo", event.Symbol)
	}
}

// ---------------------------------------------------------------------------
// Utilidades
// ---------------------------------------------------------------------------

// splitFrames fatia o array JSON da Alpaca sem decodificar cada elemento.
func splitFrames(payload []byte) ([]json.RawMessage, error) {
	var frames []json.RawMessage
	if err := json.Unmarshal(payload, &frames); err != nil {
		// Alguns provedores enviam objeto único fora de array.
		var single json.RawMessage
		if err2 := json.Unmarshal(payload, &single); err2 == nil {
			return []json.RawMessage{single}, nil
		}
		return nil, err
	}
	return frames, nil
}

// peekSymbol extrai só o campo "S" para decidir a lane, sem pagar o custo da
// decodificação completa na goroutine crítica de leitura.
func peekSymbol(raw json.RawMessage) string {
	var probe struct {
		S string `json:"S"`
	}
	_ = json.Unmarshal(raw, &probe)
	return probe.S
}

func laneFor(symbol string, n int) int {
	if symbol == "" || n <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(symbol))
	return int(h.Sum32() % uint32(n))
}

// shardSymbols divide o universo de tickers entre conexões.
func shardSymbols(symbols []string, perConn int) [][]string {
	if perConn <= 0 || len(symbols) <= perConn {
		return [][]string{symbols}
	}
	var out [][]string
	for i := 0; i < len(symbols); i += perConn {
		end := min(i+perConn, len(symbols))
		out = append(out, symbols[i:end])
	}
	return out
}

// classifyProviderError separa o que adianta repetir do que não adianta.
func classifyProviderError(c *market.Control) error {
	err := fmt.Errorf("provedor retornou erro %d: %s", c.Code, c.Message)
	switch c.Code {
	case 401, 402, 403, 404: // não autenticado, credencial inválida, auth timeout
		return fatalError{err}
	case 406: // limite de conexões simultâneas atingido
		return fmt.Errorf("limite de conexões da conta atingido: %w", err)
	default:
		return err
	}
}

// newProducer escolhe o destino conforme DRY_RUN.
func newProducer(ctx context.Context, cfg appcfg.Ingester, log *slog.Logger) (kinesis.Producer, error) {
	if cfg.DryRun {
		log.Warn("DRY_RUN ativo: eventos vão para o console, não para o Kinesis")
		return kinesis.NewStdoutProducer(os.Stdout), nil
	}

	awsCfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(cfg.AWSRegion))
	if err != nil {
		return nil, fmt.Errorf("credenciais AWS: %w", err)
	}
	return kinesis.NewStreamProducer(awskinesis.NewFromConfig(awsCfg), kinesis.StreamConfig{
		StreamName:    cfg.KinesisStream,
		BufferSize:    cfg.BufferSize,
		FlushInterval: cfg.FlushInterval,
		Logger:        log,
	}), nil
}

func destinationLabel(cfg appcfg.Ingester) string {
	if cfg.DryRun {
		return "stdout (dry-run)"
	}
	return "kinesis:" + cfg.KinesisStream
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	// JSON estruturado: o CloudWatch Logs Insights consulta os campos
	// diretamente, sem regex sobre texto livre (Fase 5).
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}

// ---------------------------------------------------------------------------
// Métricas e health check
// ---------------------------------------------------------------------------

// droppedFrames conta descartes no despacho (antes da decodificação).
var droppedFrames atomic.Uint64

type metrics struct {
	messages    atomic.Uint64
	events      atomic.Uint64
	dropped     atomic.Uint64
	malformed   atomic.Uint64
	reconnects  atomic.Uint64
	connected   atomic.Int64
	lastMessage atomic.Int64 // UnixNano
	latencySum  atomic.Int64
	latencyMax  atomic.Int64
	latencyN    atomic.Int64
}

func (m *metrics) observeLatency(d time.Duration) {
	m.latencySum.Add(int64(d))
	m.latencyN.Add(1)
	for {
		cur := m.latencyMax.Load()
		if int64(d) <= cur || m.latencyMax.CompareAndSwap(cur, int64(d)) {
			return
		}
	}
}

// snapshot lê e zera os acumuladores de latência da janela.
func (m *metrics) snapshot() (avg, max time.Duration) {
	n := m.latencyN.Swap(0)
	sum := m.latencySum.Swap(0)
	max = time.Duration(m.latencyMax.Swap(0))
	if n > 0 {
		avg = time.Duration(sum / n)
	}
	return avg, max
}

// reportMetrics emite as métricas em log estruturado. Um agente CloudWatch com
// metric filter converte estes campos em métricas e alarmes (Fase 5) sem
// custo de chamadas PutMetricData por evento.
func reportMetrics(ctx context.Context, interval time.Duration, m *metrics, p kinesis.Producer, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			avg, max := m.snapshot()
			s := p.Stats()
			log.Info("metrics",
				"conexoes_ativas", m.connected.Load(),
				"mensagens", m.messages.Load(),
				"eventos", m.events.Load(),
				"latencia_media_ms", avg.Milliseconds(),
				"latencia_max_ms", max.Milliseconds(),
				"descartados_buffer", m.dropped.Load(),
				"descartados_dispatch", droppedFrames.Load(),
				"malformados", m.malformed.Load(),
				"reconexoes", m.reconnects.Load(),
				"kinesis_entregues", s.Delivered,
				"kinesis_retentativas", s.Retried,
				"kinesis_perdidos", s.Failed,
				"buffer_ocupacao", s.BufferSize,
			)
		}
	}
}

// serveHealth expõe o endpoint consultado pelo health check do ALB/ECS.
//
// O critério não é "o processo está vivo", e sim "estamos recebendo dados": um
// worker conectado porém mudo é inútil, e o ECS deve substituí-lo.
func serveHealth(ctx context.Context, cfg appcfg.Ingester, m *metrics, p kinesis.Producer, log *slog.Logger) {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		last := m.lastMessage.Load()
		silent := last > 0 && time.Since(time.Unix(0, last)) > cfg.ReadTimeout
		degraded := m.connected.Load() == 0 || silent

		w.Header().Set("Content-Type", "application/json")
		if degraded {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":          map[bool]string{true: "degraded", false: "ok"}[degraded],
			"conexoes_ativas": m.connected.Load(),
			"eventos":         m.events.Load(),
			"buffer":          p.Stats().BufferSize,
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
