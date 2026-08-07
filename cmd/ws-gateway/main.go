// Command ws-gateway é o servidor WebSocket da Fase 4.
//
// Empurra aos clientes o resultado da Fase 3 no instante em que ele é
// calculado. Não consulta banco e não calcula nada: apenas assina o Redis
// Pub/Sub e faz fan-out.
//
// Por que servidor próprio e não API Gateway WebSocket: o API Gateway cobra
// por mensagem entregue E por minuto de conexão. Um cliente acompanhando 50
// tickers durante o pregão inteiro geraria milhões de mensagens por sessão. Um
// processo Go atrás do ALB entrega o mesmo com custo previsível, e o ALB já
// faz o upgrade de protocolo nativamente.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/market"
	"github.com/jonhjinkins/quotestream/internal/pubsub"
)

func main() {
	cfg, cfgErr := appcfg.LoadGateway()
	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	if cfgErr != nil {
		logger.Error("configuração inválida", "erro", cfgErr)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	bus, sub, err := newBus(ctx, cfg, logger)
	if err != nil {
		logger.Error("barramento de tempo real", "erro", err)
		os.Exit(1)
	}

	h := newHub(sub, cfg, logger)
	go h.run(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/stream", h.handleWS)
	mux.HandleFunc("/healthz", h.handleHealth)

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		// Avisa os clientes antes de fechar: quem recebe "reconnect" reabre a
		// conexão em outra instância na hora, em vez de descobrir a queda por
		// timeout e ficar segundos sem dados durante um deploy.
		h.broadcastShutdown()

		shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		_ = sub.Close()
		_ = bus.Close()
	}()

	go h.reportMetrics(ctx)

	logger.Info("ws-gateway ouvindo",
		"endereco", cfg.ListenAddr, "tempo_real", busLabel(cfg),
		"max_simbolos_por_cliente", cfg.MaxSymbolsPerClient)

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("servidor encerrou com erro", "erro", err)
		os.Exit(1)
	}
}

// ---------------------------------------------------------------------------
// Protocolo
// ---------------------------------------------------------------------------

// command é o que o cliente envia.
type command struct {
	Action  string   `json:"action"` // subscribe | unsubscribe | ping
	Symbols []string `json:"symbols,omitempty"`
}

// reply é o que o servidor envia fora do fluxo de dados de mercado.
type reply struct {
	Type     string   `json:"type"`
	Symbols  []string `json:"symbols,omitempty"`
	Rejected []string `json:"rejected,omitempty"`
	Message  string   `json:"message,omitempty"`
}

// ---------------------------------------------------------------------------
// Hub
// ---------------------------------------------------------------------------

type hub struct {
	cfg appcfg.Gateway
	sub pubsub.Subscriber
	log *slog.Logger
	up  websocket.Upgrader

	mu       sync.RWMutex
	clients  map[*client]struct{}
	bySymbol map[string]map[*client]struct{}

	entregues, descartados, conexoes, derrubados atomic.Uint64
}

func newHub(sub pubsub.Subscriber, cfg appcfg.Gateway, log *slog.Logger) *hub {
	return &hub{
		cfg:      cfg,
		sub:      sub,
		log:      log,
		up:       newUpgrader(cfg),
		clients:  map[*client]struct{}{},
		bySymbol: map[string]map[*client]struct{}{},
	}
}

// run distribui as mensagens do barramento aos clientes interessados.
func (h *hub) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-h.sub.Messages():
			if !ok {
				return
			}
			h.fanout(msg)
		}
	}
}

func (h *hub) fanout(msg pubsub.Message) {
	payload, err := json.Marshal(msg)
	if err != nil {
		return
	}

	h.mu.RLock()
	destinos := make([]*client, 0, len(h.bySymbol[msg.Symbol]))
	for c := range h.bySymbol[msg.Symbol] {
		destinos = append(destinos, c)
	}
	h.mu.RUnlock()

	// A serialização acontece uma vez e o mesmo buffer vai para todos: com
	// milhares de clientes no mesmo ticker, serializar por destino seria o
	// gargalo do processo.
	for _, c := range destinos {
		if c.trySend(payload) {
			h.entregues.Add(1)
		} else {
			h.descartados.Add(1)
		}
	}
}

// subscribe assina símbolos para um cliente, assinando no Redis apenas o que
// ainda não é acompanhado por nenhum outro cliente desta instância.
func (h *hub) subscribe(ctx context.Context, c *client, symbols []string) ([]string, []string) {
	validos, invalidos := market.ValidateSymbols(symbols)

	h.mu.Lock()
	var novos, aceitos []string
	for _, s := range validos {
		if c.has(s) {
			continue
		}
		if c.count() >= h.cfg.MaxSymbolsPerClient {
			invalidos = append(invalidos, s)
			continue
		}
		if len(h.bySymbol[s]) == 0 {
			h.bySymbol[s] = map[*client]struct{}{}
			novos = append(novos, s)
		}
		h.bySymbol[s][c] = struct{}{}
		c.add(s)
		aceitos = append(aceitos, s)
	}
	h.mu.Unlock()

	if len(novos) > 0 {
		if err := h.sub.Subscribe(ctx, novos...); err != nil {
			h.log.Warn("assinatura no barramento falhou", "erro", err, "simbolos", novos)
		}
	}
	return aceitos, invalidos
}

func (h *hub) unsubscribe(ctx context.Context, c *client, symbols []string) []string {
	h.mu.Lock()
	var orfaos, removidos []string
	for _, s := range symbols {
		s, err := market.ValidateSymbol(s)
		if err != nil {
			continue
		}
		if _, ok := h.bySymbol[s][c]; !ok {
			continue
		}
		delete(h.bySymbol[s], c)
		c.remove(s)
		removidos = append(removidos, s)

		// Último interessado saiu: cancela a assinatura no Redis para não
		// receber tráfego que ninguém consome.
		if len(h.bySymbol[s]) == 0 {
			delete(h.bySymbol, s)
			orfaos = append(orfaos, s)
		}
	}
	h.mu.Unlock()

	if len(orfaos) > 0 {
		if err := h.sub.Unsubscribe(ctx, orfaos...); err != nil {
			h.log.Warn("cancelamento de assinatura falhou", "erro", err)
		}
	}
	return removidos
}

func (h *hub) add(c *client) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
	h.conexoes.Add(1)
}

func (h *hub) remove(ctx context.Context, c *client) {
	h.unsubscribe(ctx, c, c.list())

	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
}

func (h *hub) broadcastShutdown() {
	payload, _ := json.Marshal(reply{Type: "reconnect", Message: "instância encerrando; reconecte"})

	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.clients {
		c.trySend(payload)
	}
}

// ---------------------------------------------------------------------------
// Cliente
// ---------------------------------------------------------------------------

type client struct {
	conn *websocket.Conn

	// send NUNCA é fechado. Fechá-lo do lado do remetente abriria uma corrida
	// clássica: uma goroutine de fan-out detecta o buffer cheio e fecha o canal
	// enquanto outra já está dentro do `chansend` — "send on closed channel"
	// entra em pânico e derruba o processo inteiro, junto com todos os demais
	// clientes. O encerramento é sinalizado por `done`, que só é fechado uma
	// vez e nunca recebe escrita.
	send chan []byte
	done chan struct{}

	mu      sync.RWMutex
	symbols map[string]struct{}

	closeOnce sync.Once
	closed    atomic.Bool
	motivo    atomic.Value // string
}

func newClient(conn *websocket.Conn, buffer int) *client {
	return &client{
		conn:    conn,
		send:    make(chan []byte, buffer),
		done:    make(chan struct{}),
		symbols: map[string]struct{}{},
	}
}

// trySend nunca bloqueia.
//
// Se o buffer do cliente encheu, ele não está consumindo na velocidade do
// mercado. Derrubá-lo é deliberado: manter a conexão degradaria o fan-out para
// todos os outros, e um cliente que reconecta consegue pedir o histórico que
// perdeu pela API REST.
func (c *client) trySend(payload []byte) bool {
	select {
	case <-c.done:
		return false
	default:
	}

	select {
	case c.send <- payload:
		return true
	case <-c.done:
		return false
	default:
		c.motivo.Store("cliente lento: buffer de envio saturado")
		c.close()
		return false
	}
}

func (c *client) close() {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		close(c.done)
	})
}

func (c *client) has(s string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.symbols[s]
	return ok
}

func (c *client) count() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.symbols)
}

func (c *client) add(s string) {
	c.mu.Lock()
	c.symbols[s] = struct{}{}
	c.mu.Unlock()
}

func (c *client) remove(s string) {
	c.mu.Lock()
	delete(c.symbols, s)
	c.mu.Unlock()
}

func (c *client) list() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.symbols))
	for s := range c.symbols {
		out = append(out, s)
	}
	return out
}

// ---------------------------------------------------------------------------
// HTTP / WebSocket
// ---------------------------------------------------------------------------

func newUpgrader(cfg appcfg.Gateway) websocket.Upgrader {
	permitidas := map[string]bool{}
	livre := false
	for _, o := range cfg.AllowOrigins {
		if o == "*" {
			livre = true
		}
		permitidas[o] = true
	}

	return websocket.Upgrader{
		ReadBufferSize:    4096,
		WriteBufferSize:   4096,
		EnableCompression: true,
		CheckOrigin: func(r *http.Request) bool {
			if livre {
				return true
			}
			// Sem verificação de origem, qualquer site poderia abrir uma
			// conexão autenticada pelo cookie do usuário (CSWSH).
			return permitidas[r.Header.Get("Origin")]
		},
	}
}

func (h *hub) handleWS(w http.ResponseWriter, r *http.Request) {
	if !h.autorizado(r) {
		http.Error(w, "não autorizado", http.StatusUnauthorized)
		return
	}

	conn, err := h.up.Upgrade(w, r, nil)
	if err != nil {
		return // o Upgrade já respondeu ao cliente
	}

	c := newClient(conn, h.cfg.ClientBuffer)
	h.add(c)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); h.writePump(c) }()

	h.readPump(ctx, c)

	c.close()
	_ = conn.Close()
	wg.Wait()

	// Contexto próprio: r.Context() já morreu quando chegamos aqui, e a
	// limpeza precisa conseguir falar com o Redis.
	limpeza, cancelLimpeza := context.WithTimeout(context.Background(), 5*time.Second)
	h.remove(limpeza, c)
	cancelLimpeza()
}

// autorizado aplica um token compartilhado, quando configurado.
//
// Em produção a autenticação forte é do API Gateway/ALB; este token é a
// segunda camada, para impedir que o serviço fique aberto caso a regra da
// borda seja removida por engano.
func (h *hub) autorizado(r *http.Request) bool {
	if h.cfg.AuthToken == "" {
		return true
	}
	if t := r.URL.Query().Get("token"); t == h.cfg.AuthToken {
		return true
	}
	return r.Header.Get("Authorization") == "Bearer "+h.cfg.AuthToken
}

func (h *hub) readPump(ctx context.Context, c *client) {
	c.conn.SetReadLimit(16 << 10)
	renovar := func() { _ = c.conn.SetReadDeadline(time.Now().Add(h.cfg.ReadTimeout)) }
	renovar()
	c.conn.SetPongHandler(func(string) error { renovar(); return nil })

	for {
		_, payload, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		renovar()

		var cmd command
		if err := json.Unmarshal(payload, &cmd); err != nil {
			h.send(c, reply{Type: "error", Message: "comando inválido: JSON malformado"})
			continue
		}

		switch cmd.Action {
		case "subscribe":
			aceitos, rejeitados := h.subscribe(ctx, c, cmd.Symbols)
			h.send(c, reply{Type: "subscribed", Symbols: aceitos, Rejected: rejeitados})

		case "unsubscribe":
			h.send(c, reply{Type: "unsubscribed", Symbols: h.unsubscribe(ctx, c, cmd.Symbols)})

		case "ping":
			h.send(c, reply{Type: "pong"})

		default:
			h.send(c, reply{Type: "error", Message: "ação desconhecida: " + cmd.Action})
		}
	}
}

func (h *hub) writePump(c *client) {
	ticker := time.NewTicker(h.cfg.PingInterval)
	defer ticker.Stop()

	for {
		select {
		case payload := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(h.cfg.WriteTimeout))
			if err := c.conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}

		case <-c.done:
			// Drena o que já estava no buffer antes de fechar: são mensagens
			// que o cliente tem direito de receber.
			for {
				select {
				case payload := <-c.send:
					_ = c.conn.SetWriteDeadline(time.Now().Add(h.cfg.WriteTimeout))
					if err := c.conn.WriteMessage(websocket.TextMessage, payload); err != nil {
						return
					}
				default:
					h.enviarClose(c)
					return
				}
			}

		case <-ticker.C:
			if err := c.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)); err != nil {
				return
			}
		}
	}
}

// enviarClose informa ao cliente por que a conexão está sendo encerrada.
// Um cliente derrubado por lentidão precisa saber disso para ajustar o
// consumo, em vez de reconectar em loop com o mesmo problema.
func (h *hub) enviarClose(c *client) {
	motivo, _ := c.motivo.Load().(string)

	codigo, texto := websocket.CloseNormalClosure, ""
	if motivo != "" {
		h.derrubados.Add(1)
		codigo, texto = websocket.ClosePolicyViolation, motivo
	}

	_ = c.conn.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(codigo, texto),
		time.Now().Add(time.Second))
}

func (h *hub) send(c *client, r reply) {
	payload, err := json.Marshal(r)
	if err != nil {
		return
	}
	c.trySend(payload)
}

func (h *hub) handleHealth(w http.ResponseWriter, r *http.Request) {
	h.mu.RLock()
	clientes, simbolos := len(h.clients), len(h.bySymbol)
	h.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":    "ok",
		"clientes":  clientes,
		"simbolos":  simbolos,
		"entregues": h.entregues.Load(),
	})
}

func (h *hub) reportMetrics(ctx context.Context) {
	ticker := time.NewTicker(h.cfg.MetricsInt)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.mu.RLock()
			clientes, simbolos := len(h.clients), len(h.bySymbol)
			h.mu.RUnlock()

			h.log.Info("metrics",
				"clientes", clientes,
				"simbolos_assinados", simbolos,
				"mensagens_entregues", h.entregues.Load(),
				"mensagens_descartadas", h.descartados.Load(),
				"conexoes_totais", h.conexoes.Load(),
				"clientes_derrubados", h.derrubados.Load(),
			)
		}
	}
}

// ---------------------------------------------------------------------------
// Infraestrutura
// ---------------------------------------------------------------------------

func busLabel(cfg appcfg.Gateway) string {
	if cfg.RedisAddr == "" {
		return "em memória (sem REDIS_ADDR)"
	}
	return "redis:" + cfg.RedisAddr
}

// newBus devolve o barramento e um assinante. Sem REDIS_ADDR o gateway sobe em
// modo local — útil para desenvolver o front-end sem infraestrutura, ainda que
// sem receber dados do aggregator.
func newBus(ctx context.Context, cfg appcfg.Gateway, log *slog.Logger) (interface{ Close() error }, pubsub.Subscriber, error) {
	if cfg.RedisAddr == "" {
		log.Warn("REDIS_ADDR não configurado: nenhum dado do aggregator será recebido")
		mem := pubsub.NewMemory()
		return mem, mem.NewSubscriber(cfg.ClientBuffer), nil
	}

	bus := pubsub.NewRedis(pubsub.RedisConfig{Addr: cfg.RedisAddr, Password: cfg.RedisPass, Logger: log})
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := bus.Ping(pingCtx); err != nil {
		return nil, nil, err
	}
	return bus, bus.NewSubscriber(ctx, 0), nil
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}
