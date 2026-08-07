package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/pubsub"
)

// servidorDeTeste sobe o gateway completo — upgrade, readPump, writePump e
// fan-out — sobre um barramento em memória.
//
// Os testes unitários exercitam o hub chamando seus métodos direto; nada
// cobria o caminho que o cliente real percorre. Este arranjo cobre.
func servidorDeTeste(t *testing.T, ajustes ...func(*appcfg.Gateway)) (*httptest.Server, *pubsub.Memory, *hub, func()) {
	t.Helper()

	cfg := appcfg.Gateway{
		MaxSymbolsPerClient: 10,
		ClientBuffer:        16,
		PingInterval:        200 * time.Millisecond,
		ReadTimeout:         5 * time.Second,
		WriteTimeout:        time.Second,
		MetricsInt:          time.Minute,
		AllowOrigins:        []string{"*"},
	}
	for _, a := range ajustes {
		a(&cfg)
	}

	bus := pubsub.NewMemory()
	h := newHub(bus.NewSubscriber(64), cfg, descartaLog())

	ctx, cancel := context.WithCancel(context.Background())
	go h.run(ctx)

	srv := httptest.NewServer(http.HandlerFunc(h.handleWS))

	return srv, bus, h, func() {
		cancel()
		srv.Close()
	}
}

func conectar(t *testing.T, srv *httptest.Server, query string) *websocket.Conn {
	t.Helper()

	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/stream"
	if query != "" {
		url += "?" + query
	}

	conn, resp, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
			resp.Body.Close()
		}
		t.Fatalf("conexao falhou (HTTP %d): %v", status, err)
	}
	return conn
}

func lerResposta(t *testing.T, conn *websocket.Conn) reply {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))

	var r reply
	if err := conn.ReadJSON(&r); err != nil {
		t.Fatalf("leitura da resposta: %v", err)
	}
	return r
}

// O caminho completo do cliente: conectar, assinar e receber o que a Fase 3
// publicou.
func TestFluxoCompletoDoCliente(t *testing.T) {
	srv, bus, _, fechar := servidorDeTeste(t)
	defer fechar()

	conn := conectar(t, srv, "")
	defer conn.Close()

	if err := conn.WriteJSON(command{Action: "subscribe", Symbols: []string{"aapl", "MSFT"}}); err != nil {
		t.Fatalf("envio do subscribe: %v", err)
	}

	r := lerResposta(t, conn)
	if r.Type != "subscribed" {
		t.Fatalf("resposta=%q, esperava subscribed", r.Type)
	}
	if len(r.Symbols) != 2 {
		t.Errorf("simbolos confirmados=%v, esperava 2 normalizados", r.Symbols)
	}

	// A Fase 3 publica; o cliente precisa receber. A publicacao se repete
	// porque o registro no barramento acontece fora do fluxo do handshake.
	msg, err := pubsub.NewMessage(pubsub.TypeTrade, "AAPL", time.Now(),
		map[string]any{"price": 195.55, "size": 100})
	if err != nil {
		t.Fatalf("NewMessage: %v", err)
	}

	for i := 0; i < 30; i++ {
		_ = bus.Publish(context.Background(), msg)

		_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		var recebida pubsub.Message
		if err := conn.ReadJSON(&recebida); err != nil {
			continue
		}

		if recebida.Symbol != "AAPL" || recebida.Type != pubsub.TypeTrade {
			t.Fatalf("mensagem inesperada: %+v", recebida)
		}
		var payload map[string]any
		if err := json.Unmarshal(recebida.Data, &payload); err != nil {
			t.Fatalf("payload invalido: %v", err)
		}
		if payload["price"] != 195.55 {
			t.Errorf("preco=%v, esperava 195.55", payload["price"])
		}
		return
	}

	t.Fatal("o cliente nao recebeu a mensagem publicada")
}

func TestUnsubscribeInterrompeAEntrega(t *testing.T) {
	srv, bus, _, fechar := servidorDeTeste(t)
	defer fechar()

	conn := conectar(t, srv, "")
	defer conn.Close()

	_ = conn.WriteJSON(command{Action: "subscribe", Symbols: []string{"AAPL"}})
	if r := lerResposta(t, conn); r.Type != "subscribed" {
		t.Fatalf("resposta=%q", r.Type)
	}

	_ = conn.WriteJSON(command{Action: "unsubscribe", Symbols: []string{"AAPL"}})
	if r := lerResposta(t, conn); r.Type != "unsubscribed" {
		t.Fatalf("resposta=%q, esperava unsubscribed", r.Type)
	}

	msg, _ := pubsub.NewMessage(pubsub.TypeTrade, "AAPL", time.Now(), map[string]int{"n": 1})
	_ = bus.Publish(context.Background(), msg)

	_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	var recebida pubsub.Message
	if err := conn.ReadJSON(&recebida); err == nil {
		t.Errorf("recebeu apos cancelar a assinatura: %+v", recebida)
	}
}

func TestPingPongDoProtocolo(t *testing.T) {
	srv, _, _, fechar := servidorDeTeste(t)
	defer fechar()

	conn := conectar(t, srv, "")
	defer conn.Close()

	_ = conn.WriteJSON(command{Action: "ping"})
	if r := lerResposta(t, conn); r.Type != "pong" {
		t.Errorf("resposta=%q, esperava pong", r.Type)
	}
}

// Comando malformado nao pode derrubar a conexao: o cliente recebe o erro e
// continua conectado.
func TestComandoInvalidoNaoDerrubaAConexao(t *testing.T) {
	srv, _, _, fechar := servidorDeTeste(t)
	defer fechar()

	conn := conectar(t, srv, "")
	defer conn.Close()

	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{isso nao e json`)); err != nil {
		t.Fatalf("envio: %v", err)
	}
	if r := lerResposta(t, conn); r.Type != "error" {
		t.Fatalf("resposta=%q, esperava error", r.Type)
	}

	_ = conn.WriteJSON(command{Action: "acao-inexistente"})
	if r := lerResposta(t, conn); r.Type != "error" {
		t.Fatalf("resposta=%q, esperava error", r.Type)
	}

	// A conexao sobrevive e continua funcional.
	_ = conn.WriteJSON(command{Action: "ping"})
	if r := lerResposta(t, conn); r.Type != "pong" {
		t.Errorf("conexao inutilizada apos comandos invalidos: %q", r.Type)
	}
}

func TestSimbolosInvalidosSaoRejeitadosSemDerrubar(t *testing.T) {
	srv, _, _, fechar := servidorDeTeste(t)
	defer fechar()

	conn := conectar(t, srv, "")
	defer conn.Close()

	_ = conn.WriteJSON(command{Action: "subscribe", Symbols: []string{"AAPL", "'; DROP TABLE--", "1X"}})

	r := lerResposta(t, conn)
	if len(r.Symbols) != 1 || r.Symbols[0] != "AAPL" {
		t.Errorf("aceitos=%v, esperava apenas AAPL", r.Symbols)
	}
	if len(r.Rejected) != 2 {
		t.Errorf("rejeitados=%v, esperava 2", r.Rejected)
	}
}

// Sem o token configurado o handshake e recusado antes do upgrade.
func TestHandshakeExigeToken(t *testing.T) {
	srv, _, _, fechar := servidorDeTeste(t, func(c *appcfg.Gateway) { c.AuthToken = "segredo" })
	defer fechar()

	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/stream"
	_, resp, err := websocket.DefaultDialer.Dial(url, nil)
	if err == nil {
		t.Fatal("conexao sem token deveria ser recusada")
	}
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("status=%v, esperava 401", resp)
	}
	if resp != nil {
		resp.Body.Close()
	}

	// Com o token correto, conecta normalmente.
	conn := conectar(t, srv, "token=segredo")
	defer conn.Close()

	_ = conn.WriteJSON(command{Action: "ping"})
	if r := lerResposta(t, conn); r.Type != "pong" {
		t.Errorf("resposta=%q", r.Type)
	}
}

// Origem nao autorizada e barrada no upgrade (protecao contra CSWSH).
func TestOrigemNaoAutorizadaEhBarrada(t *testing.T) {
	srv, _, _, fechar := servidorDeTeste(t, func(c *appcfg.Gateway) {
		c.AllowOrigins = []string{"https://app.example.com"}
	})
	defer fechar()

	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/stream"

	cabecalho := http.Header{}
	cabecalho.Set("Origin", "https://site-malicioso.example")

	_, resp, err := websocket.DefaultDialer.Dial(url, cabecalho)
	if err == nil {
		t.Fatal("origem nao autorizada deveria ser recusada")
	}
	if resp != nil {
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("status=%d, esperava 403", resp.StatusCode)
		}
		resp.Body.Close()
	}
}

// Desconexao do cliente precisa liberar as assinaturas: caso contrario a
// instancia seguiria recebendo do Redis um ticker que ninguem acompanha.
func TestDesconexaoLiberaAsAssinaturas(t *testing.T) {
	srv, _, h, fechar := servidorDeTeste(t)
	defer fechar()

	conn := conectar(t, srv, "")
	_ = conn.WriteJSON(command{Action: "subscribe", Symbols: []string{"AAPL"}})
	if r := lerResposta(t, conn); r.Type != "subscribed" {
		t.Fatalf("resposta=%q", r.Type)
	}

	estado := func() (int, int) {
		h.mu.RLock()
		defer h.mu.RUnlock()
		return len(h.clients), len(h.bySymbol)
	}

	if c, s := estado(); c != 1 || s != 1 {
		t.Fatalf("estado apos assinar: clientes=%d simbolos=%d", c, s)
	}

	conn.Close()

	// A limpeza roda na goroutine do handler, depois que o readPump falha.
	limite := time.Now().Add(3 * time.Second)
	for time.Now().Before(limite) {
		if c, s := estado(); c == 0 && s == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	c, s := estado()
	t.Errorf("desconexao nao limpou o estado: clientes=%d simbolos=%d", c, s)
}
