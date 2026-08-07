package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/pubsub"
)

// fakeSub registra as assinaturas feitas no barramento, para provar que o hub
// só assina o que ninguém mais acompanha e cancela o que ficou órfão.
type fakeSub struct {
	mu       sync.Mutex
	assinou  []string
	cancelou []string
	ch       chan pubsub.Message
}

func newFakeSub() *fakeSub { return &fakeSub{ch: make(chan pubsub.Message, 16)} }

func (f *fakeSub) Subscribe(_ context.Context, symbols ...string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.assinou = append(f.assinou, symbols...)
	return nil
}

func (f *fakeSub) Unsubscribe(_ context.Context, symbols ...string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelou = append(f.cancelou, symbols...)
	return nil
}

func (f *fakeSub) Messages() <-chan pubsub.Message { return f.ch }
func (f *fakeSub) Close() error                    { close(f.ch); return nil }

func (f *fakeSub) snapshot() (assinou, cancelou []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.assinou), slices.Clone(f.cancelou)
}

func testHub(t *testing.T, ajustes ...func(*appcfg.Gateway)) (*hub, *fakeSub) {
	t.Helper()
	cfg := appcfg.Gateway{
		MaxSymbolsPerClient: 5,
		ClientBuffer:        4,
		PingInterval:        time.Second,
		ReadTimeout:         2 * time.Second,
		WriteTimeout:        time.Second,
		MetricsInt:          time.Minute,
		AllowOrigins:        []string{"*"},
	}
	for _, a := range ajustes {
		a(&cfg)
	}
	sub := newFakeSub()
	return newHub(sub, cfg, slog.New(slog.NewTextHandler(io.Discard, nil))), sub
}

// Assinar o mesmo ticker duas vezes no Redis desperdiçaria banda e entregaria
// a mensagem duplicada aos clientes.
func TestAssinaturaNoBarramentoAcontereUmaVezPorSimbolo(t *testing.T) {
	h, sub := testHub(t)
	ctx := context.Background()

	c1, c2 := newClient(nil, 4), newClient(nil, 4)
	h.add(c1)
	h.add(c2)

	h.subscribe(ctx, c1, []string{"AAPL", "MSFT"})
	h.subscribe(ctx, c2, []string{"AAPL"}) // já acompanhado por c1

	assinou, _ := sub.snapshot()
	if len(assinou) != 2 {
		t.Fatalf("assinaturas no barramento=%v, esperava apenas AAPL e MSFT", assinou)
	}

	// Só quando o último interessado sai é que a assinatura é cancelada.
	h.unsubscribe(ctx, c1, []string{"AAPL"})
	_, cancelou := sub.snapshot()
	if len(cancelou) != 0 {
		t.Errorf("cancelou com c2 ainda interessado: %v", cancelou)
	}

	h.unsubscribe(ctx, c2, []string{"AAPL"})
	_, cancelou = sub.snapshot()
	if len(cancelou) != 1 || cancelou[0] != "AAPL" {
		t.Errorf("cancelamento incorreto: %v", cancelou)
	}
}

func TestSubscribeValidaSimbolos(t *testing.T) {
	h, _ := testHub(t)

	aceitos, rejeitados := h.subscribe(context.Background(), newClient(nil, 4),
		[]string{"aapl", "MSFT", "'; DROP TABLE--", "", "TOOLONGSYMBOLNAMEHERE"})

	if !slices.Equal(aceitos, []string{"AAPL", "MSFT"}) {
		t.Errorf("aceitos=%v, esperava [AAPL MSFT]", aceitos)
	}
	if len(rejeitados) != 3 {
		t.Errorf("rejeitados=%v, esperava 3", rejeitados)
	}
}

// Um cliente pedindo o mercado inteiro consumiria memória e banda de todos os
// outros.
func TestTetoDeSimbolosPorCliente(t *testing.T) {
	h, _ := testHub(t, func(c *appcfg.Gateway) { c.MaxSymbolsPerClient = 3 })

	c := newClient(nil, 4)
	aceitos, rejeitados := h.subscribe(context.Background(), c,
		[]string{"AAPL", "MSFT", "NVDA", "TSLA", "AMZN"})

	if len(aceitos) != 3 {
		t.Errorf("aceitos=%v, esperava 3 (o teto)", aceitos)
	}
	if len(rejeitados) != 2 {
		t.Errorf("rejeitados=%v, esperava 2", rejeitados)
	}
	if c.count() != 3 {
		t.Errorf("cliente ficou com %d símbolos", c.count())
	}
}

func TestFanoutEntregaSomenteAosInteressados(t *testing.T) {
	h, _ := testHub(t)
	ctx := context.Background()

	cAAPL, cMSFT := newClient(nil, 4), newClient(nil, 4)
	h.add(cAAPL)
	h.add(cMSFT)
	h.subscribe(ctx, cAAPL, []string{"AAPL"})
	h.subscribe(ctx, cMSFT, []string{"MSFT"})

	msg, err := pubsub.NewMessage(pubsub.TypeTrade, "AAPL", time.Now(), map[string]float64{"price": 195.5})
	if err != nil {
		t.Fatalf("NewMessage: %v", err)
	}
	h.fanout(msg)

	select {
	case payload := <-cAAPL.send:
		var recebida pubsub.Message
		if err := json.Unmarshal(payload, &recebida); err != nil {
			t.Fatalf("payload inválido: %v", err)
		}
		if recebida.Symbol != "AAPL" || recebida.Type != pubsub.TypeTrade {
			t.Errorf("mensagem incorreta: %+v", recebida)
		}
	default:
		t.Fatal("assinante de AAPL não recebeu a mensagem")
	}

	select {
	case <-cMSFT.send:
		t.Error("assinante de MSFT recebeu mensagem de AAPL")
	default:
	}
}

// Cliente que não consome na velocidade do mercado é derrubado de propósito:
// mantê-lo degradaria o fan-out para todos os outros.
func TestClienteLentoEhDerrubado(t *testing.T) {
	h, _ := testHub(t, func(c *appcfg.Gateway) { c.ClientBuffer = 2 })
	ctx := context.Background()

	c := newClient(nil, 2)
	h.add(c)
	h.subscribe(ctx, c, []string{"AAPL"})

	msg, _ := pubsub.NewMessage(pubsub.TypeTrade, "AAPL", time.Now(), map[string]float64{"price": 1})
	for i := 0; i < 10; i++ {
		h.fanout(msg)
	}

	if !c.closed.Load() {
		t.Fatal("cliente saturado deveria ter sido fechado")
	}
	if motivo, _ := c.motivo.Load().(string); motivo == "" {
		t.Error("motivo do fechamento não foi registrado para o frame de close")
	}
	if h.descartados.Load() == 0 {
		t.Error("descartes não foram contabilizados")
	}

	// Depois de fechado, novas tentativas não podem entrar em pânico com envio
	// para canal fechado.
	if c.trySend([]byte("x")) {
		t.Error("cliente fechado aceitou nova mensagem")
	}
}

// Desconexão precisa liberar as assinaturas: caso contrário a instância
// continuaria recebendo do Redis um ticker que ninguém acompanha.
func TestRemoveLiberaTodasAsAssinaturas(t *testing.T) {
	h, sub := testHub(t)
	ctx := context.Background()

	c := newClient(nil, 4)
	h.add(c)
	h.subscribe(ctx, c, []string{"AAPL", "MSFT", "NVDA"})

	h.remove(ctx, c)

	_, cancelou := sub.snapshot()
	if len(cancelou) != 3 {
		t.Errorf("cancelamentos=%v, esperava os 3 símbolos", cancelou)
	}

	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.bySymbol) != 0 {
		t.Errorf("índice por símbolo ficou com resíduo: %v", h.bySymbol)
	}
	if len(h.clients) != 0 {
		t.Error("cliente não foi removido do hub")
	}
}

func TestSubscribeIdempotente(t *testing.T) {
	h, sub := testHub(t)
	ctx := context.Background()

	c := newClient(nil, 4)
	h.subscribe(ctx, c, []string{"AAPL"})
	aceitos, _ := h.subscribe(ctx, c, []string{"AAPL"})

	if len(aceitos) != 0 {
		t.Errorf("reassinatura devolveu %v, esperava vazio", aceitos)
	}
	if assinou, _ := sub.snapshot(); len(assinou) != 1 {
		t.Errorf("assinou duas vezes no barramento: %v", assinou)
	}
	if c.count() != 1 {
		t.Errorf("cliente contabilizou o símbolo duas vezes: %d", c.count())
	}
}

// Deploy: quem recebe "reconnect" reabre a conexão na hora, em vez de
// descobrir a queda por timeout.
func TestBroadcastShutdownAvisaTodosOsClientes(t *testing.T) {
	h, _ := testHub(t)

	c1, c2 := newClient(nil, 4), newClient(nil, 4)
	h.add(c1)
	h.add(c2)

	h.broadcastShutdown()

	for i, c := range []*client{c1, c2} {
		select {
		case payload := <-c.send:
			var r reply
			if err := json.Unmarshal(payload, &r); err != nil {
				t.Fatalf("cliente %d: payload inválido: %v", i, err)
			}
			if r.Type != "reconnect" {
				t.Errorf("cliente %d recebeu %q, esperava reconnect", i, r.Type)
			}
		default:
			t.Errorf("cliente %d não foi avisado do encerramento", i)
		}
	}
}

// Sem verificação de origem, qualquer site poderia abrir uma conexão
// autenticada pelo cookie do usuário (CSWSH).
func TestVerificacaoDeOrigem(t *testing.T) {
	up := newUpgrader(appcfg.Gateway{AllowOrigins: []string{"https://app.example.com"}})

	casos := map[string]bool{
		"https://app.example.com": true,
		"https://evil.example":    false,
		"":                        false,
	}
	for origem, esperado := range casos {
		r := requestComOrigem(origem)
		if got := up.CheckOrigin(r); got != esperado {
			t.Errorf("origem %q: permitido=%v, esperava %v", origem, got, esperado)
		}
	}

	livre := newUpgrader(appcfg.Gateway{AllowOrigins: []string{"*"}})
	if !livre.CheckOrigin(requestComOrigem("https://qualquer.coisa")) {
		t.Error("configuração '*' deveria permitir qualquer origem")
	}
}

func TestAutorizacaoPorToken(t *testing.T) {
	h, _ := testHub(t, func(c *appcfg.Gateway) { c.AuthToken = "segredo" })

	if h.autorizado(requestComOrigem("")) {
		t.Error("requisição sem token foi autorizada")
	}

	r := requestComOrigem("")
	r.Header.Set("Authorization", "Bearer segredo")
	if !h.autorizado(r) {
		t.Error("token válido no header foi rejeitado")
	}

	r = requestComOrigem("")
	r.URL.RawQuery = "token=segredo"
	if !h.autorizado(r) {
		t.Error("token válido na query foi rejeitado")
	}

	r = requestComOrigem("")
	r.Header.Set("Authorization", "Bearer errado")
	if h.autorizado(r) {
		t.Error("token inválido foi aceito")
	}

	// Sem token configurado, a autorização fica a cargo da borda (ALB/WAF).
	semToken, _ := testHub(t)
	if !semToken.autorizado(requestComOrigem("")) {
		t.Error("sem GATEWAY_TOKEN o acesso deveria ser liberado")
	}
}
