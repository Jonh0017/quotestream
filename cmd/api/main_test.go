package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/market"
	"github.com/jonhjinkins/quotestream/internal/ohlcv"
)

func TestParseTime(t *testing.T) {
	esperado := time.Date(2026, 8, 6, 14, 30, 0, 0, time.UTC)

	got, err := parseTime("2026-08-06T14:30:00Z")
	if err != nil || !got.Equal(esperado) {
		t.Errorf("RFC3339: got=%v err=%v", got, err)
	}

	// Bibliotecas de gráfico no front-end mandam epoch em milissegundos.
	got, err = parseTime(strconv.FormatInt(esperado.UnixMilli(), 10))
	if err != nil || !got.Equal(esperado) {
		t.Errorf("epoch ms: got=%v (esperado %v) err=%v", got, esperado, err)
	}

	for _, ruim := range []string{"ontem", "2026-13-45", ""} {
		if _, err := parseTime(ruim); err == nil {
			t.Errorf("valor inválido %q foi aceito", ruim)
		}
	}
}

func TestParseIntervalDuration(t *testing.T) {
	casos := map[string]time.Duration{
		"1m": time.Minute,
		"5m": 5 * time.Minute,
		"1h": time.Hour,
		"1d": 24 * time.Hour,
	}
	for in, want := range casos {
		got, err := parseIntervalDuration(in)
		if err != nil || got != want {
			t.Errorf("parseIntervalDuration(%q)=%v (err=%v), esperava %v", in, got, err, want)
		}
	}
	if _, err := parseIntervalDuration("banana"); err == nil {
		t.Error("intervalo inválido foi aceito")
	}
}

// O limite protege o Timestream, que cobra por byte varrido: o teto do serviço
// tem que vencer o que o cliente pedir.
func TestLimitRespeitaOTeto(t *testing.T) {
	s := &server{cfg: appcfg.API{MaxLimit: 1000}}

	casos := map[string]int{
		"":             500,  // padrão
		"limit=50":     50,   // dentro do teto
		"limit=999999": 1000, // acima do teto
		"limit=-1":     500,  // negativo cai no padrão
		"limit=abc":    500,  // inválido cai no padrão
	}
	for query, want := range casos {
		c, release := ctxCom(t, query)
		if got := s.limit(c, 500); got != want {
			t.Errorf("query %q: limite=%d, esperava %d", query, got, want)
		}
		release()
	}
}

// Sem `from`, a janela é proporcional ao que o cliente pediu — nunca "tudo".
func TestWindowSemFromEhProporcionalAoLimite(t *testing.T) {
	s := &server{cfg: appcfg.API{MaxLimit: 1000}}

	c, release := ctxCom(t, "limit=100")
	defer release()

	desde, ate, err := s.window(c, "1m")
	if err != nil {
		t.Fatalf("window: %v", err)
	}
	if janela := ate.Sub(desde); janela != 100*time.Minute {
		t.Errorf("janela=%v, esperava 100 minutos", janela)
	}
}

func TestWindowValidaOrdemDosParametros(t *testing.T) {
	s := &server{cfg: appcfg.API{MaxLimit: 1000}}

	c, release := ctxCom(t, "from=2026-08-06T15:00:00Z&to=2026-08-06T14:00:00Z")
	defer release()

	if _, _, err := s.window(c, "1m"); err == nil {
		t.Error("'from' posterior a 'to' deveria ser rejeitado")
	}

	c2, release2 := ctxCom(t, "from=ontem")
	defer release2()
	if _, _, err := s.window(c2, "1m"); err == nil {
		t.Error("'from' inválido deveria ser rejeitado")
	}
}

func TestTraduzErroSeparaClienteDeServidor(t *testing.T) {
	casos := []struct {
		nome   string
		err    error
		status int
	}{
		{"erro fiber preservado", fiber.NewError(fiber.StatusTeapot, "x"), fiber.StatusTeapot},
		{"símbolo inválido vira 400", fmt.Errorf("consulta: %w", market.ErrInvalidSymbol), fiber.StatusBadRequest},
		{"intervalo inválido vira 400", fmt.Errorf("consulta: %w", ohlcv.ErrInvalidInterval), fiber.StatusBadRequest},
		// A mensagem contém "inválida"; classificar por substring a trataria
		// como erro do cliente e esconderia uma falha real de infraestrutura.
		{"falha interna continua 500", errInterno{}, fiber.StatusInternalServerError},
	}

	for _, c := range casos {
		status := fiber.StatusInternalServerError
		var fe *fiber.Error
		if errors.As(traduzErro(c.err), &fe) {
			status = fe.Code
		}
		if status != c.status {
			t.Errorf("%s: status=%d, esperava %d", c.nome, status, c.status)
		}
	}
}

// Detalhe de erro interno não pode vazar ao cliente, mas o requestID precisa
// aparecer para permitir a correlação com o log.
func TestErrorHandlerNaoVazaDetalheInterno(t *testing.T) {
	s := testServer()
	app := s.routes()
	app.Get("/boom", func(*fiber.Ctx) error { return errInterno{} })

	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/boom", nil))
	if err != nil {
		t.Fatalf("Test: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("status=%d, esperava 500", resp.StatusCode)
	}

	corpo, _ := io.ReadAll(resp.Body)
	if strings.Contains(string(corpo), "senha-do-banco") {
		t.Errorf("detalhe interno vazou na resposta: %s", corpo)
	}
	if !strings.Contains(string(corpo), "request_id") {
		t.Errorf("resposta sem request_id: %s", corpo)
	}
}

// Um panic em uma rota não pode derrubar o processo e com ele todas as
// requisições em voo das outras conexões.
func TestPanicNaoDerrubaOServidor(t *testing.T) {
	s := testServer()
	app := s.routes()
	app.Get("/panic", func(*fiber.Ctx) error { panic("boom") })

	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/panic", nil))
	if err != nil {
		t.Fatalf("Test: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("status=%d, esperava 500", resp.StatusCode)
	}
}

// Símbolo inválido tem que ser barrado na borda, antes de qualquer consulta —
// nenhum destes casos chega a tocar o Timestream (que é nil neste teste).
func TestRotasRejeitamSimboloInvalido(t *testing.T) {
	s := testServer()
	app := s.routes()

	rotas := []string{
		"/v1/bars/AAPL'%20OR%20'1'='1",
		"/v1/indicators/1INVALIDO",
		"/v1/trades/..%2F..%2Fetc",
		"/v1/tickers/'%3B%20DROP%20TABLE",
	}
	for _, rota := range rotas {
		resp, err := app.Test(httptest.NewRequest(http.MethodGet, rota, nil))
		if err != nil {
			t.Fatalf("Test %s: %v", rota, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("rota %s devolveu %d, esperava 400", rota, resp.StatusCode)
		}
	}
}

func TestHealthz(t *testing.T) {
	resp, err := testServer().routes().Test(httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if err != nil {
		t.Fatalf("Test: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status=%d, esperava 200", resp.StatusCode)
	}
}
