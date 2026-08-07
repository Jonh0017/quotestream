package config

import (
	"slices"
	"strings"
	"testing"
)

func setEnv(t *testing.T, kv map[string]string) {
	t.Helper()
	base := map[string]string{
		"ALPACA_API_KEY":    "k",
		"ALPACA_API_SECRET": "s",
	}
	for k, v := range kv {
		base[k] = v
	}
	for k, v := range base {
		t.Setenv(k, v)
	}
}

// Tickers vão maiúsculos, feeds minúsculos. Os feeds viram chaves literais do
// JSON de assinatura e a Alpaca ignora {"TRADES":[...]} sem devolver erro — o
// worker ficaria conectado, autenticado e sem receber nada.
func TestNormalizacaoDeCaixa(t *testing.T) {
	setEnv(t, map[string]string{
		"SYMBOLS": "aapl, msft ,nvda",
		"FEEDS":   "Trades, QUOTES",
	})

	c, err := LoadIngester()
	if err != nil {
		t.Fatalf("configuração deveria ser válida: %v", err)
	}

	if want := []string{"AAPL", "MSFT", "NVDA"}; !slices.Equal(c.Symbols, want) {
		t.Errorf("símbolos=%v, esperava %v", c.Symbols, want)
	}
	if want := []string{"trades", "quotes"}; !slices.Equal(c.Feeds, want) {
		t.Errorf("feeds=%v, esperava %v", c.Feeds, want)
	}
}

func TestCredenciaisObrigatorias(t *testing.T) {
	t.Setenv("ALPACA_API_KEY", "")
	t.Setenv("ALPACA_API_SECRET", "")

	if _, err := LoadIngester(); err == nil {
		t.Fatal("esperava erro sem credenciais")
	}
}

// Sem stream configurado, DRY_RUN=false publicaria no vazio.
func TestStreamObrigatorioForaDoDryRun(t *testing.T) {
	setEnv(t, map[string]string{"DRY_RUN": "false", "KINESIS_STREAM_NAME": ""})

	_, err := LoadIngester()
	if err == nil || !strings.Contains(err.Error(), "KINESIS_STREAM_NAME") {
		t.Fatalf("esperava erro sobre KINESIS_STREAM_NAME, obteve %v", err)
	}
}

// READ_TIMEOUT menor que PING_INTERVAL faz o watchdog derrubar conexões
// saudáveis em períodos de baixa liquidez — falha de configuração silenciosa
// que só aparece em produção fora do horário de pico.
func TestWatchdogPrecisaSerMaiorQueOPing(t *testing.T) {
	setEnv(t, map[string]string{"READ_TIMEOUT": "5s", "PING_INTERVAL": "15s"})

	_, err := LoadIngester()
	if err == nil || !strings.Contains(err.Error(), "READ_TIMEOUT") {
		t.Fatalf("esperava erro de coerência entre timeouts, obteve %v", err)
	}
}

func TestValoresInvalidosCaemNoPadrao(t *testing.T) {
	setEnv(t, map[string]string{"BUFFER_SIZE": "nao-e-numero", "FLUSH_INTERVAL": "invalido"})

	c, err := LoadIngester()
	if err != nil {
		t.Fatalf("valores inválidos não deveriam impedir a inicialização: %v", err)
	}
	if c.BufferSize != 200_000 {
		t.Errorf("BufferSize=%d, esperava o padrão 200000", c.BufferSize)
	}
}
