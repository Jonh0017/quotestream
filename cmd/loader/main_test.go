package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/dynamo"
)

func descartaLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func servidorDeAtivos(t *testing.T, ativos []ativo, status int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("APCA-API-KEY-ID") == "" || r.Header.Get("APCA-API-SECRET-KEY") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if status != http.StatusOK {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"message":"forbidden"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ativos)
	}))
}

func TestBuscarAtivos(t *testing.T) {
	srv := servidorDeAtivos(t, []ativo{
		{Symbol: "AAPL", Name: "Apple Inc.", Exchange: "NASDAQ", Class: "us_equity", Status: "active", Tradable: true},
		{Symbol: "MSFT", Name: "Microsoft", Exchange: "NASDAQ", Class: "us_equity", Status: "active", Tradable: true},
	}, http.StatusOK)
	defer srv.Close()

	cfg := appcfg.Loader{TradingURL: srv.URL, APIKey: "k", APISecret: "s"}
	ativos, err := buscarAtivos(context.Background(), cfg, descartaLog())
	if err != nil {
		t.Fatalf("buscarAtivos: %v", err)
	}
	if len(ativos) != 2 {
		t.Fatalf("ativos=%d, esperava 2", len(ativos))
	}
}

// Credencial de dados não serve para a API de trading: o erro precisa dizer
// isso, senão o operador troca a chave certa achando que está errada.
func TestBuscarAtivosExplicaCredencialRejeitada(t *testing.T) {
	srv := servidorDeAtivos(t, nil, http.StatusForbidden)
	defer srv.Close()

	cfg := appcfg.Loader{TradingURL: srv.URL, APIKey: "k", APISecret: "s"}
	_, err := buscarAtivos(context.Background(), cfg, descartaLog())
	if err == nil {
		t.Fatal("esperava erro")
	}
	if !strings.Contains(err.Error(), "trading") {
		t.Errorf("mensagem pouco útil: %v", err)
	}
}

func TestConverterAplicaFiltros(t *testing.T) {
	ativos := []ativo{
		{Symbol: "AAPL", Name: "Apple", Exchange: "NASDAQ", Status: "active", Tradable: true},
		{Symbol: "MSFT", Name: "Microsoft", Exchange: "NASDAQ", Status: "active", Tradable: true},
		{Symbol: "DEAD", Name: "Deslistada", Exchange: "NYSE", Status: "inactive", Tradable: false},
		// Warrants e unidades usam formatos que a API de consulta não aceita.
		{Symbol: "ABC.WS.A+", Name: "Warrant", Exchange: "NYSE", Status: "active", Tradable: true},
	}

	cfg := appcfg.Loader{OnlyTradable: true}
	out := converter(ativos, cfg, nil, descartaLog())

	if len(out) != 2 {
		t.Fatalf("convertidos=%d, esperava 2: %+v", len(out), out)
	}
	for _, tk := range out {
		if tk.Status != dynamo.StatusActive {
			t.Errorf("%s com status %q", tk.Symbol, tk.Status)
		}
		if tk.UpdatedAt.IsZero() {
			t.Errorf("%s sem UpdatedAt", tk.Symbol)
		}
	}
}

func TestConverterRespeitaFiltroDeSimbolos(t *testing.T) {
	ativos := []ativo{
		{Symbol: "AAPL", Tradable: true, Status: "active"},
		{Symbol: "MSFT", Tradable: true, Status: "active"},
		{Symbol: "NVDA", Tradable: true, Status: "active"},
	}

	cfg := appcfg.Loader{OnlyTradable: true, Symbols: []string{"AAPL", "NVDA"}}
	out := converter(ativos, cfg, nil, descartaLog())

	if len(out) != 2 {
		t.Fatalf("convertidos=%d, esperava 2", len(out))
	}
	for _, tk := range out {
		if tk.Symbol == "MSFT" {
			t.Error("MSFT passou pelo filtro")
		}
	}
}

// O índice secundário é particionado por setor e o DynamoDB não indexa
// atributos ausentes: um ticker sem setor sumiria de qualquer consulta por
// setor, inclusive de uma busca pelos não classificados.
func TestSetorAusenteViraUnknownEmVezDeVazio(t *testing.T) {
	out := converter([]ativo{{Symbol: "AAPL", Tradable: true, Status: "active"}},
		appcfg.Loader{OnlyTradable: true}, nil, descartaLog())

	if len(out) != 1 {
		t.Fatalf("convertidos=%d", len(out))
	}
	if out[0].Sector != "unknown" {
		t.Errorf("setor=%q, esperava unknown", out[0].Sector)
	}
}

func TestSetoresVindosDoCSV(t *testing.T) {
	dir := t.TempDir()
	caminho := filepath.Join(dir, "setores.csv")

	conteudo := "symbol,sector\nAAPL,tecnologia\nmsft, software \nINVALIDO!!,x\n"
	if err := os.WriteFile(caminho, []byte(conteudo), 0o600); err != nil {
		t.Fatalf("escrita do CSV: %v", err)
	}

	setores, err := carregarSetores(caminho)
	if err != nil {
		t.Fatalf("carregarSetores: %v", err)
	}

	if setores["AAPL"] != "tecnologia" {
		t.Errorf("AAPL=%q", setores["AAPL"])
	}
	// Símbolo normalizado e setor com espaços aparados.
	if setores["MSFT"] != "software" {
		t.Errorf("MSFT=%q", setores["MSFT"])
	}
	if _, ok := setores["INVALIDO!!"]; ok {
		t.Error("símbolo inválido entrou no mapa de setores")
	}

	out := converter([]ativo{{Symbol: "AAPL", Tradable: true, Status: "active"}},
		appcfg.Loader{OnlyTradable: true}, setores, descartaLog())
	if out[0].Sector != "tecnologia" {
		t.Errorf("setor não aplicado: %q", out[0].Sector)
	}
}

func TestCarregarSetoresSemArquivo(t *testing.T) {
	setores, err := carregarSetores("")
	if err != nil || setores != nil {
		t.Errorf("caminho vazio deveria devolver (nil, nil), obteve (%v, %v)", setores, err)
	}

	if _, err := carregarSetores(filepath.Join(t.TempDir(), "nao-existe.csv")); err == nil {
		t.Error("arquivo inexistente deveria falhar explicitamente")
	}
}

func TestStatusDe(t *testing.T) {
	casos := []struct {
		a    ativo
		want string
	}{
		{ativo{Status: "active", Tradable: true}, dynamo.StatusActive},
		{ativo{Status: "active", Tradable: false}, dynamo.StatusDelisted},
		{ativo{Status: "inactive", Tradable: true}, dynamo.StatusUnknown},
	}
	for _, c := range casos {
		if got := statusDe(c.a); got != c.want {
			t.Errorf("statusDe(%+v)=%q, esperava %q", c.a, got, c.want)
		}
	}
}
