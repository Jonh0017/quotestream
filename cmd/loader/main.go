// Command loader popula a tabela de metadados de tickers (Fase 2).
//
// Perfil de empresa não vem no stream de mercado: o WebSocket entrega preço e
// volume, nunca nome, bolsa ou status de listagem. Sem esta carga, a rota
// /v1/tickers da API responde vazio e o cliente não consegue nem montar a
// lista de papéis disponíveis.
//
// É um job pontual, feito para rodar como task agendada (EventBridge → ECS
// RunTask), não como serviço. O cadastro muda no máximo uma vez por dia.
//
// Uso:
//
//	ALPACA_API_KEY=... ALPACA_API_SECRET=... TICKERS_TABLE=... go run ./cmd/loader
//	DRY_RUN=true go run ./cmd/loader        # lista o que faria, sem gravar
//	SYMBOLS=AAPL,MSFT go run ./cmd/loader   # carrega apenas alguns papéis
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/dynamo"
	"github.com/jonhjinkins/quotestream/internal/market"
)

func main() {
	cfg, cfgErr := appcfg.LoadLoader()
	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	if cfgErr != nil {
		logger.Error("configuração inválida", "erro", cfgErr)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("iniciando carga de tickers",
		"origem", cfg.TradingURL, "tabela", cfg.TickersTable,
		"filtro", cfg.Symbols, "dry_run", cfg.DryRun)

	ativos, err := buscarAtivos(ctx, cfg, logger)
	if err != nil {
		logger.Error("busca de ativos falhou", "erro", err)
		os.Exit(1)
	}

	setores, err := carregarSetores(cfg.SectorsFile)
	if err != nil {
		logger.Error("arquivo de setores inválido", "erro", err)
		os.Exit(1)
	}

	tickers := converter(ativos, cfg, setores, logger)
	if len(tickers) == 0 {
		logger.Warn("nenhum ticker a gravar após os filtros")
		return
	}

	if cfg.DryRun {
		for _, t := range tickers[:min(len(tickers), 20)] {
			logger.Info("dry-run", "symbol", t.Symbol, "name", t.Name,
				"exchange", t.Exchange, "status", t.Status, "sector", t.Sector)
		}
		logger.Info("dry-run concluído: nada foi gravado", "tickers", len(tickers))
		return
	}

	aws, err := awscfg.LoadDefaultConfig(ctx, awscfg.WithRegion(cfg.AWSRegion))
	if err != nil {
		logger.Error("credenciais AWS", "erro", err)
		os.Exit(1)
	}

	repo := dynamo.NewTickerRepo(dynamodb.NewFromConfig(aws), cfg.TickersTable, time.Minute)
	if err := repo.PutBatch(ctx, tickers); err != nil {
		logger.Error("gravação no DynamoDB falhou", "erro", err)
		os.Exit(1)
	}

	logger.Info("carga concluída", "tickers", len(tickers), "tabela", cfg.TickersTable)
}

// ---------------------------------------------------------------------------
// Origem: API de ativos da Alpaca
// ---------------------------------------------------------------------------

// ativo espelha o payload de /v2/assets.
type ativo struct {
	Symbol     string `json:"symbol"`
	Name       string `json:"name"`
	Exchange   string `json:"exchange"`
	Class      string `json:"class"`
	Status     string `json:"status"`
	Tradable   bool   `json:"tradable"`
	Fractional bool   `json:"fractionable"`
}

func buscarAtivos(ctx context.Context, cfg appcfg.Loader, log *slog.Logger) ([]ativo, error) {
	url := strings.TrimRight(cfg.TradingURL, "/") + "/v2/assets?status=active&asset_class=us_equity"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("APCA-API-KEY-ID", cfg.APIKey)
	req.Header.Set("APCA-API-SECRET-KEY", cfg.APISecret)

	// Timeout generoso: a lista completa de ativos americanos passa de 10 mil
	// itens e alguns megabytes.
	cliente := &http.Client{Timeout: 2 * time.Minute}

	resp, err := cliente.Do(req)
	if err != nil {
		return nil, fmt.Errorf("requisição: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		corpo, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return nil, fmt.Errorf("credenciais rejeitadas (HTTP %d): a chave precisa ser da API de trading, não só de dados", resp.StatusCode)
		}
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(corpo)))
	}

	var ativos []ativo
	if err := json.NewDecoder(resp.Body).Decode(&ativos); err != nil {
		return nil, fmt.Errorf("resposta inválida: %w", err)
	}

	log.Info("ativos recebidos do provedor", "quantidade", len(ativos))
	return ativos, nil
}

// ---------------------------------------------------------------------------
// Transformação
// ---------------------------------------------------------------------------

func converter(ativos []ativo, cfg appcfg.Loader, setores map[string]string, log *slog.Logger) []dynamo.Ticker {
	filtro := map[string]bool{}
	for _, s := range cfg.Symbols {
		filtro[s] = true
	}

	agora := time.Now().UTC()
	out := make([]dynamo.Ticker, 0, len(ativos))

	var ignorados, invalidos int
	for _, a := range ativos {
		symbol, err := market.ValidateSymbol(a.Symbol)
		if err != nil {
			// Tickers exóticos (warrants, unidades) fogem do formato aceito
			// pela API de consulta e não teriam como ser consultados de
			// qualquer forma.
			invalidos++
			continue
		}
		if len(filtro) > 0 && !filtro[symbol] {
			continue
		}
		if cfg.OnlyTradable && !a.Tradable {
			ignorados++
			continue
		}

		out = append(out, dynamo.Ticker{
			Symbol:    symbol,
			Name:      a.Name,
			Exchange:  a.Exchange,
			Sector:    setorDe(setores, symbol),
			Status:    statusDe(a),
			UpdatedAt: agora,
		})
	}

	log.Info("ativos convertidos",
		"gravaveis", len(out), "nao_negociaveis", ignorados, "formato_invalido", invalidos)
	return out
}

func statusDe(a ativo) string {
	switch {
	case !a.Tradable:
		return dynamo.StatusDelisted
	case a.Status == "active":
		return dynamo.StatusActive
	default:
		return dynamo.StatusUnknown
	}
}

// setorDe usa "unknown" e não vazio quando o setor não é conhecido.
//
// O índice secundário da tabela é particionado por setor, e o DynamoDB não
// indexa atributos ausentes: um ticker sem setor simplesmente não apareceria
// em nenhuma consulta por setor, nem mesmo numa busca pelos não classificados.
func setorDe(setores map[string]string, symbol string) string {
	if s, ok := setores[symbol]; ok && s != "" {
		return s
	}
	return "unknown"
}

// carregarSetores lê um CSV opcional `symbol,sector`.
//
// A API de ativos da Alpaca não devolve setor nem capitalização — esses dados
// vêm de um provedor de fundamentos separado. O CSV é a ponte enquanto essa
// integração não existe, e deixa explícito de onde o dado veio.
func carregarSetores(caminho string) (map[string]string, error) {
	if caminho == "" {
		return nil, nil
	}

	f, err := os.Open(caminho)
	if err != nil {
		return nil, fmt.Errorf("abertura de %s: %w", caminho, err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.FieldsPerRecord = -1

	linhas, err := r.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("leitura de %s: %w", caminho, err)
	}

	out := make(map[string]string, len(linhas))
	for i, linha := range linhas {
		if len(linha) < 2 {
			continue
		}
		symbol, err := market.ValidateSymbol(linha[0])
		if err != nil {
			if i == 0 {
				continue // provável cabeçalho
			}
			continue
		}
		out[symbol] = strings.TrimSpace(linha[1])
	}
	return out, nil
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}
