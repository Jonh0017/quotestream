// Command api é o serviço REST da Fase 4 (consultas históricas).
//
// Fica atrás do API Gateway, que cuida de autenticação JWT, throttling e
// proteção DDoS. O que sobra para este serviço é o que só ele sabe fazer:
// traduzir requisições em consultas eficientes ao Timestream e ao DynamoDB.
//
// Toda rota tem limite e recorte temporal obrigatórios. O Timestream cobra por
// byte varrido — uma consulta sem teto não é problema de performance, é
// problema de fatura.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	tsq "github.com/aws/aws-sdk-go-v2/service/timestreamquery"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/recover"
	"github.com/gofiber/fiber/v2/middleware/requestid"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
	"github.com/jonhjinkins/quotestream/internal/dynamo"
	"github.com/jonhjinkins/quotestream/internal/market"
	"github.com/jonhjinkins/quotestream/internal/ohlcv"
	"github.com/jonhjinkins/quotestream/internal/timestream"
)

func main() {
	cfg, cfgErr := appcfg.LoadAPI()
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

	srv := &server{
		cfg:     cfg,
		querier: timestream.NewQuerier(tsq.NewFromConfig(aws), cfg.TimestreamDB),
		tickers: dynamo.NewTickerRepo(dynamodb.NewFromConfig(aws), cfg.TickersTable, cfg.CacheTTL),
		log:     logger,
	}

	app := srv.routes()

	go func() {
		<-ctx.Done()
		logger.Info("encerrando servidor HTTP")
		// ShutdownWithTimeout aguarda as requisições em voo; consultas ao
		// Timestream podem levar segundos e cortá-las devolveria 502 ao cliente.
		_ = app.ShutdownWithTimeout(25 * time.Second)
	}()

	logger.Info("api ouvindo", "endereco", cfg.ListenAddr, "timestream", cfg.TimestreamDB)
	if err := app.Listen(cfg.ListenAddr); err != nil {
		logger.Error("servidor encerrou com erro", "erro", err)
		os.Exit(1)
	}
}

type server struct {
	cfg     appcfg.API
	querier *timestream.Querier
	tickers *dynamo.TickerRepo
	log     *slog.Logger
}

func (s *server) routes() *fiber.App {
	app := fiber.New(fiber.Config{
		AppName:               "quotestream-api",
		DisableStartupMessage: true,
		ReadTimeout:           15 * time.Second,
		WriteTimeout:          30 * time.Second,
		ErrorHandler:          s.errorHandler,

		// O padrão do Fiber é "tcp4". O health check do contêiner chama
		// http://localhost:8080/healthz e, se o resolvedor devolver ::1
		// primeiro, a conexão é recusada e o ECS mata uma task saudável.
		Network: fiber.NetworkTCP,
	})

	// Um panic em uma rota não pode derrubar o processo inteiro e com ele todas
	// as outras requisições em voo.
	app.Use(recover.New())
	app.Use(requestid.New())
	app.Use(s.accessLog)

	app.Get("/healthz", s.health)

	v1 := app.Group("/v1")
	v1.Get("/tickers", s.listTickers)
	v1.Get("/tickers/:symbol", s.getTicker)
	v1.Get("/bars/:symbol", s.getBars)
	v1.Get("/indicators/:symbol", s.getIndicators)
	v1.Get("/trades/:symbol", s.getTrades)

	return app
}

// ---------------------------------------------------------------------------
// Rotas
// ---------------------------------------------------------------------------

func (s *server) health(c *fiber.Ctx) error {
	return c.JSON(fiber.Map{"status": "ok", "service": "api"})
}

func (s *server) listTickers(c *fiber.Ctx) error {
	ctx, cancel := s.context(c)
	defer cancel()

	limite := s.limit(c, 100)

	if setor := c.Query("sector"); setor != "" {
		lista, err := s.tickers.BySector(ctx, setor, int32(limite))
		if err != nil {
			return err
		}
		return c.JSON(fiber.Map{"sector": setor, "count": len(lista), "tickers": lista})
	}

	lista, err := s.tickers.List(ctx, int32(limite))
	if err != nil {
		return err
	}
	return c.JSON(fiber.Map{"count": len(lista), "tickers": lista})
}

func (s *server) getTicker(c *fiber.Ctx) error {
	ctx, cancel := s.context(c)
	defer cancel()

	symbol, err := timestream.ValidateSymbol(c.Params("symbol"))
	if err != nil {
		return badRequest(err)
	}

	t, err := s.tickers.Get(ctx, symbol)
	if errors.Is(err, dynamo.ErrNotFound) {
		return fiber.NewError(fiber.StatusNotFound, fmt.Sprintf("ticker %s não cadastrado", symbol))
	}
	if err != nil {
		return err
	}
	return c.JSON(t)
}

func (s *server) getBars(c *fiber.Ctx) error {
	ctx, cancel := s.context(c)
	defer cancel()

	symbol, err := timestream.ValidateSymbol(c.Params("symbol"))
	if err != nil {
		return badRequest(err)
	}
	interval := c.Query("interval", "1m")

	desde, ate, err := s.window(c, interval)
	if err != nil {
		return badRequest(err)
	}

	velas, err := s.querier.Bars(ctx, symbol, interval, desde, ate, s.limit(c, 500))
	if err != nil {
		return traduzErro(err)
	}

	return c.JSON(fiber.Map{
		"symbol":   symbol,
		"interval": interval,
		"from":     desde,
		"to":       ate,
		"count":    len(velas),
		"bars":     velas,
	})
}

func (s *server) getIndicators(c *fiber.Ctx) error {
	ctx, cancel := s.context(c)
	defer cancel()

	symbol, err := timestream.ValidateSymbol(c.Params("symbol"))
	if err != nil {
		return badRequest(err)
	}
	interval := c.Query("interval", "1m")

	desde, ate, err := s.window(c, interval)
	if err != nil {
		return badRequest(err)
	}

	snaps, err := s.querier.Indicators(ctx, symbol, interval, desde, ate, s.limit(c, 500))
	if err != nil {
		return traduzErro(err)
	}

	return c.JSON(fiber.Map{
		"symbol":     symbol,
		"interval":   interval,
		"from":       desde,
		"to":         ate,
		"count":      len(snaps),
		"indicators": snaps,
	})
}

func (s *server) getTrades(c *fiber.Ctx) error {
	ctx, cancel := s.context(c)
	defer cancel()

	symbol, err := timestream.ValidateSymbol(c.Params("symbol"))
	if err != nil {
		return badRequest(err)
	}

	trades, err := s.querier.LatestTrades(ctx, symbol, s.limit(c, 100))
	if err != nil {
		return traduzErro(err)
	}
	return c.JSON(fiber.Map{"symbol": symbol, "count": len(trades), "trades": trades})
}

// ---------------------------------------------------------------------------
// Auxiliares
// ---------------------------------------------------------------------------

// context aplica o teto de tempo da consulta.
//
// O limite fica abaixo dos 30s do API Gateway de propósito: melhor devolver um
// erro nosso, com mensagem útil e requestID, do que deixar o gateway cortar a
// conexão com um 504 genérico.
func (s *server) context(c *fiber.Ctx) (context.Context, context.CancelFunc) {
	return context.WithTimeout(c.UserContext(), s.cfg.QueryTimeout)
}

func (s *server) limit(c *fiber.Ctx, padrao int) int {
	v := c.Query("limit")
	if v == "" {
		return padrao
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return padrao
	}
	return min(n, s.cfg.MaxLimit)
}

// window resolve o recorte temporal.
//
// O padrão nunca é "tudo": sem `from`, a janela é o equivalente a `limit`
// intervalos para trás, o que mantém a varredura proporcional ao que o cliente
// realmente pediu.
func (s *server) window(c *fiber.Ctx, interval string) (time.Time, time.Time, error) {
	ate := time.Now().UTC()
	if v := c.Query("to"); v != "" {
		t, err := parseTime(v)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("parâmetro 'to' inválido: %w", err)
		}
		ate = t
	}

	if v := c.Query("from"); v != "" {
		desde, err := parseTime(v)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("parâmetro 'from' inválido: %w", err)
		}
		if !desde.Before(ate) {
			return time.Time{}, time.Time{}, errors.New("'from' precisa ser anterior a 'to'")
		}
		return desde, ate, nil
	}

	iv, err := parseIntervalDuration(interval)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	janela := time.Duration(s.limit(c, 500)) * iv
	return ate.Add(-janela), ate, nil
}

func parseTime(v string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, v); err == nil {
		return t.UTC(), nil
	}
	// Também aceita epoch em milissegundos, formato usual de bibliotecas de
	// gráficos no front-end.
	if ms, err := strconv.ParseInt(v, 10, 64); err == nil {
		return time.UnixMilli(ms).UTC(), nil
	}
	return time.Time{}, fmt.Errorf("use RFC3339 (2026-08-06T14:30:00Z) ou epoch em milissegundos")
}

func parseIntervalDuration(s string) (time.Duration, error) {
	d, err := time.ParseDuration(strings.Replace(s, "d", "h", 1))
	if err != nil {
		return 0, fmt.Errorf("intervalo inválido: %q", s)
	}
	if strings.HasSuffix(s, "d") {
		d *= 24
	}
	return d, nil
}

func badRequest(err error) error {
	return fiber.NewError(fiber.StatusBadRequest, err.Error())
}

// traduzErro separa erro do cliente de erro nosso.
//
// A classificação usa erros sentinela, não substring da mensagem: um texto de
// erro reescrito não pode transformar silenciosamente um 400 em 500 (ou pior,
// mascarar uma falha real de infraestrutura como erro do usuário).
func traduzErro(err error) error {
	switch {
	case errors.Is(err, market.ErrInvalidSymbol), errors.Is(err, ohlcv.ErrInvalidInterval):
		return fiber.NewError(fiber.StatusBadRequest, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return fiber.NewError(fiber.StatusGatewayTimeout, "consulta excedeu o tempo limite; reduza o intervalo ou o limite")
	default:
		return err
	}
}

func (s *server) errorHandler(c *fiber.Ctx, err error) error {
	code := fiber.StatusInternalServerError
	msg := "erro interno"

	var fe *fiber.Error
	if errors.As(err, &fe) {
		code, msg = fe.Code, fe.Message
	} else {
		// Detalhe de erro interno não vaza ao cliente, mas vai para o log com o
		// requestID para permitir a correlação.
		s.log.Error("erro não tratado",
			"erro", err, "rota", c.Path(), "request_id", c.Locals(requestid.ConfigDefault.ContextKey))
	}

	return c.Status(code).JSON(fiber.Map{
		"error":      msg,
		"request_id": c.Locals(requestid.ConfigDefault.ContextKey),
	})
}

func (s *server) accessLog(c *fiber.Ctx) error {
	inicio := time.Now()
	err := c.Next()

	s.log.Info("request",
		"metodo", c.Method(),
		"rota", c.Path(),
		"status", c.Response().StatusCode(),
		"duracao_ms", time.Since(inicio).Milliseconds(),
		"request_id", c.Locals(requestid.ConfigDefault.ContextKey),
	)
	return err
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}
