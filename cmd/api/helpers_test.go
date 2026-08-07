package main

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"

	appcfg "github.com/jonhjinkins/quotestream/internal/config"
)

// errInterno simula uma falha de infraestrutura cuja mensagem não pode chegar
// ao cliente.
type errInterno struct{}

func (errInterno) Error() string {
	return "conexão recusada: senha-do-banco inválida em 10.0.1.5:5432"
}

func testServer() *server {
	return &server{
		cfg: appcfg.API{
			QueryTimeout: time.Second,
			MaxLimit:     1000,
			TimestreamDB: "test",
		},
		log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

// ctxCom monta um *fiber.Ctx com a query string informada, para exercitar os
// auxiliares de parsing sem subir um servidor.
func ctxCom(t *testing.T, query string) (*fiber.Ctx, func()) {
	t.Helper()

	app := fiber.New()
	fctx := &fasthttp.RequestCtx{}
	fctx.Request.SetRequestURI("/v1/bars/AAPL?" + query)

	c := app.AcquireCtx(fctx)
	return c, func() { app.ReleaseCtx(c) }
}
