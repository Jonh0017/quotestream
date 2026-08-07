package main

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
)

func descartaLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func requestComOrigem(origem string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/v1/stream", nil)
	if origem != "" {
		r.Header.Set("Origin", origem)
	}
	return r
}
