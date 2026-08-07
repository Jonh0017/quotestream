// Package config carrega a configuração via variáveis de ambiente.
//
// Em produção no ECS, os segredos (chaves da Alpaca) vêm do AWS Secrets
// Manager injetados como env vars pela task definition — nunca são gravados na
// imagem Docker nem em arquivo.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Ingester agrupa toda a configuração do worker da Fase 1.
type Ingester struct {
	// Provedor
	StreamURL string // wss://stream.data.alpaca.markets/v2/{iex|sip}
	APIKey    string
	APISecret string
	Symbols   []string
	Feeds     []string // trades, quotes, bars

	// Destino
	KinesisStream string
	AWSRegion     string
	DryRun        bool // true => imprime no console em vez de publicar

	// Resiliência
	ReadTimeout   time.Duration // sem dados nesse intervalo => reconecta
	PingInterval  time.Duration
	HandshakeTO   time.Duration
	BufferSize    int
	FlushInterval time.Duration

	// Operação
	LogLevel   string
	MetricsInt time.Duration
	HealthAddr string
}

// LoadIngester lê o ambiente e valida a configuração.
func LoadIngester() (Ingester, error) {
	c := Ingester{
		StreamURL:     env("ALPACA_STREAM_URL", "wss://stream.data.alpaca.markets/v2/iex"),
		APIKey:        os.Getenv("ALPACA_API_KEY"),
		APISecret:     os.Getenv("ALPACA_API_SECRET"),
		Symbols:       list(env("SYMBOLS", "AAPL,MSFT"), strings.ToUpper),
		Feeds:         list(env("FEEDS", "trades,quotes,bars"), strings.ToLower),
		KinesisStream: os.Getenv("KINESIS_STREAM_NAME"),
		AWSRegion:     env("AWS_REGION", "us-east-1"),
		DryRun:        boolean("DRY_RUN", true),
		ReadTimeout:   duration("READ_TIMEOUT", 35*time.Second),
		PingInterval:  duration("PING_INTERVAL", 15*time.Second),
		HandshakeTO:   duration("HANDSHAKE_TIMEOUT", 10*time.Second),
		BufferSize:    integer("BUFFER_SIZE", 200_000),
		FlushInterval: duration("FLUSH_INTERVAL", 200*time.Millisecond),
		LogLevel:      env("LOG_LEVEL", "info"),
		MetricsInt:    duration("METRICS_INTERVAL", 30*time.Second),
		HealthAddr:    env("HEALTH_ADDR", ":8080"),
	}

	var errs []error
	if c.APIKey == "" || c.APISecret == "" {
		errs = append(errs, errors.New("ALPACA_API_KEY e ALPACA_API_SECRET são obrigatórios"))
	}
	if len(c.Symbols) == 0 {
		errs = append(errs, errors.New("SYMBOLS não pode ser vazio"))
	}
	if !c.DryRun && c.KinesisStream == "" {
		errs = append(errs, errors.New("KINESIS_STREAM_NAME é obrigatório quando DRY_RUN=false"))
	}
	// O read timeout precisa ser folgado em relação ao ping, senão o watchdog
	// derruba conexões saudáveis em períodos de baixa liquidez.
	if c.ReadTimeout <= c.PingInterval {
		errs = append(errs, fmt.Errorf("READ_TIMEOUT (%s) deve ser maior que PING_INTERVAL (%s)", c.ReadTimeout, c.PingInterval))
	}
	if len(errs) > 0 {
		return c, errors.Join(errs...)
	}
	return c, nil
}

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

// list fatia uma lista separada por vírgulas aplicando a normalização pedida.
//
// A caixa importa: tickers são maiúsculos ("AAPL"), mas os nomes de feed viram
// chaves literais do JSON de assinatura e a Alpaca só reconhece minúsculas —
// {"trades":[...]} funciona, {"TRADES":[...]} é ignorado em silêncio.
func list(v string, normalize func(string) string) []string {
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = normalize(strings.TrimSpace(p)); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func boolean(k string, def bool) bool {
	v, err := strconv.ParseBool(env(k, strconv.FormatBool(def)))
	if err != nil {
		return def
	}
	return v
}

func integer(k string, def int) int {
	v, err := strconv.Atoi(env(k, strconv.Itoa(def)))
	if err != nil {
		return def
	}
	return v
}

func duration(k string, def time.Duration) time.Duration {
	v, err := time.ParseDuration(env(k, def.String()))
	if err != nil {
		return def
	}
	return v
}
