package config

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// Aggregator é a configuração do serviço da Fase 3.
type Aggregator struct {
	// Origem
	KinesisStream string
	LeaseTable    string
	WorkerID      string
	StartPosition string // TRIM_HORIZON ou LATEST

	// Destino
	TimestreamDB string
	WriteTicks   bool
	RedisAddr    string
	RedisPass    string

	// Cálculo
	Intervals        []time.Duration
	Watermark        time.Duration
	IdleGrace        time.Duration
	DedupWindow      time.Duration
	CorrectionWindow time.Duration
	WarmUp           bool

	// Operação
	AWSRegion     string
	LogLevel      string
	MetricsInt    time.Duration
	HealthAddr    string
	FlushInterval time.Duration
}

func LoadAggregator() (Aggregator, error) {
	c := Aggregator{
		KinesisStream: os.Getenv("KINESIS_STREAM_NAME"),
		LeaseTable:    env("LEASE_TABLE", "quotestream-prod-aggregator-leases"),
		WorkerID:      env("WORKER_ID", defaultWorkerID()),
		StartPosition: strings.ToUpper(env("START_POSITION", "TRIM_HORIZON")),
		TimestreamDB:  os.Getenv("TIMESTREAM_DATABASE"),
		WriteTicks:    boolean("WRITE_TICKS", true),
		RedisAddr:     os.Getenv("REDIS_ADDR"),
		RedisPass:     os.Getenv("REDIS_PASSWORD"),
		Watermark:     duration("WATERMARK", 2*time.Second),
		IdleGrace:     duration("IDLE_GRACE", 30*time.Second),
		DedupWindow:   duration("DEDUP_WINDOW", 5*time.Minute),
		// Por quanto tempo uma vela fechada continua corrigível em memória.
		// Zero desativa a correção e transforma todo evento atrasado em perda.
		CorrectionWindow: duration("CORRECTION_WINDOW", 15*time.Minute),
		WarmUp:           boolean("WARMUP", true),
		AWSRegion:        env("AWS_REGION", "us-east-1"),
		LogLevel:         env("LOG_LEVEL", "info"),
		MetricsInt:       duration("METRICS_INTERVAL", 30*time.Second),
		HealthAddr:       env("HEALTH_ADDR", ":8080"),
		FlushInterval:    duration("BAR_FLUSH_INTERVAL", time.Second),
	}

	ivs, err := parseIntervals(env("INTERVALS", "1m,5m,1h"))
	if err != nil {
		return c, err
	}
	c.Intervals = ivs

	var errs []error
	if c.KinesisStream == "" {
		errs = append(errs, errors.New("KINESIS_STREAM_NAME é obrigatório"))
	}
	if c.TimestreamDB == "" {
		errs = append(errs, errors.New("TIMESTREAM_DATABASE é obrigatório"))
	}
	if c.StartPosition != "TRIM_HORIZON" && c.StartPosition != "LATEST" {
		errs = append(errs, fmt.Errorf("START_POSITION inválido: %q", c.StartPosition))
	}
	// Watermark maior que o menor intervalo atrasaria toda vela em mais de uma
	// janela, o que descaracteriza "tempo real".
	if len(c.Intervals) > 0 && c.Watermark >= c.Intervals[0] {
		errs = append(errs, fmt.Errorf("WATERMARK (%s) deve ser menor que o menor intervalo (%s)", c.Watermark, c.Intervals[0]))
	}
	if len(errs) > 0 {
		return c, errors.Join(errs...)
	}
	return c, nil
}

// API é a configuração do serviço REST da Fase 4.
type API struct {
	TimestreamDB string
	TickersTable string
	ListenAddr   string
	AWSRegion    string
	LogLevel     string
	CacheTTL     time.Duration
	QueryTimeout time.Duration
	MaxLimit     int
}

func LoadAPI() (API, error) {
	c := API{
		TimestreamDB: os.Getenv("TIMESTREAM_DATABASE"),
		TickersTable: env("TICKERS_TABLE", "quotestream-prod-tickers"),
		ListenAddr:   env("LISTEN_ADDR", ":8080"),
		AWSRegion:    env("AWS_REGION", "us-east-1"),
		LogLevel:     env("LOG_LEVEL", "info"),
		CacheTTL:     duration("CACHE_TTL", 5*time.Minute),
		// Abaixo do teto de 30s do API Gateway: melhor devolver erro nosso, com
		// mensagem útil, do que deixar o gateway cortar a conexão.
		QueryTimeout: duration("QUERY_TIMEOUT", 25*time.Second),
		MaxLimit:     integer("MAX_LIMIT", 5000),
	}

	if c.TimestreamDB == "" {
		return c, errors.New("TIMESTREAM_DATABASE é obrigatório")
	}
	return c, nil
}

// Gateway é a configuração do servidor WebSocket da Fase 4.
type Gateway struct {
	RedisAddr string
	RedisPass string

	ListenAddr   string
	AuthToken    string
	AllowOrigins []string

	MaxSymbolsPerClient int
	ClientBuffer        int
	PingInterval        time.Duration
	ReadTimeout         time.Duration
	WriteTimeout        time.Duration

	LogLevel   string
	MetricsInt time.Duration
}

func LoadGateway() (Gateway, error) {
	c := Gateway{
		RedisAddr:           os.Getenv("REDIS_ADDR"),
		RedisPass:           os.Getenv("REDIS_PASSWORD"),
		ListenAddr:          env("LISTEN_ADDR", ":8080"),
		AuthToken:           os.Getenv("GATEWAY_TOKEN"),
		AllowOrigins:        list(env("ALLOW_ORIGINS", "*"), strings.TrimSpace),
		MaxSymbolsPerClient: integer("MAX_SYMBOLS_PER_CLIENT", 200),
		ClientBuffer:        integer("CLIENT_BUFFER", 256),
		PingInterval:        duration("PING_INTERVAL", 20*time.Second),
		ReadTimeout:         duration("READ_TIMEOUT", 60*time.Second),
		WriteTimeout:        duration("WRITE_TIMEOUT", 10*time.Second),
		LogLevel:            env("LOG_LEVEL", "info"),
		MetricsInt:          duration("METRICS_INTERVAL", 30*time.Second),
	}

	if c.ReadTimeout <= c.PingInterval {
		return c, fmt.Errorf("READ_TIMEOUT (%s) deve ser maior que PING_INTERVAL (%s)", c.ReadTimeout, c.PingInterval)
	}
	return c, nil
}

// Loader é a configuração do job de carga de metadados (Fase 2).
type Loader struct {
	TradingURL string
	APIKey     string
	APISecret  string

	TickersTable string
	AWSRegion    string

	// Symbols restringe a carga a alguns papéis; vazio carrega o universo
	// inteiro de ações americanas (~11 mil ativos).
	Symbols []string
	// OnlyTradable descarta ativos listados porém não negociáveis.
	OnlyTradable bool
	// SectorsFile é um CSV opcional `symbol,sector`: a API de ativos da Alpaca
	// não devolve setor, que vem de um provedor de fundamentos separado.
	SectorsFile string

	DryRun   bool
	LogLevel string
}

func LoadLoader() (Loader, error) {
	c := Loader{
		// Endpoint de trading, não o de dados: são hosts distintos e a lista
		// de ativos só existe no primeiro.
		TradingURL:   env("ALPACA_TRADING_URL", "https://paper-api.alpaca.markets"),
		APIKey:       os.Getenv("ALPACA_API_KEY"),
		APISecret:    os.Getenv("ALPACA_API_SECRET"),
		TickersTable: env("TICKERS_TABLE", "quotestream-prod-tickers"),
		AWSRegion:    env("AWS_REGION", "us-east-1"),
		Symbols:      list(os.Getenv("SYMBOLS"), strings.ToUpper),
		OnlyTradable: boolean("ONLY_TRADABLE", true),
		SectorsFile:  os.Getenv("SECTORS_FILE"),
		DryRun:       boolean("DRY_RUN", false),
		LogLevel:     env("LOG_LEVEL", "info"),
	}

	var errs []error
	if c.APIKey == "" || c.APISecret == "" {
		errs = append(errs, errors.New("ALPACA_API_KEY e ALPACA_API_SECRET são obrigatórios"))
	}
	if !c.DryRun && c.TickersTable == "" {
		errs = append(errs, errors.New("TICKERS_TABLE é obrigatório quando DRY_RUN=false"))
	}
	if len(errs) > 0 {
		return c, errors.Join(errs...)
	}
	return c, nil
}

func parseIntervals(v string) ([]time.Duration, error) {
	var out []time.Duration
	for _, p := range strings.Split(v, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		d, err := time.ParseDuration(p)
		if err != nil {
			return nil, fmt.Errorf("INTERVALS: %q inválido: %w", p, err)
		}
		if d <= 0 {
			return nil, fmt.Errorf("INTERVALS: %q deve ser positivo", p)
		}
		out = append(out, d)
	}
	if len(out) == 0 {
		return nil, errors.New("INTERVALS não pode ser vazio")
	}

	// Ordem crescente: o menor intervalo é referência para validar o watermark.
	for i := 1; i < len(out); i++ {
		if out[i] < out[i-1] {
			return nil, errors.New("INTERVALS deve estar em ordem crescente")
		}
	}
	return out, nil
}

// defaultWorkerID identifica a task para os leases. O hostname do Fargate é o
// ID da task, o que torna o dono de cada shard rastreável no console do ECS.
func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		return fmt.Sprintf("worker-%d", os.Getpid())
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}
