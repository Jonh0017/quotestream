# QuoteStream

Monitoramento em tempo real do mercado acionário americano (Nasdaq/NYSE) em Go
sobre AWS. Projetado para **resiliência**, não para perfeição: quedas de API,
rate limits e latência de rede são tratados como estado normal de operação.

Detalhamento completo das 5 fases em [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

```
Alpaca WS → ingester → Kinesis → aggregator → Timestream → api (REST)
                                      ↓
                                    Redis → ws-gateway (WebSocket) → clientes
```

---

## Início rápido

```bash
# Dependências (já aplicadas neste repositório)
go mod init github.com/jonhjinkins/quotestream
go get github.com/gorilla/websocket
go get github.com/gofiber/fiber/v2
go get github.com/redis/go-redis/v9
go get github.com/aws/aws-sdk-go-v2/config
go get github.com/aws/aws-sdk-go-v2/service/kinesis
go get github.com/aws/aws-sdk-go-v2/service/dynamodb
go get github.com/aws/aws-sdk-go-v2/service/timestreamwrite
go get github.com/aws/aws-sdk-go-v2/service/timestreamquery
go mod tidy
```

### 1. Ver o mercado no console (sem AWS)

Só precisa de uma chave gratuita da [Alpaca](https://app.alpaca.markets):

```powershell
$env:ALPACA_API_KEY="..."; $env:ALPACA_API_SECRET="..."
$env:DRY_RUN="true"; $env:SYMBOLS="AAPL,MSFT"
go run ./cmd/ingester
```

```
{"level":"INFO","msg":"autenticado no provedor","conexao":0}
{"level":"INFO","msg":"assinatura confirmada","simbolos":["AAPL","MSFT"]}
[kinesis:dry-run] pk=AAPL  {"v":1,"type":"trade","symbol":"AAPL","price":195.55,"size":100,...}
[kinesis:dry-run] pk=MSFT  {"v":1,"type":"quote","symbol":"MSFT","bid_price":412.10,...}
{"level":"INFO","msg":"metrics","conexoes_ativas":1,"eventos":18432,"latencia_media_ms":38}
```

Fora do pregão a conexão autentica e assina normalmente, mas não há trades —
só os frames de controle e as métricas aparecem.

### 2. Pipeline completo

Exige os recursos AWS provisionados (`make tf-apply`) e um Redis:

```bash
make redis   # Redis local em :6379

# Terminal 1 — captura
DRY_RUN=false KINESIS_STREAM_NAME=quotestream-prod-market-events-raw go run ./cmd/ingester

# Terminal 2 — velas e indicadores
KINESIS_STREAM_NAME=quotestream-prod-market-events-raw \
TIMESTREAM_DATABASE=quotestream_prod_market \
LEASE_TABLE=quotestream-prod-aggregator-leases \
REDIS_ADDR=localhost:6379 go run ./cmd/aggregator

# Terminal 3 — API REST
TIMESTREAM_DATABASE=quotestream_prod_market go run ./cmd/api

# Terminal 4 — WebSocket
REDIS_ADDR=localhost:6379 go run ./cmd/ws-gateway
```

### 3. Cadastro de tickers

A rota `/v1/tickers` só responde depois que o cadastro é carregado — nome,
bolsa e status não vêm no stream de mercado:

```bash
# Confere o que seria gravado, sem tocar no banco
DRY_RUN=true go run ./cmd/loader

# Carga real (a chave precisa ser da API de trading, não só de dados)
ALPACA_TRADING_URL=https://api.alpaca.markets \
TICKERS_TABLE=quotestream-prod-tickers go run ./cmd/loader
```

Em produção roda sozinho às 08:00 ET nos dias úteis, agendado pelo EventBridge.

Consultando:

```bash
curl "localhost:8080/v1/bars/AAPL?interval=1m&limit=50"
curl "localhost:8080/v1/indicators/AAPL?interval=5m"

# WebSocket (com websocat, wscat ou similar)
wscat -c ws://localhost:8080/v1/stream
> {"action":"subscribe","symbols":["AAPL","MSFT"]}
< {"type":"subscribed","symbols":["AAPL","MSFT"]}
< {"type":"trade","symbol":"AAPL","time":"...","data":{"price":195.55,"size":100}}
< {"type":"bar","symbol":"AAPL","data":{"open":195.1,"high":195.8,"close":195.55,...}}
< {"type":"indicator","symbol":"AAPL","data":{"values":{"rsi_14":56.7,"macd":0.42,...}}}
```

---

## Estrutura

```
.
├── cmd/
│   ├── ingester/       # Fase 1 — captura WebSocket → Kinesis
│   ├── aggregator/     # Fase 3 — OHLCV + indicadores → Timestream + Redis
│   ├── api/            # Fase 4 — REST sobre Timestream/DynamoDB (Fiber)
│   ├── ws-gateway/     # Fase 4 — fan-out WebSocket a partir do Redis
│   └── loader/         # Fase 2 — cadastro de tickers → DynamoDB (job diário)
├── internal/
│   ├── config/         # configuração por ambiente + validação, por serviço
│   ├── consumer/       # consumer do Kinesis com leases e checkpoint no DynamoDB
│   ├── dynamo/         # metadados de tickers, com cache TTL
│   ├── indicators/     # SMA, EMA, RSI (Wilder), MACD — incrementais
│   ├── kinesis/        # produtor: batching, retry de falha parcial, drenagem
│   ├── market/         # modelo canônico, tradução Alpaca, validação de símbolo
│   ├── ohlcv/          # janelamento por event time com watermark
│   ├── pubsub/         # barramento de tempo real (Redis e em memória)
│   ├── resilience/     # backoff exponencial com full jitter
│   └── timestream/     # escrita em lote e consultas com lista branca
├── deploy/terraform/   # Kinesis, Timestream, DynamoDB, Redis, ECS, ALB, API GW, alarmes
├── .github/workflows/  # testes com -race → ECR → ECS
├── Dockerfile          # multi-stage, distroless, ARM64, parametrizado por serviço
└── docs/ARCHITECTURE.md
```

---

## Comandos

| Comando | Ação |
|---|---|
| `make run-ingester` | Ingester local, saída no console |
| `make run SERVICE=api` | Executa qualquer serviço |
| `make test` | `go test -race -cover ./...` |
| `make build-all` | Binários estáticos de todos os serviços |
| `make docker-all` | Imagens distroless de todos os serviços |
| `make redis` | Redis local para o barramento |
| `make lint` | `gofmt` + `go vet` + `golangci-lint` |
| `make tf-plan` | Plano do Terraform |

---

## Configuração

Tudo documentado em [.env.example](.env.example). As variáveis que mais mudam o
comportamento:

| Variável | Padrão | Efeito |
|---|---|---|
| `DRY_RUN` | `true` | `true` = console, `false` = Kinesis |
| `READ_TIMEOUT` | `35s` | Sem nenhum frame nesse intervalo, a conexão é refeita |
| `BUFFER_SIZE` | `200000` | Registros em memória antes do descarte (~4 s de pico do SIP) |
| `WATERMARK` | `2s` | Tolerância para eventos atrasados antes de fechar a vela |
| `WRITE_TICKS` | `true` | **Maior alavanca de custo**: desligar mantém velas e indicadores |
| `WARMUP` | `true` | Lê histórico antes do primeiro indicador (evita sinal falso pós-restart) |
| `START_POSITION` | `TRIM_HORIZON` | Só vale sem checkpoint; depois a retomada manda |
| `MAX_SYMBOLS_PER_CLIENT` | `200` | Teto por conexão WebSocket |

Em produção os segredos vêm do Secrets Manager, resolvidos pelo agente do ECS
em runtime — nunca da imagem nem de arquivo.

---

## Estado atual

As 5 fases estão implementadas e validadas.

| Verificação | Resultado |
|---|---|
| `gofmt`, `go vet`, `go build` | Limpos |
| `go test -race` (3 execuções) | 160 testes, sem corridas |
| `govulncheck ./...` | Nenhuma vulnerabilidade |
| `terraform validate` | Válido |
| `terraform plan` (offline) | 99 recursos, sem erros nem avisos |
| Smoke test dos 5 binários | Todos sobem e respondem |

O que os testes cobrem — os pontos onde uma falha silenciosa custaria dados:

| Área | O que é verificado |
|---|---|
| Ingestão | Reconexão, classificação fatal/recuperável, ordem por símbolo, descarte sem bloqueio |
| Kinesis | Retry de falha parcial (`FailedRecordCount`), drenagem no `Close`, teto de 1 MiB |
| Consumer | Exclusão mútua com 3 workers concorrentes, retomada do checkpoint, um lease por ciclo, shard encerrado |
| OHLCV | Event time vs. wall clock, watermark em reprocessamento, dedup, correção de vela, perda declarada |
| Indicadores | Valores de Wilder conferidos à mão, omissão em aquecimento, warm-up |
| Timestream | Injeção de SQL barrada antes da chamada, versão monotônica, rejeição não repetida |
| API | Erro interno não vaza, panic não derruba, símbolo inválido barrado na borda |
| Gateway | Handshake real ponta a ponta, refcount de assinatura, cliente lento derrubado, CSWSH, token |
| Loader | Filtros, setor ausente, `UnprocessedItems` reenviados |
| Pipeline | Trade → vela → indicador → Timestream + tempo real, e o ciclo completo de correção |

Testes de estresse concorrente no hub, no produtor do Kinesis, no consumer e no
processador existem especificamente para dar ao `-race` caminhos paralelos
reais — sem eles o detector não avaliaria nada.

Smoke tests contra endpoints reais: o ingester percorre o handshake da Alpaca e
encerra com exit code 1 diante de credencial inválida, sem loop de reconexão; o
loader distingue chave de dados de chave de trading na mensagem de erro.

### Limites conhecidos

Declarados para não virarem surpresa — detalhes em
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#limites-conhecidos):

- A correção de velas alcança 15 minutos; além disso o evento é contabilizado e
  alarmado, mas não recuperado.
- Indicadores não são recalculados após uma correção (o desvio converge).
- `terraform plan` foi validado offline com credenciais falsas; um `apply` real
  depende de recursos que só existem na conta de destino.
- Setor e capitalização dependem de um provedor de fundamentos não integrado.
