# QuoteStream — Arquitetura

Sistema de monitoramento em tempo real de Nasdaq/NYSE. O projeto parte de uma
premissa explícita: **perfeição é inatingível, resiliência é obrigatória**. APIs
caem, rate limits são atingidos e a rede tem latência variável. O sistema é
desenhado para degradar de forma previsível e se recuperar sozinho, protegendo
o único ponto onde o dado é irrecuperável — a captura.

---

## Visão geral

```mermaid
flowchart LR
    subgraph F1["Fase 1 — Ingestão"]
        A["Alpaca / Polygon<br/>WebSocket"] --> B["ingester (Go)<br/>ECS Fargate 24/7"]
    end

    B -->|PutRecords| K[("Kinesis Data Streams<br/>retenção 7 dias")]

    K --> FH["Firehose"] --> S3[("S3<br/>arquivo bruto")]

    subgraph F3["Fase 3 — Processamento"]
        K --> C["aggregator (Go)<br/>OHLCV + RSI · MACD · SMA/EMA<br/>leases no DynamoDB"]
    end

    subgraph F2["Fase 2 — Persistência"]
        C --> TS[("Timestream<br/>ticks · ohlcv · indicators")]
        E[("DynamoDB<br/>tickers · leases · estado")]
        C -.checkpoint.-> E
    end

    C -->|Pub/Sub| R[("Redis<br/>ElastiCache")]

    subgraph F4["Fase 4 — Entrega"]
        R --> WS["ws-gateway (Go)"]
        TS --> API["api (Go/Fiber)"]
        E --> API
    end

    API --> GW["API Gateway<br/>JWT · throttling"] --> CL(["Clientes"])
    WS --> ALB["ALB + WAF"] --> CL
```

**Regra estrutural:** nenhuma fase escreve no banco de outra fase, e nenhuma
chama outra de forma síncrona. Todo acoplamento passa pelo Kinesis ou pelo
Redis. O aggregator pode ficar 30 minutos fora do ar sem que a Fase 1 perceba —
ele reprocessa do stream ao voltar, a partir do checkpoint.

| Serviço | Fase | Papel |
|---|---|---|
| [`cmd/ingester`](../cmd/ingester/main.go) | 1 | WebSocket → Kinesis |
| [`cmd/aggregator`](../cmd/aggregator/main.go) | 3 | Kinesis → OHLCV + indicadores → Timestream + Redis |
| [`cmd/api`](../cmd/api/main.go) | 4 | REST sobre Timestream e DynamoDB |
| [`cmd/ws-gateway`](../cmd/ws-gateway/main.go) | 4 | Redis → WebSocket |
| [`cmd/loader`](../cmd/loader/main.go) | 2 | Cadastro de tickers → DynamoDB (job diário) |

---

## Fase 1 — Ingestão

### Responsabilidade

Manter os sockets vivos, normalizar o payload e entregá-lo ao Kinesis. Nada
mais. O worker **não** grava em banco, **não** calcula indicador e **não**
serve cliente.

### Por que Fargate e não Lambda

A conexão WebSocket é de vida longa. Lambda tem teto de 15 minutos de execução
e sofre cold start — ambos incompatíveis com um socket que precisa ficar aberto
durante todo o pregão.

### Concorrência

| Nível | Mecanismo | Motivo |
|---|---|---|
| Conexões | 1 goroutine supervisora por socket, ~250 tickers cada | Um socket com milhares de símbolos é ponto único de falha e satura o buffer do kernel na abertura do pregão |
| Leitura | 1 goroutine por conexão, exclusiva | `gorilla/websocket` não permite leitores concorrentes; ela só lê e despacha |
| Decodificação | Pool de até 8 goroutines, **particionado por hash do símbolo** | Paraleliza o parse de JSON sem quebrar a ordem cronológica por ticker |

O particionamento por símbolo (e não round-robin) é o detalhe que sustenta a
Fase 3: se dois trades da AAPL forem processados em goroutines diferentes, eles
podem chegar ao Kinesis fora de ordem e corromper a vela OHLCV.

### Tolerância a falhas

| Falha | Detecção | Resposta |
|---|---|---|
| Queda do provedor | Erro de leitura no socket | Reconecta com backoff exponencial + *full jitter* (500 ms → 30 s) |
| Socket "meio aberto" (TCP não sinaliza) | Watchdog de 35 s sem nenhum frame | Derruba e refaz a conexão |
| Rede degradada | Ping a cada 15 s falha na escrita | Reconecta em segundos, sem esperar o watchdog |
| Credencial inválida (402/404) | Frame de erro no handshake | **Erro fatal** — encerra com exit code 1; repetir só queima rate limit |
| Limite de conexões da conta (406) | Frame de erro | Backoff longo, sem tratar como fatal |
| Kinesis lento ou indisponível | Buffer de saída enche | Descarte contabilizado + alarme; o socket **nunca** bloqueia |
| Payload malformado | Erro de parse | Log + contador; a conexão sobrevive |
| Tipo de mensagem novo | `T` desconhecido | Ignorado em silêncio — o provedor adiciona campos sem aviso |
| Deploy / scale-in | SIGTERM do ECS | Drena o buffer em até 20 s (`stopTimeout` = 30 s) antes de sair |

**O jitter não é detalhe cosmético.** Sem ele, N tasks reconectam no mesmo
milissegundo após uma queda do provedor e prolongam a indisponibilidade
(*thundering herd*). O backoff só é resetado **depois** da autenticação e da
assinatura confirmadas — resetar logo após o `dial` transformaria um servidor
que aceita-e-derruba em loop apertado.

### Backpressure

1. `Publish` é não bloqueante — devolve `ErrBufferFull` em vez de esperar.
2. O despacho para as lanes tenta imediato, depois espera 250 ms, depois descarta.
3. Buffer de 200 000 registros ≈ 4 s de pico do feed SIP completo.
4. Descarte é contabilizado e **dispara alarme com limiar zero**.

Bloquear o leitor do WebSocket encheria o buffer TCP e faria o provedor nos
desconectar por consumo lento — perdendo *muito* mais do que o descarte
controlado de alguns registros.

---

## Fase 2 — Persistência

### Amazon Timestream

| Tabela | Memória | Magnética | Conteúdo |
|---|---|---|---|
| `ticks` | 12 h | 30 dias | Trades brutos |
| `ohlcv` | 24 h | 10 anos | Velas 1 m / 5 m / 1 h |
| `indicators` | 24 h | 2 anos | RSI, MACD, SMA, EMA |

`symbol` e `interval` são **dimensões**, não medidas: dimensão é o que o
Timestream indexa, e toda consulta filtra por elas.

Cada vela é carimbada com o **início** da janela e carrega uma `Version`
(o instante da escrita em ms). Assim, recalcular uma vela após um evento
atrasado sobrescreve a anterior em vez de ser rejeitada como duplicata.

### Amazon DynamoDB

| Tabela | Chave | Uso |
|---|---|---|
| `tickers` | `symbol` (+ GSI `sector`) | Perfil da empresa, setor, status |
| `system-state` | `pk` / `sk` + TTL | Leases de assinatura, feature flags |
| `aggregator-leases` | `leaseKey` | Posse de shard e checkpoint dos consumers |

O TTL em `system-state` resolve um problema real: se uma task morre sem liberar
o lease dos seus tickers, ninguém os assina de novo.

### Arquivo bruto no S3

O Firehose grava o stream cru em paralelo ao processamento, particionado por
data. Se a agregação tiver um bug, o Timestream pode ser reconstruído a partir
do S3 sem depender de o provedor ter histórico.

### Carga do cadastro de tickers

Perfil de empresa **não vem no stream**: o WebSocket entrega preço e volume,
nunca nome, bolsa ou status de listagem. O [`loader`](../cmd/loader/main.go) lê
a API de ativos do provedor e popula a tabela `tickers`.

É um job agendado (EventBridge → ECS RunTask) às 08:00 ET nos dias úteis —
depois de as bolsas publicarem as alterações de listagem do dia e antes da
abertura. Não é um serviço: o cadastro muda no máximo uma vez por dia.

Dois detalhes que decidem o comportamento:

- **`BatchWriteItem` devolve 200 OK com itens em `UnprocessedItems`** quando a
  capacidade é excedida. Ignorá-los faria a carga terminar "com sucesso" e a
  tabela sair incompleta; eles são reenviados com backoff.
- **Setor ausente vira `"unknown"`, não vazio.** O índice secundário é
  particionado por setor e o DynamoDB não indexa atributos ausentes: um ticker
  sem setor sumiria de qualquer consulta por setor, inclusive de uma busca
  pelos não classificados.

A API de ativos não devolve setor nem capitalização — esses dados vêm de um
provedor de fundamentos separado. Enquanto essa integração não existe, um CSV
opcional (`SECTORS_FILE`) preenche o campo e deixa explícita a origem do dado.

---

## Fase 3 — Processamento

### Um serviço, não dois

O desenho inicial previa dois consumers (um para velas, outro para
indicadores). A implementação usa **um só**, e a razão é a dependência de
dados: indicadores são calculados sobre o **fechamento das velas**, não sobre
ticks. Separá-los exigiria um segundo stream (velas → Kinesis → indicadores),
somando um hop de latência, mais um checkpoint para gerenciar e mais custo —
sem nenhum ganho de isolamento real, já que um serviço não funciona sem o
outro.

Consequência prática: EFO (fan-out avançado) **não** está habilitado. Com um
único grupo de consumidores, o limite compartilhado de leitura basta e o EFO
seria custo por hora sem contrapartida. O comentário em
[`kinesis.tf`](../deploy/terraform/kinesis.tf) marca o ponto exato de virada.

### Coordenação: leases no DynamoDB

A KCL — biblioteca oficial de consumo do Kinesis — só existe em Java.
[`internal/consumer`](../internal/consumer/consumer.go) reimplementa o
essencial dela em Go:

- **Descoberta**: `ListShards` cria uma linha de lease por shard novo
  (resharding aparece aqui automaticamente).
- **Posse**: cada dono incrementa um contador periodicamente. Quem observa o
  contador parado por `LeaseDuration` conclui que o dono morreu e toma a posse
  com uma escrita condicional (`leaseCounter = :observado`). Em uma corrida
  entre dois workers, o DynamoDB decide — não há coordenador central.
- **Perda de lease**: a renovação é dirigida pelo que o worker *acredita*
  possuir, não pelo que a tabela diz. Se outro worker tomou o shard, a condição
  de posse falha e é exatamente assim que a perda é detectada, encerrando o
  processamento na hora. Dois donos escrevendo as mesmas velas produziriam
  volume duplicado.
- **Balanceamento**: no máximo **um lease por ciclo**. Quando um worker morre e
  libera dez shards, um worker guloso os pegaria todos e viraria o novo
  gargalo.
- **Shutdown**: os leases são liberados explicitamente, encurtando a janela
  cega de um deploy.

### Agregação OHLCV

Janelas *tumbling* de 1 min, 5 min e 1 hora, calculadas sobre **event time** (o
timestamp da bolsa). Usar o relógio do servidor jogaria o trade das 10:59:59.9
na vela das 11:00 sempre que a rede engasgasse.

**O watermark vem do stream, não do wall clock.** Ele é o maior event time já
observado menos a tolerância (2 s). É isso que permite reprocessar horas de
dados do Kinesis após um incidente e obter exatamente as mesmas velas — um
watermark baseado no relógio local fecharia todas as janelas de uma vez,
produzindo velas vazias.

Duas formas de fechar uma vela:

1. **Rollover** — chega um trade da janela seguinte. É o caminho normal.
2. **Watermark** — o relógio do stream, alimentado pelos outros símbolos,
   passa do fim da janela. É o que fecha a vela de um ticker ilíquido, que
   nunca provocaria rollover.

Mais o caso de borda: sem nenhum evento novo por `IdleGrace` (30 s), as velas
abertas são liberadas — o fim de pregão, em que a última vela ficaria aberta
até o dia seguinte.

Cada intervalo é calculado direto dos trades, não composto hierarquicamente:
atualizar três structs por trade é mais barato e mais simples que reagregar
velas de nível inferior.

### Correção de velas por evento atrasado

Um trade que chega depois do fechamento da sua janela não pode ser descartado —
seria perda de dado de mercado — nem reabrir a vela, que os clientes já
receberam. A saída é reescrevê-la:

1. Toda vela fechada permanece em memória por `CORRECTION_WINDOW` (15 min).
2. Chegando um evento atrasado cuja janela ainda está lá, a vela é recalculada
   — volume, extremidades, VWAP e, se o carimbo da bolsa justificar, abertura
   ou fechamento — e reemitida com `corrected: true` e `revision` incrementada.
3. No Timestream, a versão maior sobrescreve o registro anterior no mesmo
   carimbo. O cliente recebe o mesmo `start` com dados atualizados.
4. Além da janela, a vela já saiu da memória: o evento entra em `LostEvents` e
   dispara alarme com limiar zero. É perda declarada, nunca silenciosa.

**A versão é monotônica, não o milissegundo do relógio.** Quando o evento
atrasado chega no mesmo lote que fechou a vela, as duas escritas caem no mesmo
milissegundo; com versões iguais o Timestream rejeitaria a correção como
duplicata e ela se perderia — justamente a falha que o mecanismo existe para
evitar.

Velas corrigidas **não** realimentam os indicadores: o motor é incremental e já
consumiu o fechamento original daquela janela; reprocessá-la contaria a mesma
vela duas vezes na EMA e no RSI. Recomputar a série exigiria replay de todas as
velas seguintes — e como EMA e RSI são convergentes, o desvio de uma correção
se dissolve em poucas janelas.

Trade **fora de ordem dentro da janela ainda aberta** é caso distinto e não
conta como atraso: entra normalmente, mas abertura e fechamento seguem o
carimbo da bolsa, não a ordem de chegada.

**Deduplicação por `trade_id`** com janela de 5 minutos. Isso não é opcional:
o Kinesis entrega "at least once" e o consumer reprocessa lotes sem checkpoint
após uma falha. Sem dedup, cada reprocessamento infla o volume das velas.

### Indicadores

Todos incrementais — recalcular sobre a janela inteira a cada tick não escala:

| Indicador | Forma incremental |
|---|---|
| SMA(n) | Soma deslizante `soma += novo - antigo`, recomposta a cada 4096 atualizações para eliminar deriva de ponto flutuante |
| EMA(n) | `EMA = preço·k + EMA_ant·(1-k)`, semeada com a SMA dos primeiros n valores (convenção das plataformas de análise) |
| RSI(14) | Alisamento de Wilder, com saturação explícita em 100 quando não há perdas (evita NaN no payload) |
| MACD | Diferença de duas EMAs (12/26) + EMA de sinal (9) |

Um indicador em aquecimento é **omitido**, nunca publicado como zero — o
cliente leria 0 como valor real.

**Warm-up no restart**: antes do primeiro cálculo de um par (símbolo,
intervalo), o serviço lê as últimas `MinBars()` velas do Timestream. Sem isso,
o primeiro RSI publicado sairia de estado zerado e geraria um sinal de compra
ou venda que não existe. Falhar no warm-up degrada (segue frio) em vez de
travar.

### Estado por shard, sem locks no caminho quente

Como o ingester particiona o Kinesis por ticker, todos os eventos de um símbolo
caem sempre no mesmo shard, e cada shard tem uma única goroutine dona. O
agregador e o motor de indicadores de um shard nunca são tocados em paralelo —
o mutex por shard só existe para o flush periódico.

### Backpressure para o Timestream

Se o buffer de escrita satura, `Process` **devolve erro**. O consumer não faz
checkpoint, tenta de novo com backoff e, esgotadas as tentativas, devolve o
shard ao pool. O dado fica retido no Kinesis (7 dias) e é reprocessado quando o
banco voltar — e a deduplicação garante que o reprocessamento não infle as
velas. É a coerência entre as duas decisões que torna isso seguro.

---

## Fase 4 — Entrega

### Divisão dos caminhos

```
REST histórico  →  API Gateway (JWT, throttling) → VPC Link → ALB → api
WebSocket vivo  →  ALB + WAF → ws-gateway
```

O API Gateway WebSocket cobra **por mensagem e por minuto de conexão**. Um
cliente acompanhando 50 tickers durante o pregão inteiro geraria milhões de
mensagens por sessão. Um processo Go atrás do ALB entrega o mesmo com custo
previsível, e o ALB já faz o upgrade de protocolo nativamente. O API Gateway
continua na frente do REST, onde suas funções valem o preço.

### API REST

| Rota | Descrição |
|---|---|
| `GET /v1/tickers?sector=` | Lista de papéis (usa o GSI de setor) |
| `GET /v1/tickers/:symbol` | Perfil da empresa |
| `GET /v1/bars/:symbol?interval=1m&from=&to=&limit=` | Velas OHLCV |
| `GET /v1/indicators/:symbol?interval=1m` | RSI, MACD, SMA, EMA |
| `GET /v1/trades/:symbol?limit=` | Últimos negócios |

Três invariantes de segurança e custo:

- **Toda rota tem limite e recorte temporal obrigatórios.** Sem `from`, a
  janela é `limit × intervalo` para trás — nunca "tudo". O Timestream cobra por
  byte varrido; consulta sem teto é problema de fatura, não de performance.
- **Símbolo e intervalo passam por lista branca.** A API de consulta do
  Timestream não aceita parâmetros ligados: a SQL é concatenada. A validação em
  [`market.ValidateSymbol`](../internal/market/symbol.go) é a única barreira
  contra injeção, e é a mesma usada pelo gateway.
- **Erros são classificados por sentinela**, não por substring da mensagem. Um
  texto reescrito não pode transformar em silêncio um 500 real num 400.

### Servidor WebSocket

Protocolo do cliente:

```json
{"action": "subscribe",   "symbols": ["AAPL", "MSFT"]}
{"action": "unsubscribe", "symbols": ["MSFT"]}
{"action": "ping"}
```

O servidor responde com envelopes tipados (`trade`, `bar`, `indicator`) e
mensagens de controle (`subscribed`, `unsubscribed`, `pong`, `error`,
`reconnect`).

- **Assinatura refcontada**: o gateway assina um canal no Redis apenas quando o
  primeiro cliente pede aquele ticker, e cancela quando o último sai. Assinar
  duas vezes desperdiçaria banda e duplicaria a entrega.
- **Serialização única por mensagem**: o mesmo buffer vai para todos os
  destinos. Com milhares de clientes no mesmo ticker, serializar por destino
  seria o gargalo do processo.
- **Cliente lento é derrubado** com `ClosePolicyViolation` quando seu buffer
  satura. Mantê-lo degradaria o fan-out para todos; ele reconecta e recupera o
  que perdeu pela API REST.
- **Verificação de origem** no handshake. Sem ela, qualquer site poderia abrir
  uma conexão autenticada pelo cookie do usuário (CSWSH).
- **Frame `reconnect` no SIGTERM**, para o cliente reabrir em outra instância
  imediatamente em vez de descobrir a queda por timeout.
- `idle_timeout` do ALB em 3600 s — o default de 60 s derrubaria conexões
  legítimas em papéis de baixa liquidez.

### Por que Redis Pub/Sub e não Kinesis

O Kinesis é ordenado, durável e particionado por shard: ótimo para
processamento, péssimo para entregar a mesma mensagem a N gateways ao mesmo
tempo. Pub/Sub é efêmero e faz fan-out nativo. Perder uma mensagem aqui é
aceitável — o dado já está no Timestream.

---

## Fase 5 — Infraestrutura e observabilidade

### IaC

Terraform com estado remoto no S3 e lock em DynamoDB. `prevent_destroy` no
stream do Kinesis: destruí-lo apaga a janela de reprocessamento.

Cada serviço tem sua **própria role, com o mínimo necessário**. O ingester só
escreve no Kinesis. O aggregator lê o Kinesis e escreve no Timestream, mas não
enxerga a tabela de tickers. A API é somente leitura — uma falha de código nela
não tem como corromper a base. O gateway não fala com a AWS.

### Estratégia de capacidade

| Serviço | Spot? | Gatilho de escala |
|---|---|---|
| ingester | **Não** | CPU (a captura é irrecuperável; uma interrupção Spot custa dados) |
| aggregator | Sim | `IteratorAge` do Kinesis — o sinal que importa é o atraso, não a CPU |
| api | Sim | CPU / requisições |
| ws-gateway | Sim | Conexões ativas no ALB — WebSocket consome memória, não CPU |

### CI/CD

```
push → gofmt · go vet · golangci-lint · go test -race · govulncheck
     → docker build (multi-stage, distroless, ARM64) × 4 serviços → ECR
     → ecs update-service (sequencial) → wait services-stable
```

O `-race` é obrigatório: os serviços rodam dezenas de goroutines compartilhando
contadores e buffers, e uma corrida silenciosa vira corrupção de dados de
mercado em produção.

O deploy é **sequencial e ordenado**: o aggregator sobe antes do gateway, para
que os clientes não reconectem em um gateway que ainda não tem dados chegando
pelo Redis.

### Métricas

As métricas são emitidas como **campos de um log JSON** e convertidas por
metric filters. Uma chamada `PutMetricData` por evento, a milhares de eventos
por segundo, custaria mais que a infraestrutura inteira.

| Alarme | Limiar | Por quê |
|---|---|---|
| `IngestLatencyMs` | > 2000 ms por 2 min | Sintoma mais precoce de degradação |
| `DroppedEvents` | > 0 | Qualquer descarte é perda definitiva |
| `Reconnects` | > 10 em 5 min | Problema no provedor ou limite de conta |
| `IteratorAgeMs` | > 60 s | Consumer atrasado; o dado vai expirar antes de ser processado |
| `WriteProvisionedThroughputExceeded` | > 0 | Hot shard ou throughput insuficiente |
| `RunningTaskCount` | < 1 | A captura simplesmente parou |
| `LateEvents` | > 100 em 5 min | Watermark curto demais para a latência real |
| `LostEvents` | > 0 | Atraso além da janela de correção: dado perdido |
| `TimestreamRejected` | > 0 | Perda definitiva: fora da retenção ou versão menor |
| `DroppedClients` | > 50 em 5 min | Gateway saturado; hora de escalar |
| `HTTPCode_Target_5XX` | > 10/min | Falha nossa, não do cliente |
| `LoaderErrors` | > 0 | Cadastro de tickers envelhecendo em silêncio |

`CorrectedBars` é acompanhada no painel mas **não** alarma: correção bem
sucedida é o mecanismo funcionando, não incidente.

### Cadeia de suprimentos

A versão do Go vem da diretiva `toolchain` do `go.mod`, e o CI a lê com
`go-version-file` em vez de fixá-la no workflow — duas fontes de verdade
divergiriam em silêncio. O `govulncheck` roda a cada push e falha o build:
quando ele acusa CVE na biblioteca padrão, a correção é subir o `toolchain`, o
que atualiza CI e imagem juntos.

A imagem base do Dockerfile é fixa (`golang:1.25.12-alpine`), não `1.25-alpine`:
a imagem é o artefato de deploy, e uma tag móvel faria o mesmo commit gerar
binários diferentes.

`treat_missing_data = "breaching"` no alarme de latência: ausência de métrica
significa worker mudo, não "tudo bem".

---

## Limites conhecidos

Coisas que este desenho **não** resolve, declaradas para não virarem surpresa:

- **Hot shard.** Particionar por ticker garante ordem, mas concentra TSLA e
  NVDA em shards específicos. Mitigação quando doer: sufixo de sub-chave
  (`NVDA#0..3`) e merge ordenado no consumer, trocando simplicidade por
  throughput.
- **A correção de velas tem alcance de 15 minutos.** Um evento atrasado além
  disso é contabilizado e alarmado, mas não recuperado. Recuperá-lo exigiria
  reler o arquivo bruto do S3 e reprocessar a janela — caminho existente na
  arquitetura, não implementado.
- **Indicadores não são recalculados após uma correção.** Ver o raciocínio na
  Fase 3: o desvio se dissolve em poucas janelas, mas existe.
- **Latência do polling.** O consumer usa `GetRecords` com intervalo de 250 ms
  ao alcançar a ponta do stream. Para latência menor, o caminho é
  `SubscribeToShard` (EFO), com o custo por hora que ele implica.
- **Setor e capitalização dependem de um provedor de fundamentos** que não está
  integrado; hoje vêm de um CSV opcional ou ficam como `unknown`.
- **Feed IEX gratuito** cobre ~3% do volume consolidado. Serve para
  desenvolvimento; qualquer decisão financeira exige o SIP pago.
- **Limite de conexões da conta** no provedor é o teto real de escala
  horizontal do ingester, não a CPU.
- **Custo de escrita do Timestream** é dominado pelos ticks brutos.
  `WRITE_TICKS=false` é a alavanca: mantém velas e indicadores intactos e corta
  a maior parte da fatura.
- **Sem replicação entre regiões.** Uma indisponibilidade regional da AWS para
  o sistema inteiro.
