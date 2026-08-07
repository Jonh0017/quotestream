// Package market define o modelo canônico de eventos de mercado.
//
// O contrato aqui é o "idioma interno" do sistema: o ingester traduz o
// payload proprietário do provedor (Alpaca/Polygon) para estas structs antes
// de publicar no Kinesis. Trocar de provedor na Fase 1 não deve exigir
// qualquer mudança nas Fases 3 e 4.
package market

import (
	"encoding/json"
	"time"
)

// EventType classifica o tipo de evento normalizado.
type EventType string

const (
	EventTrade EventType = "trade"
	EventQuote EventType = "quote"
	EventBar   EventType = "bar"
	EventState EventType = "status" // halt, resume, leilão de abertura/fechamento
)

// SchemaVersion é gravado em todo evento. Consumers da Fase 3 devem rejeitar
// (ou rotear para DLQ) versões que não sabem interpretar, permitindo deploy
// independente entre produtor e consumidor.
const SchemaVersion = 1

// Event é o registro publicado no Kinesis Data Streams.
//
// Os campos usam `omitempty` porque um trade não carrega bid/ask e uma quote
// não carrega volume — manter uma struct única evita um segundo stream e
// simplifica o particionamento por ticker.
type Event struct {
	Schema int       `json:"v"`
	Type   EventType `json:"type"`
	Symbol string    `json:"symbol"`

	// ExchangeTime é o timestamp gerado pela bolsa/provedor (event time).
	// É o campo que a Fase 3 usa para janelar OHLCV.
	ExchangeTime time.Time `json:"exchange_time"`
	// IngestedAt é o relógio do worker (processing time). A diferença entre
	// os dois é a métrica de latência publicada no CloudWatch.
	IngestedAt time.Time `json:"ingested_at"`

	Price float64 `json:"price,omitempty"`
	Size  uint64  `json:"size,omitempty"`

	BidPrice float64 `json:"bid_price,omitempty"`
	BidSize  uint64  `json:"bid_size,omitempty"`
	AskPrice float64 `json:"ask_price,omitempty"`
	AskSize  uint64  `json:"ask_size,omitempty"`

	Open  float64 `json:"open,omitempty"`
	High  float64 `json:"high,omitempty"`
	Low   float64 `json:"low,omitempty"`
	Close float64 `json:"close,omitempty"`
	Vol   uint64  `json:"volume,omitempty"`

	Exchange   string   `json:"exchange,omitempty"`
	Tape       string   `json:"tape,omitempty"`
	Conditions []string `json:"conditions,omitempty"`

	// TradeID permite deduplicação idempotente na Fase 3: o Kinesis garante
	// entrega "at least once", então o consumer precisa de uma chave estável.
	TradeID uint64 `json:"trade_id,omitempty"`
}

// Latency é o atraso observado entre a bolsa e o worker. Valores negativos
// (clock skew do container) são zerados para não poluir as métricas.
func (e Event) Latency() time.Duration {
	d := e.IngestedAt.Sub(e.ExchangeTime)
	if d < 0 {
		return 0
	}
	return d
}

// PartitionKey define a chave de particionamento no Kinesis.
//
// Usar o símbolo garante que todos os eventos de um ticker caiam sempre no
// mesmo shard e, portanto, sejam entregues em ordem ao consumer — requisito
// absoluto para agregação OHLCV correta. O custo é hot-shard em tickers de
// volume extremo (ex.: TSLA, NVDA); a mitigação está documentada em
// docs/ARCHITECTURE.md (sufixo de sub-chave + merge no consumer).
func (e Event) PartitionKey() string { return e.Symbol }

// MarshalRecord serializa o evento para o payload do Kinesis.
func (e Event) MarshalRecord() ([]byte, error) { return json.Marshal(e) }
