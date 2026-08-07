// Package dynamo acessa os metadados do sistema (Fase 2).
//
// Aqui vive tudo que é consultado por chave e muda pouco: perfil das empresas,
// status de negociação e configuração operacional. Séries temporais ficam no
// Timestream — misturar os dois força um dos dois padrões de acesso a pagar
// caro.
package dynamo

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Ticker é o perfil de um papel negociado.
type Ticker struct {
	Symbol    string    `dynamodbav:"symbol"    json:"symbol"`
	Name      string    `dynamodbav:"name"      json:"name"`
	Sector    string    `dynamodbav:"sector"    json:"sector,omitempty"`
	Exchange  string    `dynamodbav:"exchange"  json:"exchange,omitempty"`
	Status    string    `dynamodbav:"status"    json:"status"`
	MarketCap float64   `dynamodbav:"marketCap" json:"market_cap,omitempty"`
	UpdatedAt time.Time `dynamodbav:"updatedAt" json:"updated_at"`
}

// Status possíveis, espelhando o que o provedor reporta.
const (
	StatusActive   = "active"
	StatusHalted   = "halted"
	StatusDelisted = "delisted"
	StatusUnknown  = "unknown"
)

// API é o subconjunto do cliente DynamoDB usado aqui.
type API interface {
	GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(ctx context.Context, in *dynamodb.ScanInput, opts ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	BatchWriteItem(ctx context.Context, in *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error)
}

// maxBatchWrite é o limite rígido do BatchWriteItem.
const maxBatchWrite = 25

// TickerRepo lê e grava perfis, com cache local.
//
// O cache existe porque o perfil de uma empresa muda no máximo uma vez por dia,
// enquanto a API pode recebê-lo em toda requisição de gráfico. Sem ele, o
// DynamoDB viraria o custo dominante de uma rota que nem é de dados de mercado.
type TickerRepo struct {
	api   API
	table string
	ttl   time.Duration

	mu    sync.RWMutex
	cache map[string]cacheEntry
}

type cacheEntry struct {
	ticker  Ticker
	expires time.Time
	missing bool // memoriza também a ausência, evitando repetir consulta de símbolo inexistente
}

func NewTickerRepo(api API, table string, ttl time.Duration) *TickerRepo {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &TickerRepo{api: api, table: table, ttl: ttl, cache: map[string]cacheEntry{}}
}

// ErrNotFound indica símbolo desconhecido.
var ErrNotFound = fmt.Errorf("dynamo: ticker não encontrado")

func (r *TickerRepo) Get(ctx context.Context, symbol string) (Ticker, error) {
	if e, ok := r.fromCache(symbol); ok {
		if e.missing {
			return Ticker{}, ErrNotFound
		}
		return e.ticker, nil
	}

	out, err := r.api.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(r.table),
		Key:       map[string]types.AttributeValue{"symbol": &types.AttributeValueMemberS{Value: symbol}},
	})
	if err != nil {
		return Ticker{}, fmt.Errorf("GetItem %s: %w", symbol, err)
	}

	if len(out.Item) == 0 {
		r.store(symbol, cacheEntry{missing: true, expires: time.Now().Add(r.ttl)})
		return Ticker{}, ErrNotFound
	}

	var t Ticker
	if err := attributevalue.UnmarshalMap(out.Item, &t); err != nil {
		return Ticker{}, fmt.Errorf("decodificação do ticker %s: %w", symbol, err)
	}
	r.store(symbol, cacheEntry{ticker: t, expires: time.Now().Add(r.ttl)})
	return t, nil
}

func (r *TickerRepo) Put(ctx context.Context, t Ticker) error {
	t.UpdatedAt = time.Now().UTC()

	item, err := attributevalue.MarshalMap(t)
	if err != nil {
		return fmt.Errorf("serialização do ticker: %w", err)
	}
	if _, err := r.api.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(r.table),
		Item:      item,
	}); err != nil {
		return fmt.Errorf("PutItem %s: %w", t.Symbol, err)
	}

	r.invalidate(t.Symbol)
	return nil
}

// PutBatch grava vários tickers de uma vez.
//
// O BatchWriteItem aceita 25 itens por chamada e — este é o detalhe que
// costuma passar batido — pode devolver 200 OK com parte dos itens em
// UnprocessedItems quando a capacidade da tabela é excedida. Ignorá-los faria
// a carga terminar "com sucesso" e a tabela sair incompleta.
func (r *TickerRepo) PutBatch(ctx context.Context, tickers []Ticker) error {
	agora := time.Now().UTC()

	for inicio := 0; inicio < len(tickers); inicio += maxBatchWrite {
		fim := min(inicio+maxBatchWrite, len(tickers))

		pedidos := make([]types.WriteRequest, 0, fim-inicio)
		for _, t := range tickers[inicio:fim] {
			t.UpdatedAt = agora
			item, err := attributevalue.MarshalMap(t)
			if err != nil {
				return fmt.Errorf("serialização de %s: %w", t.Symbol, err)
			}
			pedidos = append(pedidos, types.WriteRequest{PutRequest: &types.PutRequest{Item: item}})
			r.invalidate(t.Symbol)
		}

		if err := r.escreverLote(ctx, pedidos); err != nil {
			return err
		}
	}
	return nil
}

// escreverLote reenvia os itens não processados com backoff, até o limite.
func (r *TickerRepo) escreverLote(ctx context.Context, pedidos []types.WriteRequest) error {
	espera := 100 * time.Millisecond

	for tentativa := 0; tentativa < 6; tentativa++ {
		out, err := r.api.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{r.table: pedidos},
		})
		if err != nil {
			return fmt.Errorf("BatchWriteItem: %w", err)
		}

		pendentes := out.UnprocessedItems[r.table]
		if len(pendentes) == 0 {
			return nil
		}

		pedidos = pendentes
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(espera):
		}
		espera *= 2
	}

	return fmt.Errorf("dynamo: %d itens não gravados após esgotar as retentativas", len(pedidos))
}

// BySector usa o índice secundário; sem ele, filtrar por setor exigiria varrer
// a tabela inteira a cada requisição.
func (r *TickerRepo) BySector(ctx context.Context, sector string, limit int32) ([]Ticker, error) {
	if limit <= 0 {
		limit = 100
	}
	out, err := r.api.Query(ctx, &dynamodb.QueryInput{
		TableName:              aws.String(r.table),
		IndexName:              aws.String("sector-index"),
		KeyConditionExpression: aws.String("sector = :s"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": &types.AttributeValueMemberS{Value: sector},
		},
		Limit: aws.Int32(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("Query por setor %s: %w", sector, err)
	}

	var out2 []Ticker
	if err := attributevalue.UnmarshalListOfMaps(out.Items, &out2); err != nil {
		return nil, fmt.Errorf("decodificação da lista: %w", err)
	}
	return out2, nil
}

// List devolve a primeira página de tickers cadastrados.
//
// Scan é aceitável apenas nesta rota administrativa e com limite obrigatório:
// a tabela tem milhares de linhas, não milhões, e a rota não é de caminho
// quente.
func (r *TickerRepo) List(ctx context.Context, limit int32) ([]Ticker, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	out, err := r.api.Scan(ctx, &dynamodb.ScanInput{
		TableName: aws.String(r.table),
		Limit:     aws.Int32(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("Scan de tickers: %w", err)
	}

	var tickers []Ticker
	if err := attributevalue.UnmarshalListOfMaps(out.Items, &tickers); err != nil {
		return nil, fmt.Errorf("decodificação da lista: %w", err)
	}
	return tickers, nil
}

func (r *TickerRepo) fromCache(symbol string) (cacheEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.cache[symbol]
	if !ok || time.Now().After(e.expires) {
		return cacheEntry{}, false
	}
	return e, true
}

func (r *TickerRepo) store(symbol string, e cacheEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cache[symbol] = e
}

func (r *TickerRepo) invalidate(symbol string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.cache, symbol)
}
