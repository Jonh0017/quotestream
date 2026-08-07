package dynamo

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type fakeDynamo struct {
	mu sync.Mutex

	itens     map[string]map[string]types.AttributeValue
	gets      int
	batches   int
	naoProc   int // quantas vezes devolver itens não processados
	erroBatch error
}

func novoFake() *fakeDynamo {
	return &fakeDynamo{itens: map[string]map[string]types.AttributeValue{}}
}

func (f *fakeDynamo) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gets++

	chave := in.Key["symbol"].(*types.AttributeValueMemberS).Value
	item, ok := f.itens[chave]
	if !ok {
		return &dynamodb.GetItemOutput{}, nil
	}
	return &dynamodb.GetItemOutput{Item: item}, nil
}

func (f *fakeDynamo) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	chave := in.Item["symbol"].(*types.AttributeValueMemberS).Value
	f.itens[chave] = in.Item
	return &dynamodb.PutItemOutput{}, nil
}

func (f *fakeDynamo) Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &dynamodb.QueryOutput{}
	for _, item := range f.itens {
		out.Items = append(out.Items, item)
	}
	return out, nil
}

func (f *fakeDynamo) Scan(context.Context, *dynamodb.ScanInput, ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &dynamodb.ScanOutput{}
	for _, item := range f.itens {
		out.Items = append(out.Items, item)
	}
	return out, nil
}

func (f *fakeDynamo) BatchWriteItem(_ context.Context, in *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches++

	if f.erroBatch != nil {
		return nil, f.erroBatch
	}

	out := &dynamodb.BatchWriteItemOutput{UnprocessedItems: map[string][]types.WriteRequest{}}
	for tabela, pedidos := range in.RequestItems {
		if len(pedidos) > maxBatchWrite {
			return nil, fmt.Errorf("lote com %d itens, acima do limite de %d", len(pedidos), maxBatchWrite)
		}

		// Simula capacidade excedida: devolve o último item sem processar.
		if f.naoProc > 0 {
			f.naoProc--
			out.UnprocessedItems[tabela] = pedidos[len(pedidos)-1:]
			pedidos = pedidos[:len(pedidos)-1]
		}

		for _, p := range pedidos {
			item := p.PutRequest.Item
			f.itens[item["symbol"].(*types.AttributeValueMemberS).Value] = item
		}
	}
	return out, nil
}

func (f *fakeDynamo) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.itens)
}

func (f *fakeDynamo) chamadasGet() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gets
}

func TestGetEPut(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", time.Minute)
	ctx := context.Background()

	if _, err := repo.Get(ctx, "AAPL"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("esperava ErrNotFound, obteve %v", err)
	}

	if err := repo.Put(ctx, Ticker{Symbol: "AAPL", Name: "Apple Inc.", Sector: "tech", Status: StatusActive}); err != nil {
		t.Fatalf("Put: %v", err)
	}

	got, err := repo.Get(ctx, "AAPL")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Name != "Apple Inc." || got.Sector != "tech" {
		t.Errorf("ticker incorreto: %+v", got)
	}
	if got.UpdatedAt.IsZero() {
		t.Error("UpdatedAt não foi preenchido na gravação")
	}
}

// O perfil de uma empresa muda no máximo uma vez por dia, mas a API pode
// recebê-lo em toda requisição de gráfico. Sem cache, o DynamoDB viraria o
// custo dominante de uma rota que nem é de dados de mercado.
func TestCacheEvitaLeiturasRepetidas(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", time.Minute)
	ctx := context.Background()

	_ = repo.Put(ctx, Ticker{Symbol: "AAPL", Name: "Apple"})

	for i := 0; i < 10; i++ {
		if _, err := repo.Get(ctx, "AAPL"); err != nil {
			t.Fatalf("Get %d: %v", i, err)
		}
	}

	if n := api.chamadasGet(); n != 1 {
		t.Errorf("chamadas ao DynamoDB=%d, esperava 1 com cache quente", n)
	}
}

// Símbolo inexistente também é memorizado: sem isso, um cliente pedindo um
// ticker errado em loop bateria no banco a cada requisição.
func TestCacheMemorizaAusencia(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", time.Minute)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		if _, err := repo.Get(ctx, "NAOEXISTE"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("esperava ErrNotFound, obteve %v", err)
		}
	}
	if n := api.chamadasGet(); n != 1 {
		t.Errorf("chamadas=%d, esperava 1 (ausência memorizada)", n)
	}
}

func TestPutInvalidaOCache(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", time.Hour)
	ctx := context.Background()

	_ = repo.Put(ctx, Ticker{Symbol: "AAPL", Name: "Antigo"})
	_, _ = repo.Get(ctx, "AAPL")

	_ = repo.Put(ctx, Ticker{Symbol: "AAPL", Name: "Novo"})

	got, err := repo.Get(ctx, "AAPL")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Name != "Novo" {
		t.Errorf("cache serviu dado obsoleto: %q", got.Name)
	}
}

func TestCacheExpira(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", 20*time.Millisecond)
	ctx := context.Background()

	_ = repo.Put(ctx, Ticker{Symbol: "AAPL", Name: "Apple"})
	_, _ = repo.Get(ctx, "AAPL")

	time.Sleep(40 * time.Millisecond)
	_, _ = repo.Get(ctx, "AAPL")

	if n := api.chamadasGet(); n != 2 {
		t.Errorf("chamadas=%d, esperava 2 após a expiração", n)
	}
}

// O BatchWriteItem aceita no máximo 25 itens; ultrapassar faz a chamada falhar.
func TestPutBatchRespeitaOLimiteDe25(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", time.Minute)

	tickers := make([]Ticker, 0, 120)
	for i := 0; i < 120; i++ {
		tickers = append(tickers, Ticker{Symbol: fmt.Sprintf("SYM%d", i), Name: "x", Status: StatusActive})
	}

	if err := repo.PutBatch(context.Background(), tickers); err != nil {
		t.Fatalf("PutBatch: %v", err)
	}
	if api.total() != 120 {
		t.Errorf("gravados=%d, esperava 120", api.total())
	}
}

// O BatchWriteItem devolve 200 OK com itens em UnprocessedItems quando a
// capacidade é excedida. Ignorá-los faria a carga terminar "com sucesso" e a
// tabela sair incompleta.
func TestPutBatchReenviaItensNaoProcessados(t *testing.T) {
	api := novoFake()
	api.naoProc = 3 // as três primeiras chamadas devolvem um item pendente
	repo := NewTickerRepo(api, "tickers", time.Minute)

	tickers := []Ticker{
		{Symbol: "AAPL"}, {Symbol: "MSFT"}, {Symbol: "NVDA"},
	}
	if err := repo.PutBatch(context.Background(), tickers); err != nil {
		t.Fatalf("PutBatch: %v", err)
	}

	if api.total() != 3 {
		t.Errorf("gravados=%d, esperava 3 — itens pendentes foram perdidos", api.total())
	}
	if api.batches < 2 {
		t.Errorf("chamadas=%d, esperava reenvio dos pendentes", api.batches)
	}
}

func TestPutBatchPropagaErro(t *testing.T) {
	api := novoFake()
	api.erroBatch = errors.New("throughput excedido")
	repo := NewTickerRepo(api, "tickers", time.Minute)

	if err := repo.PutBatch(context.Background(), []Ticker{{Symbol: "AAPL"}}); err == nil {
		t.Fatal("esperava erro propagado")
	}
}

func TestPutBatchInvalidaOCache(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", time.Hour)
	ctx := context.Background()

	_ = repo.Put(ctx, Ticker{Symbol: "AAPL", Name: "Antigo"})
	_, _ = repo.Get(ctx, "AAPL")

	if err := repo.PutBatch(ctx, []Ticker{{Symbol: "AAPL", Name: "Recarregado"}}); err != nil {
		t.Fatalf("PutBatch: %v", err)
	}

	got, _ := repo.Get(ctx, "AAPL")
	if got.Name != "Recarregado" {
		t.Errorf("cache não foi invalidado pela carga em lote: %q", got.Name)
	}
}

func TestListRespeitaOTeto(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", time.Minute)
	ctx := context.Background()

	item, _ := attributevalue.MarshalMap(Ticker{Symbol: "AAPL", Name: "Apple"})
	api.itens["AAPL"] = item

	lista, err := repo.List(ctx, 0) // limite inválido cai no padrão
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(lista) != 1 || lista[0].Symbol != "AAPL" {
		t.Errorf("lista inesperada: %+v", lista)
	}
}

func TestBySector(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", time.Minute)
	ctx := context.Background()

	item, _ := attributevalue.MarshalMap(Ticker{Symbol: "AAPL", Sector: "tech"})
	api.itens["AAPL"] = item

	lista, err := repo.BySector(ctx, "tech", 10)
	if err != nil {
		t.Fatalf("BySector: %v", err)
	}
	if len(lista) != 1 || lista[0].Sector != "tech" {
		t.Errorf("resultado inesperado: %+v", lista)
	}
}

// O cache é lido pela API em várias goroutines simultâneas.
func TestCacheEhSeguroSobConcorrencia(t *testing.T) {
	api := novoFake()
	repo := NewTickerRepo(api, "tickers", time.Millisecond)
	ctx := context.Background()

	_ = repo.Put(ctx, Ticker{Symbol: "AAPL", Name: "Apple"})

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_, _ = repo.Get(ctx, "AAPL")
				if j%20 == 0 {
					_ = repo.Put(ctx, Ticker{Symbol: "AAPL", Name: "Apple"})
				}
			}
		}()
	}
	wg.Wait()
}
