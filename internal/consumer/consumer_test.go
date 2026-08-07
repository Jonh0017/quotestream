package consumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// ---------------------------------------------------------------------------
// Duplos de teste
// ---------------------------------------------------------------------------

// memLeaseStore reproduz a semântica condicional do DynamoDB em memória —
// sem ela, os testes de exclusão mútua não provariam nada.
type memLeaseStore struct {
	mu     sync.Mutex
	items  map[string]Lease
	failOn map[string]error
}

func newMemStore() *memLeaseStore {
	return &memLeaseStore{items: map[string]Lease{}, failOn: map[string]error{}}
}

func (m *memLeaseStore) List(context.Context) ([]Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Lease, 0, len(m.items))
	for _, l := range m.items {
		out = append(out, l)
	}
	return out, nil
}

func (m *memLeaseStore) Create(_ context.Context, l Lease) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.items[l.ShardID]; ok {
		return false, nil
	}
	m.items[l.ShardID] = l
	return true, nil
}

func (m *memLeaseStore) Take(_ context.Context, shardID, owner string, expected int64) (Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.items[shardID]
	if !ok || cur.Counter != expected {
		return Lease{}, ErrLeaseLost
	}
	cur.Owner = owner
	cur.Counter = expected + 1
	m.items[shardID] = cur
	return cur, nil
}

func (m *memLeaseStore) Renew(_ context.Context, l Lease) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.items[l.ShardID]
	if !ok || cur.Owner != l.Owner || cur.Counter != l.Counter {
		return 0, ErrLeaseLost
	}
	cur.Counter++
	m.items[l.ShardID] = cur
	return cur.Counter, nil
}

func (m *memLeaseStore) Checkpoint(_ context.Context, l Lease, seq string, finished bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.failOn["checkpoint"]; err != nil {
		return err
	}
	cur, ok := m.items[l.ShardID]
	if !ok || cur.Owner != l.Owner {
		return ErrLeaseLost
	}
	cur.Checkpoint = seq
	cur.Finished = finished
	m.items[l.ShardID] = cur
	return nil
}

func (m *memLeaseStore) Release(_ context.Context, l Lease) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.items[l.ShardID]
	if !ok || cur.Owner != l.Owner {
		return nil
	}
	cur.Owner = ""
	cur.Counter++
	m.items[l.ShardID] = cur
	return nil
}

func (m *memLeaseStore) get(shardID string) Lease {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.items[shardID]
}

// fakeKinesis serve registros de um shard a partir de um offset codificado no
// próprio iterador.
type fakeKinesis struct {
	mu       sync.Mutex
	shards   []string
	recs     map[string][]types.Record
	closed   map[string]bool
	iterReqs []kinesis.GetShardIteratorInput
}

func newFakeKinesis(shards ...string) *fakeKinesis {
	return &fakeKinesis{shards: shards, recs: map[string][]types.Record{}, closed: map[string]bool{}}
}

func (f *fakeKinesis) ListShards(context.Context, *kinesis.ListShardsInput, ...func(*kinesis.Options)) (*kinesis.ListShardsOutput, error) {
	out := &kinesis.ListShardsOutput{}
	for _, s := range f.shards {
		out.Shards = append(out.Shards, types.Shard{ShardId: aws.String(s)})
	}
	return out, nil
}

func (f *fakeKinesis) GetShardIterator(_ context.Context, in *kinesis.GetShardIteratorInput, _ ...func(*kinesis.Options)) (*kinesis.GetShardIteratorOutput, error) {
	f.mu.Lock()
	f.iterReqs = append(f.iterReqs, *in)
	f.mu.Unlock()

	shard := aws.ToString(in.ShardId)
	offset := 0

	// Retomada a partir do checkpoint: posiciona logo após a sequência dada.
	if in.ShardIteratorType == types.ShardIteratorTypeAfterSequenceNumber {
		seq := aws.ToString(in.StartingSequenceNumber)
		for i, r := range f.recs[shard] {
			if aws.ToString(r.SequenceNumber) == seq {
				offset = i + 1
				break
			}
		}
	}
	return &kinesis.GetShardIteratorOutput{ShardIterator: aws.String(shard + "#" + strconv.Itoa(offset))}, nil
}

func (f *fakeKinesis) GetRecords(_ context.Context, in *kinesis.GetRecordsInput, _ ...func(*kinesis.Options)) (*kinesis.GetRecordsOutput, error) {
	parts := strings.SplitN(aws.ToString(in.ShardIterator), "#", 2)
	shard := parts[0]
	offset, _ := strconv.Atoi(parts[1])

	f.mu.Lock()
	defer f.mu.Unlock()

	all := f.recs[shard]
	var batch []types.Record
	if offset < len(all) {
		batch = all[offset:]
		offset = len(all)
	}

	out := &kinesis.GetRecordsOutput{Records: batch, MillisBehindLatest: aws.Int64(0)}
	if f.closed[shard] && len(batch) == 0 {
		out.NextShardIterator = nil // shard encerrado por resharding
	} else {
		out.NextShardIterator = aws.String(shard + "#" + strconv.Itoa(offset))
	}
	return out, nil
}

func (f *fakeKinesis) put(shard string, seqs ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range seqs {
		f.recs[shard] = append(f.recs[shard], types.Record{
			SequenceNumber: aws.String(s),
			Data:           []byte(`{"symbol":"AAPL"}`),
		})
	}
}

func quietConfig(worker string) Config {
	return Config{
		StreamName:        "test-stream",
		WorkerID:          worker,
		LeaseDuration:     50 * time.Millisecond,
		RenewInterval:     10 * time.Millisecond,
		PollInterval:      time.Millisecond,
		MaxRecords:        100,
		MaxProcessRetries: 2,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

// esperar aguarda uma condição sem depender de sleeps fixos.
func esperar(t *testing.T, prazo time.Duration, cond func() bool) bool {
	t.Helper()
	limite := time.Now().Add(prazo)
	for time.Now().Before(limite) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return false
}

// ---------------------------------------------------------------------------
// Testes
// ---------------------------------------------------------------------------

func TestDescobreShardsECriaLeases(t *testing.T) {
	fk := newFakeKinesis("shard-0", "shard-1", "shard-2")
	store := newMemStore()

	c := New(fk, store, HandlerFunc(func(context.Context, string, []types.Record) error { return nil }), quietConfig("w1"))

	if err := c.discoverShards(context.Background()); err != nil {
		t.Fatalf("discoverShards: %v", err)
	}

	leases, _ := store.List(context.Background())
	if len(leases) != 3 {
		t.Fatalf("esperava 3 leases criados, obteve %d", len(leases))
	}

	// Segunda descoberta não pode duplicar nem sobrescrever.
	if err := c.discoverShards(context.Background()); err != nil {
		t.Fatalf("segunda descoberta: %v", err)
	}
	if leases, _ = store.List(context.Background()); len(leases) != 3 {
		t.Errorf("descoberta duplicou leases: %d", len(leases))
	}
}

func TestProcessaRegistrosEGravaCheckpoint(t *testing.T) {
	fk := newFakeKinesis("shard-0")
	fk.put("shard-0", "seq-1", "seq-2", "seq-3")
	store := newMemStore()

	var mu sync.Mutex
	var vistos []string
	handler := HandlerFunc(func(_ context.Context, _ string, recs []types.Record) error {
		mu.Lock()
		defer mu.Unlock()
		for _, r := range recs {
			vistos = append(vistos, aws.ToString(r.SequenceNumber))
		}
		return nil
	})

	c := New(fk, store, handler, quietConfig("w1"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c.cycle(ctx)

	if !esperar(t, time.Second, func() bool { return store.get("shard-0").Checkpoint == "seq-3" }) {
		t.Fatalf("checkpoint não avançou: %+v", store.get("shard-0"))
	}

	mu.Lock()
	defer mu.Unlock()
	if len(vistos) != 3 {
		t.Errorf("registros processados=%v, esperava 3", vistos)
	}
}

// Após um restart, retomar do checkpoint é o que evita tanto buraco quanto
// reprocessamento em massa do stream inteiro.
func TestRetomaDoCheckpoint(t *testing.T) {
	fk := newFakeKinesis("shard-0")
	fk.put("shard-0", "seq-1", "seq-2", "seq-3", "seq-4")

	store := newMemStore()
	store.items["shard-0"] = Lease{ShardID: "shard-0", Checkpoint: "seq-2"}

	var mu sync.Mutex
	var vistos []string
	handler := HandlerFunc(func(_ context.Context, _ string, recs []types.Record) error {
		mu.Lock()
		defer mu.Unlock()
		for _, r := range recs {
			vistos = append(vistos, aws.ToString(r.SequenceNumber))
		}
		return nil
	})

	c := New(fk, store, handler, quietConfig("w1"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c.cycle(ctx)

	if !esperar(t, time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(vistos) == 2
	}) {
		mu.Lock()
		t.Fatalf("esperava apenas os registros após seq-2, obteve %v", vistos)
	}

	mu.Lock()
	defer mu.Unlock()
	if vistos[0] != "seq-3" || vistos[1] != "seq-4" {
		t.Errorf("retomada incorreta: %v", vistos)
	}

	// O iterador precisa ter sido pedido a partir da sequência do checkpoint.
	fk.mu.Lock()
	defer fk.mu.Unlock()
	if len(fk.iterReqs) == 0 || fk.iterReqs[0].ShardIteratorType != types.ShardIteratorTypeAfterSequenceNumber {
		t.Errorf("iterador não usou AFTER_SEQUENCE_NUMBER: %+v", fk.iterReqs)
	}
}

// Um worker guloso que tomasse dez shards de uma vez viraria o novo gargalo.
func TestTomaNoMaximoUmLeasePorCiclo(t *testing.T) {
	fk := newFakeKinesis("shard-0", "shard-1", "shard-2")
	store := newMemStore()

	c := New(fk, store, HandlerFunc(func(context.Context, string, []types.Record) error { return nil }), quietConfig("w1"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c.cycle(ctx)
	if got := c.Stats().OwnedShards; got != 1 {
		t.Fatalf("após 1 ciclo, shards possuídos=%d, esperava 1", got)
	}

	c.cycle(ctx)
	if got := c.Stats().OwnedShards; got != 2 {
		t.Fatalf("após 2 ciclos, shards possuídos=%d, esperava 2", got)
	}
}

// Dois donos escrevendo as mesmas velas produziriam volume duplicado: perder o
// lease precisa parar o processamento imediatamente.
func TestPerdaDeLeaseInterrompeOProcessamento(t *testing.T) {
	fk := newFakeKinesis("shard-0")
	store := newMemStore()

	c := New(fk, store, HandlerFunc(func(context.Context, string, []types.Record) error { return nil }), quietConfig("w1"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c.cycle(ctx)
	if c.Stats().OwnedShards != 1 {
		t.Fatal("o worker deveria possuir o shard")
	}

	// Outro worker toma o shard por baixo dos panos.
	l := store.get("shard-0")
	if _, err := store.Take(ctx, "shard-0", "w2", l.Counter); err != nil {
		t.Fatalf("tomada pelo w2: %v", err)
	}

	c.cycle(ctx) // a renovação do w1 vai falhar

	if !esperar(t, time.Second, func() bool { return c.Stats().OwnedShards == 0 }) {
		t.Fatal("o worker continuou processando após perder o lease")
	}
	if c.Stats().LeasesLost == 0 {
		t.Error("perda de lease não foi contabilizada")
	}
}

// Falha transitória do destino (banco fora do ar) não pode avançar o
// checkpoint: os registros precisam ser reprocessados.
func TestFalhaNoHandlerNaoAvancaCheckpoint(t *testing.T) {
	fk := newFakeKinesis("shard-0")
	fk.put("shard-0", "seq-1")
	store := newMemStore()

	var tentativas int
	var mu sync.Mutex
	handler := HandlerFunc(func(context.Context, string, []types.Record) error {
		mu.Lock()
		defer mu.Unlock()
		tentativas++
		return errors.New("timestream indisponível")
	})

	c := New(fk, store, handler, quietConfig("w1"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c.cycle(ctx)

	// MaxProcessRetries=2 → 3 tentativas antes de devolver o shard.
	if !esperar(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return tentativas >= 3
	}) {
		t.Fatalf("esperava ao menos 3 tentativas, obteve %d", tentativas)
	}

	if cp := store.get("shard-0").Checkpoint; cp != "" {
		t.Errorf("checkpoint avançou apesar da falha: %q", cp)
	}
	if c.Stats().ProcessErrors == 0 {
		t.Error("erros de processamento não foram contabilizados")
	}
}

// Resharding encerra o shard antigo; ele precisa ser marcado como concluído
// para que nenhum worker volte a tentar lê-lo.
func TestShardEncerradoEhMarcadoComoConcluido(t *testing.T) {
	fk := newFakeKinesis("shard-0")
	fk.put("shard-0", "seq-1")
	fk.closed["shard-0"] = true
	store := newMemStore()

	c := New(fk, store, HandlerFunc(func(context.Context, string, []types.Record) error { return nil }), quietConfig("w1"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c.cycle(ctx)

	if !esperar(t, time.Second, func() bool { return store.get("shard-0").Finished }) {
		t.Fatalf("shard não foi marcado como concluído: %+v", store.get("shard-0"))
	}

	// Um lease concluído não pode ser reassumido.
	c.cycle(ctx)
	if got := c.Stats().OwnedShards; got != 0 {
		t.Errorf("shard concluído foi reassumido: %d", got)
	}
}

// Shutdown gracioso encurta a janela cega de um deploy: o próximo worker
// assume na hora, em vez de esperar o lease expirar.
func TestShutdownLiberaOsLeases(t *testing.T) {
	fk := newFakeKinesis("shard-0")
	store := newMemStore()

	c := New(fk, store, HandlerFunc(func(context.Context, string, []types.Record) error { return nil }), quietConfig("w1"))
	ctx, cancel := context.WithCancel(context.Background())

	c.cycle(ctx)
	if c.Stats().OwnedShards != 1 {
		t.Fatal("o worker deveria possuir o shard")
	}

	cancel()
	c.shutdown()

	if owner := store.get("shard-0").Owner; owner != "" {
		t.Errorf("lease continua preso a %q após o shutdown", owner)
	}
}

// Lease órfão (dono morto sem liberar) só pode ser tomado depois que o
// contador ficar parado por LeaseDuration — antes disso, seria roubo de um
// worker saudável apenas lento.
func TestLeaseOrfaoSoEhTomadoAposExpirar(t *testing.T) {
	fk := newFakeKinesis("shard-0")
	store := newMemStore()
	store.items["shard-0"] = Lease{ShardID: "shard-0", Owner: "worker-morto", Counter: 7}

	cfg := quietConfig("w1")
	cfg.LeaseDuration = 80 * time.Millisecond
	c := New(fk, store, HandlerFunc(func(context.Context, string, []types.Record) error { return nil }), cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c.cycle(ctx) // primeira observação do contador
	if got := c.Stats().OwnedShards; got != 0 {
		t.Fatalf("tomou lease de outro worker imediatamente: %d", got)
	}

	c.cycle(ctx) // contador ainda parado, mas dentro da tolerância
	if got := c.Stats().OwnedShards; got != 0 {
		t.Fatalf("tomou lease antes de expirar: %d", got)
	}

	time.Sleep(cfg.LeaseDuration + 20*time.Millisecond)
	c.cycle(ctx)

	if !esperar(t, time.Second, func() bool { return c.Stats().OwnedShards == 1 }) {
		t.Fatal("lease órfão não foi assumido após expirar")
	}
	if store.get("shard-0").Owner != "w1" {
		t.Errorf("dono do lease=%q, esperava w1", store.get("shard-0").Owner)
	}
}
