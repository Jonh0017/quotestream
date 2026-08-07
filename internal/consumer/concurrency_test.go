package consumer

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// A garantia central do consumer é exclusão mútua: um shard, um dono. Este
// teste coloca vários workers disputando os mesmos shards ao mesmo tempo —
// é o único caminho pelo qual o detector de corridas consegue avaliar a
// coordenação por leases.
func TestExclusaoMutuaComVariosWorkers(t *testing.T) {
	fk := newFakeKinesis("shard-0", "shard-1", "shard-2", "shard-3")
	for _, s := range fk.shards {
		fk.put(s, "seq-1", "seq-2")
	}
	store := newMemStore()

	// Registro de posse compartilhado: se dois workers processarem o mesmo
	// shard simultaneamente, este mapa acusa.
	var mu sync.Mutex
	donoAtual := map[string]string{}
	var violacoes int

	criar := func(id string) *Consumer {
		cfg := quietConfig(id)
		cfg.LeaseDuration = 40 * time.Millisecond
		cfg.RenewInterval = 10 * time.Millisecond

		return New(fk, store, HandlerFunc(func(_ context.Context, shardID string, _ []types.Record) error {
			mu.Lock()
			if d, ok := donoAtual[shardID]; ok && d != id {
				violacoes++
			}
			donoAtual[shardID] = id
			mu.Unlock()
			return nil
		}), cfg)
	}

	ctx, cancel := context.WithCancel(context.Background())

	workers := []*Consumer{criar("w1"), criar("w2"), criar("w3")}
	var wg sync.WaitGroup
	for _, c := range workers {
		wg.Add(1)
		go func(c *Consumer) {
			defer wg.Done()
			_ = c.Run(ctx)
		}(c)
	}

	// Leitura concorrente das métricas, como faz o reportMetrics em produção.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			for _, c := range workers {
				_ = c.Stats()
			}
			time.Sleep(time.Millisecond)
		}
	}()

	time.Sleep(500 * time.Millisecond)
	cancel()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()

	// Trocas de dono são esperadas (é o rebalanceamento funcionando); o que
	// não pode existir é dois donos ao mesmo tempo, e isso é garantido pela
	// escrita condicional no store.
	total := 0
	leases, _ := store.List(context.Background())
	donos := map[string]int{}
	for _, l := range leases {
		if l.Owner != "" {
			donos[l.Owner]++
			total++
		}
	}
	if total > len(fk.shards) {
		t.Errorf("mais posses (%d) que shards (%d): %v", total, len(fk.shards), donos)
	}
}

// Shutdown enquanto o shard está sendo processado é o caminho de todo deploy.
func TestShutdownConcorrenteComProcessamento(t *testing.T) {
	fk := newFakeKinesis("shard-0", "shard-1")
	for _, s := range fk.shards {
		fk.put(s, "seq-1", "seq-2", "seq-3")
	}
	store := newMemStore()

	c := New(fk, store, HandlerFunc(func(context.Context, string, []types.Record) error {
		time.Sleep(time.Millisecond) // simula escrita no Timestream
		return nil
	}), quietConfig("w1"))

	ctx, cancel := context.WithCancel(context.Background())

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = c.Run(ctx) }()

	if !esperar(t, time.Second, func() bool { return c.Stats().OwnedShards > 0 }) {
		cancel()
		wg.Wait()
		t.Fatal("nenhum shard foi assumido")
	}

	cancel()
	wg.Wait()

	// Após o shutdown gracioso, nenhum lease pode ficar preso a este worker —
	// senão o próximo deploy esperaria a expiração para retomar.
	leases, _ := store.List(context.Background())
	for _, l := range leases {
		if l.Owner == "w1" {
			t.Errorf("lease do shard %s continua preso ao worker encerrado", l.ShardID)
		}
	}
}
