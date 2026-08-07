package main

import (
	"context"
	"sync"
	"testing"
	"time"

	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// Em produção o consumer chama Process de várias goroutines (uma por shard)
// enquanto o flushLoop percorre todos os estados e o reportMetrics agrega as
// estatísticas. Este teste reproduz exatamente esse arranjo — é o caminho pelo
// qual o `-race` avalia o isolamento por shard.
func TestProcessadorSobEstresseConcorrente(t *testing.T) {
	p, _, writer, _ := montar(t, testConfig())
	defer writer.Close()

	ctx, cancel := context.WithCancel(context.Background())

	// O flush periódico roda em paralelo com o processamento, como no serviço.
	var infra sync.WaitGroup
	infra.Add(2)
	go func() { defer infra.Done(); p.flushLoop(ctx) }()
	go func() {
		defer infra.Done()
		for ctx.Err() == nil {
			_ = p.aggregateStats()
			time.Sleep(time.Millisecond)
		}
	}()

	simbolosPorShard := map[string][]string{
		"shard-0": {"AAPL", "MSFT"},
		"shard-1": {"NVDA", "TSLA"},
		"shard-2": {"AMZN", "GOOGL"},
		"shard-3": {"META", "NFLX"},
	}

	var shards sync.WaitGroup
	for shard, simbolos := range simbolosPorShard {
		shards.Add(1)
		go func(shard string, simbolos []string) {
			defer shards.Done()
			var id uint64
			for i := 0; i < 300; i++ {
				var recs []kinesistypes.Record
				for _, s := range simbolos {
					id++
					ev := tradeEv(s, inicio.Add(time.Duration(i)*10*time.Second), 100+float64(i%20), 10, id)
					recs = append(recs, registro(ev, "seq"))
				}
				if err := p.Process(context.Background(), shard, recs); err != nil {
					t.Errorf("Process no %s: %v", shard, err)
					return
				}
			}
		}(shard, simbolos)
	}

	shards.Wait()
	cancel()
	infra.Wait()

	if p.trades.Load() == 0 {
		t.Fatal("nenhum trade processado")
	}
	if p.bars.Load() == 0 {
		t.Fatal("nenhuma vela fechada")
	}

	// Cada shard mantém apenas os seus próprios símbolos — é o que dispensa
	// locks no caminho quente.
	if len(p.shards) != len(simbolosPorShard) {
		t.Errorf("estados de shard=%d, esperava %d", len(p.shards), len(simbolosPorShard))
	}
	for id, st := range p.shards {
		st.mu.Lock()
		n := st.agg.Stats().Symbols
		st.mu.Unlock()
		if n != 2 {
			t.Errorf("shard %s acompanha %d símbolos, esperava 2", id, n)
		}
	}
}

// Shutdown concorrente com processamento é o caminho de todo deploy: as velas
// em construção precisam sair sem corromper o estado.
func TestShutdownConcorrenteComProcessamento(t *testing.T) {
	p, _, writer, _ := montar(t, testConfig())
	defer writer.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			ev := tradeEv("AAPL", inicio.Add(time.Duration(i)*time.Second), 100, 10, uint64(i+1))
			_ = p.Process(context.Background(), "shard-0", []kinesistypes.Record{registro(ev, "seq")})
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		p.shutdown(context.Background())
	}()

	wg.Wait()

	// Uma segunda chamada acontece quando o Run retorna após o cancelamento;
	// precisa ser inofensiva.
	p.shutdown(context.Background())
}
