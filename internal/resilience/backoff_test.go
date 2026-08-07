package resilience

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestBackoffCresceERespeitaOTeto(t *testing.T) {
	b := &Backoff{Min: 100 * time.Millisecond, Max: time.Second, Factor: 2}

	var maiorVisto time.Duration
	for i := 0; i < 50; i++ {
		d := b.Next()
		if d < b.Min {
			t.Fatalf("espera %s abaixo do mínimo %s", d, b.Min)
		}
		if d > b.Max {
			t.Fatalf("espera %s acima do teto %s", d, b.Max)
		}
		maiorVisto = max(maiorVisto, d)
	}

	// Depois de dezenas de tentativas, o backoff precisa ter chegado perto do
	// teto — senão a reconexão martelaria o provedor indefinidamente.
	if maiorVisto < b.Max/2 {
		t.Errorf("maior espera observada=%s, esperava aproximar-se de %s", maiorVisto, b.Max)
	}
}

// Sem jitter, N tasks reconectam no mesmo milissegundo após uma queda do
// provedor e prolongam a indisponibilidade (thundering herd).
func TestJitterDispersaAsTentativas(t *testing.T) {
	distintos := map[time.Duration]bool{}

	for i := 0; i < 200; i++ {
		b := NewBackoff()
		// Avança até uma faixa larga o bastante para o jitter ser visível.
		for j := 0; j < 6; j++ {
			b.Next()
		}
		distintos[b.Next()] = true
	}

	if len(distintos) < 50 {
		t.Errorf("apenas %d esperas distintas em 200 execuções: o jitter não está dispersando", len(distintos))
	}
}

func TestResetVoltaAoInicio(t *testing.T) {
	b := &Backoff{Min: 10 * time.Millisecond, Max: 5 * time.Second, Factor: 2}

	for i := 0; i < 10; i++ {
		b.Next()
	}
	if b.Attempt() != 10 {
		t.Fatalf("tentativas=%d, esperava 10", b.Attempt())
	}

	b.Reset()
	if b.Attempt() != 0 {
		t.Errorf("Reset não zerou o contador: %d", b.Attempt())
	}
	// Com o contador zerado, a próxima espera volta ao piso.
	if d := b.Next(); d > 20*time.Millisecond {
		t.Errorf("espera após Reset=%s, esperava próxima do mínimo", d)
	}
}

func TestSleepRespeitaOCancelamento(t *testing.T) {
	b := &Backoff{Min: 5 * time.Second, Max: 10 * time.Second, Factor: 2}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	inicio := time.Now()
	if b.Sleep(ctx) {
		t.Error("Sleep deveria devolver false quando o contexto morre")
	}
	// Um shutdown não pode esperar o backoff inteiro para encerrar a task.
	if decorrido := time.Since(inicio); decorrido > time.Second {
		t.Errorf("Sleep travou por %s após o cancelamento", decorrido)
	}
}

func TestSleepCompletaQuandoNaoCancelado(t *testing.T) {
	b := &Backoff{Min: 5 * time.Millisecond, Max: 10 * time.Millisecond, Factor: 2}

	if !b.Sleep(context.Background()) {
		t.Error("Sleep deveria devolver true ao completar a espera")
	}
}

// O ingester usa o mesmo Backoff em várias goroutines de conexão.
func TestBackoffEhSeguroSobConcorrencia(t *testing.T) {
	b := NewBackoff()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				b.Next()
				_ = b.Attempt()
				if j%100 == 0 {
					b.Reset()
				}
			}
		}(i)
	}
	wg.Wait()
}

// Configuração incompleta não pode gerar espera zero, que viraria laço apertado.
func TestBackoffComConfiguracaoDegenerada(t *testing.T) {
	b := &Backoff{Min: time.Second, Max: time.Second, Factor: 2} // sem faixa de jitter

	for i := 0; i < 5; i++ {
		if d := b.Next(); d != time.Second {
			t.Errorf("espera=%s, esperava exatamente o mínimo", d)
		}
	}
}
