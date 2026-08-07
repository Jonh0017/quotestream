// Package resilience reúne as primitivas de tolerância a falhas usadas por
// todos os serviços: backoff exponencial com jitter e um circuit breaker
// simples para dependências externas.
package resilience

import (
	"context"
	"math"
	"math/rand/v2"
	"sync"
	"time"
)

// Backoff implementa exponential backoff com "full jitter".
//
// O jitter não é cosmético: quando a Alpaca ou o Kinesis derruba conexões, N
// tasks Fargate reconectam simultaneamente e um backoff determinístico faz
// todas baterem no mesmo milissegundo, prolongando a indisponibilidade
// (thundering herd). Full jitter dispersa as tentativas no intervalo.
type Backoff struct {
	Min    time.Duration
	Max    time.Duration
	Factor float64

	mu      sync.Mutex
	attempt int
}

// NewBackoff devolve um backoff com os defaults usados no ingester.
func NewBackoff() *Backoff {
	return &Backoff{Min: 500 * time.Millisecond, Max: 30 * time.Second, Factor: 2}
}

// Next devolve a próxima espera e incrementa a tentativa.
func (b *Backoff) Next() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	ceiling := float64(b.Min) * math.Pow(b.Factor, float64(b.attempt))
	if ceiling > float64(b.Max) {
		ceiling = float64(b.Max)
	}
	b.attempt++
	// Full jitter: uniforme em [Min, ceiling].
	span := ceiling - float64(b.Min)
	if span <= 0 {
		return b.Min
	}
	return b.Min + time.Duration(rand.Float64()*span)
}

// Attempt informa quantas tentativas consecutivas falharam.
func (b *Backoff) Attempt() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.attempt
}

// Reset zera o contador. Deve ser chamado só depois que a conexão provou estar
// saudável (autenticada e recebendo dados), nunca logo após o dial — caso
// contrário um servidor que aceita e derruba imediatamente vira loop apertado.
func (b *Backoff) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.attempt = 0
}

// Sleep aguarda a próxima janela de backoff respeitando o cancelamento do
// contexto. Retorna false se o contexto morreu durante a espera.
func (b *Backoff) Sleep(ctx context.Context) bool {
	t := time.NewTimer(b.Next())
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
