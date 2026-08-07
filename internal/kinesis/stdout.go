package kinesis

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

// StdoutProducer escreve os registros em um io.Writer em vez de enviá-los à
// AWS. É o modo padrão de execução local e o que atende ao requisito da Fase 1
// ("imprimir a saída no console"), mantendo exatamente a mesma interface que o
// StreamProducer — trocar um pelo outro é uma variável de ambiente.
type StdoutProducer struct {
	mu  sync.Mutex
	w   io.Writer
	pub atomic.Uint64
}

// NewStdoutProducer cria o produtor de console.
func NewStdoutProducer(w io.Writer) *StdoutProducer { return &StdoutProducer{w: w} }

// Publish imprime o registro. O mutex evita entrelaçamento de linhas quando
// múltiplas goroutines de ingestão escrevem ao mesmo tempo.
func (p *StdoutProducer) Publish(_ context.Context, rec Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := fmt.Fprintf(p.w, "[kinesis:dry-run] pk=%-6s %s\n", rec.PartitionKey, rec.Data); err != nil {
		return err
	}
	p.pub.Add(1)
	return nil
}

func (p *StdoutProducer) Flush(context.Context) error { return nil }
func (p *StdoutProducer) Close() error                { return nil }

func (p *StdoutProducer) Stats() Stats {
	n := p.pub.Load()
	return Stats{Published: n, Delivered: n}
}
