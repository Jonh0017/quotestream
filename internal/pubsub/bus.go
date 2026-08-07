// Package pubsub transporta o resultado da Fase 3 até o gateway WebSocket da
// Fase 4.
//
// O Kinesis não serve para isso: ele é ordenado, durável e particionado por
// shard — ótimo para processamento, péssimo para entregar a mesma mensagem a N
// gateways ao mesmo tempo. Pub/Sub é efêmero e faz fan-out nativo, que é
// exatamente o que a entrega em tempo real precisa. Perder uma mensagem aqui é
// aceitável: o dado já está persistido no Timestream.
package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Tipos de mensagem trafegados.
const (
	TypeTrade     = "trade"
	TypeBar       = "bar"
	TypeIndicator = "indicator"
)

// Message é o envelope entregue aos clientes.
type Message struct {
	Type   string          `json:"type"`
	Symbol string          `json:"symbol"`
	Time   time.Time       `json:"time"`
	Data   json.RawMessage `json:"data"`
}

// NewMessage serializa o payload dentro do envelope.
func NewMessage(tipo, symbol string, ts time.Time, payload any) (Message, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return Message{}, fmt.Errorf("pubsub: serialização de %s: %w", tipo, err)
	}
	return Message{Type: tipo, Symbol: symbol, Time: ts, Data: data}, nil
}

// Channel é o canal de um ticker. Um canal por símbolo (em vez de um canal
// único com filtro no cliente) evita que cada gateway receba o mercado inteiro
// para descartar 99% dele.
func Channel(symbol string) string { return "md:" + strings.ToUpper(symbol) }

// SymbolFromChannel é o inverso de Channel.
func SymbolFromChannel(ch string) string { return strings.TrimPrefix(ch, "md:") }

// Publisher é o lado da Fase 3.
type Publisher interface {
	Publish(ctx context.Context, m Message) error
	Close() error
}

// Subscriber é o lado do gateway. As assinaturas mudam em tempo de execução,
// conforme os clientes entram e saem.
type Subscriber interface {
	Subscribe(ctx context.Context, symbols ...string) error
	Unsubscribe(ctx context.Context, symbols ...string) error
	Messages() <-chan Message
	Close() error
}

// ---------------------------------------------------------------------------
// Implementação em memória
// ---------------------------------------------------------------------------

// Memory é um barramento local, usado em testes e para rodar o sistema inteiro
// na máquina do desenvolvedor sem subir um Redis.
type Memory struct {
	mu     sync.RWMutex
	subs   map[string]map[*memSub]struct{}
	closed bool
}

type memSub struct {
	bus     *Memory
	ch      chan Message
	mu      sync.Mutex
	symbols map[string]struct{}
	closed  bool
}

func NewMemory() *Memory {
	return &Memory{subs: map[string]map[*memSub]struct{}{}}
}

func (m *Memory) Publish(_ context.Context, msg Message) error {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for s := range m.subs[Channel(msg.Symbol)] {
		select {
		case s.ch <- msg:
		default:
			// Assinante lento não pode segurar o publicador: a Fase 3 precisa
			// seguir processando o mercado.
		}
	}
	return nil
}

func (m *Memory) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}

// NewSubscriber cria um assinante ligado a este barramento.
func (m *Memory) NewSubscriber(buffer int) Subscriber {
	if buffer <= 0 {
		buffer = 1024
	}
	return &memSub{bus: m, ch: make(chan Message, buffer), symbols: map[string]struct{}{}}
}

func (s *memSub) Subscribe(_ context.Context, symbols ...string) error {
	s.bus.mu.Lock()
	defer s.bus.mu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sym := range symbols {
		ch := Channel(sym)
		if s.bus.subs[ch] == nil {
			s.bus.subs[ch] = map[*memSub]struct{}{}
		}
		s.bus.subs[ch][s] = struct{}{}
		s.symbols[ch] = struct{}{}
	}
	return nil
}

func (s *memSub) Unsubscribe(_ context.Context, symbols ...string) error {
	s.bus.mu.Lock()
	defer s.bus.mu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sym := range symbols {
		ch := Channel(sym)
		delete(s.bus.subs[ch], s)
		if len(s.bus.subs[ch]) == 0 {
			delete(s.bus.subs, ch)
		}
		delete(s.symbols, ch)
	}
	return nil
}

func (s *memSub) Messages() <-chan Message { return s.ch }

func (s *memSub) Close() error {
	s.bus.mu.Lock()
	for ch := range s.symbols {
		delete(s.bus.subs[ch], s)
		if len(s.bus.subs[ch]) == 0 {
			delete(s.bus.subs, ch)
		}
	}
	s.bus.mu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
	return nil
}
