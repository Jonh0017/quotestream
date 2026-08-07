package pubsub

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestMemoryEntregaSomenteAosAssinantesDoSimbolo(t *testing.T) {
	bus := NewMemory()
	ctx := context.Background()

	aapl := bus.NewSubscriber(4)
	msft := bus.NewSubscriber(4)
	defer aapl.Close()
	defer msft.Close()

	if err := aapl.Subscribe(ctx, "AAPL"); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := msft.Subscribe(ctx, "MSFT"); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	msg, err := NewMessage(TypeTrade, "AAPL", time.Now(), map[string]float64{"price": 195.5})
	if err != nil {
		t.Fatalf("NewMessage: %v", err)
	}
	if err := bus.Publish(ctx, msg); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case got := <-aapl.Messages():
		if got.Symbol != "AAPL" || got.Type != TypeTrade {
			t.Errorf("mensagem incorreta: %+v", got)
		}
		var payload map[string]float64
		if err := json.Unmarshal(got.Data, &payload); err != nil {
			t.Fatalf("payload inválido: %v", err)
		}
		if payload["price"] != 195.5 {
			t.Errorf("preço=%v", payload["price"])
		}
	case <-time.After(time.Second):
		t.Fatal("assinante de AAPL não recebeu")
	}

	select {
	case got := <-msft.Messages():
		t.Errorf("assinante de MSFT recebeu %+v", got)
	default:
	}
}

// O caso de vários gateways acompanhando o mesmo ticker: todos precisam receber.
func TestMemoryFazFanout(t *testing.T) {
	bus := NewMemory()
	ctx := context.Background()

	subs := make([]Subscriber, 3)
	for i := range subs {
		subs[i] = bus.NewSubscriber(4)
		if err := subs[i].Subscribe(ctx, "AAPL"); err != nil {
			t.Fatalf("subscribe: %v", err)
		}
		defer subs[i].Close()
	}

	msg, _ := NewMessage(TypeBar, "AAPL", time.Now(), map[string]any{"close": 100})
	_ = bus.Publish(ctx, msg)

	for i, s := range subs {
		select {
		case <-s.Messages():
		case <-time.After(time.Second):
			t.Errorf("assinante %d não recebeu", i)
		}
	}
}

// Assinante lento não pode segurar o publicador: a Fase 3 precisa seguir
// processando o mercado mesmo com um gateway travado.
func TestPublishNaoBloqueiaComAssinanteLento(t *testing.T) {
	bus := NewMemory()
	ctx := context.Background()

	lento := bus.NewSubscriber(1)
	defer lento.Close()
	_ = lento.Subscribe(ctx, "AAPL")

	msg, _ := NewMessage(TypeTrade, "AAPL", time.Now(), map[string]int{"n": 1})

	feito := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ {
			_ = bus.Publish(ctx, msg)
		}
		close(feito)
	}()

	select {
	case <-feito:
	case <-time.After(2 * time.Second):
		t.Fatal("Publish bloqueou por causa de um assinante lento")
	}
}

func TestUnsubscribeInterrompeAEntrega(t *testing.T) {
	bus := NewMemory()
	ctx := context.Background()

	s := bus.NewSubscriber(4)
	defer s.Close()
	_ = s.Subscribe(ctx, "AAPL")
	_ = s.Unsubscribe(ctx, "AAPL")

	msg, _ := NewMessage(TypeTrade, "AAPL", time.Now(), map[string]int{"n": 1})
	_ = bus.Publish(ctx, msg)

	select {
	case got := <-s.Messages():
		t.Errorf("recebeu após cancelar a assinatura: %+v", got)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestCloseEhIdempotente(t *testing.T) {
	bus := NewMemory()
	s := bus.NewSubscriber(2)
	_ = s.Subscribe(context.Background(), "AAPL")

	if err := s.Close(); err != nil {
		t.Fatalf("primeiro Close: %v", err)
	}
	// Fechar duas vezes acontece no caminho de shutdown; não pode entrar em
	// pânico por fechar um canal já fechado.
	if err := s.Close(); err != nil {
		t.Fatalf("segundo Close: %v", err)
	}
}

func TestChannelRoundTrip(t *testing.T) {
	if got := Channel("aapl"); got != "md:AAPL" {
		t.Errorf("Channel=%q, esperava md:AAPL", got)
	}
	if got := SymbolFromChannel("md:AAPL"); got != "AAPL" {
		t.Errorf("SymbolFromChannel=%q, esperava AAPL", got)
	}
}
