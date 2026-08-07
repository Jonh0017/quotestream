package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jonhjinkins/quotestream/internal/pubsub"
)

// O hub é o ponto mais concorrido do sistema: milhares de conexões entrando e
// saindo enquanto o fan-out entrega mensagens. Este teste existe para dar ao
// detector de corridas um caminho realmente paralelo — sem ele, `-race` não
// prova nada sobre o hub.
func TestHubSobEstresseConcorrente(t *testing.T) {
	h, _ := testHub(t)
	ctx := context.Background()

	simbolos := []string{"AAPL", "MSFT", "NVDA", "TSLA", "AMZN"}
	fim := make(chan struct{})
	var wg sync.WaitGroup

	// Produtores: fan-out contínuo em todos os símbolos.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-fim:
					return
				default:
				}
				for _, s := range simbolos {
					msg, _ := pubsub.NewMessage(pubsub.TypeTrade, s, time.Now(), map[string]float64{"price": 1})
					h.fanout(msg)
				}
			}
		}()
	}

	// Clientes: conectam, assinam, cancelam e desconectam sem parar.
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				select {
				case <-fim:
					return
				default:
				}
				c := newClient(nil, 8)
				h.add(c)
				h.subscribe(ctx, c, simbolos)
				h.unsubscribe(ctx, c, simbolos[:2])
				// Drena um pouco, como um cliente real faria.
				select {
				case <-c.send:
				default:
				}
				h.remove(ctx, c)
			}
		}()
	}

	// Leitores das métricas, concorrentes com tudo o mais.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-fim:
				return
			default:
				h.mu.RLock()
				_, _ = len(h.clients), len(h.bySymbol)
				h.mu.RUnlock()
			}
		}
	}()

	time.Sleep(300 * time.Millisecond)
	close(fim)
	wg.Wait()

	// Depois que todos os clientes saíram, o índice não pode reter resíduo —
	// vazamento aqui significaria o gateway assinando no Redis para sempre.
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.clients) != 0 {
		t.Errorf("clientes vazados: %d", len(h.clients))
	}
	if len(h.bySymbol) != 0 {
		t.Errorf("assinaturas vazadas: %v", h.bySymbol)
	}
}

// Fechar o cliente enquanto o fan-out escreve nele é a corrida mais provável
// em produção: o writePump fecha por erro de rede no exato instante em que uma
// vela é publicada.
func TestFechamentoConcorrenteComFanout(t *testing.T) {
	h, _ := testHub(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		c := newClient(nil, 4)
		h.add(c)
		h.subscribe(ctx, c, []string{"AAPL"})

		wg.Add(2)
		go func() {
			defer wg.Done()
			msg, _ := pubsub.NewMessage(pubsub.TypeBar, "AAPL", time.Now(), map[string]float64{"close": 1})
			for j := 0; j < 20; j++ {
				h.fanout(msg)
			}
		}()
		go func() {
			defer wg.Done()
			c.close()
			h.remove(ctx, c)
		}()
	}
	wg.Wait()
}
