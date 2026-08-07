package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisBus implementa Publisher e Subscriber sobre o Pub/Sub do Redis
// (ElastiCache em produção).
type RedisBus struct {
	client *redis.Client
	log    *slog.Logger
}

// RedisConfig parametriza a conexão.
type RedisConfig struct {
	Addr     string
	Password string
	DB       int
	Logger   *slog.Logger
}

func NewRedis(cfg RedisConfig) *RedisBus {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &RedisBus{
		client: redis.NewClient(&redis.Options{
			Addr:     cfg.Addr,
			Password: cfg.Password,
			DB:       cfg.DB,
			// Um Redis fora do ar não pode travar o pipeline de cálculo: o
			// timeout curto transforma indisponibilidade em erro rápido, que o
			// chamador registra e ignora.
			DialTimeout:  2 * time.Second,
			ReadTimeout:  2 * time.Second,
			WriteTimeout: 2 * time.Second,
			PoolSize:     20,
		}),
		log: cfg.Logger,
	}
}

func (r *RedisBus) Ping(ctx context.Context) error {
	if err := r.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("pubsub: Redis inacessível em %s: %w", r.client.Options().Addr, err)
	}
	return nil
}

func (r *RedisBus) Publish(ctx context.Context, m Message) error {
	payload, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("pubsub: serialização: %w", err)
	}
	if err := r.client.Publish(ctx, Channel(m.Symbol), payload).Err(); err != nil {
		return fmt.Errorf("pubsub: publicação em %s: %w", Channel(m.Symbol), err)
	}
	return nil
}

func (r *RedisBus) Close() error { return r.client.Close() }

// NewSubscriber abre uma assinatura dinâmica: canais entram e saem conforme os
// clientes do WebSocket se conectam e desconectam.
func (r *RedisBus) NewSubscriber(ctx context.Context, buffer int) Subscriber {
	if buffer <= 0 {
		buffer = 4096
	}

	sub := &redisSub{
		ps:  r.client.Subscribe(ctx),
		ch:  make(chan Message, buffer),
		log: r.log,
	}
	sub.wg.Add(1)
	go sub.pump()
	return sub
}

type redisSub struct {
	ps   *redis.PubSub
	ch   chan Message
	log  *slog.Logger
	wg   sync.WaitGroup
	once sync.Once
}

func (s *redisSub) Subscribe(ctx context.Context, symbols ...string) error {
	if len(symbols) == 0 {
		return nil
	}
	canais := make([]string, len(symbols))
	for i, sym := range symbols {
		canais[i] = Channel(sym)
	}
	if err := s.ps.Subscribe(ctx, canais...); err != nil {
		return fmt.Errorf("pubsub: assinatura: %w", err)
	}
	return nil
}

func (s *redisSub) Unsubscribe(ctx context.Context, symbols ...string) error {
	if len(symbols) == 0 {
		return nil
	}
	canais := make([]string, len(symbols))
	for i, sym := range symbols {
		canais[i] = Channel(sym)
	}
	if err := s.ps.Unsubscribe(ctx, canais...); err != nil {
		return fmt.Errorf("pubsub: cancelamento de assinatura: %w", err)
	}
	return nil
}

func (s *redisSub) Messages() <-chan Message { return s.ch }

// pump traduz o canal do go-redis para o nosso envelope.
func (s *redisSub) pump() {
	defer s.wg.Done()
	defer close(s.ch)

	for msg := range s.ps.Channel() {
		var m Message
		if err := json.Unmarshal([]byte(msg.Payload), &m); err != nil {
			s.log.Warn("mensagem inválida no pub/sub", "canal", msg.Channel, "erro", err)
			continue
		}
		if m.Symbol == "" {
			m.Symbol = SymbolFromChannel(msg.Channel)
		}

		select {
		case s.ch <- m:
		default:
			// Buffer cheio significa gateway sobrecarregado. Descartar a
			// mensagem mais nova é melhor que bloquear o pump e travar TODAS as
			// assinaturas desta instância.
			s.log.Warn("buffer de assinatura cheio, mensagem descartada", "simbolo", m.Symbol)
		}
	}
}

func (s *redisSub) Close() error {
	var err error
	s.once.Do(func() {
		err = s.ps.Close()
		s.wg.Wait()
	})
	return err
}
