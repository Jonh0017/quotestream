// Package timestream encapsula a escrita e a consulta da camada de séries
// temporais (Fase 2).
//
// A escrita é assíncrona e em lote pelo mesmo motivo do produtor do Kinesis: o
// consumer não pode ficar preso esperando a AWS enquanto o mercado continua
// produzindo eventos.
package timestream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	tsw "github.com/aws/aws-sdk-go-v2/service/timestreamwrite"
	"github.com/aws/aws-sdk-go-v2/service/timestreamwrite/types"
)

// maxRecordsPerWrite é o limite rígido do WriteRecords. Ultrapassá-lo faz a
// requisição inteira falhar.
const maxRecordsPerWrite = 100

// WriteAPI é o subconjunto do cliente AWS usado aqui.
type WriteAPI interface {
	WriteRecords(ctx context.Context, in *tsw.WriteRecordsInput, opts ...func(*tsw.Options)) (*tsw.WriteRecordsOutput, error)
}

// Point é um registro genérico de série temporal.
type Point struct {
	Table       string
	MeasureName string
	Dimensions  map[string]string
	Time        time.Time
	Values      map[string]float64
	Longs       map[string]int64

	// Version resolve reescritas: quando uma vela é recalculada após um evento
	// atrasado, a versão maior sobrescreve a anterior. Sem isso o Timestream
	// rejeita o registro como duplicata e a correção se perde.
	Version int64
}

// Config parametriza o writer.
type Config struct {
	Database      string
	BufferSize    int
	FlushInterval time.Duration
	MaxRetries    int
	Logger        *slog.Logger
}

func (c *Config) applyDefaults() {
	if c.BufferSize <= 0 {
		c.BufferSize = 50_000
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = 500 * time.Millisecond
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = 4
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// Stats alimenta as métricas do CloudWatch.
type Stats struct {
	Accepted uint64
	Written  uint64
	Rejected uint64
	Dropped  uint64
	Failed   uint64
	Buffered int
}

var ErrBufferFull = errors.New("timestream: buffer de escrita cheio")

// Writer agrupa pontos por tabela e os grava em lote.
type Writer struct {
	cfg Config
	api WriteAPI
	in  chan Point

	wg    sync.WaitGroup
	close sync.Once

	accepted, written, rejected, dropped, failed atomic.Uint64
}

func NewWriter(api WriteAPI, cfg Config) *Writer {
	cfg.applyDefaults()
	w := &Writer{cfg: cfg, api: api, in: make(chan Point, cfg.BufferSize)}
	w.wg.Add(1)
	go w.run()
	return w
}

// Write enfileira um ponto sem bloquear.
func (w *Writer) Write(p Point) error {
	select {
	case w.in <- p:
		w.accepted.Add(1)
		return nil
	default:
		w.dropped.Add(1)
		return ErrBufferFull
	}
}

// WriteAll enfileira vários pontos e devolve quantos foram descartados.
func (w *Writer) WriteAll(points []Point) int {
	var descartados int
	for _, p := range points {
		if err := w.Write(p); err != nil {
			descartados++
		}
	}
	return descartados
}

func (w *Writer) run() {
	defer w.wg.Done()

	ticker := time.NewTicker(w.cfg.FlushInterval)
	defer ticker.Stop()

	// Lotes separados por tabela: o WriteRecords aceita uma tabela por chamada.
	lotes := make(map[string][]types.Record)

	flush := func(tabela string) {
		recs := lotes[tabela]
		if len(recs) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		w.send(ctx, tabela, recs)
		cancel()
		lotes[tabela] = recs[:0]
	}

	flushAll := func() {
		for tabela := range lotes {
			flush(tabela)
		}
	}

	for {
		select {
		case p, ok := <-w.in:
			if !ok {
				flushAll()
				return
			}
			lotes[p.Table] = append(lotes[p.Table], toRecord(p))
			if len(lotes[p.Table]) >= maxRecordsPerWrite {
				flush(p.Table)
			}
		case <-ticker.C:
			flushAll()
		}
	}
}

func (w *Writer) send(ctx context.Context, tabela string, recs []types.Record) {
	espera := 200 * time.Millisecond

	for tentativa := 0; tentativa <= w.cfg.MaxRetries; tentativa++ {
		if tentativa > 0 {
			select {
			case <-ctx.Done():
				w.failed.Add(uint64(len(recs)))
				return
			case <-time.After(espera):
			}
			espera *= 2
		}

		_, err := w.api.WriteRecords(ctx, &tsw.WriteRecordsInput{
			DatabaseName: aws.String(w.cfg.Database),
			TableName:    aws.String(tabela),
			Records:      recs,
		})
		if err == nil {
			w.written.Add(uint64(len(recs)))
			return
		}

		// Registros rejeitados são permanentes: fora da janela de retenção,
		// versão menor que a existente ou medida malformada. Repetir não
		// adianta — o certo é contabilizar e seguir, sem travar o lote inteiro.
		var rejeitados *types.RejectedRecordsException
		if errors.As(err, &rejeitados) {
			w.rejected.Add(uint64(len(rejeitados.RejectedRecords)))
			w.written.Add(uint64(len(recs) - len(rejeitados.RejectedRecords)))
			for _, r := range rejeitados.RejectedRecords {
				w.cfg.Logger.Warn("registro rejeitado pelo Timestream",
					"tabela", tabela, "indice", r.RecordIndex, "motivo", aws.ToString(r.Reason))
			}
			return
		}

		var throttle *types.ThrottlingException
		if errors.As(err, &throttle) {
			w.cfg.Logger.Warn("Timestream throttled", "tabela", tabela, "tentativa", tentativa+1)
			continue
		}

		w.cfg.Logger.Error("WriteRecords falhou", "tabela", tabela, "erro", err, "tentativa", tentativa+1)
	}

	w.failed.Add(uint64(len(recs)))
	w.cfg.Logger.Error("lote descartado após esgotar retentativas", "tabela", tabela, "registros", len(recs))
}

// Flush espera o esvaziamento do buffer.
func (w *Writer) Flush(ctx context.Context) error {
	for {
		if len(w.in) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Close drena o que restou antes de encerrar.
func (w *Writer) Close() error {
	w.close.Do(func() { close(w.in) })
	w.wg.Wait()
	return nil
}

func (w *Writer) Stats() Stats {
	return Stats{
		Accepted: w.accepted.Load(),
		Written:  w.written.Load(),
		Rejected: w.rejected.Load(),
		Dropped:  w.dropped.Load(),
		Failed:   w.failed.Load(),
		Buffered: len(w.in),
	}
}

func toRecord(p Point) types.Record {
	rec := types.Record{
		MeasureName:      aws.String(p.MeasureName),
		MeasureValueType: types.MeasureValueTypeMulti,
		Time:             aws.String(strconv.FormatInt(p.Time.UnixMilli(), 10)),
		TimeUnit:         types.TimeUnitMilliseconds,
	}
	if p.Version > 0 {
		rec.Version = aws.Int64(p.Version)
	}

	for nome, valor := range p.Dimensions {
		rec.Dimensions = append(rec.Dimensions, types.Dimension{
			Name:  aws.String(nome),
			Value: aws.String(valor),
		})
	}
	for nome, valor := range p.Values {
		rec.MeasureValues = append(rec.MeasureValues, types.MeasureValue{
			Name:  aws.String(nome),
			Value: aws.String(strconv.FormatFloat(valor, 'f', -1, 64)),
			Type:  types.MeasureValueTypeDouble,
		})
	}
	for nome, valor := range p.Longs {
		rec.MeasureValues = append(rec.MeasureValues, types.MeasureValue{
			Name:  aws.String(nome),
			Value: aws.String(strconv.FormatInt(valor, 10)),
			Type:  types.MeasureValueTypeBigint,
		})
	}
	return rec
}

// ultimaVersao garante monotonicidade estrita entre chamadas de Version.
var ultimaVersao atomic.Int64

// Version devolve a versão de um registro, ancorada no relógio de parede mas
// estritamente crescente dentro do processo.
//
// O milissegundo puro NÃO basta: quando um evento atrasado chega no mesmo lote
// que fechou a vela, a correção é escrita no mesmo milissegundo da original e
// receberia versão idêntica. O Timestream então a rejeita como duplicata — e a
// correção se perde em silêncio, que é exatamente a falha que o mecanismo de
// correção existe para evitar.
//
// Ancorar no relógio mantém a ordem correta também entre reinícios do
// processo: qualquer versão nova é maior que as gravadas antes.
func Version(now time.Time) int64 {
	candidato := now.UnixMilli()
	for {
		anterior := ultimaVersao.Load()
		if candidato <= anterior {
			candidato = anterior + 1
		}
		if ultimaVersao.CompareAndSwap(anterior, candidato) {
			return candidato
		}
	}
}

func fmtErr(op string, err error) error { return fmt.Errorf("timestream %s: %w", op, err) }
