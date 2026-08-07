package timestream

import (
	"time"

	"github.com/jonhjinkins/quotestream/internal/indicators"
	"github.com/jonhjinkins/quotestream/internal/market"
	"github.com/jonhjinkins/quotestream/internal/ohlcv"
)

// Nomes das tabelas, espelhando o Terraform em deploy/terraform/storage.tf.
const (
	TableTicks      = "ticks"
	TableOHLCV      = "ohlcv"
	TableIndicators = "indicators"
)

// BarPoint converte uma vela fechada em registro do Timestream.
//
// `symbol` e `interval` entram como dimensões porque toda consulta filtra por
// eles — dimensão é o que o Timestream indexa; medida, não.
func BarPoint(b ohlcv.Bar, now time.Time) Point {
	return Point{
		Table:       TableOHLCV,
		MeasureName: "ohlcv",
		Dimensions:  map[string]string{"symbol": b.Symbol, "interval": b.Interval},
		// O carimbo é o INÍCIO da janela: é assim que a vela é identificada em
		// qualquer gráfico, e é o que torna a reescrita idempotente.
		Time: b.Start,
		Values: map[string]float64{
			"open":  b.Open,
			"high":  b.High,
			"low":   b.Low,
			"close": b.Close,
			"vwap":  b.VWAP,
		},
		Longs: map[string]int64{
			"volume": int64(b.Volume),
			"trades": int64(b.Trades),
		},
		Version: Version(now),
	}
}

// IndicatorPoint converte um snapshot de indicadores.
//
// Só os indicadores prontos viajam: o Snapshot já omite os que estão em
// aquecimento, então nenhum zero espúrio chega à base.
func IndicatorPoint(s indicators.Snapshot, now time.Time) Point {
	values := make(map[string]float64, len(s.Values)+1)
	for nome, v := range s.Values {
		values[nome] = indicators.Round(v, 6)
	}
	values["close"] = s.Close

	return Point{
		Table:       TableIndicators,
		MeasureName: "indicators",
		Dimensions:  map[string]string{"symbol": s.Symbol, "interval": s.Interval},
		Time:        s.Time,
		Values:      values,
		Version:     Version(now),
	}
}

// TickPoint converte um trade bruto.
//
// Gravar cada tick é a parte cara da Fase 2 — o Timestream cobra por registro
// escrito. Por isso o serviço permite desligá-lo (WRITE_TICKS=false) mantendo
// velas e indicadores, que são o que a maioria dos clientes consome.
func TickPoint(ev market.Event) Point {
	return Point{
		Table:       TableTicks,
		MeasureName: "trade",
		Dimensions:  map[string]string{"symbol": ev.Symbol, "exchange": ev.Exchange},
		Time:        ev.ExchangeTime,
		Values:      map[string]float64{"price": ev.Price},
		Longs:       map[string]int64{"size": int64(ev.Size)},
	}
}
