package timestream

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	tsq "github.com/aws/aws-sdk-go-v2/service/timestreamquery"

	"github.com/jonhjinkins/quotestream/internal/indicators"
	"github.com/jonhjinkins/quotestream/internal/market"
	"github.com/jonhjinkins/quotestream/internal/ohlcv"
)

// QueryAPI é o subconjunto do cliente de consulta usado aqui.
type QueryAPI interface {
	Query(ctx context.Context, in *tsq.QueryInput, opts ...func(*tsq.Options)) (*tsq.QueryOutput, error)
}

// ValidateSymbol delega à definição canônica em internal/market.
//
// Toda string vinda do cliente que entra na SQL passa por aqui ou por
// ohlcv.ParseInterval — a API de consulta do Timestream não aceita parâmetros
// ligados, então a lista branca é a única barreira contra injeção.
var ValidateSymbol = market.ValidateSymbol

// maxRows limita o total devolvido por consulta. O Timestream cobra por byte
// varrido; uma consulta sem teto é incidente financeiro, não só de performance.
const maxRows = 10_000

// Querier lê séries temporais.
type Querier struct {
	api      QueryAPI
	database string
}

func NewQuerier(api QueryAPI, database string) *Querier {
	return &Querier{api: api, database: database}
}

// Bars devolve velas em ordem cronológica crescente.
func (q *Querier) Bars(ctx context.Context, symbol, interval string, from, to time.Time, limit int) ([]ohlcv.Bar, error) {
	symbol, err := ValidateSymbol(symbol)
	if err != nil {
		return nil, err
	}
	iv, err := ohlcv.ParseInterval(interval)
	if err != nil {
		return nil, err
	}
	limit = clampLimit(limit)

	sql := fmt.Sprintf(`
		SELECT time, open, high, low, close, vwap, volume, trades
		FROM %s
		WHERE symbol = '%s' AND "interval" = '%s'
		  AND time BETWEEN from_milliseconds(%d) AND from_milliseconds(%d)
		ORDER BY time DESC
		LIMIT %d`,
		q.table(TableOHLCV), symbol, interval, from.UnixMilli(), to.UnixMilli(), limit)

	rows, err := q.rows(ctx, sql)
	if err != nil {
		return nil, err
	}

	out := make([]ohlcv.Bar, 0, len(rows))
	for _, r := range rows {
		ts := parseTime(r["time"])
		out = append(out, ohlcv.Bar{
			Symbol:   symbol,
			Interval: interval,
			Start:    ts,
			End:      ts.Add(iv),
			Open:     parseFloat(r["open"]),
			High:     parseFloat(r["high"]),
			Low:      parseFloat(r["low"]),
			Close:    parseFloat(r["close"]),
			VWAP:     parseFloat(r["vwap"]),
			Volume:   uint64(parseInt(r["volume"])),
			Trades:   int(parseInt(r["trades"])),
		})
	}

	// A consulta ordena decrescente (para o LIMIT pegar as mais recentes); o
	// cliente e o warm-up dos indicadores esperam ordem cronológica.
	reverse(out)
	return out, nil
}

// Indicators devolve os snapshots gravados, em ordem cronológica crescente.
func (q *Querier) Indicators(ctx context.Context, symbol, interval string, from, to time.Time, limit int) ([]indicators.Snapshot, error) {
	symbol, err := ValidateSymbol(symbol)
	if err != nil {
		return nil, err
	}
	if _, err := ohlcv.ParseInterval(interval); err != nil {
		return nil, err
	}
	limit = clampLimit(limit)

	// SELECT * porque o conjunto de indicadores é configurável: fixar colunas
	// aqui obrigaria a alterar código toda vez que um período novo fosse
	// adicionado ao serviço de cálculo.
	sql := fmt.Sprintf(`
		SELECT *
		FROM %s
		WHERE symbol = '%s' AND "interval" = '%s'
		  AND time BETWEEN from_milliseconds(%d) AND from_milliseconds(%d)
		ORDER BY time DESC
		LIMIT %d`,
		q.table(TableIndicators), symbol, interval, from.UnixMilli(), to.UnixMilli(), limit)

	rows, err := q.rows(ctx, sql)
	if err != nil {
		return nil, err
	}

	out := make([]indicators.Snapshot, 0, len(rows))
	for _, r := range rows {
		snap := indicators.Snapshot{
			Symbol:   symbol,
			Interval: interval,
			Time:     parseTime(r["time"]),
			Close:    parseFloat(r["close"]),
			Values:   map[string]float64{},
		}
		for col, val := range r {
			switch col {
			case "time", "symbol", "interval", "close", "measure_name":
				continue
			}
			if val == "" {
				continue // indicador ainda em aquecimento naquele instante
			}
			snap.Values[col] = parseFloat(val)
		}
		out = append(out, snap)
	}

	reverse(out)
	return out, nil
}

// Trade é um tick bruto lido da tabela de ticks.
type Trade struct {
	Symbol   string    `json:"symbol"`
	Time     time.Time `json:"time"`
	Price    float64   `json:"price"`
	Size     int64     `json:"size"`
	Exchange string    `json:"exchange,omitempty"`
}

// LatestTrades devolve os últimos negócios de um ticker (mais recente primeiro).
func (q *Querier) LatestTrades(ctx context.Context, symbol string, limit int) ([]Trade, error) {
	symbol, err := ValidateSymbol(symbol)
	if err != nil {
		return nil, err
	}
	limit = clampLimit(limit)

	// Recorte de 1 dia: sem limite de tempo, a consulta varreria toda a
	// retenção magnética da tabela.
	sql := fmt.Sprintf(`
		SELECT time, price, size, exchange
		FROM %s
		WHERE symbol = '%s' AND time > ago(1d)
		ORDER BY time DESC
		LIMIT %d`,
		q.table(TableTicks), symbol, limit)

	rows, err := q.rows(ctx, sql)
	if err != nil {
		return nil, err
	}

	out := make([]Trade, 0, len(rows))
	for _, r := range rows {
		out = append(out, Trade{
			Symbol:   symbol,
			Time:     parseTime(r["time"]),
			Price:    parseFloat(r["price"]),
			Size:     parseInt(r["size"]),
			Exchange: r["exchange"],
		})
	}
	return out, nil
}

// rows executa a consulta e devolve as linhas como mapas coluna→valor.
func (q *Querier) rows(ctx context.Context, sql string) ([]map[string]string, error) {
	var out []map[string]string
	var token *string

	for {
		res, err := q.api.Query(ctx, &tsq.QueryInput{
			QueryString: aws.String(sql),
			NextToken:   token,
		})
		if err != nil {
			return nil, fmtErr("query", err)
		}

		colunas := make([]string, len(res.ColumnInfo))
		for i, c := range res.ColumnInfo {
			colunas[i] = aws.ToString(c.Name)
		}

		for _, row := range res.Rows {
			m := make(map[string]string, len(colunas))
			for i, d := range row.Data {
				if i < len(colunas) && d.ScalarValue != nil {
					m[colunas[i]] = *d.ScalarValue
				}
			}
			out = append(out, m)
		}

		if res.NextToken == nil || len(out) >= maxRows {
			return out, nil
		}
		token = res.NextToken
	}
}

func (q *Querier) table(name string) string {
	return fmt.Sprintf(`"%s"."%s"`, q.database, name)
}

func clampLimit(limit int) int {
	if limit <= 0 {
		return 500
	}
	return min(limit, maxRows)
}

func reverse[T any](s []T) {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
}

// O Timestream devolve timestamps como "2026-08-06 14:30:00.000000000".
func parseTime(s string) time.Time {
	for _, layout := range []string{"2006-01-02 15:04:05.999999999", time.RFC3339Nano} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

func parseFloat(s string) float64 {
	v, _ := strconv.ParseFloat(s, 64)
	return v
}

func parseInt(s string) int64 {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		// Medidas BIGINT podem voltar como "100.0" dependendo da projeção.
		return int64(parseFloat(s))
	}
	return v
}
