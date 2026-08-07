package timestream

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	tsq "github.com/aws/aws-sdk-go-v2/service/timestreamquery"
	"github.com/aws/aws-sdk-go-v2/service/timestreamquery/types"
)

type fakeQuery struct {
	mu   sync.Mutex
	sqls []string
	cols []string
	rows [][]string
}

func (f *fakeQuery) Query(_ context.Context, in *tsq.QueryInput, _ ...func(*tsq.Options)) (*tsq.QueryOutput, error) {
	f.mu.Lock()
	f.sqls = append(f.sqls, aws.ToString(in.QueryString))
	f.mu.Unlock()

	out := &tsq.QueryOutput{}
	for _, c := range f.cols {
		out.ColumnInfo = append(out.ColumnInfo, types.ColumnInfo{Name: aws.String(c)})
	}
	for _, r := range f.rows {
		row := types.Row{}
		for _, v := range r {
			v := v
			row.Data = append(row.Data, types.Datum{ScalarValue: &v})
		}
		out.Rows = append(out.Rows, row)
	}
	return out, nil
}

func (f *fakeQuery) lastSQL() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.sqls) == 0 {
		return ""
	}
	return f.sqls[len(f.sqls)-1]
}

func (f *fakeQuery) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sqls)
}

// A API de consulta do Timestream não aceita parâmetros ligados: a SQL é
// concatenada. A lista branca de símbolos é a ÚNICA barreira contra injeção,
// e uma entrada maliciosa não pode sequer chegar ao cliente AWS.
func TestSymbolMaliciosoNaoChegaNaConsulta(t *testing.T) {
	ataques := []string{
		`AAPL' OR '1'='1`,
		`AAPL'; DROP TABLE ohlcv--`,
		`AAPL' UNION SELECT * FROM ticks--`,
		`' OR 1=1--`,
		"AAPL\x00DROP", // truncamento por byte nulo
		"AAPL\nUNION",  // quebra de linha dentro do literal
		"aapl'",
		strings.Repeat("A", 64),
		"",
		"   ",
		"../../etc/passwd",
		"1AAPL", // precisa começar por letra
	}

	for _, entrada := range ataques {
		fq := &fakeQuery{}
		q := NewQuerier(fq, "db")
		de, ate := time.Now().Add(-time.Hour), time.Now()

		if _, err := q.Bars(context.Background(), entrada, "1m", de, ate, 10); err == nil {
			t.Errorf("símbolo %q foi aceito em Bars", entrada)
		}
		if _, err := q.Indicators(context.Background(), entrada, "1m", de, ate, 10); err == nil {
			t.Errorf("símbolo %q foi aceito em Indicators", entrada)
		}
		if _, err := q.LatestTrades(context.Background(), entrada, 10); err == nil {
			t.Errorf("símbolo %q foi aceito em LatestTrades", entrada)
		}

		if n := fq.count(); n != 0 {
			t.Errorf("símbolo %q gerou %d consultas ao Timestream", entrada, n)
		}
	}
}

// Intervalo arbitrário viraria varredura ilimitada — e o Timestream cobra por
// byte lido.
func TestIntervaloForaDaListaBrancaEhRejeitado(t *testing.T) {
	fq := &fakeQuery{}
	q := NewQuerier(fq, "db")

	for _, iv := range []string{"7m", `1' OR '1'='1`, "999h", ""} {
		if _, err := q.Bars(context.Background(), "AAPL", iv, time.Now().Add(-time.Hour), time.Now(), 10); err == nil {
			t.Errorf("intervalo %q foi aceito", iv)
		}
	}
	if n := fq.count(); n != 0 {
		t.Errorf("intervalo inválido gerou %d consultas", n)
	}
}

func TestSimbolosValidosSaoAceitos(t *testing.T) {
	// Espaços nas bordas são normalizados, não rejeitados — copiar e colar de
	// uma planilha é o caminho comum do usuário.
	for _, s := range []string{"AAPL", "aapl", " msft ", "BRK.B", "RDS-A", "F", "GOOGL"} {
		if _, err := ValidateSymbol(s); err != nil {
			t.Errorf("símbolo legítimo %q rejeitado: %v", s, err)
		}
	}
}

func TestBarsMapeiaColunasEOrdenaCronologicamente(t *testing.T) {
	fq := &fakeQuery{
		cols: []string{"time", "open", "high", "low", "close", "vwap", "volume", "trades"},
		rows: [][]string{
			// O Timestream devolve decrescente (para o LIMIT pegar as recentes).
			{"2026-08-06 14:32:00.000000000", "102", "104", "101", "103", "102.5", "500", "12"},
			{"2026-08-06 14:31:00.000000000", "100", "103", "99", "102", "101.2", "400", "10"},
		},
	}
	q := NewQuerier(fq, "market")

	velas, err := q.Bars(context.Background(), "aapl", "1m", time.Now().Add(-time.Hour), time.Now(), 100)
	if err != nil {
		t.Fatalf("Bars: %v", err)
	}
	if len(velas) != 2 {
		t.Fatalf("esperava 2 velas, obteve %d", len(velas))
	}

	// O cliente e o warm-up dos indicadores dependem da ordem crescente.
	if !velas[0].Start.Before(velas[1].Start) {
		t.Errorf("velas fora de ordem cronológica: %v depois de %v", velas[0].Start, velas[1].Start)
	}
	if velas[0].Open != 100 || velas[0].Close != 102 || velas[0].Volume != 400 || velas[0].Trades != 10 {
		t.Errorf("mapeamento incorreto: %+v", velas[0])
	}
	if velas[0].Symbol != "AAPL" {
		t.Errorf("símbolo não normalizado: %q", velas[0].Symbol)
	}
	if !velas[0].End.Equal(velas[0].Start.Add(time.Minute)) {
		t.Errorf("fim da janela incorreto: %v", velas[0].End)
	}

	sql := fq.lastSQL()
	if !strings.Contains(sql, `"market"."ohlcv"`) || !strings.Contains(sql, "symbol = 'AAPL'") {
		t.Errorf("SQL inesperada: %s", sql)
	}
}

// Indicadores em aquecimento aparecem como coluna vazia; publicá-los como 0
// faria o cliente ler um valor real que nunca existiu.
func TestIndicatorsIgnoraColunasVazias(t *testing.T) {
	fq := &fakeQuery{
		cols: []string{"time", "close", "rsi_14", "sma_200", "measure_name", "symbol", "interval"},
		rows: [][]string{
			{"2026-08-06 14:31:00.000000000", "102", "56.7", "", "indicators", "AAPL", "1m"},
		},
	}
	q := NewQuerier(fq, "market")

	snaps, err := q.Indicators(context.Background(), "AAPL", "1m", time.Now().Add(-time.Hour), time.Now(), 10)
	if err != nil {
		t.Fatalf("Indicators: %v", err)
	}
	if len(snaps) != 1 {
		t.Fatalf("esperava 1 snapshot, obteve %d", len(snaps))
	}

	s := snaps[0]
	if s.Values["rsi_14"] != 56.7 {
		t.Errorf("rsi_14=%v, esperava 56.7", s.Values["rsi_14"])
	}
	if _, ok := s.Values["sma_200"]; ok {
		t.Error("sma_200 vazio não deveria virar valor")
	}
	for _, proibida := range []string{"measure_name", "symbol", "interval", "close"} {
		if _, ok := s.Values[proibida]; ok {
			t.Errorf("coluna de metadado %q virou indicador", proibida)
		}
	}
	if s.Close != 102 {
		t.Errorf("close=%v, esperava 102", s.Close)
	}
}

func TestLimiteEhSempreAplicado(t *testing.T) {
	if got := clampLimit(0); got != 500 {
		t.Errorf("limite padrão=%d, esperava 500", got)
	}
	if got := clampLimit(-5); got != 500 {
		t.Errorf("limite negativo=%d, esperava 500", got)
	}
	if got := clampLimit(1_000_000); got != maxRows {
		t.Errorf("limite=%d, esperava o teto de %d", got, maxRows)
	}
}

func TestConsultaSempreTemRecorteTemporal(t *testing.T) {
	fq := &fakeQuery{}
	q := NewQuerier(fq, "market")

	if _, err := q.LatestTrades(context.Background(), "AAPL", 10); err != nil {
		t.Fatalf("LatestTrades: %v", err)
	}

	// Sem recorte, a consulta varreria toda a retenção magnética da tabela.
	if sql := fq.lastSQL(); !strings.Contains(sql, "ago(") && !strings.Contains(sql, "time BETWEEN") {
		t.Errorf("consulta sem limite temporal: %s", sql)
	}
}
