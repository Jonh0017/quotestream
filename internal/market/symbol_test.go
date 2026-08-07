package market

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

// Esta é a única barreira contra injeção de SQL no Timestream, que não aceita
// parâmetros ligados. Um caso aceito indevidamente aqui vira SQL arbitrária lá.
func TestValidateSymbolRejeitaEntradaMaliciosa(t *testing.T) {
	ataques := []string{
		`AAPL' OR '1'='1`,
		`'; DROP TABLE ohlcv--`,
		`AAPL" OR "1"="1`,
		"AAPL\x00",
		"AAPL\nUNION SELECT",
		"AAPL\tX",
		"AAPL;",
		"AAPL/*comentario*/",
		"../../etc/passwd",
		"1AAPL",   // precisa começar por letra
		"-AAPL",   // idem
		".AAPL",   // idem
		"",        //
		"   ",     // só espaços
		"AAPL BB", // espaço no meio
		strings.Repeat("A", 17),
		"AÇÃO", // fora do ASCII
	}

	for _, entrada := range ataques {
		if got, err := ValidateSymbol(entrada); err == nil {
			t.Errorf("entrada %q foi aceita como %q", entrada, got)
		} else if !errors.Is(err, ErrInvalidSymbol) {
			t.Errorf("entrada %q: erro não é ErrInvalidSymbol: %v", entrada, err)
		}
	}
}

func TestValidateSymbolAceitaTickersReais(t *testing.T) {
	casos := map[string]string{
		"AAPL":    "AAPL",
		"aapl":    "AAPL",
		" msft ":  "MSFT",
		"BRK.B":   "BRK.B", // classes de ação
		"RDS-A":   "RDS-A", // ADRs
		"F":       "F",     // ticker de uma letra
		"GOOGL":   "GOOGL",
		"ABCDEFG": "ABCDEFG",
	}

	for entrada, esperado := range casos {
		got, err := ValidateSymbol(entrada)
		if err != nil {
			t.Errorf("ticker legítimo %q rejeitado: %v", entrada, err)
			continue
		}
		if got != esperado {
			t.Errorf("ValidateSymbol(%q)=%q, esperava %q", entrada, got, esperado)
		}
	}
}

// Uma entrada ruim no meio da lista não pode invalidar as demais: o cliente
// recebe o que pediu de válido e um aviso sobre o resto.
func TestValidateSymbolsSeparaValidosDeInvalidos(t *testing.T) {
	validos, invalidos := ValidateSymbols([]string{"aapl", "'; DROP", "MSFT", "", "1X", "brk.b"})

	if want := []string{"AAPL", "MSFT", "BRK.B"}; !slices.Equal(validos, want) {
		t.Errorf("válidos=%v, esperava %v", validos, want)
	}
	if len(invalidos) != 3 {
		t.Errorf("inválidos=%v, esperava 3", invalidos)
	}
}

func TestValidateSymbolsListaVazia(t *testing.T) {
	validos, invalidos := ValidateSymbols(nil)
	if len(validos) != 0 || len(invalidos) != 0 {
		t.Errorf("lista vazia devolveu %v / %v", validos, invalidos)
	}
}
