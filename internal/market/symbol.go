package market

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// ErrInvalidSymbol permite que a borda HTTP distinga erro do cliente (400) de
// falha nossa (500) sem inspecionar texto de mensagem — classificar por
// substring quebra em silêncio quando a redação muda.
var ErrInvalidSymbol = errors.New("símbolo inválido")

// symbolRe define o que é um ticker aceitável: letras, dígitos, ponto e hífen,
// começando por letra (BRK.B, RDS-A).
//
// Esta é a única definição de "símbolo válido" do sistema, e ela existe por um
// motivo de segurança concreto: a API de consulta do Timestream NÃO suporta
// parâmetros ligados — a SQL é montada por concatenação. Sem lista branca
// estrita, um símbolo vindo da URL vira injeção de SQL direta.
var symbolRe = regexp.MustCompile(`^[A-Z][A-Z0-9.\-]{0,15}$`)

// ValidateSymbol normaliza e valida um ticker vindo de entrada externa.
func ValidateSymbol(s string) (string, error) {
	s = strings.ToUpper(strings.TrimSpace(s))
	if !symbolRe.MatchString(s) {
		return "", fmt.Errorf("%w: %q", ErrInvalidSymbol, s)
	}
	return s, nil
}

// ValidateSymbols valida uma lista, devolvendo os aceitos e os rejeitados.
// Uma entrada ruim no meio da lista não invalida as demais — o cliente recebe
// o que pediu de válido e um aviso sobre o resto.
func ValidateSymbols(in []string) (validos, invalidos []string) {
	for _, s := range in {
		if v, err := ValidateSymbol(s); err == nil {
			validos = append(validos, v)
		} else {
			invalidos = append(invalidos, s)
		}
	}
	return validos, invalidos
}
