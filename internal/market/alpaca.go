package market

import (
	"encoding/json"
	"fmt"
	"time"
)

// alpacaFrame é o envelope bruto do stream v2 da Alpaca.
//
// A API multiplexa todos os tipos de mensagem no mesmo array JSON e os
// distingue pelo campo "T". Os nomes de campo são de uma letra por questão de
// banda — este struct é a única parte do sistema que precisa conhecê-los.
type alpacaFrame struct {
	T string `json:"T"` // t=trade, q=quote, b=bar, s=status, success, error, subscription

	S  string          `json:"S"` // símbolo
	I  uint64          `json:"i"` // trade id
	X  string          `json:"x"` // exchange (trade)
	P  float64         `json:"p"` // preço (trade)
	Sz uint64          `json:"s"` // size (trade)
	Z  string          `json:"z"` // tape (A/B/C)
	C  json.RawMessage `json:"c"` // conditions ([]string em trade/quote, float64 em bar)

	BX string  `json:"bx"`
	BP float64 `json:"bp"`
	BS uint64  `json:"bs"`
	AX string  `json:"ax"`
	AP float64 `json:"ap"`
	AS uint64  `json:"as"`

	O float64 `json:"o"`
	H float64 `json:"h"`
	L float64 `json:"l"`
	V uint64  `json:"v"`

	Time time.Time `json:"t"`

	// Campos de controle
	Msg  string `json:"msg"`
	Code int    `json:"code"`

	Trades []string `json:"trades"`
	Quotes []string `json:"quotes"`
	Bars   []string `json:"bars"`
}

// ControlKind classifica frames que não são dados de mercado.
type ControlKind int

const (
	ControlNone ControlKind = iota
	ControlConnected
	ControlAuthenticated
	ControlSubscription
	ControlError
)

// Control descreve uma mensagem de protocolo (handshake, erro, confirmação
// de assinatura). O worker usa isso para dirigir a máquina de estados da
// conexão sem espalhar strings mágicas pelo main.
type Control struct {
	Kind    ControlKind
	Code    int
	Message string
	Streams map[string][]string
}

// DecodeAlpaca converte um frame bruto em Event ou Control.
//
// Retorna (nil, nil, nil) para frames conhecidos porém irrelevantes, de modo
// que o chamador possa simplesmente ignorá-los sem tratá-los como erro — a
// Alpaca adiciona novos tipos de mensagem sem aviso e um worker 24/7 não pode
// cair por causa disso.
func DecodeAlpaca(raw json.RawMessage, now time.Time) (*Event, *Control, error) {
	var f alpacaFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, nil, fmt.Errorf("frame alpaca inválido: %w", err)
	}

	switch f.T {
	case "success":
		switch f.Msg {
		case "connected":
			return nil, &Control{Kind: ControlConnected, Message: f.Msg}, nil
		case "authenticated":
			return nil, &Control{Kind: ControlAuthenticated, Message: f.Msg}, nil
		}
		return nil, &Control{Kind: ControlNone, Message: f.Msg}, nil

	case "error":
		return nil, &Control{Kind: ControlError, Code: f.Code, Message: f.Msg}, nil

	case "subscription":
		return nil, &Control{
			Kind: ControlSubscription,
			Streams: map[string][]string{
				"trades": f.Trades,
				"quotes": f.Quotes,
				"bars":   f.Bars,
			},
		}, nil

	case "t":
		return &Event{
			Schema: SchemaVersion, Type: EventTrade, Symbol: f.S,
			ExchangeTime: f.Time, IngestedAt: now,
			Price: f.P, Size: f.Sz, Exchange: f.X, Tape: f.Z,
			Conditions: decodeConditions(f.C), TradeID: f.I,
		}, nil, nil

	case "q":
		return &Event{
			Schema: SchemaVersion, Type: EventQuote, Symbol: f.S,
			ExchangeTime: f.Time, IngestedAt: now,
			BidPrice: f.BP, BidSize: f.BS, AskPrice: f.AP, AskSize: f.AS,
			Exchange: f.BX, Tape: f.Z, Conditions: decodeConditions(f.C),
		}, nil, nil

	case "b", "d", "u": // bar de 1min, diária e atualizada
		return &Event{
			Schema: SchemaVersion, Type: EventBar, Symbol: f.S,
			ExchangeTime: f.Time, IngestedAt: now,
			Open: f.O, High: f.H, Low: f.L, Close: f.P, Vol: f.V,
		}, nil, nil

	case "s":
		return &Event{
			Schema: SchemaVersion, Type: EventState, Symbol: f.S,
			ExchangeTime: f.Time, IngestedAt: now, Tape: f.Z,
		}, nil, nil
	}

	return nil, nil, nil
}

// decodeConditions tolera a inconsistência de tipo do campo "c": em trades e
// quotes é um array de strings, em bars é o preço de fechamento (float).
func decodeConditions(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var out []string
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil
	}
	return out
}
