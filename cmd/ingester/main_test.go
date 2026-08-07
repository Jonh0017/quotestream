package main

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jonhjinkins/quotestream/internal/market"
)

func TestShardSymbols(t *testing.T) {
	symbols := make([]string, 0, 601)
	for i := 0; i < 601; i++ {
		symbols = append(symbols, string(rune('A'+i%26))+string(rune('A'+i/26)))
	}

	shards := shardSymbols(symbols, 250)
	if len(shards) != 3 {
		t.Fatalf("esperava 3 conexões, obteve %d", len(shards))
	}

	var total int
	for _, s := range shards {
		if len(s) > 250 {
			t.Errorf("shard com %d símbolos excede o limite por conexão", len(s))
		}
		total += len(s)
	}
	if total != len(symbols) {
		t.Errorf("perdeu símbolos no particionamento: %d de %d", total, len(symbols))
	}
}

func TestShardSymbolsNaoFatiaQuandoCabeEmUmaConexao(t *testing.T) {
	shards := shardSymbols([]string{"AAPL", "MSFT"}, 250)
	if len(shards) != 1 || len(shards[0]) != 2 {
		t.Fatalf("esperava conexão única com 2 símbolos, obteve %#v", shards)
	}
}

// A ordenação por símbolo é o que garante velas OHLCV corretas na Fase 3:
// o mesmo ticker precisa cair sempre na mesma lane.
func TestLaneForEstavelPorSimbolo(t *testing.T) {
	for _, sym := range []string{"AAPL", "MSFT", "NVDA", "TSLA"} {
		want := laneFor(sym, 8)
		for i := 0; i < 100; i++ {
			if got := laneFor(sym, 8); got != want {
				t.Fatalf("%s roteado para lanes diferentes: %d e %d", sym, want, got)
			}
		}
	}
	if laneFor("", 8) != 0 {
		t.Error("símbolo vazio deve cair na lane 0")
	}
}

func TestSplitFramesAceitaArrayEObjetoUnico(t *testing.T) {
	frames, err := splitFrames([]byte(`[{"T":"t","S":"AAPL"},{"T":"q","S":"MSFT"}]`))
	if err != nil || len(frames) != 2 {
		t.Fatalf("array: %d frames, erro %v", len(frames), err)
	}

	frames, err = splitFrames([]byte(`{"T":"success","msg":"connected"}`))
	if err != nil || len(frames) != 1 {
		t.Fatalf("objeto único: %d frames, erro %v", len(frames), err)
	}

	if _, err := splitFrames([]byte(`nao é json`)); err == nil {
		t.Error("payload inválido deveria retornar erro em vez de derrubar o worker")
	}
}

func TestPeekSymbol(t *testing.T) {
	if got := peekSymbol(json.RawMessage(`{"T":"t","S":"AAPL","p":150.2}`)); got != "AAPL" {
		t.Errorf("esperava AAPL, obteve %q", got)
	}
	// Frames de controle não têm símbolo e não podem quebrar o roteamento.
	if got := peekSymbol(json.RawMessage(`{"T":"success","msg":"authenticated"}`)); got != "" {
		t.Errorf("esperava vazio, obteve %q", got)
	}
}

// Credencial inválida não pode virar loop de reconexão: precisa ser fatal.
func TestClassifyProviderError(t *testing.T) {
	casos := []struct {
		code      int
		esperaFat bool
	}{
		{402, true},  // auth failed
		{404, true},  // auth timeout
		{406, false}, // limite de conexões: adianta esperar e tentar de novo
		{409, false}, // insufficient subscription
	}

	for _, c := range casos {
		err := classifyProviderError(&market.Control{Kind: market.ControlError, Code: c.code})
		var fatal fatalError
		if got := errors.As(err, &fatal); got != c.esperaFat {
			t.Errorf("código %d: fatal=%v, esperava %v", c.code, got, c.esperaFat)
		}
	}
}

func TestDecodeAlpacaTrade(t *testing.T) {
	raw := json.RawMessage(`{"T":"t","S":"AAPL","i":42,"x":"V","p":195.55,"s":100,"c":["@","I"],"t":"2026-08-06T14:30:00.123456789Z","z":"C"}`)

	ev, ctrl, err := market.DecodeAlpaca(raw, mustTime(t, "2026-08-06T14:30:00.223456789Z"))
	if err != nil || ctrl != nil || ev == nil {
		t.Fatalf("decodificação de trade falhou: ev=%v ctrl=%v err=%v", ev, ctrl, err)
	}
	if ev.Symbol != "AAPL" || ev.Price != 195.55 || ev.Size != 100 || ev.TradeID != 42 {
		t.Errorf("campos incorretos: %+v", ev)
	}
	if ev.Latency() != 100_000_000 {
		t.Errorf("latência esperada de 100ms, obteve %s", ev.Latency())
	}
	if ev.PartitionKey() != "AAPL" {
		t.Errorf("partition key deve ser o símbolo, obteve %q", ev.PartitionKey())
	}
}

func TestDecodeAlpacaControles(t *testing.T) {
	casos := map[string]market.ControlKind{
		`{"T":"success","msg":"connected"}`:                            market.ControlConnected,
		`{"T":"success","msg":"authenticated"}`:                        market.ControlAuthenticated,
		`{"T":"error","code":402,"msg":"auth failed"}`:                 market.ControlError,
		`{"T":"subscription","trades":["AAPL"],"quotes":[],"bars":[]}`: market.ControlSubscription,
	}

	for raw, want := range casos {
		_, ctrl, err := market.DecodeAlpaca(json.RawMessage(raw), mustTime(t, "2026-08-06T14:30:00Z"))
		if err != nil || ctrl == nil {
			t.Fatalf("%s: ctrl=%v err=%v", raw, ctrl, err)
		}
		if ctrl.Kind != want {
			t.Errorf("%s: kind=%v, esperava %v", raw, ctrl.Kind, want)
		}
	}
}

// Tipos de mensagem novos são ignorados em silêncio: um worker 24/7 não pode
// cair porque o provedor adicionou um campo.
func TestDecodeAlpacaIgnoraTipoDesconhecido(t *testing.T) {
	ev, ctrl, err := market.DecodeAlpaca(json.RawMessage(`{"T":"zzz","S":"AAPL"}`), mustTime(t, "2026-08-06T14:30:00Z"))
	if ev != nil || ctrl != nil || err != nil {
		t.Errorf("esperava tudo nil, obteve ev=%v ctrl=%v err=%v", ev, ctrl, err)
	}
}
