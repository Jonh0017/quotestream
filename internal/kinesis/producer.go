// Package kinesis isola o transporte entre a Fase 1 (ingestão) e a Fase 3
// (processamento). O worker fala apenas com a interface Producer, o que
// permite rodar localmente contra stdout e em produção contra o Kinesis Data
// Streams sem alterar uma linha do laço de ingestão.
package kinesis

import (
	"context"
	"errors"
)

// Limites rígidos do Kinesis Data Streams (PutRecords). Ultrapassá-los faz a
// requisição inteira falhar, então o batcher trunca antes de enviar.
const (
	MaxRecordsPerRequest = 500
	MaxRecordBytes       = 1 << 20       // 1 MiB por registro
	MaxRequestBytes      = 5 * (1 << 20) // 5 MiB por PutRecords
	SafeRequestBytes     = 4 * (1 << 20) // margem para o overhead do protocolo
)

// ErrBufferFull é devolvido quando o buffer interno está saturado.
//
// É um erro esperado, não excepcional: sinaliza que o downstream não acompanha
// o mercado e que a política de descarte precisa decidir o que sacrificar.
var ErrBufferFull = errors.New("kinesis: buffer de saída cheio")

// Record é a unidade publicada no stream.
type Record struct {
	PartitionKey string
	Data         []byte
}

// Producer é o contrato de publicação.
//
// Publish é deliberadamente não bloqueante: o laço de leitura do WebSocket
// nunca pode ficar preso esperando a AWS, porque o buffer TCP do socket
// encheria e a Alpaca desconectaria o cliente por slow consumer — perdendo
// muito mais dados do que o descarte controlado de alguns registros.
type Producer interface {
	Publish(ctx context.Context, rec Record) error
	Flush(ctx context.Context) error
	Close() error
	Stats() Stats
}

// Stats expõe contadores para as métricas do CloudWatch (Fase 5).
type Stats struct {
	Published  uint64 // aceitos no buffer
	Delivered  uint64 // confirmados pelo Kinesis
	Dropped    uint64 // descartados por buffer cheio
	Retried    uint64 // reenviados após falha parcial
	Failed     uint64 // desistimos após esgotar retentativas
	BufferSize int    // ocupação atual
}
