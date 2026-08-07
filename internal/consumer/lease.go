package consumer

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Lease é a posse de um shard por um worker.
//
// O modelo é o mesmo da KCL (a biblioteca oficial, que só existe em Java): o
// dono renova o lease incrementando um contador; quem observa o contador
// parado por tempo suficiente conclui que o dono morreu e toma a posse. Não há
// coordenador central nem relógio compartilhado — só escritas condicionais no
// DynamoDB.
type Lease struct {
	ShardID    string
	Owner      string
	Counter    int64
	Checkpoint string
	Finished   bool
}

// ErrLeaseLost indica que outro worker tomou o shard. Não é falha: é o
// mecanismo de rebalanceamento funcionando.
var ErrLeaseLost = errors.New("consumer: lease perdido para outro worker")

// LeaseStore abstrai a persistência dos leases (implementada no DynamoDB e
// substituída por um fake nos testes).
type LeaseStore interface {
	List(ctx context.Context) ([]Lease, error)
	Create(ctx context.Context, l Lease) (bool, error)
	Take(ctx context.Context, shardID, owner string, expected int64) (Lease, error)
	Renew(ctx context.Context, l Lease) (int64, error)
	Checkpoint(ctx context.Context, l Lease, seq string, finished bool) error
	Release(ctx context.Context, l Lease) error
}

// DynamoAPI é o subconjunto do cliente DynamoDB usado pelo lease store.
type DynamoAPI interface {
	Scan(ctx context.Context, in *dynamodb.ScanInput, opts ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
}

// DynamoLeaseStore implementa LeaseStore sobre uma tabela do DynamoDB.
type DynamoLeaseStore struct {
	api   DynamoAPI
	table string
}

func NewDynamoLeaseStore(api DynamoAPI, table string) *DynamoLeaseStore {
	return &DynamoLeaseStore{api: api, table: table}
}

// List varre a tabela inteira. Scan é aceitável aqui e só aqui: a tabela tem
// uma linha por shard (dezenas, não milhões) e é lida uma vez por ciclo de
// renovação.
func (s *DynamoLeaseStore) List(ctx context.Context) ([]Lease, error) {
	var out []Lease
	var start map[string]types.AttributeValue

	for {
		res, err := s.api.Scan(ctx, &dynamodb.ScanInput{
			TableName:         aws.String(s.table),
			ExclusiveStartKey: start,
			ConsistentRead:    aws.Bool(true), // leitura eventual causaria dupla posse
		})
		if err != nil {
			return nil, fmt.Errorf("scan de leases: %w", err)
		}
		for _, item := range res.Items {
			out = append(out, itemToLease(item))
		}
		if len(res.LastEvaluatedKey) == 0 {
			break
		}
		start = res.LastEvaluatedKey
	}
	return out, nil
}

// Create registra um shard recém-descoberto. Devolve false se já existia —
// vários workers descobrem o mesmo shard ao mesmo tempo e só um cria a linha.
func (s *DynamoLeaseStore) Create(ctx context.Context, l Lease) (bool, error) {
	_, err := s.api.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String(s.table),
		Item:                leaseToItem(l),
		ConditionExpression: aws.String("attribute_not_exists(leaseKey)"),
	})
	if err != nil {
		if isConditionFailed(err) {
			return false, nil
		}
		return false, fmt.Errorf("criação de lease: %w", err)
	}
	return true, nil
}

// Take toma a posse condicionada ao contador observado.
//
// A condição é o coração da exclusão mútua: se dois workers decidirem tomar o
// mesmo lease expirado, ambos enviam `leaseCounter = :expected` e apenas o
// primeiro a chegar no DynamoDB é aceito.
func (s *DynamoLeaseStore) Take(ctx context.Context, shardID, owner string, expected int64) (Lease, error) {
	res, err := s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(s.table),
		Key:                 map[string]types.AttributeValue{"leaseKey": &types.AttributeValueMemberS{Value: shardID}},
		UpdateExpression:    aws.String("SET leaseOwner = :owner, leaseCounter = :next"),
		ConditionExpression: aws.String("leaseCounter = :expected"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":owner":    &types.AttributeValueMemberS{Value: owner},
			":next":     numAttr(expected + 1),
			":expected": numAttr(expected),
		},
		ReturnValues: types.ReturnValueAllNew,
	})
	if err != nil {
		if isConditionFailed(err) {
			return Lease{}, ErrLeaseLost
		}
		return Lease{}, fmt.Errorf("tomada de lease %s: %w", shardID, err)
	}
	return itemToLease(res.Attributes), nil
}

// Renew prova que o dono continua vivo. Falhar aqui significa que outro worker
// já tomou o shard — o processamento precisa parar imediatamente, sob pena de
// dois workers escreverem as mesmas velas.
func (s *DynamoLeaseStore) Renew(ctx context.Context, l Lease) (int64, error) {
	next := l.Counter + 1
	_, err := s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(s.table),
		Key:                 map[string]types.AttributeValue{"leaseKey": &types.AttributeValueMemberS{Value: l.ShardID}},
		UpdateExpression:    aws.String("SET leaseCounter = :next"),
		ConditionExpression: aws.String("leaseOwner = :me AND leaseCounter = :cur"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":me":   &types.AttributeValueMemberS{Value: l.Owner},
			":cur":  numAttr(l.Counter),
			":next": numAttr(next),
		},
	})
	if err != nil {
		if isConditionFailed(err) {
			return 0, ErrLeaseLost
		}
		return 0, fmt.Errorf("renovação de lease %s: %w", l.ShardID, err)
	}
	return next, nil
}

// Checkpoint grava até onde o shard foi processado.
//
// A condição de posse impede que um worker zumbi — que perdeu o lease mas
// ainda está no meio de um lote — retroceda o checkpoint do dono atual.
func (s *DynamoLeaseStore) Checkpoint(ctx context.Context, l Lease, seq string, finished bool) error {
	_, err := s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(s.table),
		Key:                 map[string]types.AttributeValue{"leaseKey": &types.AttributeValueMemberS{Value: l.ShardID}},
		UpdateExpression:    aws.String("SET checkpoint = :seq, finished = :fin"),
		ConditionExpression: aws.String("leaseOwner = :me"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":me":  &types.AttributeValueMemberS{Value: l.Owner},
			":seq": &types.AttributeValueMemberS{Value: seq},
			":fin": &types.AttributeValueMemberBOOL{Value: finished},
		},
	})
	if err != nil {
		if isConditionFailed(err) {
			return ErrLeaseLost
		}
		return fmt.Errorf("checkpoint do shard %s: %w", l.ShardID, err)
	}
	return nil
}

// Release devolve o shard ao pool no shutdown, evitando que outro worker
// precise esperar o lease expirar para reassumir.
func (s *DynamoLeaseStore) Release(ctx context.Context, l Lease) error {
	_, err := s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(s.table),
		Key:                 map[string]types.AttributeValue{"leaseKey": &types.AttributeValueMemberS{Value: l.ShardID}},
		UpdateExpression:    aws.String("SET leaseOwner = :vazio, leaseCounter = :next"),
		ConditionExpression: aws.String("leaseOwner = :me"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":me":    &types.AttributeValueMemberS{Value: l.Owner},
			":vazio": &types.AttributeValueMemberS{Value: ""},
			":next":  numAttr(l.Counter + 1),
		},
	})
	if err != nil && !isConditionFailed(err) {
		return fmt.Errorf("liberação do shard %s: %w", l.ShardID, err)
	}
	return nil
}

func leaseToItem(l Lease) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"leaseKey":     &types.AttributeValueMemberS{Value: l.ShardID},
		"leaseOwner":   &types.AttributeValueMemberS{Value: l.Owner},
		"leaseCounter": numAttr(l.Counter),
		"checkpoint":   &types.AttributeValueMemberS{Value: l.Checkpoint},
		"finished":     &types.AttributeValueMemberBOOL{Value: l.Finished},
	}
}

func itemToLease(item map[string]types.AttributeValue) Lease {
	l := Lease{}
	if v, ok := item["leaseKey"].(*types.AttributeValueMemberS); ok {
		l.ShardID = v.Value
	}
	if v, ok := item["leaseOwner"].(*types.AttributeValueMemberS); ok {
		l.Owner = v.Value
	}
	if v, ok := item["leaseCounter"].(*types.AttributeValueMemberN); ok {
		l.Counter, _ = strconv.ParseInt(v.Value, 10, 64)
	}
	if v, ok := item["checkpoint"].(*types.AttributeValueMemberS); ok {
		l.Checkpoint = v.Value
	}
	if v, ok := item["finished"].(*types.AttributeValueMemberBOOL); ok {
		l.Finished = v.Value
	}
	return l
}

func numAttr(v int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(v, 10)}
}

func isConditionFailed(err error) bool {
	var ccf *types.ConditionalCheckFailedException
	return errors.As(err, &ccf)
}
