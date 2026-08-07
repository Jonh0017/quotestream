# -----------------------------------------------------------------------------
# Barramento de tempo real entre a Fase 3 e a Fase 4.
#
# Redis Pub/Sub e não Kinesis: o Kinesis é ordenado, durável e particionado —
# perfeito para processamento, inadequado para entregar a mesma mensagem a N
# gateways simultaneamente. Perder uma mensagem aqui é aceitável, porque o dado
# já foi persistido no Timestream e o cliente pode recuperá-lo pela API REST.
# -----------------------------------------------------------------------------

resource "aws_elasticache_subnet_group" "redis" {
  name       = "${local.name}-redis"
  subnet_ids = var.private_subnet_ids
}

resource "aws_elasticache_replication_group" "pubsub" {
  replication_group_id = "${local.name}-pubsub"
  description          = "Fan-out de dados de mercado para os gateways WebSocket"

  engine         = "redis"
  engine_version = "7.1"
  node_type      = var.redis_node_type
  port           = 6379

  # Pub/Sub não persiste nada: uma réplica existe para continuidade do
  # serviço, não para durabilidade dos dados.
  num_cache_clusters         = 2
  automatic_failover_enabled = true
  multi_az_enabled           = true

  subnet_group_name  = aws_elasticache_subnet_group.redis.name
  security_group_ids = [aws_security_group.redis.id]

  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  auth_token                 = var.redis_auth_token

  # Sem snapshot: reiniciar o Redis significa que os gateways param de receber
  # por instantes e voltam sozinhos. Não há estado a recuperar.
  snapshot_retention_limit = 0

  # Mensagens antigas não têm valor num stream de mercado: descartá-las é
  # preferível a estourar a memória do nó.
  parameter_group_name = aws_elasticache_parameter_group.pubsub.name

  apply_immediately = false
}

resource "aws_elasticache_parameter_group" "pubsub" {
  name   = "${local.name}-pubsub"
  family = "redis7"

  parameter {
    name  = "maxmemory-policy"
    value = "allkeys-lru"
  }
}

resource "aws_security_group" "redis" {
  name        = "${local.name}-redis"
  description = "Acesso ao Redis restrito aos servicos do cluster"
  vpc_id      = var.vpc_id

  ingress {
    description = "Aggregator (publica) e gateways (assinam)"
    from_port   = 6379
    to_port     = 6379
    protocol    = "tcp"
    security_groups = [
      aws_security_group.aggregator.id,
      aws_security_group.gateway.id,
    ]
  }
}

resource "aws_cloudwatch_metric_alarm" "redis_memory" {
  alarm_name          = "${local.name}-redis-memoria-alta"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  threshold           = 80
  period              = 60
  statistic           = "Average"
  namespace           = "AWS/ElastiCache"
  metric_name         = "DatabaseMemoryUsagePercentage"

  dimensions = {
    ReplicationGroupId = aws_elasticache_replication_group.pubsub.id
  }

  alarm_actions = [var.alarm_topic_arn]
}
