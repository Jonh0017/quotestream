output "kinesis_stream_name" {
  description = "Nome do stream — vai para a env KINESIS_STREAM_NAME do ingester"
  value       = aws_kinesis_stream.market_events.name
}

output "kinesis_stream_arn" {
  value = aws_kinesis_stream.market_events.arn
}

output "timestream_database" {
  value = aws_timestreamwrite_database.market.database_name
}

output "dynamodb_tickers_table" {
  value = aws_dynamodb_table.tickers.name
}

output "dynamodb_system_state_table" {
  value = aws_dynamodb_table.system_state.name
}

output "ecs_cluster_name" {
  value = aws_ecs_cluster.main.name
}

output "api_endpoint" {
  description = "Endpoint REST para consultas históricas"
  value       = aws_apigatewayv2_api.rest.api_endpoint
}

output "websocket_endpoint" {
  description = "Endpoint do stream em tempo real (ALB)"
  value       = "wss://${aws_lb.api.dns_name}/v1/stream"
}

output "raw_archive_bucket" {
  description = "Bucket com o arquivo bruto para backtesting e reprocessamento"
  value       = aws_s3_bucket.raw_archive.bucket
}

output "redis_endpoint" {
  description = "Barramento de tempo real entre a Fase 3 e os gateways"
  value       = aws_elasticache_replication_group.pubsub.primary_endpoint_address
}

output "lease_table" {
  description = "Tabela de leases dos consumers — vai para a env LEASE_TABLE"
  value       = aws_dynamodb_table.kcl_leases.name
}

output "services" {
  description = "Serviços do ECS, para os comandos de deploy do pipeline"
  value = {
    ingester   = aws_ecs_service.ingester.name
    aggregator = aws_ecs_service.aggregator.name
    api        = aws_ecs_service.api.name
    ws_gateway = aws_ecs_service.gateway.name
  }
}
