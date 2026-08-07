variable "project" {
  type    = string
  default = "quotestream"
}

variable "environment" {
  type    = string
  default = "prod"
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "vpc_id" {
  description = "VPC onde as tasks do Fargate rodam"
  type        = string
}

variable "private_subnet_ids" {
  description = "Subnets privadas (saída via NAT) para as tasks"
  type        = list(string)
}

variable "public_subnet_ids" {
  description = "Subnets públicas para o ALB"
  type        = list(string)
}

variable "kinesis_shard_mode" {
  description = "ON_DEMAND escala sozinho; PROVISIONED é mais barato em volume previsível"
  type        = string
  default     = "ON_DEMAND"

  validation {
    condition     = contains(["ON_DEMAND", "PROVISIONED"], var.kinesis_shard_mode)
    error_message = "Use ON_DEMAND ou PROVISIONED."
  }
}

variable "kinesis_retention_hours" {
  description = "Janela de retenção do stream. 24h é o mínimo; 168h (7 dias) permite reprocessar uma semana após um bug no consumer."
  type        = number
  default     = 168
}

variable "ingester_desired_count" {
  description = "Tasks do ingester. Cada uma assina um subconjunto disjunto de tickers."
  type        = number
  default     = 2
}

variable "ingester_image" {
  description = "URI completa da imagem no ECR"
  type        = string
}

variable "aggregator_image" {
  description = "Imagem do serviço de agregação e indicadores (Fase 3)"
  type        = string
}

variable "api_image" {
  description = "Imagem da API REST (Fase 4)"
  type        = string
}

variable "gateway_image" {
  description = "Imagem do gateway WebSocket (Fase 4)"
  type        = string
}

variable "loader_image" {
  description = "Imagem do job de carga de metadados de tickers (Fase 2)"
  type        = string
}

variable "alpaca_trading_url" {
  description = "Endpoint de trading do provedor (a lista de ativos não existe no host de dados)"
  type        = string
  default     = "https://api.alpaca.markets"
}

variable "aggregator_desired_count" {
  description = "Consumers da Fase 3. Cada task assume um subconjunto dos shards via lease."
  type        = number
  default     = 2
}

variable "api_desired_count" {
  type    = number
  default = 2
}

variable "gateway_desired_count" {
  description = "Gateways WebSocket. Todos recebem o mesmo fan-out do Redis."
  type        = number
  default     = 2
}

variable "write_ticks" {
  description = "Grava cada tick no Timestream. É a maior alavanca de custo do sistema: desligar mantém velas e indicadores intactos."
  type        = bool
  default     = true
}

variable "redis_node_type" {
  description = "Pub/Sub não retém dados; dimensione por throughput de mensagens, não por volume armazenado."
  type        = string
  default     = "cache.t4g.medium"
}

variable "allowed_origins" {
  description = "Origens permitidas no handshake WebSocket. '*' desativa a proteção contra CSWSH."
  type        = list(string)
  default     = ["https://app.example.com"]
}

variable "alpaca_secret_arn" {
  description = "ARN do segredo no Secrets Manager com as chaves da Alpaca"
  type        = string
}

variable "redis_auth_token" {
  description = "Token de autenticação do Redis (transit encryption exige)"
  type        = string
  sensitive   = true
}

variable "redis_auth_secret_arn" {
  description = "ARN do segredo com o token do Redis, injetado nas tasks"
  type        = string
}

variable "gateway_token_secret_arn" {
  description = "ARN do segredo com o token do gateway WebSocket"
  type        = string
}

variable "acm_certificate_arn" {
  description = "Certificado TLS do ALB (região do balanceador, não us-east-1 obrigatoriamente)"
  type        = string

  validation {
    condition     = can(regex("^arn:aws[a-z-]*:acm:", var.acm_certificate_arn))
    error_message = "Informe o ARN completo de um certificado do ACM."
  }
}

variable "jwt_issuer" {
  description = "Emissor dos tokens aceitos pelo API Gateway (ex.: https://cognito-idp.us-east-1.amazonaws.com/us-east-1_abc123)"
  type        = string

  validation {
    condition     = can(regex("^https://", var.jwt_issuer))
    error_message = "O emissor precisa ser uma URL https."
  }
}

variable "jwt_audience" {
  description = "Audiências aceitas no JWT (client IDs do pool)"
  type        = list(string)
  default     = ["quotestream-api"]
}

variable "symbols" {
  description = "Tickers assinados por este serviço"
  type        = list(string)
  default     = ["AAPL", "MSFT"]
}

variable "ingest_latency_alarm_ms" {
  description = "Limiar de latência de ingestão (bolsa -> worker) que dispara alarme"
  type        = number
  default     = 2000
}

variable "alarm_topic_arn" {
  description = "SNS de destino dos alarmes do CloudWatch"
  type        = string
}
