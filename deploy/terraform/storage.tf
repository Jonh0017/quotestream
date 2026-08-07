# -----------------------------------------------------------------------------
# Fase 2: persistência.
#
# Dois bancos porque os acessos são opostos: séries temporais são append-only,
# consultadas por intervalo e agregação; metadados são leitura pontual por
# chave, com latência de milissegundo. Forçar os dois no mesmo motor custa
# caro em um dos lados.
# -----------------------------------------------------------------------------

resource "aws_timestreamwrite_database" "market" {
  database_name = "${local.name}_market"
}

# Ticks brutos: memória curta (consultas em tempo real), magnético longo
# (backtesting). O Timestream move os dados entre as camadas sozinho.
resource "aws_timestreamwrite_table" "ticks" {
  database_name = aws_timestreamwrite_database.market.database_name
  table_name    = "ticks"

  retention_properties {
    memory_store_retention_period_in_hours  = 12
    magnetic_store_retention_period_in_days = 30
  }

  magnetic_store_write_properties {
    enable_magnetic_store_writes = true
  }
}

# Velas OHLCV consolidadas pela Fase 3. Volume muito menor que os ticks, então
# a retenção magnética é medida em anos.
resource "aws_timestreamwrite_table" "ohlcv" {
  database_name = aws_timestreamwrite_database.market.database_name
  table_name    = "ohlcv"

  retention_properties {
    memory_store_retention_period_in_hours  = 24
    magnetic_store_retention_period_in_days = 3650
  }

  magnetic_store_write_properties {
    enable_magnetic_store_writes = true
  }
}

resource "aws_timestreamwrite_table" "indicators" {
  database_name = aws_timestreamwrite_database.market.database_name
  table_name    = "indicators"

  retention_properties {
    memory_store_retention_period_in_hours  = 24
    magnetic_store_retention_period_in_days = 730
  }
}

# -----------------------------------------------------------------------------
# Metadados (DynamoDB)
# -----------------------------------------------------------------------------

# Perfil das empresas: leitura por ticker, escrita rara (atualização diária de
# cadastro). On-demand evita provisionar capacidade para um pico que não existe.
resource "aws_dynamodb_table" "tickers" {
  name         = "${local.name}-tickers"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "symbol"

  attribute {
    name = "symbol"
    type = "S"
  }

  attribute {
    name = "sector"
    type = "S"
  }

  # Consulta "todos os tickers de um setor" sem varredura completa da tabela.
  global_secondary_index {
    name            = "sector-index"
    hash_key        = "sector"
    projection_type = "ALL"
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled = true
  }
}

# Estado operacional do sistema: quais tickers cada task assinou, checkpoints,
# feature flags. É o que permite a um ingester reiniciado retomar exatamente o
# mesmo subconjunto sem sobrepor outra task.
resource "aws_dynamodb_table" "system_state" {
  name         = "${local.name}-system-state"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }

  # Leases de assinatura expiram sozinhas: se uma task morrer sem liberar o
  # lease, o TTL devolve os tickers ao pool em vez de deixá-los órfãos.
  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }
}

# Tabela de leases do KCL (checkpointing dos consumers da Fase 3).
resource "aws_dynamodb_table" "kcl_leases" {
  name         = "${local.name}-aggregator-leases"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "leaseKey"

  attribute {
    name = "leaseKey"
    type = "S"
  }
}
