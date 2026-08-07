# -----------------------------------------------------------------------------
# Fase 1 -> Fase 3: o barramento que desacopla captura de processamento.
#
# É o stream que sustenta a premissa de resiliência: se todos os consumers
# caírem, o dado permanece retido pela janela configurada e pode ser
# reprocessado do início. Nenhum tick é perdido por causa de um bug na Fase 3.
# -----------------------------------------------------------------------------

resource "aws_kinesis_stream" "market_events" {
  name             = "${local.name}-market-events-raw"
  retention_period = var.kinesis_retention_hours

  stream_mode_details {
    stream_mode = var.kinesis_shard_mode
  }

  # Em ON_DEMAND o shard_count é ignorado; em PROVISIONED, dimensione por
  # 1 MB/s ou 1.000 registros/s por shard.
  shard_count = var.kinesis_shard_mode == "PROVISIONED" ? 4 : null

  encryption_type = "KMS"
  kms_key_id      = "alias/aws/kinesis"

  # Métricas por shard revelam hot shards — o efeito colateral de particionar
  # por ticker quando um único símbolo domina o volume do dia.
  shard_level_metrics = [
    "IncomingBytes",
    "IncomingRecords",
    "WriteProvisionedThroughputExceeded",
    "IteratorAgeMilliseconds",
  ]

  lifecycle {
    prevent_destroy = true
  }
}

# Fan-out avançado (EFO) NÃO está habilitado, deliberadamente.
#
# O EFO dá 2 MB/s dedicados por shard a cada consumer, mas é cobrado por hora
# por consumer por shard. Com um único grupo de consumidores — o aggregator, que
# calcula velas e indicadores na mesma passagem — o limite compartilhado de
# leitura (2 MB/s, 5 GetRecords/s por shard) é suficiente e não há disputa.
#
# Habilite `aws_kinesis_stream_consumer` e troque o consumer para
# SubscribeToShard quando surgir um segundo grupo lendo o mesmo stream (por
# exemplo, detecção de anomalias em paralelo), porque aí os dois passariam a se
# estrangular mutuamente.

# Arquivo bruto no S3 em paralelo ao processamento: fonte da verdade para
# backtesting e para reconstruir o Timestream se a agregação tiver um bug.
resource "aws_s3_bucket" "raw_archive" {
  bucket = "${local.name}-raw-archive"
}

resource "aws_s3_bucket_lifecycle_configuration" "raw_archive" {
  bucket = aws_s3_bucket.raw_archive.id

  rule {
    id     = "tiering"
    status = "Enabled"

    filter {}

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    transition {
      days          = 90
      storage_class = "GLACIER_IR"
    }
  }
}

resource "aws_kinesis_firehose_delivery_stream" "archive" {
  name        = "${local.name}-raw-archive"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.market_events.arn
    role_arn           = aws_iam_role.firehose.arn
  }

  extended_s3_configuration {
    role_arn   = aws_iam_role.firehose.arn
    bucket_arn = aws_s3_bucket.raw_archive.arn
    # Particionamento por data facilita a leitura por Athena.
    prefix              = "raw/dt=!{timestamp:yyyy-MM-dd}/"
    error_output_prefix = "errors/!{firehose:error-output-type}/dt=!{timestamp:yyyy-MM-dd}/"
    compression_format  = "GZIP"
    buffering_size      = 64
    buffering_interval  = 300
  }
}

resource "aws_iam_role" "firehose" {
  name = "${local.name}-firehose"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "firehose.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "firehose" {
  role = aws_iam_role.firehose.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:AbortMultipartUpload", "s3:GetBucketLocation", "s3:GetObject", "s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:PutObject"]
        Resource = [aws_s3_bucket.raw_archive.arn, "${aws_s3_bucket.raw_archive.arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["kinesis:DescribeStream", "kinesis:GetShardIterator", "kinesis:GetRecords", "kinesis:ListShards"]
        Resource = aws_kinesis_stream.market_events.arn
      },
    ]
  })
}
