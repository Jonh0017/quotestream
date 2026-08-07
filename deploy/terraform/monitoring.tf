# -----------------------------------------------------------------------------
# Fase 5: observabilidade.
#
# O worker emite métricas como campos de um log JSON e os metric filters as
# convertem em métricas do CloudWatch. Isso evita uma chamada PutMetricData por
# evento — que, a milhares de eventos por segundo, custaria mais que a
# infraestrutura inteira.
# -----------------------------------------------------------------------------

resource "aws_cloudwatch_log_metric_filter" "ingest_latency" {
  name           = "${local.name}-ingest-latency"
  log_group_name = aws_cloudwatch_log_group.ingester.name
  pattern        = "{ $.msg = \"metrics\" && $.latencia_max_ms = * }"

  metric_transformation {
    name      = "IngestLatencyMs"
    namespace = "QuoteStream/Ingester"
    value     = "$.latencia_max_ms"
    unit      = "Milliseconds"
  }
}

resource "aws_cloudwatch_log_metric_filter" "dropped" {
  name           = "${local.name}-dropped-events"
  log_group_name = aws_cloudwatch_log_group.ingester.name
  pattern        = "{ $.msg = \"metrics\" && $.descartados_buffer = * }"

  metric_transformation {
    name          = "DroppedEvents"
    namespace     = "QuoteStream/Ingester"
    value         = "$.descartados_buffer"
    default_value = "0"
  }
}

resource "aws_cloudwatch_log_metric_filter" "reconnects" {
  name           = "${local.name}-reconnects"
  log_group_name = aws_cloudwatch_log_group.ingester.name
  pattern        = "{ $.msg = \"metrics\" && $.reconexoes = * }"

  metric_transformation {
    name          = "Reconnects"
    namespace     = "QuoteStream/Ingester"
    value         = "$.reconexoes"
    default_value = "0"
  }
}

# --- Alarmes -----------------------------------------------------------------

# Latência de ingestão: o sintoma mais precoce de degradação. Sobe muito antes
# de o sistema começar a perder dados.
resource "aws_cloudwatch_metric_alarm" "ingest_latency" {
  alarm_name          = "${local.name}-latencia-ingestao-alta"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  datapoints_to_alarm = 2
  threshold           = var.ingest_latency_alarm_ms
  period              = 60
  statistic           = "Maximum"
  namespace           = "QuoteStream/Ingester"
  metric_name         = "IngestLatencyMs"
  treat_missing_data  = "breaching" # ausência de métrica = worker mudo, não "tudo bem"

  alarm_description = "Latencia bolsa->worker acima de ${var.ingest_latency_alarm_ms}ms por 2 minutos"
  alarm_actions     = [var.alarm_topic_arn]
  ok_actions        = [var.alarm_topic_arn]
}

# Qualquer descarte é incidente: significa perda definitiva de dado de mercado.
resource "aws_cloudwatch_metric_alarm" "dropped" {
  alarm_name          = "${local.name}-eventos-descartados"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = 0
  period              = 60
  statistic           = "Sum"
  namespace           = "QuoteStream/Ingester"
  metric_name         = "DroppedEvents"
  treat_missing_data  = "notBreaching"

  alarm_description = "O ingester descartou eventos por saturacao de buffer"
  alarm_actions     = [var.alarm_topic_arn]
}

# Reconexões em rajada indicam problema no provedor ou limite de conta.
resource "aws_cloudwatch_metric_alarm" "reconnect_storm" {
  alarm_name          = "${local.name}-reconexoes-excessivas"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  threshold           = 10
  period              = 300
  statistic           = "Sum"
  namespace           = "QuoteStream/Ingester"
  metric_name         = "Reconnects"
  treat_missing_data  = "notBreaching"

  alarm_actions = [var.alarm_topic_arn]
}

# IteratorAge é o atraso do consumer da Fase 3. Crescendo continuamente, os
# dados vão expirar no stream antes de serem processados.
resource "aws_cloudwatch_metric_alarm" "consumer_lag" {
  alarm_name          = "${local.name}-consumer-atrasado"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  threshold           = 60000 # 60s de atraso
  period              = 60
  statistic           = "Maximum"
  namespace           = "AWS/Kinesis"
  metric_name         = "GetRecords.IteratorAgeMilliseconds"

  dimensions = {
    StreamName = aws_kinesis_stream.market_events.name
  }

  alarm_actions = [var.alarm_topic_arn]
}

# Escrita rejeitada no Kinesis: hot shard ou throughput insuficiente.
resource "aws_cloudwatch_metric_alarm" "write_throttle" {
  alarm_name          = "${local.name}-kinesis-throttle"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  threshold           = 0
  period              = 60
  statistic           = "Sum"
  namespace           = "AWS/Kinesis"
  metric_name         = "WriteProvisionedThroughputExceeded"

  dimensions = {
    StreamName = aws_kinesis_stream.market_events.name
  }

  alarm_actions = [var.alarm_topic_arn]
}

# Sem tasks saudáveis, a captura simplesmente parou.
resource "aws_cloudwatch_metric_alarm" "no_healthy_tasks" {
  alarm_name          = "${local.name}-ingester-sem-tasks"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = 2
  threshold           = 1
  period              = 60
  statistic           = "Average"
  namespace           = "ECS/ContainerInsights"
  metric_name         = "RunningTaskCount"

  dimensions = {
    ClusterName = aws_ecs_cluster.main.name
    ServiceName = aws_ecs_service.ingester.name
  }

  alarm_actions      = [var.alarm_topic_arn]
  treat_missing_data = "breaching"
}

# --- Fase 3 -------------------------------------------------------------------

# Evento que chega depois do fechamento da sua janela não entra na vela. Um
# volume crescente indica watermark curto demais para a latência real da rede.
resource "aws_cloudwatch_log_metric_filter" "late_events" {
  name           = "${local.name}-eventos-atrasados"
  log_group_name = aws_cloudwatch_log_group.aggregator.name
  pattern        = "{ $.msg = \"metrics\" && $.atrasados = * }"

  metric_transformation {
    name          = "LateEvents"
    namespace     = "QuoteStream/Aggregator"
    value         = "$.atrasados"
    default_value = "0"
  }
}

# Duplicatas são esperadas (entrega "at least once"); o que importa é a
# proporção. Um salto indica reprocessamento em loop por checkpoint travado.
resource "aws_cloudwatch_log_metric_filter" "duplicates" {
  name           = "${local.name}-duplicatas"
  log_group_name = aws_cloudwatch_log_group.aggregator.name
  pattern        = "{ $.msg = \"metrics\" && $.duplicatas = * }"

  metric_transformation {
    name          = "DuplicateEvents"
    namespace     = "QuoteStream/Aggregator"
    value         = "$.duplicatas"
    default_value = "0"
  }
}

resource "aws_cloudwatch_log_metric_filter" "timestream_rejected" {
  name           = "${local.name}-timestream-rejeitados"
  log_group_name = aws_cloudwatch_log_group.aggregator.name
  pattern        = "{ $.msg = \"metrics\" && $.timestream_rejeitados = * }"

  metric_transformation {
    name          = "TimestreamRejected"
    namespace     = "QuoteStream/Aggregator"
    value         = "$.timestream_rejeitados"
    default_value = "0"
  }
}

# Rejeição do Timestream é perda definitiva: registro fora da janela de
# retenção ou com versão menor que a existente. Repetir não resolve.
resource "aws_cloudwatch_metric_alarm" "timestream_rejected" {
  alarm_name          = "${local.name}-timestream-rejeitando"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = 0
  period              = 300
  statistic           = "Sum"
  namespace           = "QuoteStream/Aggregator"
  metric_name         = "TimestreamRejected"
  treat_missing_data  = "notBreaching"

  alarm_description = "O Timestream rejeitou registros; verifique retencao e versionamento"
  alarm_actions     = [var.alarm_topic_arn]
}

resource "aws_cloudwatch_metric_alarm" "late_events" {
  alarm_name          = "${local.name}-eventos-atrasados-demais"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  threshold           = 100
  period              = 300
  statistic           = "Sum"
  namespace           = "QuoteStream/Aggregator"
  metric_name         = "LateEvents"
  treat_missing_data  = "notBreaching"

  alarm_description = "Muitos eventos chegando apos o fechamento da janela: avalie aumentar o WATERMARK"
  alarm_actions     = [var.alarm_topic_arn]
}

# Velas corrigidas: métrica de saúde, não de falha. Um evento atrasado dentro
# da janela de correção é recuperado; o que importa é acompanhar a proporção.
resource "aws_cloudwatch_log_metric_filter" "corrected_bars" {
  name           = "${local.name}-velas-corrigidas"
  log_group_name = aws_cloudwatch_log_group.aggregator.name
  pattern        = "{ $.msg = \"metrics\" && $.velas_corrigidas = * }"

  metric_transformation {
    name          = "CorrectedBars"
    namespace     = "QuoteStream/Aggregator"
    value         = "$.velas_corrigidas"
    default_value = "0"
  }
}

# Evento atrasado ALÉM da janela de correção: a vela já saiu da memória e o
# dado é perda definitiva. Diferente do atraso comum, este é incidente.
resource "aws_cloudwatch_log_metric_filter" "lost_events" {
  name           = "${local.name}-eventos-perdidos"
  log_group_name = aws_cloudwatch_log_group.aggregator.name
  pattern        = "{ $.msg = \"metrics\" && $.eventos_perdidos = * }"

  metric_transformation {
    name          = "LostEvents"
    namespace     = "QuoteStream/Aggregator"
    value         = "$.eventos_perdidos"
    default_value = "0"
  }
}

resource "aws_cloudwatch_metric_alarm" "lost_events" {
  alarm_name          = "${local.name}-eventos-perdidos"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = 0
  period              = 300
  statistic           = "Sum"
  namespace           = "QuoteStream/Aggregator"
  metric_name         = "LostEvents"
  treat_missing_data  = "notBreaching"

  alarm_description = "Evento atrasado alem da janela de correcao: dado perdido, avalie aumentar CORRECTION_WINDOW"
  alarm_actions     = [var.alarm_topic_arn]
}

# --- Fase 2: carga de metadados ------------------------------------------------

# O loader roda uma vez por dia útil. Se falhar, a tabela de tickers envelhece
# em silêncio e a rota /v1/tickers passa a servir cadastro desatualizado.
resource "aws_cloudwatch_log_metric_filter" "loader_errors" {
  name           = "${local.name}-loader-erros"
  log_group_name = aws_cloudwatch_log_group.loader.name
  pattern        = "{ $.level = \"ERROR\" }"

  metric_transformation {
    name          = "LoaderErrors"
    namespace     = "QuoteStream/Loader"
    value         = "1"
    default_value = "0"
  }
}

resource "aws_cloudwatch_metric_alarm" "loader_errors" {
  alarm_name          = "${local.name}-loader-falhou"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = 0
  period              = 3600
  statistic           = "Sum"
  namespace           = "QuoteStream/Loader"
  metric_name         = "LoaderErrors"
  treat_missing_data  = "notBreaching"

  alarm_description = "A carga de metadados de tickers falhou"
  alarm_actions     = [var.alarm_topic_arn]
}

# --- Fase 4 -------------------------------------------------------------------

# 5xx da API indica falha nossa (Timestream fora, timeout), não erro do cliente.
resource "aws_cloudwatch_metric_alarm" "api_5xx" {
  alarm_name          = "${local.name}-api-erros-5xx"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  threshold           = 10
  period              = 60
  statistic           = "Sum"
  namespace           = "AWS/ApplicationELB"
  metric_name         = "HTTPCode_Target_5XX_Count"
  treat_missing_data  = "notBreaching"

  dimensions = {
    LoadBalancer = aws_lb.api.arn_suffix
    TargetGroup  = aws_lb_target_group.api.arn_suffix
  }

  alarm_actions = [var.alarm_topic_arn]
}

# Cliente derrubado por lentidão é sintoma de gateway saturado — o momento de
# escalar horizontalmente, antes que a experiência degrade para todos.
resource "aws_cloudwatch_log_metric_filter" "gateway_dropped" {
  name           = "${local.name}-gateway-clientes-derrubados"
  log_group_name = aws_cloudwatch_log_group.gateway.name
  pattern        = "{ $.msg = \"metrics\" && $.clientes_derrubados = * }"

  metric_transformation {
    name          = "DroppedClients"
    namespace     = "QuoteStream/Gateway"
    value         = "$.clientes_derrubados"
    default_value = "0"
  }
}

resource "aws_cloudwatch_metric_alarm" "gateway_dropped" {
  alarm_name          = "${local.name}-gateway-derrubando-clientes"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  threshold           = 50
  period              = 300
  statistic           = "Sum"
  namespace           = "QuoteStream/Gateway"
  metric_name         = "DroppedClients"
  treat_missing_data  = "notBreaching"

  alarm_actions = [var.alarm_topic_arn]
}

resource "aws_cloudwatch_dashboard" "main" {
  dashboard_name = local.name

  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        width  = 12
        height = 6
        properties = {
          title  = "Latencia de ingestao (bolsa -> worker)"
          region = var.aws_region
          metrics = [
            ["QuoteStream/Ingester", "IngestLatencyMs", { stat = "Maximum" }],
            ["...", { stat = "Average" }],
          ]
        }
      },
      {
        type   = "metric"
        width  = 12
        height = 6
        properties = {
          title  = "Kinesis: entrada e atraso do consumer"
          region = var.aws_region
          metrics = [
            ["AWS/Kinesis", "IncomingRecords", "StreamName", aws_kinesis_stream.market_events.name],
            ["AWS/Kinesis", "GetRecords.IteratorAgeMilliseconds", "StreamName", aws_kinesis_stream.market_events.name, { yAxis = "right" }],
          ]
        }
      },
      {
        type   = "metric"
        width  = 12
        height = 6
        properties = {
          title  = "Perdas e reconexoes"
          region = var.aws_region
          metrics = [
            ["QuoteStream/Ingester", "DroppedEvents", { stat = "Sum" }],
            ["QuoteStream/Ingester", "Reconnects", { stat = "Sum" }],
          ]
        }
      },
      {
        type   = "metric"
        width  = 12
        height = 6
        properties = {
          title  = "Fase 3: qualidade da agregacao"
          region = var.aws_region
          metrics = [
            ["QuoteStream/Aggregator", "LateEvents", { stat = "Sum" }],
            ["QuoteStream/Aggregator", "CorrectedBars", { stat = "Sum" }],
            ["QuoteStream/Aggregator", "LostEvents", { stat = "Sum" }],
            ["QuoteStream/Aggregator", "DuplicateEvents", { stat = "Sum" }],
            ["QuoteStream/Aggregator", "TimestreamRejected", { stat = "Sum" }],
          ]
        }
      },
      {
        type   = "metric"
        width  = 12
        height = 6
        properties = {
          title  = "Fase 4: entrega"
          region = var.aws_region
          metrics = [
            ["AWS/ApplicationELB", "ActiveConnectionCount", "LoadBalancer", aws_lb.api.arn_suffix, { stat = "Sum" }],
            ["AWS/ApplicationELB", "TargetResponseTime", "LoadBalancer", aws_lb.api.arn_suffix, { stat = "p95", yAxis = "right" }],
            ["QuoteStream/Gateway", "DroppedClients", { stat = "Sum" }],
          ]
        }
      },
    ]
  })
}
