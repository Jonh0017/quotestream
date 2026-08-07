# -----------------------------------------------------------------------------
# Serviços das Fases 3 e 4 no ECS Fargate.
#
# Cada serviço tem sua própria role com o mínimo de permissões. Nenhum deles
# pode fazer o trabalho do outro: o aggregator não lê a tabela de tickers, a
# API não escreve no Timestream e o gateway não fala com a AWS. Se um for
# comprometido, o alcance é o que aquele serviço já fazia.
# -----------------------------------------------------------------------------

locals {
  # O aggregator pode rodar em Spot: uma interrupção só faz o lease expirar e
  # outro worker retomar do checkpoint, sem perda de dado. O ingester não pode,
  # porque a captura é irrecuperável.
  redis_endpoint = "${aws_elasticache_replication_group.pubsub.primary_endpoint_address}:6379"
}

# =============================================================================
# Fase 3 — aggregator
# =============================================================================

resource "aws_cloudwatch_log_group" "aggregator" {
  name              = "/ecs/${local.name}/aggregator"
  retention_in_days = 30
}

resource "aws_ecs_task_definition" "aggregator" {
  family                   = "${local.name}-aggregator"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 2048
  memory                   = 4096
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.aggregator_task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([{
    name      = "aggregator"
    image     = var.aggregator_image
    essential = true

    portMappings = [{ containerPort = 8080, protocol = "tcp" }]

    environment = [
      { name = "KINESIS_STREAM_NAME", value = aws_kinesis_stream.market_events.name },
      { name = "LEASE_TABLE", value = aws_dynamodb_table.kcl_leases.name },
      { name = "TIMESTREAM_DATABASE", value = aws_timestreamwrite_database.market.database_name },
      { name = "REDIS_ADDR", value = local.redis_endpoint },
      { name = "AWS_REGION", value = var.aws_region },
      { name = "INTERVALS", value = "1m,5m,1h" },
      { name = "WATERMARK", value = "2s" },
      # Alavanca de custo: ticks brutos são a ordem de grandeza dominante de
      # escrita no Timestream. Desligar mantém velas e indicadores.
      { name = "WRITE_TICKS", value = tostring(var.write_ticks) },
      { name = "START_POSITION", value = "TRIM_HORIZON" },
      { name = "LOG_LEVEL", value = "info" },
    ]

    secrets = [
      { name = "REDIS_PASSWORD", valueFrom = var.redis_auth_secret_arn },
    ]

    healthCheck = {
      command     = ["CMD-SHELL", "wget -q -O- http://localhost:8080/healthz || exit 1"]
      interval    = 30
      timeout     = 5
      retries     = 3
      startPeriod = 60 # warm-up dos indicadores lê histórico do Timestream
    }

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.aggregator.name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "aggregator"
      }
    }

    stopTimeout = 60 # fecha velas em construção e drena o buffer do Timestream
  }])
}

resource "aws_ecs_service" "aggregator" {
  name            = "aggregator"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.aggregator.arn
  desired_count   = var.aggregator_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.aggregator.id]
    assign_public_ip = false
  }

  # Rolling deploy comum: os leases migram sozinhos entre as tasks antiga e
  # nova, e o checkpoint garante que nada seja reprocessado em excesso.
  deployment_minimum_healthy_percent = 50
  deployment_maximum_percent         = 200

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  lifecycle {
    ignore_changes = [task_definition]
  }
}

resource "aws_security_group" "aggregator" {
  name        = "${local.name}-aggregator"
  description = "Consumers da Fase 3"
  vpc_id      = var.vpc_id

  egress {
    description = "APIs AWS (Kinesis, DynamoDB, Timestream)"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    description = "Redis"
    from_port   = 6379
    to_port     = 6379
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_iam_role" "aggregator_task" {
  name               = "${local.name}-aggregator-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy" "aggregator_task" {
  role = aws_iam_role.aggregator_task.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "kinesis:DescribeStream", "kinesis:DescribeStreamSummary", "kinesis:ListShards",
          "kinesis:GetShardIterator", "kinesis:GetRecords", "kinesis:SubscribeToShard",
        ]
        Resource = aws_kinesis_stream.market_events.arn
      },
      {
        # Leases e checkpoints: sem eles, dois workers processariam o mesmo
        # shard e duplicariam as velas.
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:Scan", "dynamodb:Query"]
        Resource = aws_dynamodb_table.kcl_leases.arn
      },
      {
        Effect   = "Allow"
        Action   = ["timestream:WriteRecords", "timestream:Select"]
        Resource = "${aws_timestreamwrite_database.market.arn}/table/*"
      },
      {
        # O Timestream exige endpoint discovery antes de qualquer chamada.
        Effect   = "Allow"
        Action   = ["timestream:DescribeEndpoints"]
        Resource = "*"
      },
    ]
  })
}

resource "aws_appautoscaling_target" "aggregator" {
  service_namespace  = "ecs"
  resource_id        = "service/${aws_ecs_cluster.main.name}/${aws_ecs_service.aggregator.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  min_capacity       = var.aggregator_desired_count
  max_capacity       = var.aggregator_desired_count * 4
}

# O gatilho certo aqui não é CPU e sim o atraso do consumer: se o
# IteratorAge cresce, o dado vai expirar no stream antes de ser processado.
resource "aws_appautoscaling_policy" "aggregator_lag" {
  name               = "${local.name}-aggregator-lag"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.aggregator.service_namespace
  resource_id        = aws_appautoscaling_target.aggregator.resource_id
  scalable_dimension = aws_appautoscaling_target.aggregator.scalable_dimension

  target_tracking_scaling_policy_configuration {
    target_value = 30000 # 30s de atraso

    customized_metric_specification {
      metric_name = "GetRecords.IteratorAgeMilliseconds"
      namespace   = "AWS/Kinesis"
      statistic   = "Maximum"

      dimensions {
        name  = "StreamName"
        value = aws_kinesis_stream.market_events.name
      }
    }

    scale_in_cooldown  = 600
    scale_out_cooldown = 120
  }
}

# =============================================================================
# Fase 4 — api (REST)
# =============================================================================

resource "aws_cloudwatch_log_group" "api" {
  name              = "/ecs/${local.name}/api"
  retention_in_days = 30
}

resource "aws_ecs_task_definition" "api" {
  family                   = "${local.name}-api"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.api_task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([{
    name         = "api"
    image        = var.api_image
    essential    = true
    portMappings = [{ containerPort = 8080, protocol = "tcp" }]

    environment = [
      { name = "TIMESTREAM_DATABASE", value = aws_timestreamwrite_database.market.database_name },
      { name = "TICKERS_TABLE", value = aws_dynamodb_table.tickers.name },
      { name = "AWS_REGION", value = var.aws_region },
      { name = "LISTEN_ADDR", value = ":8080" },
      # Abaixo do teto de 30s do API Gateway, para devolvermos um erro útil em
      # vez de um 504 genérico do gateway.
      { name = "QUERY_TIMEOUT", value = "25s" },
      { name = "LOG_LEVEL", value = "info" },
    ]

    healthCheck = {
      command     = ["CMD-SHELL", "wget -q -O- http://localhost:8080/healthz || exit 1"]
      interval    = 15
      timeout     = 5
      retries     = 3
      startPeriod = 15
    }

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.api.name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "api"
      }
    }
  }])
}

resource "aws_ecs_service" "api" {
  name            = "api"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.api.arn
  desired_count   = var.api_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.api_service.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.api.arn
    container_name   = "api"
    container_port   = 8080
  }

  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  lifecycle {
    ignore_changes = [task_definition]
  }

  depends_on = [aws_lb_listener.api]
}

resource "aws_security_group" "api_service" {
  name        = "${local.name}-api-service"
  description = "Servico REST da Fase 4"
  vpc_id      = var.vpc_id

  ingress {
    description     = "Trafego vindo do ALB"
    from_port       = 8080
    to_port         = 8080
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id, aws_security_group.api.id]
  }

  egress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# Somente leitura: a API nunca escreve dados de mercado. Uma falha de código
# aqui não tem como corromper a base.
resource "aws_iam_role" "api_task" {
  name               = "${local.name}-api-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy" "api_task" {
  role = aws_iam_role.api_task.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["timestream:Select", "timestream:DescribeTable", "timestream:ListMeasures"]
        Resource = "${aws_timestreamwrite_database.market.arn}/table/*"
      },
      {
        Effect   = "Allow"
        Action   = ["timestream:DescribeEndpoints", "timestream:SelectValues"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem", "dynamodb:Query", "dynamodb:Scan"]
        Resource = [aws_dynamodb_table.tickers.arn, "${aws_dynamodb_table.tickers.arn}/index/*"]
      },
    ]
  })
}

# =============================================================================
# Fase 4 — ws-gateway (WebSocket)
# =============================================================================

resource "aws_cloudwatch_log_group" "gateway" {
  name              = "/ecs/${local.name}/ws-gateway"
  retention_in_days = 30
}

resource "aws_ecs_task_definition" "gateway" {
  family                   = "${local.name}-ws-gateway"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 1024
  memory                   = 2048
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.gateway_task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([{
    name         = "ws-gateway"
    image        = var.gateway_image
    essential    = true
    portMappings = [{ containerPort = 8080, protocol = "tcp" }]

    environment = [
      { name = "REDIS_ADDR", value = local.redis_endpoint },
      { name = "LISTEN_ADDR", value = ":8080" },
      { name = "ALLOW_ORIGINS", value = join(",", var.allowed_origins) },
      { name = "MAX_SYMBOLS_PER_CLIENT", value = "200" },
      { name = "CLIENT_BUFFER", value = "256" },
      { name = "LOG_LEVEL", value = "info" },
    ]

    secrets = [
      { name = "REDIS_PASSWORD", valueFrom = var.redis_auth_secret_arn },
      { name = "GATEWAY_TOKEN", valueFrom = var.gateway_token_secret_arn },
    ]

    healthCheck = {
      command     = ["CMD-SHELL", "wget -q -O- http://localhost:8080/healthz || exit 1"]
      interval    = 15
      timeout     = 5
      retries     = 3
      startPeriod = 15
    }

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.gateway.name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "ws-gateway"
      }
    }

    # Tempo para avisar os clientes com o frame "reconnect" antes de fechar.
    stopTimeout = 30
  }])
}

resource "aws_ecs_service" "gateway" {
  name            = "ws-gateway"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.gateway.arn
  desired_count   = var.gateway_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.gateway.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.ws.arn
    container_name   = "ws-gateway"
    container_port   = 8080
  }

  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  lifecycle {
    ignore_changes = [task_definition]
  }

  depends_on = [aws_lb_listener.api]
}

resource "aws_security_group" "gateway" {
  name        = "${local.name}-ws-gateway"
  description = "Gateway WebSocket da Fase 4"
  vpc_id      = var.vpc_id

  ingress {
    description     = "Trafego vindo do ALB"
    from_port       = 8080
    to_port         = 8080
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }

  egress {
    description = "Redis"
    from_port   = 6379
    to_port     = 6379
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    description = "Secrets Manager"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# O gateway não acessa nenhum serviço de dados da AWS: ele só lê do Redis. A
# role existe apenas para o ECS anexar algo à task.
resource "aws_iam_role" "gateway_task" {
  name               = "${local.name}-gateway-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

# Grupo-alvo separado do REST: o WebSocket precisa de drenagem curta e de
# stickiness próprios, e um health check do REST não diz nada sobre o fan-out.
resource "aws_lb_target_group" "ws" {
  name        = "${local.name}-ws"
  port        = 8080
  protocol    = "HTTP"
  target_type = "ip"
  vpc_id      = var.vpc_id

  health_check {
    path                = "/healthz"
    interval            = 15
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  # Curta de propósito: o gateway avisa os clientes com "reconnect" no SIGTERM,
  # então não é preciso esperar as conexões expirarem sozinhas.
  deregistration_delay = 30
}

resource "aws_lb_listener_rule" "ws" {
  listener_arn = aws_lb_listener.api.arn
  priority     = 10

  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.ws.arn
  }

  condition {
    path_pattern {
      values = ["/v1/stream"]
    }
  }
}

# =============================================================================
# Fase 2 — loader de metadados (job agendado, não serviço)
#
# Perfil de empresa não vem no stream: o WebSocket entrega preço e volume,
# nunca nome, bolsa ou status de listagem. Sem esta carga a rota /v1/tickers
# responde vazio. O cadastro muda no máximo uma vez por dia, então roda como
# task pontual antes da abertura do pregão.
# =============================================================================

resource "aws_cloudwatch_log_group" "loader" {
  name              = "/ecs/${local.name}/loader"
  retention_in_days = 14
}

resource "aws_ecs_task_definition" "loader" {
  family                   = "${local.name}-loader"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.loader_task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([{
    name      = "loader"
    image     = var.loader_image
    essential = true

    environment = [
      { name = "TICKERS_TABLE", value = aws_dynamodb_table.tickers.name },
      { name = "AWS_REGION", value = var.aws_region },
      { name = "ALPACA_TRADING_URL", value = var.alpaca_trading_url },
      { name = "ONLY_TRADABLE", value = "true" },
      { name = "LOG_LEVEL", value = "info" },
    ]

    secrets = [
      { name = "ALPACA_API_KEY", valueFrom = "${var.alpaca_secret_arn}:api_key::" },
      { name = "ALPACA_API_SECRET", valueFrom = "${var.alpaca_secret_arn}:api_secret::" },
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.loader.name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "loader"
      }
    }
  }])
}

# Escrita na tabela de tickers e nada mais: o loader não lê o Kinesis nem
# escreve séries temporais.
resource "aws_iam_role" "loader_task" {
  name               = "${local.name}-loader-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy" "loader_task" {
  role = aws_iam_role.loader_task.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["dynamodb:PutItem", "dynamodb:BatchWriteItem", "dynamodb:GetItem"]
      Resource = aws_dynamodb_table.tickers.arn
    }]
  })
}

resource "aws_scheduler_schedule" "loader" {
  name       = "${local.name}-loader"
  group_name = "default"

  flexible_time_window {
    mode = "OFF"
  }

  # 08:00 ET nos dias úteis: antes da abertura (09:30), depois de as bolsas
  # publicarem alterações de listagem do dia.
  schedule_expression          = "cron(0 8 ? * MON-FRI *)"
  schedule_expression_timezone = "America/New_York"

  target {
    arn      = aws_ecs_cluster.main.arn
    role_arn = aws_iam_role.scheduler.arn

    ecs_parameters {
      task_definition_arn = aws_ecs_task_definition.loader.arn
      launch_type         = "FARGATE"
      task_count          = 1

      network_configuration {
        subnets          = var.private_subnet_ids
        security_groups  = [aws_security_group.loader.id]
        assign_public_ip = false
      }
    }

    retry_policy {
      maximum_retry_attempts = 3
    }
  }
}

resource "aws_security_group" "loader" {
  name        = "${local.name}-loader"
  description = "Job de carga de metadados"
  vpc_id      = var.vpc_id

  egress {
    description = "API de ativos do provedor e APIs AWS"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_iam_role" "scheduler" {
  name = "${local.name}-scheduler"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "scheduler" {
  role = aws_iam_role.scheduler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["ecs:RunTask"]
        Resource = "${aws_ecs_task_definition.loader.arn_without_revision}:*"
        Condition = {
          ArnLike = { "ecs:cluster" = aws_ecs_cluster.main.arn }
        }
      },
      {
        # Necessário para o scheduler entregar as roles à task que ele cria.
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = [aws_iam_role.task_execution.arn, aws_iam_role.loader_task.arn]
      },
    ]
  })
}

resource "aws_appautoscaling_target" "gateway" {
  service_namespace  = "ecs"
  resource_id        = "service/${aws_ecs_cluster.main.name}/${aws_ecs_service.gateway.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  min_capacity       = var.gateway_desired_count
  max_capacity       = var.gateway_desired_count * 10
}

# Conexões WebSocket consomem memória, não CPU: cada cliente é uma goroutine e
# um buffer. O contador de conexões ativas por alvo é o sinal correto.
resource "aws_appautoscaling_policy" "gateway_connections" {
  name               = "${local.name}-gateway-conexoes"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.gateway.service_namespace
  resource_id        = aws_appautoscaling_target.gateway.resource_id
  scalable_dimension = aws_appautoscaling_target.gateway.scalable_dimension

  target_tracking_scaling_policy_configuration {
    target_value = 5000

    customized_metric_specification {
      metric_name = "ActiveConnectionCount"
      namespace   = "AWS/ApplicationELB"
      statistic   = "Sum"

      dimensions {
        name  = "LoadBalancer"
        value = aws_lb.api.arn_suffix
      }
    }

    scale_in_cooldown  = 600
    scale_out_cooldown = 60
  }
}
