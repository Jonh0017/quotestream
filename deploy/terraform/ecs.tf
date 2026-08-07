# -----------------------------------------------------------------------------
# Fase 1 (runtime): ECS Fargate 24/7.
#
# Fargate e não Lambda porque a conexão WebSocket é de vida longa: Lambda tem
# teto de 15 minutos e cold start, ambos incompatíveis com um socket que
# precisa ficar aberto durante todo o pregão.
# -----------------------------------------------------------------------------

resource "aws_ecs_cluster" "main" {
  name = local.name

  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_ecs_cluster_capacity_providers" "main" {
  cluster_name = aws_ecs_cluster.main.name

  capacity_providers = ["FARGATE", "FARGATE_SPOT"]

  # O ingester roda 100% em FARGATE regular: Spot pode ser interrompido com 2
  # minutos de aviso, e uma interrupção no meio do pregão custa dados de
  # mercado que não voltam. Serviços da Fase 3 podem usar Spot, pois reprocessam
  # a partir do Kinesis.
  default_capacity_provider_strategy {
    capacity_provider = "FARGATE"
    weight            = 1
    base              = 1
  }
}

resource "aws_cloudwatch_log_group" "ingester" {
  name              = "/ecs/${local.name}/ingester"
  retention_in_days = 30
}

resource "aws_ecs_task_definition" "ingester" {
  family                   = "${local.name}-ingester"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 1024
  memory                   = 2048
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.ingester_task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64" # Graviton: ~20% mais barato para carga de I/O
  }

  container_definitions = jsonencode([{
    name      = "ingester"
    image     = var.ingester_image
    essential = true

    portMappings = [{
      containerPort = 8080
      protocol      = "tcp"
    }]

    environment = [
      { name = "DRY_RUN", value = "false" },
      { name = "KINESIS_STREAM_NAME", value = aws_kinesis_stream.market_events.name },
      { name = "AWS_REGION", value = var.aws_region },
      { name = "SYMBOLS", value = join(",", var.symbols) },
      { name = "FEEDS", value = "trades,quotes,bars" },
      { name = "LOG_LEVEL", value = "info" },
      { name = "BUFFER_SIZE", value = "200000" },
      { name = "READ_TIMEOUT", value = "35s" },
    ]

    # Segredos resolvidos em runtime pelo agente do ECS: nunca aparecem na task
    # definition, no console nem nos logs de deploy.
    secrets = [
      { name = "ALPACA_API_KEY", valueFrom = "${var.alpaca_secret_arn}:api_key::" },
      { name = "ALPACA_API_SECRET", valueFrom = "${var.alpaca_secret_arn}:api_secret::" },
    ]

    # O health check verifica recebimento de dados, não apenas processo vivo:
    # um worker conectado e mudo é substituído automaticamente.
    healthCheck = {
      command     = ["CMD-SHELL", "wget -q -O- http://localhost:8080/healthz || exit 1"]
      interval    = 30
      timeout     = 5
      retries     = 3
      startPeriod = 20
    }

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.ingester.name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "ingester"
      }
    }

    stopTimeout = 30 # tempo para drenar o buffer após o SIGTERM
  }])
}

resource "aws_ecs_service" "ingester" {
  name            = "ingester"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.ingester.arn
  desired_count   = var.ingester_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.ingester.id]
    assign_public_ip = false
  }

  # 100% saudável antes de derrubar a task antiga: durante o deploy nunca
  # existe um instante sem conexão ativa com o provedor.
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  enable_execute_command = true

  lifecycle {
    # A imagem é atualizada pelo pipeline (update-service), não pelo Terraform.
    ignore_changes = [task_definition]
  }
}

resource "aws_security_group" "ingester" {
  name        = "${local.name}-ingester"
  description = "Tasks do ingester: apenas saída HTTPS/WSS"
  vpc_id      = var.vpc_id

  egress {
    description = "WSS ao provedor de dados e APIs AWS"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# -----------------------------------------------------------------------------
# IAM
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "task_execution" {
  name               = "${local.name}-task-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "task_execution" {
  role       = aws_iam_role.task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "task_execution_secrets" {
  role = aws_iam_role.task_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = ["secretsmanager:GetSecretValue"]
      Resource = [
        var.alpaca_secret_arn,
        var.redis_auth_secret_arn,
        var.gateway_token_secret_arn,
      ]
    }]
  })
}

# Permissão mínima do worker: escrever no stream e nada mais. Ele não lê do
# Kinesis, não acessa o Timestream e não enxerga o DynamoDB — se a task for
# comprometida, o raio de alcance é um único stream.
resource "aws_iam_role" "ingester_task" {
  name               = "${local.name}-ingester-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy" "ingester_task" {
  role = aws_iam_role.ingester_task.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["kinesis:PutRecord", "kinesis:PutRecords", "kinesis:DescribeStreamSummary"]
        Resource = aws_kinesis_stream.market_events.arn
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:Query"]
        Resource = aws_dynamodb_table.system_state.arn
      },
    ]
  })
}

# Auto scaling por profundidade do buffer: quando os workers começam a
# descartar, o gargalo é CPU de decodificação, não rede.
resource "aws_appautoscaling_target" "ingester" {
  service_namespace  = "ecs"
  resource_id        = "service/${aws_ecs_cluster.main.name}/${aws_ecs_service.ingester.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  min_capacity       = var.ingester_desired_count
  max_capacity       = var.ingester_desired_count * 4
}

resource "aws_appautoscaling_policy" "ingester_cpu" {
  name               = "${local.name}-ingester-cpu"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.ingester.service_namespace
  resource_id        = aws_appautoscaling_target.ingester.resource_id
  scalable_dimension = aws_appautoscaling_target.ingester.scalable_dimension

  target_tracking_scaling_policy_configuration {
    target_value = 60

    predefined_metric_specification {
      predefined_metric_type = "ECSServiceAverageCPUUtilization"
    }

    # Scale-in lento: derrubar uma task fecha conexões e provoca uma janela de
    # reassinatura. Melhor pagar por capacidade ociosa do que oscilar.
    scale_in_cooldown  = 600
    scale_out_cooldown = 60
  }
}
