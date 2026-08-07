# -----------------------------------------------------------------------------
# Fase 4: borda.
#
# Divisão deliberada de caminhos:
#
#   REST histórico  -> API Gateway (HTTP API) -> VPC Link -> ALB -> serviço Go
#   WebSocket vivo  -> ALB (com WAF) -> servidor WebSocket Go nativo
#
# O API Gateway WebSocket cobra por mensagem e por minuto de conexão, o que é
# proibitivo para um stream de ticks de alta frequência mantido aberto o dia
# inteiro. Um servidor Go atrás do ALB entrega o mesmo com custo previsível —
# e o ALB já faz o upgrade de protocolo nativamente.
# -----------------------------------------------------------------------------

resource "aws_apigatewayv2_api" "rest" {
  name          = "${local.name}-rest"
  protocol_type = "HTTP"

  cors_configuration {
    allow_origins = var.allowed_origins
    allow_methods = ["GET", "OPTIONS"]
    allow_headers = ["authorization", "content-type"]
    max_age       = 300
  }
}

resource "aws_apigatewayv2_vpc_link" "private" {
  name               = "${local.name}-vpc-link"
  subnet_ids         = var.private_subnet_ids
  security_group_ids = [aws_security_group.api.id]
}

resource "aws_apigatewayv2_integration" "rest" {
  api_id             = aws_apigatewayv2_api.rest.id
  integration_type   = "HTTP_PROXY"
  integration_uri    = aws_lb_listener.api.arn
  integration_method = "ANY"
  connection_type    = "VPC_LINK"
  connection_id      = aws_apigatewayv2_vpc_link.private.id

  # Consultas históricas no Timestream podem varrer meses de dados; o teto do
  # HTTP API é 30s, então a paginação é obrigatória do lado da aplicação.
  timeout_milliseconds = 29000
}

resource "aws_apigatewayv2_route" "rest" {
  api_id             = aws_apigatewayv2_api.rest.id
  route_key          = "GET /v1/{proxy+}"
  target             = "integrations/${aws_apigatewayv2_integration.rest.id}"
  authorization_type = "JWT"
  authorizer_id      = aws_apigatewayv2_authorizer.jwt.id
}

resource "aws_apigatewayv2_authorizer" "jwt" {
  api_id           = aws_apigatewayv2_api.rest.id
  authorizer_type  = "JWT"
  identity_sources = ["$request.header.Authorization"]
  name             = "${local.name}-jwt"

  jwt_configuration {
    audience = var.jwt_audience
    issuer   = var.jwt_issuer
  }
}

resource "aws_apigatewayv2_stage" "rest" {
  api_id      = aws_apigatewayv2_api.rest.id
  name        = "$default"
  auto_deploy = true

  # Throttling na borda protege o Timestream: uma consulta agressiva em loop
  # custa dinheiro real por byte varrido.
  default_route_settings {
    throttling_burst_limit   = 200
    throttling_rate_limit    = 100
    detailed_metrics_enabled = true
  }

  access_log_settings {
    destination_arn = aws_cloudwatch_log_group.api_access.arn
    format = jsonencode({
      requestId      = "$context.requestId"
      ip             = "$context.identity.sourceIp"
      requestTime    = "$context.requestTime"
      routeKey       = "$context.routeKey"
      status         = "$context.status"
      responseLength = "$context.responseLength"
      latency        = "$context.responseLatency"
      integrationErr = "$context.integrationErrorMessage"
    })
  }
}

resource "aws_cloudwatch_log_group" "api_access" {
  name              = "/apigw/${local.name}"
  retention_in_days = 30
}

# -----------------------------------------------------------------------------
# ALB: entrada do WebSocket e destino do VPC Link
# -----------------------------------------------------------------------------

resource "aws_lb" "api" {
  name               = "${local.name}-api"
  load_balancer_type = "application"
  subnets            = var.public_subnet_ids
  security_groups    = [aws_security_group.alb.id]

  # Conexões WebSocket vivem horas; o default de 60s as derrubaria mesmo com
  # tráfego de keepalive irregular em papéis de baixa liquidez.
  idle_timeout = 3600

  enable_deletion_protection = true
}

resource "aws_lb_target_group" "api" {
  name        = "${local.name}-api"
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

  # Drenagem curta: o servidor WebSocket envia um frame de "reconnect" ao
  # cliente no SIGTERM, então não é preciso esperar as conexões expirarem.
  deregistration_delay = 30

  stickiness {
    type    = "lb_cookie"
    enabled = true
  }
}

resource "aws_lb_listener" "api" {
  load_balancer_arn = aws_lb.api.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.acm_certificate_arn

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}

resource "aws_security_group" "alb" {
  name   = "${local.name}-alb"
  vpc_id = var.vpc_id

  ingress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "api" {
  name        = "${local.name}-api-vpclink"
  description = "VPC Link do API Gateway ate o ALB"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# WAF no ALB: rate limit por IP na porta do WebSocket, onde o API Gateway não
# está no caminho para fazer throttling.
resource "aws_wafv2_web_acl" "api" {
  name  = "${local.name}-api"
  scope = "REGIONAL"

  default_action {
    allow {}
  }

  rule {
    name     = "rate-limit-por-ip"
    priority = 1

    action {
      block {}
    }

    statement {
      rate_based_statement {
        limit              = 2000
        aggregate_key_type = "IP"
      }
    }

    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "rate-limit"
      sampled_requests_enabled   = true
    }
  }

  visibility_config {
    cloudwatch_metrics_enabled = true
    metric_name                = "${local.name}-api"
    sampled_requests_enabled   = true
  }
}

resource "aws_wafv2_web_acl_association" "api" {
  resource_arn = aws_lb.api.arn
  web_acl_arn  = aws_wafv2_web_acl.api.arn
}
