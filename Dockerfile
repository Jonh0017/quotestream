# syntax=docker/dockerfile:1.7
# Build multi-stágio: a imagem final não contém compilador, shell nem gerenciador
# de pacotes — reduz superfície de ataque e o tempo de cold start no Fargate.

# Versão fixa e não `1.25-alpine`: a imagem é o artefato de deploy, e uma tag
# móvel faria o mesmo commit gerar binários diferentes. A atualização é
# deliberada, guiada pelo govulncheck, junto com a diretiva `toolchain` do
# go.mod.
FROM golang:1.25.12-alpine AS build

WORKDIR /src

# Camada de dependências separada: só é reconstruída quando go.mod/go.sum mudam.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG SERVICE=ingester
ARG VERSION=dev
# CGO desabilitado => binário estático, requisito para rodar em imagem distroless.
# -trimpath e -ldflags "-s -w" removem caminhos de build e a tabela de símbolos.
RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/service ./cmd/${SERVICE}

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/service /service

# Usuário não-root (uid 65532) exigido pela policy de segurança do ECS.
USER nonroot:nonroot
EXPOSE 8080

ENTRYPOINT ["/service"]
