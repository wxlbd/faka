# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS builder
WORKDIR /src

RUN apk add --no-cache ca-certificates tzdata

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/fateai-bridge ./cmd/server

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata wget \
    && adduser -D -H -u 10001 bridge \
    && mkdir -p /data \
    && chown -R bridge:bridge /data

WORKDIR /app
COPY --from=builder /out/fateai-bridge /usr/local/bin/fateai-bridge
COPY config.example.yaml /app/config.example.yaml

USER bridge
EXPOSE 8090
VOLUME ["/data"]

ENV SERVER_LISTEN_ADDR=":8090" \
    DATABASE_PATH="/data/bridge.db"

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:8090/healthz >/dev/null || exit 1

ENTRYPOINT ["fateai-bridge"]
