# syntax=docker/dockerfile:1

FROM golang:1.27.5-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/seedgen ./cmd/seedgen

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata && \
    addgroup -g 10001 -S bustabit && \
    adduser -u 10001 -S -G bustabit -h /app -s /sbin/nologin bustabit && \
    mkdir -p /app /data && \
    chown -R bustabit:bustabit /app /data

WORKDIR /app
COPY --from=builder /out/server /app/server
COPY --from=builder /out/seedgen /app/seedgen

ENV PORT=8080 \
    DB_PATH=/data/bustabit.db

EXPOSE 8080
VOLUME ["/data"]

USER bustabit:bustabit
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
    CMD wget -qO- "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/app/server"]
