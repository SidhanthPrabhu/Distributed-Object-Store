FROM golang:1.24-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/

RUN mkdir -p /out && CGO_ENABLED=0 GOOS=linux go build -o /out/ \
    ./cmd/controller \
    ./cmd/worker \
    ./cmd/client \
    ./cmd/logs \
    ./cmd/corrupt \
    ./cmd/healthcheck \
    ./cmd/inspect-db

FROM alpine:3.21

WORKDIR /app
COPY --from=builder /out/* /usr/local/bin/

CMD ["/usr/local/bin/controller"]
