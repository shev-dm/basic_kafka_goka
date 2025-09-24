FROM golang:1.22 AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/processor ./cmd/processor
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/producer ./cmd/producer

FROM alpine:3.19

RUN apk add --no-cache ca-certificates && \
    adduser -D appuser

USER appuser
WORKDIR /home/appuser

COPY --from=builder /out/processor /usr/local/bin/processor
COPY --from=builder /out/producer /usr/local/bin/producer

ENTRYPOINT ["/usr/local/bin/processor"]
