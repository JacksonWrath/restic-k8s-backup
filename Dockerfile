FROM golang:1.24 AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/backup-orchestrator ./cmd/backup-orchestrator

FROM alpine:3.22

RUN apk add --no-cache ca-certificates

COPY --from=builder /out/backup-orchestrator /usr/local/bin/backup-orchestrator

ENTRYPOINT ["/usr/local/bin/backup-orchestrator"]
