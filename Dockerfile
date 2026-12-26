FROM restic/restic:0.18.1 AS restic

FROM --platform=$BUILDPLATFORM golang:1.24 AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

# Copy the module source after downloading dependencies so new internal or
# shared packages (and embedded assets) are included without another
# Dockerfile change. Non-build repository content is excluded by .dockerignore.
COPY . .

ARG TARGETOS
ARG TARGETARCH
ENV CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH

FROM builder AS exporter-build
RUN go build -o /out/backup-metrics-exporter ./cmd/backup-metrics-exporter

FROM scratch AS metrics-exporter
COPY --from=exporter-build /out/backup-metrics-exporter /usr/local/bin/backup-metrics-exporter
USER 65532:65532
RUN ["/usr/local/bin/backup-metrics-exporter", "--help"]
ENTRYPOINT ["/usr/local/bin/backup-metrics-exporter"]

FROM builder AS orchestrator-build
RUN go build -o /out/backup-orchestrator ./cmd/backup-orchestrator

# Keep the orchestrator and its Restic workers as the default build target.
FROM alpine:3.22 AS backup-orchestrator
RUN apk add --no-cache ca-certificates

COPY --from=orchestrator-build /out/backup-orchestrator /usr/local/bin/backup-orchestrator
COPY --from=restic /usr/bin/restic /usr/local/bin/restic

RUN backup-orchestrator --help >/dev/null && restic version
ENTRYPOINT ["/usr/local/bin/backup-orchestrator"]
