# Build on the runner's native platform and cross-compile the final binary. This
# avoids emulating the Go compiler when building the arm64 image on an amd64 CI
# runner.
FROM restic/restic:0.18.1 AS restic

FROM --platform=$BUILDPLATFORM golang:1.24 AS builder

ARG TARGETOS
ARG TARGETARCH

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

# Copy the module source after downloading dependencies so new internal or
# shared packages (and embedded assets) are included without another
# Dockerfile change. Non-build repository content is excluded by .dockerignore.
COPY . .

RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -o /out/backup-orchestrator ./cmd/backup-orchestrator

FROM alpine:3.22

RUN apk add --no-cache ca-certificates

COPY --from=builder /out/backup-orchestrator /usr/local/bin/backup-orchestrator
COPY --from=restic /usr/bin/restic /usr/local/bin/restic

ENTRYPOINT ["/usr/local/bin/backup-orchestrator"]
