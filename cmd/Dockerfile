FROM golang:1.25-bookworm AS builder

RUN apt-get update && apt-get install -y \
    build-essential \
    pkg-config \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /out

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ENV CGO_ENABLED=1

ARG VERSION
ARG APP_NAME

RUN go build \
    -ldflags "\
    -X github.com/talx-hub/goph-kafker/internal/buildinfo.VERSION=${VERSION} \
    -X github.com/talx-hub/goph-kafker/internal/buildinfo.APP_NAME=${APP_NAME}" \
    -o app ./cmd/app

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    librdkafka1 \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /out/app .

CMD ["./app"]
