FROM library/golang:alpine AS builder
WORKDIR /app
COPY go.* /app/
RUN go mod download

COPY . /app/
RUN go build -o flatcar-pauser ./cmd/main.go

FROM cgr.dev/chainguard/static:latest
COPY --from=builder --chown=1069:1069 /app/flatcar-pauser /usr/local/bin/

USER 1069
CMD ["flatcar-pauser"]
