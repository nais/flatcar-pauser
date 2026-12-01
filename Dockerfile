FROM library/golang:alpine AS builder
WORKDIR /app
COPY go.* /app/
RUN go mod download

COPY . /app/
RUN go build -o flatcar-pauser ./cmd

FROM cgr.dev/chainguard/static:latest
COPY --from=builder /app/flatcar-pauser /usr/local/bin/

USER 1069
ENTRYPOINT ["/usr/local/bin/flatcar-pauser"]
