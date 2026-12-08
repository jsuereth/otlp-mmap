# syntax=docker/dockerfile:1.7
FROM golang:1.25-alpine AS builder

WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /loadgen .

FROM alpine:3.24

RUN addgroup -g 10001 -S appuser \
    && adduser -u 10001 -S -G appuser -H -D appuser

COPY --from=builder /loadgen /usr/local/bin/loadgen

USER 10001:10001

ENTRYPOINT ["/usr/local/bin/loadgen"]
