# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
FROM golang:1.26.12-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS builder

WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /loadgen .

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
    && addgroup -g 10001 -S appuser \
    && adduser -u 10001 -S -G appuser -H -D appuser

COPY --from=builder /loadgen /usr/local/bin/loadgen

USER 10001:10001

ENTRYPOINT ["/usr/local/bin/loadgen"]
