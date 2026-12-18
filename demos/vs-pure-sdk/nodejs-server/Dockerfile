# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
# Multi-stage Node.js 24 HTTP Benchmark Server supporting
# OTEL_MODE=pure (official OTel JS SDK + OTLP/gRPC) vs OTEL_MODE=mmap (OTLP-MMAP v2 C++20 N-API SDK).
# Build context: repo root `.`

FROM node:24-alpine@sha256:deb5d6677935319519001805859a80efb24b45a7e9e291f574809f3b938eba6f AS builder

RUN apk add --no-cache g++ linux-headers

# 1. Build local OTLP-MMAP v2 Node.js C++20 N-API SDK
WORKDIR /build/sdk/nodejs
COPY sdk/nodejs/package.json sdk/nodejs/package-lock.json sdk/nodejs/tsconfig.json sdk/nodejs/binding.gyp ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY sdk/nodejs/scripts ./scripts
COPY sdk/nodejs/native ./native
COPY sdk/nodejs/src ./src
RUN npm run build && npm prune --omit=dev --ignore-scripts

# 2. Install benchmark server dependencies (both official OTel JS SDK and local OTLP-MMAP SDK)
WORKDIR /build/demos/vs-pure-sdk/nodejs-server
COPY demos/vs-pure-sdk/nodejs-server/package.json demos/vs-pure-sdk/nodejs-server/package-lock.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund --omit=dev
COPY demos/vs-pure-sdk/nodejs-server/server.mjs ./

FROM node:24-alpine@sha256:deb5d6677935319519001805859a80efb24b45a7e9e291f574809f3b938eba6f AS runtime

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
    && apk add --no-cache libstdc++ libgcc \
    && rm -rf /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/corepack \
              /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack \
              /opt/yarn* /usr/local/bin/yarn /usr/local/bin/yarnpkg \
    && addgroup -g 10001 -S appuser \
    && adduser -u 10001 -S -G appuser -H -D appuser \
    && mkdir -p /app /otlp/export \
    && chown 10001:10001 /otlp/export \
    && chmod 0770 /otlp/export

WORKDIR /app/demos/vs-pure-sdk/nodejs-server

COPY --from=builder /build/sdk/nodejs/package.json /app/sdk/nodejs/
COPY --from=builder /build/sdk/nodejs/node_modules /app/sdk/nodejs/node_modules
COPY --from=builder /build/sdk/nodejs/build /app/sdk/nodejs/build
COPY --from=builder /build/sdk/nodejs/dist /app/sdk/nodejs/dist

COPY --from=builder /build/demos/vs-pure-sdk/nodejs-server/package.json ./
COPY --from=builder /build/demos/vs-pure-sdk/nodejs-server/node_modules ./node_modules
COPY --from=builder /build/demos/vs-pure-sdk/nodejs-server/server.mjs ./

USER 10001:10001
EXPOSE 8080

ENV NODE_ENV=production \
    OTEL_MODE=mmap \
    HTTP_PORT=8080 \
    OTLP_MMAP_FILE=/otlp/export/nodejs.otlp \
    OTLP_MMAP_PRESET=standard \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317

ENTRYPOINT ["node", "/app/demos/vs-pure-sdk/nodejs-server/server.mjs"]
