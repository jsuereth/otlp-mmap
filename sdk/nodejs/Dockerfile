# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e

# Stage 1: Build C++20 N-API native addon and compile TypeScript SDK
FROM node:24-alpine@sha256:deb5d6677935319519001805859a80efb24b45a7e9e291f574809f3b938eba6f AS builder

RUN apk add --no-cache g++ linux-headers

WORKDIR /app

COPY package.json package-lock.json tsconfig.json binding.gyp ./
RUN npm ci --ignore-scripts --no-audit --no-fund

COPY scripts ./scripts
COPY native ./native
COPY src ./src

RUN npm run build

# Prune devDependencies (TypeScript / @types/node) for lean runtime image
RUN npm prune --omit=dev --ignore-scripts

# Stage 2: Minimal non-root runtime (UID 10001, readOnlyRootFilesystem compatible)
FROM node:24-alpine@sha256:deb5d6677935319519001805859a80efb24b45a7e9e291f574809f3b938eba6f AS runtime

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
    && apk add --no-cache libstdc++ libgcc \
    && rm -rf /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/corepack \
              /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack \
              /opt/yarn* /usr/local/bin/yarn /usr/local/bin/yarnpkg \
    && addgroup -g 10001 -S otlp \
    && adduser -u 10001 -S -G otlp -H -D otlp \
    && mkdir -p /otlp/export \
    && chown 10001:10001 /otlp/export \
    && chmod 0770 /otlp/export

WORKDIR /app

COPY --from=builder /app/package.json ./
COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/build ./build
COPY --from=builder /app/dist ./dist
COPY demo ./demo

ENV NODE_ENV=production
ENV OTLP_MMAP_FILE=/otlp/export/telemetry.otlp
ENV OTLP_MMAP_DEMO_SERVICE=demo-nodejs

USER 10001:10001

ENTRYPOINT ["node", "/app/demo/index.mjs"]
