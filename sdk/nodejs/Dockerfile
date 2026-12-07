# syntax=docker/dockerfile:1

# Stage 1: Build C++20 N-API native addon and compile TypeScript SDK
FROM node:24-alpine AS builder

RUN apk add --no-cache g++ linux-headers

WORKDIR /app

COPY package.json tsconfig.json binding.gyp ./
RUN npm install --no-audit --no-fund

COPY scripts ./scripts
COPY native ./native
COPY src ./src

RUN npm run build

# Prune devDependencies (TypeScript / @types/node) for lean runtime image
RUN npm prune --omit=dev

# Stage 2: Minimal non-root runtime (UID 10001, readOnlyRootFilesystem compatible)
FROM node:24-alpine AS runtime

RUN apk add --no-cache libstdc++ libgcc \
    && addgroup -g 10001 -S otlp \
    && adduser -u 10001 -S -G otlp -H -D otlp

WORKDIR /app

COPY --from=builder --chown=10001:10001 /app/package.json ./
COPY --from=builder --chown=10001:10001 /app/node_modules ./node_modules
COPY --from=builder --chown=10001:10001 /app/build ./build
COPY --from=builder --chown=10001:10001 /app/dist ./dist
COPY --chown=10001:10001 demo ./demo

ENV NODE_ENV=production
ENV OTLP_MMAP_FILE=/otlp/export/telemetry.otlp
ENV OTLP_MMAP_DEMO_SERVICE=demo-nodejs

USER 10001:10001

ENTRYPOINT ["node", "/app/demo/index.mjs"]
