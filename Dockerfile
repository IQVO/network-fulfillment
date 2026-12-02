# syntax=docker/dockerfile:1.7

# --- build stage ---
# Go 1.27 (this repo's go.mod), unlike most of the fleet's 1.26 — digest
# resolved from the registry, not copied from a sibling repo whose tag
# points at a different minor.
FROM golang:1.27-alpine@sha256:eb61c3873c97416fff0116553fff65d67a3549f72e11d9758849a689cdd8b523 AS build
WORKDIR /src

# Cache go.mod/go.sum download separately from source so editing source
# code doesn't bust the module-download layer.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .

# BuildKit cache mounts for the module and build caches speed up repeat
# builds in CI without baking the cache into the image layers.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/netfulfil ./cmd/netfulfil && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/netfulfil-projector ./cmd/netfulfil-projector && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/netfulfil-reports ./cmd/netfulfil-reports && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mcp ./cmd/mcp && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/a2a ./cmd/a2a

# --- runtime stage ---
FROM alpine:3.24@sha256:28bd5fe8b56d1bd048e5babf5b10710ebe0bae67db86916198a6eec434943f8b AS runtime
# apk upgrade picks up any CVE fixes published to the 3.24 branch since the
# base image was last rebuilt (e.g. openssl point releases); ca-certificates
# is still pinned explicitly for a reproducible, auditable base layer.
#
# ca-certificates is not optional here the way it is for a purely in-cluster
# service: this context's whole job is calling an external network over
# TLS (NETWORK_MODE=live), and without a trust store that fails at runtime,
# not at build time.
RUN apk upgrade --no-cache && \
    apk add --no-cache ca-certificates=20261020-r0 && \
    addgroup -g 1000 -S app && adduser -u 1000 -S app -G app
WORKDIR /app
COPY --from=build --chown=app:app /out/netfulfil ./netfulfil
COPY --from=build --chown=app:app /out/netfulfil-projector ./netfulfil-projector
COPY --from=build --chown=app:app /out/netfulfil-reports ./netfulfil-reports
COPY --from=build --chown=app:app /out/mcp ./mcp
COPY --from=build --chown=app:app /out/a2a ./a2a
# Migrations ship IN the image and run at startup, matching every
# database-backed sibling. OLTP migrations land at /app/migrations
# (cmd/netfulfil's default MIGRATIONS_PATH); analytics migrations land
# at /app/migrations/analytics (cmd/netfulfil-projector's default
# ANALYTICS_MIGRATIONS_PATH) — both are under the one migrations/ tree
# copied below, so no second COPY is needed.
COPY --from=build --chown=app:app /src/migrations ./migrations
USER 1000

# 8080: netfulfil's OLTP HTTP API. 8092: netfulfil-reports' read-only
# reports API. 8090: mcp's Streamable HTTP MCP endpoint, matching every
# sibling's MCP port convention. 8093: a2a's JSON-RPC endpoint and Agent Card
# (the fleet's A2A port). netfulfil-projector exposes no port (a
# pure consumer); it and netfulfil-reports use ANALYTICS_DATABASE_URL,
# not DATABASE_URL — see AGENTS.md.
EXPOSE 8080 8092 8090 8093
ENTRYPOINT ["./netfulfil"]
