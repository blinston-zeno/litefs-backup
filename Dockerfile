# syntax=docker/dockerfile:1.7
# Production image for litefs-backup: lfsb-server + lfsb + ltx.
# Multi-arch (linux/arm64 primary, linux/amd64 secondary) via buildx; each
# platform compiles natively (foreign arch under QEMU) because CGO
# (mattn/go-sqlite3) is required. Binaries are fully static (glibc builder,
# osusergo/netgo/sqlite_omit_load_extension) so the runtime stage carries no
# libc coupling.

########################
# Stage 1 — builder
########################
FROM golang:1.23-bookworm AS builder

# Hermetic: never download a toolchain mid-build; go.mod's `go 1.23.0` floor
# is satisfied by the image toolchain.
ENV GOTOOLCHAIN=local \
    CGO_ENABLED=1

WORKDIR /src/lfsb

# Dependency layer (cache-friendly: only invalidated by go.mod/go.sum).
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .

ARG LFSB_VERSION=dev

RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    set -eux; \
    mkdir -p /out; \
    BUILD_TAGS='osusergo,netgo,sqlite_omit_load_extension'; \
    STATIC_LDFLAGS="-s -w -extldflags '-static'"; \
    go build -trimpath -tags "$BUILD_TAGS" \
        -ldflags "$STATIC_LDFLAGS -X 'main.Version=${LFSB_VERSION}'" \
        -o /out/lfsb-server ./cmd/lfsb-server; \
    go build -trimpath -tags "$BUILD_TAGS" \
        -ldflags "$STATIC_LDFLAGS" \
        -o /out/lfsb ./cmd/lfsb; \
    # ltx debugging CLI: built from the go.mod-pinned module (v0.3.13) instead
    # of COPY --from=flyio/ltx:0.3, which is amd64-only and shipped a dead
    # binary in arm64 images. Pure Go — no CGO.
    CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' \
        -o /out/ltx github.com/superfly/ltx/cmd/ltx; \
    # Fail the build if anything is dynamically linked (the `file` utility
    # isn't present in golang:*-bookworm, so lean on ldd + `go tool file`-free
    # exit-code check: ldd exits non-zero on a static binary, so this loop
    # only trips when linking regressed to dynamic).
    for b in lfsb-server lfsb ltx; do \
        if ldd "/out/$b" 2>/dev/null; then \
            echo "ERROR: /out/$b is dynamically linked" >&2; exit 1; \
        fi; \
    done

########################
# Stage 2 — runtime
########################
FROM debian:bookworm-slim

# ca-certificates: REQUIRED for TLS to real AWS S3 (debian:*-slim ships none;
# the old alpine base bundled them implicitly — do not remove).
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 lfsb \
    && useradd  --system --uid 10001 --gid 10001 \
                --home-dir /data --shell /usr/sbin/nologin lfsb \
    && mkdir -p /data \
    && chown lfsb:lfsb /data

COPY --from=builder /out/lfsb-server /usr/local/bin/lfsb-server
COPY --from=builder /out/lfsb        /usr/local/bin/lfsb
COPY --from=builder /out/ltx         /usr/local/bin/ltx

# NOTE: the trailing slash on LFSB_DATA_PATH is cosmetic only. Post-F-11,
# store.Store places the metadata sqlite at filepath.Join(s.path,
# "server.db"), which normalizes away a trailing slash, so "/data" and
# "/data/" both resolve to /data/server.db. See DEPLOYMENT.md, which uses
# the no-slash form (/var/lib/lfsb).
ENV LFSB_DATA_PATH=/data/ \
    LFSB_BIND=:2200

USER lfsb
VOLUME ["/data"]
EXPOSE 2200

ENTRYPOINT ["/usr/local/bin/lfsb-server"]

ARG LFSB_VERSION=dev
LABEL org.opencontainers.image.title="litefs-backup" \
      org.opencontainers.image.description="LTX backup + 5-minute PITR server for LiteFS" \
      org.opencontainers.image.source="https://github.com/stephen/litefs-backup" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${LFSB_VERSION}" \
      version="${LFSB_VERSION}"
