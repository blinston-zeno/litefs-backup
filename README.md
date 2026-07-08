# 📦 litefs-backup (lfsb)

A drop-in, self-hosted replacement for [LiteFS Cloud](https://fly.io/blog/litefs-cloud/), which was deprecated in [July 2024](https://community.fly.io/t/sunsetting-litefs-cloud/20829).

Litefs-backup is a standalone backup process that streams backups of your LiteFS cluster to any
s3-compatible storage provider, with 5 minute point-in-time restore granularity. It supports
both static and dynamic LiteFS lease modes.

This project is sponsored by [Tender](https://tender.run) - a private, productive personal finance tool.

This codebase is a simplified fork of [LiteFS Cloud](https://fly.io/blog/litefs-cloud/), originally
authored and graciously donated by [@benbjohnson](http://github.com/benbjohnson) and co at [fly.io](https://fly.io).

* [Limitations &amp; differences with LiteFS Cloud](#limitations--differences-with-litefs-cloud)
* [Quickstart: switching from LiteFS Cloud](#quickstart-switching-from-litefs-cloud)
   * [Deployment on fly.io](#deployment-on-flyio)
   * [Configure LiteFS to use lfsb](#configure-litefs-to-use-lfsb)
   * [Using the control plane](#using-the-control-plane)
      * [Install and configure the cli](#install-and-configure-the-cli)
      * [Basic operation](#basic-operation)
* [System overview](#system-overview)
   * [Authentication](#authentication)
   * [Storage subsystem](#storage-subsystem)
* [Development](#development)
   * [Setup](#setup)
   * [Test](#test)
   * [Migrations](#migrations)
   * [Configuration](#configuration)

## Limitations & differences with LiteFS Cloud
- Lfsb has no authentication by default and assumes access across a private network; set `LFSB_AUTH_TOKEN` to require a shared secret on every request (see [Authentication](#authentication)).
- Lfsb is API-compatible with [LiteFS](http://github.com/superfly/litefs), but its control plane API slightly differs from LiteFS Cloud. Calls from packages like [lfsc-go](https://github.com/superfly/lfsc-go) may not work or have expected results.
- Lfsb expects to be run as a singleton service. Running multiple instances could cause corruption or inconsistencies.

# Quickstart: switching from LiteFS Cloud

Lfsb is intended to be a mostly drop-in replacement for LiteFS Cloud. For system requirements, lfsb needs a single-node machine
with a persistent disk and s3-compatible object storage.

> **Deploying to your own servers (not fly.io)?** See the production runbooks:
> - [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md) — run the singleton `lfsb-server` on an EC2
>   Debian Bookworm arm64 host: systemd unit, durable EBS data volume, per-service LiteFS
>   `.env` wiring, a least-privilege S3 IAM policy, and network isolation.
> - [`docs/RUNBOOK-PITR.md`](docs/RUNBOOK-PITR.md) — step-by-step point-in-time restore
>   (`lfsb info` → `restore --check` → `restore`), the 5-minute timestamp granularity, and the
>   verification + delete gotchas.
>
> Two operational changes to note: `lfsb-server` boots from environment variables alone with the
> default compaction config (no `litefs.yml` needed on the backup host), failing fast if a
> required var (`LFSB_DATA_PATH`, `BUCKET_NAME`, `AWS_REGION`) or credentials are missing; and the
> `lfsb` CLI now **requires an explicit `--endpoint`/`LFSB_ENDPOINT`** (there is no default host).

## Deployment on fly.io
Prerequisite: set up a [fly.io](https://fly.io) account and install [flyctl](https://fly.io/docs/flyctl/install/).

1. Launch the app from this repository.
```sh
mkdir litefs-backup
cd litefs-backup
fly launch --from git@github.com:stephen/litefs-backup.git --build-only --generate-name --copy-config
```

When prompted to tweak settings, choose no.

2. Add tigris object storage and sentry (optional)

If you want to use S3 or another S3-compatible provider, skip this step and use `fly secrets set` to set
the necessary [environment variables](#configuration).

```sh
fly ext storage create
fly ext sentry create # optional
```

These commands should automatically configure the necessary [environment variables](#configuration).

3. Deploy privately with a single instance
```sh
fly deploy --ha=false --no-public-ips --flycast
```

4. Finish
```sh
fly logs

# Expected output:
# INFO running litefs-backup
# INFO server listening addr=:2200
# INFO waiting for signal or subprocess to exit
# INFO monitoring compaction level=1 interval=10s retention=1h0m0s
# INFO monitoring compaction level=2 interval=5m0s retention=720h0m0s
# INFO monitoring compaction level=3 interval=1h0m0s retention=720h0m0s
```

This configuration gives the same 5-minute granularity point-in-time restore as LiteFS Cloud.

## Configure LiteFS to use lfsb

Use litefs from commit [2e78724973211ba426c224e89d99c256fd6722be](https://github.com/superfly/litefs/commit/2e78724973211ba426c224e89d99c256fd6722be) or later. If you pull litefs from docker, this looks like:
```
COPY --from=flyio/litefs:sha-2e78724 /usr/local/bin/litefs /usr/local/bin/litefs
```

Configure your service running litefs with two environment variables:
- Set `LITEFS_CLOUD_ENDPOINT` to the location of your newly deployed lfsb. On fly, this might look like `http://someones-litefs-backup.internal:2200`.
- Set `LITEFS_CLOUD_TOKEN` to `cluster [cluster name]`, e.g. `cluster canary`. Clusters do not need to be pre-registered. If the server has `LFSB_AUTH_TOKEN` set, append the token as a third space-separated part instead: `cluster canary [token]` (see [Authentication](#authentication)).

## Using the control plane

### Install and configure the cli
Install the [release](https://github.com/stephen/litefs-backup/releases) for your system and place it in your `$PATH`.
Releases are `linux/amd64` and `linux/arm64` only (the CLI links CGO/mattn-go-sqlite3; there
are no darwin/windows builds -- use the Docker image on other hosts, see
[Deployment](docs/DEPLOYMENT.md)).

```sh
arch="$(uname -m)"; case "$arch" in x86_64) arch=amd64 ;; aarch64) arch=arm64 ;; esac
curl -fsSL "https://github.com/stephen/litefs-backup/releases/latest/download/lfsb-linux-${arch}.tar.gz" | tar -xz lfsb
```

The CLI **requires** a cluster and an endpoint on every call (an unset endpoint no longer falls
back to any default host). Pass `--cluster`/`--endpoint` per invocation, or set `LFSB_CLUSTER`
and `LFSB_ENDPOINT`, e.g.

```sh
export LFSB_CLUSTER="prod" # or --cluster
export LFSB_ENDPOINT="http://someones-litefs-backup.internal:2200" # or --endpoint
export LFSB_TOKEN="..." # or --token, only needed if the server has LFSB_AUTH_TOKEN set
```

If you are using fly.io, [setup a wireguard vpn](https://fly.io/docs/networking/private-networking/#private-network-vpn) to connect into your private network:
```sh
fly wireguard create
```

### Basic operation
List known databases:
```sh
lfsb list
```

List restore points for a database:
```sh
lfsb info data.db
```

Download the current snapshot of a database:
```sh
lfsb export data.db
```

Restore a database to a timestamp or txid:
```sh
# first, do a dry run to check that the restore point is available:
lfsb restore data.db --check --txid=[txid] # or --timestamp=[timestamp, e.g. 2024-06-08T12:22:39]

# now, actually run the restore
lfsb restore data.db --txid=[txid]
```

# System overview
Lfsb is organized into clusters. A cluster can contain multiple sqlite databases. For instance, you might
have a `prod` cluster with `users.db` and `datapoints.db` and another cluster `beta` with separate `users.db` and `jobs.db`.

## Authentication
To keep API-compatibility with LiteFS, the `Authorization` header is always used to identify
which cluster LiteFS is connecting to. It's in the format `cluster [cluster name]`, instead of
the LiteFS Cloud format `FlyV1 [token]`.

By default lfsb performs **no authentication** beyond parsing that header - any request that
names a cluster is accepted. This is fine on a private network (a VPC, or behind Tailscale/a
VPN) but means anyone who can reach the port has full read/write/restore/delete access. lfsb
logs a `authentication DISABLED` warning at startup as a reminder.

To require a shared secret, set `LFSB_AUTH_TOKEN` on the server (see
[Configuration](#lfsb_auth_token-optional) below). Once set, requests must carry the token as a
third, space-separated part of the same header: `cluster [cluster name] [token]`. This keeps a
single identity channel and works with LiteFS unmodified, since LiteFS forwards whatever you put
in `LITEFS_CLOUD_TOKEN` verbatim as the `Authorization` header - no LiteFS code changes needed:

- **LiteFS** (`litefs.yml` or env): `LITEFS_CLOUD_TOKEN="cluster prod 4f0c...e9"` (or
  `backup.auth-token` in `litefs.yml`).
- **lfsb CLI**: pass `--token`/`-t`, or set `LFSB_TOKEN`; the CLI assembles the header for you.
- **curl**: `curl -H "Authorization: cluster prod $TOKEN" ...`.

Generate a token with `openssl rand -hex 32`. `LFSB_AUTH_TOKEN` accepts a comma-separated list
(e.g. `"new,old"`) so you can rotate a token with zero downtime: add the new token, roll clients
over to it, then drop the old one from the list.

Rollout order matters: deploy the server first with `LFSB_AUTH_TOKEN` unset (behavior is
unchanged for existing clients), then set the token on each LiteFS primary (the server, still
unenforced, accepts and ignores it), then finally set `LFSB_AUTH_TOKEN` on the server to start
enforcing. Rolling back is just unsetting `LFSB_AUTH_TOKEN` again - clients keep sending their
3-part header, which the disabled server accepts and ignores.

Note that lfsb does not terminate TLS; it serves plain HTTP. If you need transport security over
an untrusted network, put a TLS-terminating proxy (or something like Tailscale) in front of it -
`LFSB_AUTH_TOKEN` authenticates the request, it does not encrypt it.

## Storage subsystem
Lfsb stores data in two places:
- a sqlite metadata db on disk
- s3-compatible remote storage

Both are expected to be available and durable for the system to function.

# Development

## Setup
```sh
go install github.com/amonks/run/cmd/run@latest
run install
```

## Test
```bash
run test
run test-integration
```

## Migrations
```bash
dbmate [up, down, new]
```

## Configuration
Configuration is done through environment variables.

### `LFSB_DATA_PATH` (required)
The directory where lfsb will keep its local data store. This should
be a persistent, durable location.

### `LFSB_BIND` (optional)
The address to bind to. The default is `:2200`.

Note that the .envrc sets
this to `127.0.0.1:2200` to help with [macOS security prompting](https://apple.stackexchange.com/questions/393715/do-you-want-the-application-main-to-accept-incoming-network-connections-pop).

### `BUCKET_NAME` (required)
The AWS S3 bucket name to use.

### `AWS_ENDPOINT_URL_S3` (optional)
The AWS S3 endpoint to use. The default is AWS S3.

This option is useful for using S3-compatible storage providers.

### `AWS_REGION` (required unless running on EC2 with a region-bearing IMDS, or using `AWS_ENDPOINT_URL_S3`)
The AWS S3 region to use.

### `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (recommended)
The AWS access key ID and secret access key to use. These are the standard AWS SDK env vars and
take precedence over the legacy names below if both are set. Omit both on EC2 to use the
instance role instead (recommended for production).

### `AWS_ACCESS_KEY` / `AWS_SECRET_KEY` (deprecated aliases)
Legacy names for the above, kept for backward compatibility. Prefer `AWS_ACCESS_KEY_ID` /
`AWS_SECRET_ACCESS_KEY`; using these logs a deprecation warning.

### `SENTRY_DSN` (optional)
The [Sentry DSN](https://docs.sentry.io/concepts/key-terms/dsn-explainer/) to use. Sentry reporting will be
disabled if unset.

### `LFSB_AUTH_TOKEN` (optional)
Server-side: a shared secret (or comma-separated list of secrets, for rotation) that requests
must present. When unset (the default), authentication is disabled -- see
[Authentication](#authentication). Each token must be at least 16 bytes and must not contain a
space or comma. Generate one with `openssl rand -hex 32`.

Client-side, the corresponding settings are the `lfsb` CLI's `--token`/`-t` flag or `LFSB_TOKEN`
env var, and LiteFS's own `LITEFS_CLOUD_TOKEN` / `backup.auth-token`.

### `LFSB_MAX_BODY_BYTES` (optional)
Caps the size of request bodies accepted by `POST /db/tx` and `POST /db/upload`, rejecting
anything over the limit with a `400 EBODYTOOLARGE` instead of spooling an unbounded body to the
server's temp directory. The default, `0` (or unset), is unlimited -- preserving the ability to
restore/upload arbitrarily large databases. Set this to a byte count (e.g. `10737418240` for 10
GiB) if you want a hard ceiling on top of network/infra-level protections.

## E2E

Two staged, real-binary end-to-end proofs live alongside the unit/integration
suite (see `e2e/harness_test.go` and `docker/docker-compose.e2e.yml` for the
implementation). Neither is part of the default `go test ./...` (no build
tag, no privileged FUSE requirement, no MinIO dependency) -- both are opt-in.

### 1. API-level (no FUSE) -- `e2e/` package, build tag `e2e`

Drives real `lfsb-server` + `lfsb` CLI/client binaries over HTTP against a
real S3-compatible store (MinIO). Proves: a sequence of real LTX writes
(via the "import" path) survive real wall-clock L1/L2 compaction, and both
`restore --txid` and `restore --timestamp` PITR correctly to historical,
integrity-checked, row-verified state. Also includes an automated regression
pinning the txid-restore correctness invariant (`TestE2E_TxidRestore_CheckMatchesRestore`,
see "Known issues" below) that closed a previously-identified defect.

```bash
# requires a reachable MinIO/S3-compatible endpoint; point AWS_ENDPOINT_URL_S3
# (plus AWS_REGION/credentials/BUCKET_NAME) at it. See .github/workflows/ci.yml
# for a known-good MinIO service-container recipe, or start one ad hoc:
#   docker run -d -p 9000:9000 -e MINIO_ROOT_USER=minioadmin \
#     -e MINIO_ROOT_PASSWORD=minioadmin minio/minio server /data
LFSB_E2E=1 go test -tags e2e ./e2e/... -v -count=1 -timeout 20m

# or via make:
make e2e-api
```

Takes ~5-10 minutes (it waits for a real L2 compaction to measure PITR RPO).

### 2. Full FUSE stack -- `docker/docker-compose.e2e.yml` + `scripts/e2e-fuse.sh`

Brings up three real, independently-addressable services on one Docker
network -- `minio`, `lfsb-server`, and a real `litefs` primary (the
`blinston-zeno/litefs` v0.5.14 fork, static lease, `candidate:true`, FUSE
mounted with `--device /dev/fuse --cap-add SYS_ADMIN`) -- a single-node
stand-in for the production topology (static-lease primary election, no
IMDS IP-match needed with one node). Writes real SQLite transactions through the FUSE
mount, verifies LTX objects land in MinIO, then PITR-restores by txid and by
timestamp via the real `lfsb` CLI, asserting `PRAGMA integrity_check` and
row-level content on the *FUSE-mounted* database each time. Tears the stack
down (`down -v`) on exit.

```bash
./scripts/e2e-fuse.sh                  # full run (~6-9 min, incl. the L2 wait)
LFSB_E2E_FAST=1 ./scripts/e2e-fuse.sh  # skip the ~5min L2/timestamp-restore leg
LFSB_E2E_KEEP=1 ./scripts/e2e-fuse.sh  # leave the stack up afterwards (debugging)
LITEFS_SRC=/path/to/litefs ./scripts/e2e-fuse.sh  # litefs fork checkout to build (linux/arm64, CGO, golang:1.23-bookworm)

# or via make:
make e2e-fuse
make e2e-fuse-fast
```

Requires Docker with `/dev/fuse` + `SYS_ADMIN` support in the Linux VM
(validated in the project's Docker Desktop VM).

### Known issues surfaced by this E2E work (fixed in Phase 4)

- **`restore --txid <N>` used to be unreliable once L1 compaction had merged
  `N`'s transaction into a multi-txn range** (L1 ticks every 10s and merges
  whatever landed in that window -- routine in production, not an edge
  case). Depending on exact timing this showed up as either a loud
  `ENOTXID` or, worse, an HTTP-200 "successful" restore that silently
  returned an *older* state than requested, with the response still
  claiming the originally-requested TXID. This was the previously-identified
  **F-02 / "Restore D1"** defect (`CalcSnapshotPlan` under-restoring across
  compaction-level boundaries), plus **F-21** (the dry-run `restore --check`
  disagreeing with what the real restore would do). Both are fixed:
  `CalcSnapshotPlan` now requires the assembled plan to land EXACTLY on the
  requested txid (else `ENOTXID`), and the check path resolves the target
  local-first via the same lookup the real restore uses, so check and
  restore always agree and neither can silently substitute an older state.
  Automated regression, exercised end-to-end through the real
  FUSE/litefs/lfsb-server/S3 pipeline (not just at the `store` unit-test
  level): `TestE2E_TxidRestore_CheckMatchesRestore` in
  `e2e/api_txid_restore_defect_test.go`.
- Restore-by-**timestamp** never had this hazard: it always resolves to an
  exact compaction-file boundary by construction, so it's safe -- but is
  unavailable until a db's first L2 file lands (measured ~4-5 min after the
  first write in this environment; see `e2e/api_pitr_test.go`, which measures
  this RPO directly).
