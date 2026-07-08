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
- Lfsb does not do any authentication and assumes access across a private network.
- Lfsb is API-compatible with [LiteFS](http://github.com/superfly/litefs), but its control plane API slightly differs from LiteFS Cloud. Calls from packages like [lfsc-go](https://github.com/superfly/lfsc-go) may not work or have expected results.
- Lfsb expects to be run as a singleton service. Running multiple instances could cause corruption or inconsistencies.

# Quickstart: switching from LiteFS Cloud

Lfsb is intended to be a mostly drop-in replacement for LiteFS Cloud. For system requirements, lfsb needs a single-node machine
with a persistent disk and s3-compatible object storage.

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
- Set `LITEFS_CLOUD_TOKEN` to `cluster [cluster name]`, e.g. `cluster canary`. Clusters do not need to be pre-registered.

## Using the control plane

### Install and configure the cli
Install the [release](https://github.com/stephen/litefs-backup/releases) for your system and place it in your `$PATH`.

```sh
curl "https://github.com/stephen/litefs-backup/releases/latest/download/litefs-backup_$(uname -s)_$(uname -m).tar.gz" 2>/dev/null | tar -xz run 2>/dev/null
```

You can optionally set `LFSB_CLUSTER` and `LFSB_ENDPOINT` to your expected cluster and endpoint url, e.g.

```sh
export LFSB_CLUSTER="prod" # or --cluster
export LFSB_ENDPOINT="http://someones-litefs-backup.internal:2200" # or --endpoint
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
Lfsb does not support any authentication scheme. To keep API-compatibility with LiteFS,
the `Authorization` header is still used to identify which cluster LiteFS is connecting to.

The authorization header is in the format `cluster [cluster name]`,
instead of the LiteFS Cloud format `FlyV1 [token]`.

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

### `AWS_REGION` (required)
The AWS S3 region to use.

### `AWS_ACCESS_KEY` (required)
The AWS S3 access key to use.

### `AWS_SECRET_KEY` (required)
The AWS S3 secret key to use.

### `SENTRY_DSN` (optional)
The [Sentry DSN](https://docs.sentry.io/concepts/key-terms/dsn-explainer/) to use. Sentry reporting will be
disabled if unset.

## E2E

Two staged, real-binary end-to-end proofs live alongside the unit/integration
suite (see `specs/e2e-fuse.md` for the full design). Neither is part of the
default `go test ./...` (no build tag, no privileged FUSE requirement, no
MinIO dependency) -- both are opt-in.

### 1. API-level (no FUSE) -- `e2e/` package, build tag `e2e`

Drives real `lfsb-server` + `lfsb` CLI/client binaries over HTTP against a
real S3-compatible store (MinIO). Proves: a sequence of real LTX writes
(via the "import" path) survive real wall-clock L1/L2 compaction, and both
`restore --txid` and `restore --timestamp` PITR correctly to historical,
integrity-checked, row-verified state. Also includes an automated regression
for a confirmed defect (`TestE2E_TxidRestore_SilentStaleData_Defect`, see
"Known issues" below).

```bash
# requires a reachable MinIO (e.g. docker-compose.test.yml's "minio" service);
# run from inside its "runner" container so AWS_ENDPOINT_URL_S3=http://minio:9000
# resolves, or point AWS_ENDPOINT_URL_S3 at any MinIO/S3 you have:
LFSB_E2E=1 go test -tags e2e ./e2e/... -v -count=1 -timeout 20m

# or via make:
make e2e-api
```

Takes ~5-10 minutes (it waits for a real L2 compaction to measure PITR RPO).

### 2. Full FUSE stack -- `docker/docker-compose.e2e.yml` + `scripts/e2e-fuse.sh`

Brings up three real, independently-addressable services on one Docker
network -- `minio`, `lfsb-server`, and a real `litefs` primary (the
`blinston-zeno/litefs` v0.5.14 fork, static lease, `candidate:true`, FUSE
mounted with `--device /dev/fuse --cap-add SYS_ADMIN`) -- wired exactly like
`recon/current-setup.md`. Writes real SQLite transactions through the FUSE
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

### Known issues surfaced by this E2E work

- **`restore --txid <N>` is unreliable once L1 compaction has merged `N`'s
  transaction into a multi-txn range** (L1 ticks every 10s and merges
  whatever landed in that window -- routine in production, not an edge
  case). Depending on exact timing this shows up as either a loud `ENOTXID`
  or, worse, an HTTP-200 "successful" restore that silently returns an
  *older* state than requested, with the response still claiming the
  originally-requested TXID. This reproduces the previously-identified
  **F-02 / "Restore D1"** defect (`CalcSnapshotPlan` under-restores across
  compaction-level boundaries) end-to-end through the real FUSE/litefs/
  lfsb-server/S3 pipeline, not just at the `store` unit-test level --
  confirming it is a real, deployment-facing hazard for any operator running
  `lfsb restore --txid` more than a few seconds after the target write.
  Automated regression: `TestE2E_TxidRestore_SilentStaleData_Defect` in
  `e2e/api_txid_restore_defect_test.go` (fails on purpose until Phase-4 fixes
  the behavior).
- Restore-by-**timestamp** does not have this hazard: it always resolves to
  an exact compaction-file boundary by construction, so it's safe -- but is
  unavailable until a db's first L2 file lands (measured ~4-5 min after the
  first write in this environment; see `specs/e2e-fuse.md` E9).
