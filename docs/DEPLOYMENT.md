# Production deployment: self-hosted lfsb-server on EC2 (Debian Bookworm, arm64)

This guide describes how to run the **singleton** `lfsb-server` on a dedicated EC2
Debian Bookworm arm64 host and wire the existing production LiteFS cluster to it for
continuous backup. It is grounded in the real topology recorded in
[`recon/current-setup.md`](../recon/current-setup.md): five static-lease LiteFS instances
(`litefs@<service>.service`), IP-based primary election, mounts under
`/mnt/litefs/<service>/{ro,rw}`, config at `/etc/litefs/litefs.yml` plus a per-service
`/etc/litefs/<service>.env`. Backup is **not** wired today; this is a net-new addition.

For point-in-time restore procedures, see [`RUNBOOK-PITR.md`](./RUNBOOK-PITR.md).

---

## 1. Architecture

```
                         (private VPC network, port 2200)
  litefs@svc1 (PRIMARY) ──POST /db/<cluster>/<db>/tx──┐
  litefs@svc2 (PRIMARY) ──────────────────────────────┤
  litefs@svc3 (PRIMARY) ──────────────────────────────┼──▶  lfsb-server  ──▶  S3 bucket
  litefs@svc4 (PRIMARY) ──────────────────────────────┤     (singleton)       (one, versioned)
  litefs@svc5 (PRIMARY) ──────────────────────────────┘          ▲
                                                                 │
  operator laptop ── lfsb CLI (--endpoint http://<host>:2200) ───┘  (info / restore / export)
```

Key facts that shape the deployment:

- **`lfsb-server` is a singleton.** Running two instances against the same bucket can
  corrupt or diverge the backup state. Run exactly one (systemd `Restart=always`, a single
  EC2 instance, not an autoscaling group). See the README "Limitations" note.
- **Only the LiteFS PRIMARY streams backups.** Backup replication runs on the
  `candidate: true` node only (see §5). The five per-service `.env` files can carry the
  backup settings on *every* host; they are inert on replicas because backup only runs on
  the elected primary.
- **One lfsb "cluster" per DB service** → five clusters, one shared `lfsb-server`, one S3
  bucket. Databases and clusters do not need to be pre-registered; they are created on first
  write.
- **Direction of traffic:** primary → lfsb (`POST .../tx`) for backup; operator → lfsb
  (CLI) for restore/inspect. lfsb never calls back into a LiteFS node. So `lfsb-server` only
  needs to be *reachable from* the LiteFS hosts and the operator; it initiates nothing toward
  them.

### Where to run it

Run `lfsb-server` on its **own** small EC2 instance (e.g. `t4g.small`/`t4g.medium`, arm64),
**not** co-located on the current LiteFS primary. Reasons: the primary is elected by IP and
can move; lfsb must stay put and stay singleton; and a durable, independently-snapshotted EBS
volume for lfsb's local working data should not share failure domain with a database host.

---

## 2. Host prerequisites

- Debian Bookworm, arm64 (`aarch64`), glibc. Matches the build/test target exactly.
- A dedicated, durable **EBS volume** mounted at `/var/lib/lfsb` (see §3). lfsb keeps local
  working state (its SQLite metadata + in-flight LTX) here; the authoritative backup lives in
  S3, but this path must survive reboots and be backed up (EBS snapshots).
- An **instance role** (preferred over static keys) granting the least-privilege S3 policy in
  §6.
- The `lfsb-server` and `lfsb` binaries. Build with CGO enabled (mattn/go-sqlite3):

  ```sh
  CGO_ENABLED=1 go build -ldflags "-X main.Version=$(git describe --tags --always)" \
      -o /usr/local/bin/lfsb-server ./cmd/lfsb-server
  CGO_ENABLED=1 go build -o /usr/local/bin/lfsb ./cmd/lfsb
  ```

  (Or copy them out of the `lfsb-test:bookworm-arm64` image / your CI artifact. The runtime
  needs `libgcc`/glibc present, which Bookworm has.)

---

## 3. Durable data volume

lfsb's local state path is set by **`LFSB_DATA_PATH`** (required; the server refuses to boot
without it). Put it on a dedicated EBS volume so it is durable and independently snapshottable.

```sh
sudo mkdir -p /var/lib/lfsb
# format + mount your EBS data volume at /var/lib/lfsb (once):
#   sudo mkfs.ext4 /dev/nvme1n1
#   echo 'UUID=<uuid> /var/lib/lfsb ext4 defaults,nofail 0 2' | sudo tee -a /etc/fstab
#   sudo mount -a
sudo useradd --system --home-dir /var/lib/lfsb --shell /usr/sbin/nologin lfsb || true
sudo chown -R lfsb:lfsb /var/lib/lfsb
```

Enable **automated EBS snapshots** (DLM/AWS Backup) on this volume as a second line of
defense; S3 remains the source of truth for point-in-time restore.

---

## 4. Configure and run lfsb-server (systemd)

`lfsb-server` reads all configuration from the environment (`ConfigFromEnv`). Required vars
(`LFSB_DATA_PATH`, `BUCKET_NAME`, `AWS_REGION`) fail fast at boot with a clear
`EINVALIDCONFIG`/`EMISSINGREGION` error rather than booting green and failing later. Credentials
are likewise validated at open time — a missing region or unresolvable credentials aborts
startup instead of surfacing minutes later inside a background compaction goroutine.

### Environment file `/etc/lfsb/lfsb.env`

```sh
# --- required ---
LFSB_DATA_PATH=/var/lib/lfsb          # durable EBS mount (see §3)
BUCKET_NAME=zeno-litefs-backup-prod   # the one S3 bucket (see §6)
AWS_REGION=us-east-1                  # your bucket's region

# --- bind address (optional; default :2200) ---
LFSB_BIND=:2200

# --- credentials: PREFER the instance role. Leave these UNSET when an ---
# --- instance role is attached; the AWS SDK default chain (incl. IMDS) ---
# --- resolves the role automatically. Only set static keys if you have ---
# --- no instance role: ---
# AWS_ACCESS_KEY_ID=...
# AWS_SECRET_ACCESS_KEY=...

# --- optional shared-secret auth (see §7). Assume a private network first; ---
# --- this is defense in depth. Generate with: openssl rand -hex 32 ---
# LFSB_AUTH_TOKEN=<hex-token>          # comma-separated list allows rotation

# --- optional: real AWS S3 needs NO endpoint. Only set for S3-compatible ---
# --- providers (MinIO/Tigris): ---
# AWS_ENDPOINT_URL_S3=

# --- optional error reporting ---
# SENTRY_DSN=
```

Notes on credentials: the S3 client uses the standard AWS SDK session chain, so an attached
**EC2 instance role is resolved automatically via IMDS** — no keys in the env file. Prefer this.
(The SDK also honors `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`; the legacy
`AWS_ACCESS_KEY`/`AWS_SECRET_KEY` aliases work too.) A hardening note (S9): if some other tool
on the box exports only `AWS_ACCESS_KEY_ID` into lfsb's environment, the SDK will ignore your
`AWS_SECRET_KEY` and fail — keep credential pairs consistent, or better, use the instance role
and set no keys at all.

### systemd unit `/etc/systemd/system/lfsb-server.service`

```ini
[Unit]
Description=litefs-backup server (lfsb)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=lfsb
Group=lfsb
EnvironmentFile=/etc/lfsb/lfsb.env
ExecStart=/usr/local/bin/lfsb-server
Restart=always
RestartSec=5s

# hardening
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=/var/lib/lfsb

[Install]
WantedBy=multi-user.target
```

```sh
sudo mkdir -p /etc/lfsb
sudo systemctl daemon-reload
sudo systemctl enable --now lfsb-server
sudo systemctl status lfsb-server
journalctl -u lfsb-server -f
```

Expected startup log (compaction schedule confirms the config is live):

```
INFO running litefs-backup version=...
INFO server listening addr=:2200
INFO monitoring compaction level=1 interval=10s   retention=1h0m0s
INFO monitoring compaction level=2 interval=5m0s  retention=720h0m0s
INFO monitoring compaction level=3 interval=1h0m0s retention=720h0m0s
```

If `LFSB_AUTH_TOKEN` is unset you will also see an `authentication DISABLED` warning — that is
expected on a trusted private network; see §7.

---

## 5. Wire the LiteFS primaries to lfsb

For **each** of the five services, append two lines to its per-service env file
`/etc/litefs/<service>.env`. These are safe to deploy to every LiteFS host (primary and
replicas) because backup only runs on the elected primary (`candidate: true`); the settings are
inert on replicas.

```sh
# /etc/litefs/cloud-zeno-scanner.env  (existing lines kept)
LITEFS_PORT=20201
LITEFS_LEADER_IP=172.31.31.11

# --- ADD: enable backup to lfsb ---
LITEFS_CLOUD_ENDPOINT=http://<lfsb-host-private-ip-or-dns>:2200
LITEFS_CLOUD_TOKEN=cluster cloud-zeno-scanner
```

Rules:

- **One cluster name per service.** Use the service name as the cluster name so backups are
  cleanly partitioned: `cluster zeno-cloud-zeconnect-server`, `cluster cloud-zeno-scanner`,
  `cluster cloud-multi-modal-billing-service`, `cluster zeno-cloud-slackbot-station`,
  `cluster zeno-cloud-map-locations`.
- `LITEFS_CLOUD_ENDPOINT` points at the lfsb host on the private network, port 2200.
- If you enabled `LFSB_AUTH_TOKEN` on the server, append the token as a third space-separated
  part: `LITEFS_CLOUD_TOKEN="cluster cloud-zeno-scanner <token>"` (LiteFS forwards this string
  verbatim as the `Authorization` header). See §7 for rollout order.

Restart each LiteFS instance to pick up the env change:

```sh
sudo systemctl restart litefs@cloud-zeno-scanner
journalctl -u litefs@cloud-zeno-scanner -f   # look for the backup client line below
```

On the **primary** you should see:

```
INFO litefs cloud backup client configured: http://<lfsb-host>:2200
INFO begin streaming backup full-sync-interval=10s
```

### Why backup actually runs on the env path (BackupDelay default)

LiteFS only streams backups when `BackupClient != nil` **and** `BackupDelay > 0`
(`store.go`: `if s.BackupClient != nil && s.BackupDelay > 0`). On the environment-variable
path this is satisfied automatically — you do **not** need to set anything extra:

- `LITEFS_CLOUD_TOKEN` being set makes `initBackupConfigFromEnv` (in
  `litefs/cmd/litefs/mount_linux.go`) set `Config.Backup.Type = "litefs-cloud"` and adopt
  `LITEFS_CLOUD_ENDPOINT` as the URL.
- `BackupDelay` is **not** zeroed on this path. `NewConfig()` (`cmd/litefs/config.go`) seeds
  `config.Backup.Delay = litefs.DefaultBackupDelay`, and `initStoreBackupClient` copies it into
  `Store.BackupDelay`. **`DefaultBackupDelay = 1 * time.Second`** (`litefs/store.go`), which is
  `> 0`.

So the effective default backup coalescing delay on the env path is **1 second** (and
`BackupFullSyncInterval` defaults to **10 seconds**). Backup streaming is on as soon as the node
is primary and the token is set. No `litefs.yml` change is required — the existing shared
`/etc/litefs/litefs.yml` needs no `backup:` block.

---

## 6. S3 bucket, layout, and least-privilege IAM

### Bucket

- Use **real AWS S3** in production (not MinIO). One bucket for all five clusters, e.g.
  `zeno-litefs-backup-prod`, in the same region as your `AWS_REGION`.
- **Block Public Access: ON.** Enable **default encryption** (SSE-S3 or SSE-KMS). Versioning is
  optional (lfsb manages its own compaction/retention; versioning mainly guards against
  accidental external deletes and adds cost).

### Key layout

lfsb writes keys under a per-cluster / per-database / per-level prefix:

```
s3://<bucket>/<cluster>/<database>/<level>/<ltx-files...>
                └ e.g. cloud-zeno-scanner/data.db/2/...
```

Clusters and databases are discovered by listing common prefixes with `/` as the delimiter, so
no registration step is needed. Retention is enforced by lfsb's compaction (see
[`RUNBOOK-PITR.md`](./RUNBOOK-PITR.md) §"Retention & granularity"): raw txids ~1h, 5-minute (L2)
restore points 30 days, hourly (L3) 30 days, daily snapshots 30 days.

### Least-privilege IAM policy

lfsb uses exactly these S3 operations: list (`ListObjectsV2`), read (`GetObject`, plus
`HeadObject` for metadata), write (`PutObject` and the multipart upload set used by the SDK's
uploader), and delete (`DeleteObjects`, used by compaction/retention and `lfsb delete`). Scope
the policy to the **one** bucket:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "LfsbListBucket",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::zeno-litefs-backup-prod"
    },
    {
      "Sid": "LfsbObjectRW",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": "arn:aws:s3:::zeno-litefs-backup-prod/*"
    }
  ]
}
```

Notes:
- `s3:ListBucket` is the bucket-level permission behind `ListObjectsV2` (cluster/db/level
  discovery and iteration); it is granted on the bucket ARN, not `/*`.
- `HeadObject` is authorized by `s3:GetObject`.
- `s3:AbortMultipartUpload`/`s3:ListMultipartUploadParts` are needed because the SDK's
  `s3manager` uploader uses multipart uploads for larger LTX/snapshot objects and must be able
  to abort a failed one.
- `DeleteObjects` (batch delete) is authorized by `s3:DeleteObject`.
- Attach this policy to the **instance role** on the lfsb EC2 host (preferred) so no static keys
  are stored anywhere. If you enable SSE-KMS on the bucket, also grant the role
  `kms:GenerateDataKey` + `kms:Decrypt` on the CMK.

---

## 7. Security / network isolation

Port **2200 speaks plain HTTP and has read/write/restore/delete power over every backup.**
Optional shared-secret auth exists (`LFSB_AUTH_TOKEN`), but the primary control is the network.

- **Network-isolate 2200.** Put the lfsb host in the private VPC/subnet. The security group for
  the lfsb instance should allow inbound TCP **2200 only** from the LiteFS hosts' security group
  (and, if needed, a bastion/operator range). No public IP. Everything talks over private
  addressing (as the current LiteFS mesh already does).
- **Enable `LFSB_AUTH_TOKEN` as defense in depth.** Generate with `openssl rand -hex 32`
  (tokens must be ≥16 bytes, no spaces/commas). Rollout order that avoids an outage:
  1. Deploy `lfsb-server` with `LFSB_AUTH_TOKEN` **unset** (auth disabled, existing behavior).
  2. Set the 3-part `LITEFS_CLOUD_TOKEN="cluster <svc> <token>"` on each LiteFS primary — the
     still-unenforced server accepts and ignores the extra part.
  3. Set `LFSB_AUTH_TOKEN=<token>` on the server to begin enforcing.
  - Rotation: `LFSB_AUTH_TOKEN="new,old"`, roll clients to `new`, then drop `old`.
  - Rollback: unset `LFSB_AUTH_TOKEN`; clients keep sending the 3-part header, which the
    disabled server accepts and ignores.
- **lfsb does not terminate TLS.** If any leg crosses an untrusted network, front it with a
  TLS-terminating proxy or Tailscale; `LFSB_AUTH_TOKEN` authenticates but does not encrypt.
- The `lfsb` **CLI now requires an explicit `--endpoint`/`LFSB_ENDPOINT`** (and `--cluster`).
  Previously an unset endpoint silently fell back to a decommissioned third-party host, which
  would have shipped cluster auth headers (and, on `export`, database bytes) off-site. There is
  no default endpoint anymore — always point it at your private lfsb host.

---

## 8. Verify the end-to-end path

From an operator host that can reach the lfsb port (set these once):

```sh
export LFSB_ENDPOINT="http://<lfsb-host>:2200"
export LFSB_TOKEN="<token>"          # only if LFSB_AUTH_TOKEN is enabled
```

```sh
# 1. clusters should list all five services once each has been primary + written:
lfsb --cluster cloud-zeno-scanner list

# 2. after some writes, restore points appear (timestamp/txid/checksum):
lfsb --cluster cloud-zeno-scanner info data.db

# 3. object presence in S3:
aws s3 ls s3://zeno-litefs-backup-prod/cloud-zeno-scanner/ --recursive | head
```

If `info` shows a growing `txid` and (after ~5 minutes) a non-empty `timestamp`, backup is
working. Proceed to [`RUNBOOK-PITR.md`](./RUNBOOK-PITR.md) for restore drills.
