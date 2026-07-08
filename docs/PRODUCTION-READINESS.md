# litefs-backup — Production Readiness Checklist (Go-Live)

A concrete, checkable go-live runbook for standing up the **singleton
`lfsb-server`** and wiring the existing five-service LiteFS cluster to it for
continuous backup + PITR.

This checklist is tailored to the real topology in
[`recon/current-setup.md`](../recon/current-setup.md): five static-lease
`litefs@<service>.service` instances, IP-based primary election, mounts under
`/mnt/litefs/<service>/{ro,rw}`, config at `/etc/litefs/litefs.yml` + per-service
`/etc/litefs/<service>.env`, **no backup wired today**. Full step-by-step
procedures live in [`DEPLOYMENT.md`](./DEPLOYMENT.md); restore procedures in
[`RUNBOOK-PITR.md`](./RUNBOOK-PITR.md). This document is the *gate* — the boxes
that must be ticked, in order.

Legend: `[ ]` = do/verify · **STOP** = do not proceed until green.

---

## Topology being deployed

```
  litefs@svc1..svc5 (PRIMARY streams; replicas inert)
        │  POST /db/<cluster>/<db>/tx        (private VPC, tcp/2200)
        ▼
  lfsb-server  ──►  S3 bucket (one, versioned)
   (singleton,          ▲
    own EC2 arm64)       │  lfsb CLI (--endpoint) : info / restore / export
  operator laptop ───────┘
```

- **5 clusters** (one per DB service), **1** lfsb-server, **1** S3 bucket.
- Only the elected **primary** streams backups; the same `.env` additions are
  inert on replicas.
- lfsb initiates nothing toward LiteFS; it only needs to be *reachable from* the
  primaries and the operator.

---

## 1. Pre-deploy (build & provision)

**Artifact & host**
- [ ] Production image built from `hardening` for **linux/arm64**, glibc Bookworm,
      with correct-arch `ltx`, **CA certs present**, and **CGO enabled** for the
      CLI's SQLite (F-07). Smoke-boot the image and run a backup+restore against a
      throwaway MinIO before shipping.
- [ ] Dedicated EC2 host: **Debian Bookworm, arm64 (`aarch64`), glibc**. Not
      co-located on any LiteFS primary (the primary can move by IP; lfsb must stay
      put and singleton).
- [ ] Dedicated **durable EBS volume** mounted at `/var/lib/lfsb` for lfsb's local
      working state (SQLite metadata + in-flight LTX). Enable **EBS snapshots** on
      it — this path must survive reboots. Confirm `LFSB_DATA_PATH=/var/lib/lfsb`
      so metadata lands *inside* the durable dir (F-11).

**S3 & credentials**
- [ ] One **versioned** S3 bucket, correct region. Not shared with any other
      writer.
- [ ] **EC2 instance role** (preferred over static keys) with a **least-privilege**
      policy scoped to exactly this one bucket (Get/Put/List/Delete on the bucket
      + objects, nothing else).
- [ ] If static keys are unavoidable, set `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`
      (or the legacy `AWS_ACCESS_KEY`/`AWS_SECRET_KEY`, still honored — F-14) and
      ensure **no stray `AWS_SESSION_TOKEN`** lingers in the environment (a stale
      token poisons static creds — F-17).
- [ ] `AWS_REGION` set. **STOP:** missing region/creds now fails fast at startup
      by design (F-08) — do not "fix" it by ignoring the error.

**Security (must, not should)**
- [ ] **STOP: set `LFSB_AUTH_TOKEN`** on the server and give the same token to
      every primary and to the operator CLI. Default is **no-auth** with a loud
      warning; any caller naming a cluster otherwise gets full read/write/**delete**
      (F-16).
- [ ] **Bind privately:** `LFSB_BIND` to a private VPC interface; security group
      allows tcp/2200 **only** from the five LiteFS hosts + the operator CIDR.
      `:2200` must be unreachable from the internet.
- [ ] Confirm exactly **one** lfsb-server will run against the bucket — single EC2
      instance, systemd `Restart=always`, **not** an autoscaling group (two
      writers diverge/corrupt lineages — F-04).

**Config sanity**
- [ ] Confirm the deployed LiteFS binary on each host is the required fork
      (`blinston-zeno/litefs` **v0.5.14**, includes commit `2e78724`).
- [ ] Verify default compaction levels validate on boot (F-01 regression) — the
      server refuses to start if they don't; a clean start is itself the check.

---

## 2. Deploy

- [ ] Install and start `lfsb-server` under systemd (`Restart=always`,
      `WantedBy=multi-user.target`). Confirm it is **listening** on the private
      address and that the startup log shows **auth ENABLED** (no "authentication
      DISABLED" warning).
- [ ] Per DB service, append to `/etc/litefs/<service>.env` on **all** hosts
      (inert on replicas):
      - `LITEFS_CLOUD_ENDPOINT=http://<lfsb-host>:2200`
      - `LITEFS_CLOUD_TOKEN=cluster <service-name>` (clusters auto-create on first
        write)
      - the auth token per your wiring, and a non-zero `BackupDelay`.
- [ ] Roll the services (or the primary) so the new env takes effect. Restarts are
      `RestartSec=5s`, `Restart=always`.

---

## 3. Post-deploy verification (prove it actually backs up AND restores)

**STOP: do not declare go-live until every box here is green.** A backup you
haven't restored is a hypothesis.

**Backup is flowing**
- [ ] On the current **primary**, confirm it is streaming to lfsb (server logs
      show `database created` / tx writes per cluster; no credential/region errors
      in the sentry-recovered compaction goroutines).
- [ ] `lfsb info --endpoint http://<lfsb-host>:2200 <cluster>/<db>` for each of the
      **5** services returns a live, advancing position.
- [ ] Objects appear in S3 under the expected key layout; L1 files land within the
      L1 interval, and the position advances after new writes.

**Restore works — per cluster, at least one**
- [ ] `restore --check --txid <N>` and the real `restore --txid <N>` **agree**
      (F-21): check certifies exactly `N`, restore lands on exactly `N`. A txid
      that check 404s must also fail the real restore, and vice versa.
- [ ] Restore-by-timestamp: `restore --check --timestamp <T>` then `restore
      --timestamp <T>`; confirm the restored DB passes `PRAGMA integrity_check`
      and has the expected/withheld rows (see `RUNBOOK-PITR.md`).
- [ ] After a restore, confirm the primary **keeps replicating** (restore is
      non-terminal for the cluster).
- [ ] `export` a DB and confirm the file is complete (non-zero exit == valid file;
      a mid-stream server error is now a failure, not a truncated file — F-03).

**Durability**
- [ ] Reboot the lfsb host once; confirm `/var/lib/lfsb` (EBS) persists and the
      server resumes without re-bootstrapping.

---

## 4. Rollback

lfsb is **net-new and additive** — the LiteFS cluster ran without it before, so
rollback is low-risk and fast:

- [ ] **Disable backup wiring:** remove the `LITEFS_CLOUD_*` lines from the
      per-service `.env` files and restart the affected services. The cluster
      returns to its prior no-backup behavior immediately; application traffic is
      unaffected (backup streaming is best-effort on the primary).
- [ ] **Stop the server:** `systemctl stop lfsb-server`. Leave the EBS volume and
      S3 bucket intact — they hold the backups you may still want.
- [ ] **Do NOT** spin up a second lfsb-server to "share load" during rollback —
      two writers on one bucket can corrupt lineages (F-04). Keep it a singleton
      even while rolling back.
- [ ] Restores remain possible against a *stopped-then-restarted* single
      lfsb-server pointed at the same bucket + EBS volume; nothing about rollback
      destroys restore capability.

---

## 5. Monitoring & ongoing operations

- [ ] **Backup liveness (primary-side):** alert if a cluster's last-tx age exceeds
      your RPO target. Observed PITR RPO in E2E is ~1–1.5 min for L1; set alerts
      accordingly. A silent stall here is the #1 risk of any backup system.
- [ ] **Server health:** systemd unit up; **no** "authentication DISABLED" warning
      in logs (means the token wasn't picked up); no repeated
      credential/region/S3 errors in compaction goroutines (F-08 makes these loud —
      surface them).
- [ ] **S3 growth is bounded:** watch bucket size/object count. Retention now GCs
      the top level + snapshots (F-05); a monotonic climb with no plateau means
      retention isn't running — investigate.
- [ ] **Local PITR window intact:** the local L0 window shouldn't shrink below its
      configured retention (F-06). Confirm `restore --check` still resolves recent
      txids from local L0.
- [ ] **Resource ceilings:** watch lfsb memory during large-DB uploads/restores
      (streaming write path caps this — F-15) and confirm no goroutine growth /
      hangs over time (F-09/F-20).
- [ ] **Singleton invariant:** alert/guard so a second lfsb-server can never be
      launched against the bucket.
- [ ] **Periodic restore drill:** on a schedule, restore a cluster to a scratch DB
      and run `integrity_check`. This is the only test that proves the whole chain
      end-to-end; do it regularly, not just at go-live.

---

## Go / No-Go summary

**GO** requires all of:

1. Image is arm64/glibc with CA certs + CGO; boots clean (F-01/F-07). ✅ gate.
2. `LFSB_AUTH_TOKEN` set **and** port bound privately (F-16). ✅ gate.
3. Exactly one lfsb-server against one versioned bucket (F-04). ✅ gate.
4. Fail-fast config green — creds/region resolve, no silent no-backup (F-08). ✅ gate.
5. Durable EBS at `/var/lib/lfsb` with snapshots (F-11). ✅ gate.
6. Post-deploy verification §3 fully green for all 5 clusters, including at least
   one **actual restore + `integrity_check`** and one **check/restore agreement**
   check (F-02/F-21). ✅ gate.

Any unchecked gate above = **NO-GO**.
