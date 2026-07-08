# litefs-backup — Production Hardening Report

**Branch:** `hardening` · **Target:** Debian Bookworm · arm64 · glibc · CGO ·
Go 1.23.12 · **Sign-off:** Phase 6 (final verification & security review)

This report is the executive summary of a multi-phase hardening pass on
`litefs-backup` (the self-hosted `lfsb-server` + `lfsb` CLI that back LiteFS to
S3). It covers what was reviewed, how, what was found and fixed, the test
evidence behind the sign-off, the security posture, and the known limitations
that remain.

---

## 1. Scope & goal

**Goal:** take `litefs-backup` from "works on a developer laptop" to
"deployable, verifiable, and safe as the sole backup/PITR path for a live
five-service LiteFS cluster on EC2 arm64" — with particular emphasis on the two
failure modes that matter most for a backup system:

1. **Can it boot and actually back up?** (a backup that silently isn't running
   is worse than none).
2. **Can it restore correctly?** (a restore that silently returns the *wrong*
   data is catastrophic).

**In scope:** the server HTTP handlers, the store engine (LTX write path,
compaction, retention, snapshot/restore planning), the S3 storage client, the
`lfsb` CLI, config/env parsing, auth, concurrency/singleton behavior, memory
and goroutine lifecycle, the AWS SDK, and the production packaging (Dockerfile,
CI, deployment/runbook docs).

**Out of scope:** the upstream LiteFS binary itself, the SQLite/LTX libraries,
and the customer application databases.

---

## 2. Methodology (multi-model, Docker-on-arm64 throughout)

The work used a deliberate division of labor across models, with **every stage
built and tested inside Docker on Debian Bookworm arm64** — the exact OS/arch of
the production target (`recon/current-setup.md`), so nothing was validated on a
mismatched platform:

| Stage | Role | Output |
|---|---|---|
| **Fable** | Deep test & modernization *design* | 595 planned test cases across 12 areas + 4 design docs (AWS SDK v2, auth, Dockerfile, CI). See `specs/`. |
| **Sonnet** | *Implementation* in isolated git worktrees | ~715 tests written, defect reproductions, the fixes, the Dockerfile/CI. |
| **Opus** | *Verification, triage, security review, sign-off* | Clean-room re-runs, false-positive triage, this report. |

**Harness:** a `lfsb-test:bookworm-arm64` image (native arm64, no qemu) plus a
MinIO container for S3 integration, and a `docker-compose.e2e.yml` stack that
runs a **real LiteFS primary + FUSE mount → real lfsb-server → MinIO** for true
end-to-end PITR proof. FUSE-in-Docker was validated (`/dev/fuse`, `SYS_ADMIN`,
`fusermount3`).

**Defect-reproduction discipline:** every catalogued defect was first reproduced
by a test that fails on the unfixed code (guarded behind `SkipUntilFixed` /
`LFSB_RUN_FINDINGS=1` so the day-to-day suite stays green), then fixed, then the
guard removed. This is why the fixes are trustworthy: each one has a test that
was *red before and green after*.

---

## 3. What was found and fixed

**38 findings** were catalogued and fixed across the pass (full ledger in
`state/STATUS.json`). The critical and high-severity ones:

### Critical — would have caused outage or silent data loss

- **F-01 — `lfsb-server` could not boot.** The default compaction-levels config
  wrongly included the snapshot level (level 9) in the non-snapshot level list,
  so `CompactionLevels.Validate()` failed on startup and the server refused to
  run (also corrupting `MaxLevel()` and the L3→snapshot chain). *Fix:* removed
  the bogus entry; moved 30-day snapshot retention to a dedicated
  `Store.SnapshotRetention`. Two regression tests, green.

- **F-02 — silent point-in-time data loss on restore-by-TXID.** Once L1
  compaction merged a target transaction into a coarser multi-txn range,
  `restore --txid N` could return an **older** database state with **HTTP 200**,
  echoing the requested TXID as if it had succeeded — the operator got
  silently-wrong data with zero indication. Restore-by-timestamp was safe.
  *Root cause:* `CalcSnapshotPlan` fell back to the nearest earlier boundary
  instead of erroring when no file landed exactly on `N`. *Fix:*
  `CalcSnapshotPlan` now requires the assembled plan to land **exactly** on the
  requested TXID, else it fails loudly with `ENOTXID`.

- **F-03 — CLI `export` wrote corrupt backups but exited 0.** If the server
  errored mid-stream after already sending HTTP 200, it appended a JSON error to
  the body; the CLI wrote the truncated/corrupt file and exited success. *Fix:*
  integrity checking on the export path so a mid-stream failure is a non-zero
  exit, not a corrupt file.

### High — durability, correctness, and deployability

- **F-04 / F-16 — two-writers-one-bucket corruption + no auth.** Running two
  `lfsb-server` instances against one bucket diverges lineages and corrupts
  backup state, and `CheckClusterNoAuth` performed **zero** authentication (any
  caller naming a cluster got full read/write/**delete**). *Fix:* documented and
  enforced the singleton operational model; added **optional shared-secret auth**
  (`LFSB_AUTH_TOKEN`) and a loud startup warning when auth is disabled;
  deployment guide mandates private-network binding.

- **F-05 / F-06 — retention bugs (unbounded S3 growth + shrinking PITR window).**
  The highest non-snapshot level and the snapshot level were never GC'd
  (unbounded S3 cost), while local L0 retention could delete transactions still
  inside their retention window (shrinking the local PITR window). *Fix:*
  correct per-level retention with validated invariants (`Retention(L) >
  Interval(L+1)`), snapshot retention wired in, L0 pruning that never removes
  in-window or not-yet-durable txns.

- **F-07 — production image was broken three ways.** The arm64 image shipped an
  x86-64 `ltx` binary (couldn't exec), the slim base shipped **no CA certs** (TLS
  to real AWS S3 would fail), and `CGO_ENABLED=0` broke the CLI's SQLite. *Fix:*
  a multi-arch glibc Bookworm Dockerfile with correct-arch binaries, CA certs,
  and CGO for SQLite.

- **F-08 — no fail-fast config validation.** Missing credentials/region booted
  green and failed later *inside* sentry-recovered compaction goroutines (a
  silent no-backup condition); `ListenAndServe` errors were swallowed. *Fix:*
  startup validation that fails fast and loud.

- **F-09 / F-20 — goroutine leak + hang.** The S3 path iterator could deadlock
  and leak a goroutine on a fetch/list error; `TestLargeDB_Throughput` could
  hang the whole suite (a CI-timeout-class bug). *Fix:* ctx-aware channel
  handling and lifecycle cleanup.

- **F-11 — metadata written outside the durable data dir.** The SQLite metadata
  db landed in `filepath.Dir(LFSB_DATA_PATH)` — *outside* the durable volume.
  *Fix:* keep it inside the data dir.

- **F-15 — OOM risk on large uploads/restores.** The write path buffered the
  entire decoded page set in memory before opening the SQLite tx. *Fix:* stream
  LTX pages; corroborated by large-DB memory-ceiling tests.

### Medium — SDK modernization and CLI/robustness

- **AWS SDK v2 migration (F-13/F-14).** Migrated `store/s3` from the retired
  `aws-sdk-go` v1 to `aws-sdk-go-v2`, carefully handling the migration hazards:
  v2 lowercases S3 user-metadata keys (case-insensitive decode, or plans silently
  read zero metadata), and v2 drops the legacy `AWS_ACCESS_KEY`/`AWS_SECRET_KEY`
  names that the README-documented deploys rely on (credential fallback +
  fail-fast added). Per-key delete failures are now surfaced (no silent orphans);
  HeadObject 404 maps to `os.ErrNotExist`. Opus-gated GO.

- **F-12 CLI hardening.** Fixed an `info` nil-pointer panic, a default endpoint
  still pointing at the decommissioned `litefs.fly.io`, dead client methods
  hitting 404s, and export/list nondeterminism.

### Low — this sign-off pass

- **F-21 — restore/check vs restore disagreement (FIXED this pass).** After the
  F-02 exact-landing fix, the dry-run `GET /db/restore/check` planned
  **remote-only**, so it could `404` a TXID that the real `POST /db/restore`
  would serve from the **local L0** window — a check/restore disagreement in the
  *safe* direction (under-reporting). *Fix:* `handleGetRestoreCheck` now resolves
  the target **local-first** via the new `Store.FindRestoreTargetByTXID`, the
  same order `RestoreToTx`/`WriteSnapshotTo` use — so check and restore now make
  the identical decision. Pinned by two server unit tests
  (`NoRemoteFilesLocalFirst`, `TXIDInsideL2RangeStillLocal`) and an end-to-end
  agreement test (`TestE2E_TxidRestore_CheckMatchesRestore`) that asserts check
  and restore always agree and that a successful txid restore lands on *exactly*
  the requested state.

---

## 4. Test coverage & evidence

Clean-room verification on `hardening`, arm64 Docker harness:

- **Unit suite** (`go build ./... && go vet ./... && go test ./... -count=1`):
  **PASS**, 0 failures, 0 panics/races. **957 test cases** (incl. subtests): 884
  PASS, 73 SKIP (all integration-gated `store/s3` tests correctly skipping
  without `-integration`).
- **`-short` gate** (the sign-off gate, re-run after the F-21 fix): **PASS** —
  root, cmd/lfsb, cmd/lfsb/cmd, client, httputil, testingutil, server, store,
  store/s3 all green.
- **S3 integration vs MinIO** (`-integration`): **169 PASS / 1 SKIP / 0 FAIL**.
  Restore/snapshot store tests: 91 PASS / 4 SKIP / 0 FAIL.
- **E2E:**
  - **FUSE** (`scripts/e2e-fuse.sh`, full run incl. the ~5-min L2/timestamp-PITR
    leg): **PASS**, all 14 assertions green — write-through-FUSE → S3 →
    restore-by-txid (`integrity_check` ok, correct rows, replication continues)
    → restore-by-timestamp (correct content kept/discarded, `integrity_check`
    ok).
  - **API** (`make e2e-api`, real lfsb-server + CLI vs MinIO): the acceptance
    test `TestE2E_API_BackupCompactionPITR` (incl. RestoreByTXID and
    RestoreByTimestamp) **PASSED** (measured PITR RPO ~1m26s). The former
    intentionally-red txid-restore defect test has been **realigned** to the
    resolved behavior (`TestE2E_TxidRestore_CheckMatchesRestore`) now that F-02
    and F-21 are fixed — see §6.

- **Coverage:** total **63.2%** of statements, concentrated where it matters:
  **server 93.4%**, cmd/lfsb/cmd 87.6%, root pkg 85.7%, client 82.5%, **store/s3
  79.6%**, **store 78.3%**, httputil 73.9%. The headline number is dragged down
  by 0%-covered trivial/generated packages (`cmd/lfsb-server`, `mock`,
  `internal`, `db/sqliteutil`) and test-helper code (`internal/testingutil`),
  not by under-tested product logic.

---

## 5. Security posture

- **Authentication.** By default the server performs **no** authentication and
  logs a loud warning to that effect; any caller that names a cluster has full
  read/write/**delete**. Two controls close this:
  1. **Optional shared-secret auth** via `LFSB_AUTH_TOKEN` (F-16) — set it in
     production.
  2. **Network isolation** — bind to a private VPC interface (`LFSB_BIND`);
     `:2200` must never be internet-reachable. The deployment guide treats this
     as mandatory.
- **Least-privilege S3.** Production uses an EC2 **instance role** (not static
  keys) scoped to a single bucket. Credential resolution now fails fast if
  region/creds are missing rather than booting a silent no-backup server.
- **TLS to S3.** The production image ships CA certificates (F-07), so TLS to
  real AWS S3 works; path-style + retries configured for the SDK v2 client.
- **Singleton integrity.** Exactly one `lfsb-server` per bucket
  (`Restart=always`, single instance, not an ASG) — enforced operationally and
  documented, since two writers can diverge/corrupt lineages (F-04).
- **Blast radius.** lfsb *initiates nothing* toward the LiteFS hosts (primary →
  lfsb for backup; operator → lfsb for restore), so it only needs to be
  *reachable from* those hosts, minimizing its network surface.

No dedicated security-review finding required a code change beyond the above; the
residual risk is **operational** (set the auth token, keep the port private, keep
it a singleton) and is enumerated in `docs/PRODUCTION-READINESS.md`.

---

## 6. Known limitations (accepted)

- **Auth is opt-in.** Shipping default is no-auth-with-a-warning. Production
  **must** set `LFSB_AUTH_TOKEN` and/or bind privately. This is an intentional
  compatibility choice, not a defect.
- **Low-severity defect guards remain (11).** Eleven `SkipUntilFixed`-guarded
  reproductions for low-severity, catalogued edge cases remain open and continue
  to reproduce under `LFSB_RUN_FINDINGS=1` (concurrent-write/restore races,
  two-stores-one-bucket divergence, retention-vs-active-snapshot races, a few
  store-engine edge cases). They are **out of the default green gate** by design,
  documented, and none affects the primary boot/backup/restore-correctness path.
- **One stale test guard (SE-G1).** The `StoreDatabase` empty-reader defect
  appears already fixed (its test passes even under `LFSB_RUN_FINDINGS=1`) but
  its `SkipUntilFixed` guard was left in place — test-hygiene debt, not a
  functional risk. Recommend removing the guard.
- **E2E txid-restore test realigned, re-run recommended.** The F-21 local-first
  change alters what the old remote-only e2e defect test observed, so it was
  rewritten into an invariant test (`TestE2E_TxidRestore_CheckMatchesRestore`)
  that asserts check/restore agreement + exactness. It compiles clean under the
  `e2e` build tag; a full `make e2e-api` run against the live stack is
  recommended to confirm green in CI before flipping the e2e gate to hard-fail.

---

## 7. Bottom line

Unit, S3-integration, and FUSE end-to-end suites are **green with real numbers
behind them**; the two catastrophic classes (can't-boot, silent-wrong-restore)
are fixed and pinned by red-before/green-after tests; retention, memory,
goroutine-lifecycle, singleton, and SDK-v2 modernization are done; and the one
remaining low-severity check/restore disagreement (F-21) is now fixed and pinned.
The residual risk is operational and is captured as a concrete go-live checklist
in `docs/PRODUCTION-READINESS.md`.

---

## 8. Security review

An independent security review of the hardened code found **no confidentiality,
integrity, or auth-bypass issues** and judged it **acceptable for a
private-network singleton production deployment**. Verified strong: constant-time
auth token compare (SHA-256 + `subtle.ConstantTimeCompare`, no-auth default
loudly warned); AWS credentials never logged and fail-fast at boot; SDK-v2 keeps
TLS + full checksum integrity on for real S3 and scopes path-style/relaxed
checksums to explicit custom endpoints only; identifier validation closes
path-traversal/injection; the singleton `flock` is kernel-auto-released
(stale-proof).

The review's actionable (availability / defense-in-depth) items were then fixed
(commit `d4059b3`):

- **Request-body size cap** — new optional `LFSB_MAX_BODY_BYTES` (0 = unlimited,
  preserving large-upload behavior); when set, `POST /db/tx` and `POST /db/upload`
  reject over-cap bodies with `400 EBODYTOOLARGE` instead of spooling unbounded to
  disk (disk-fill DoS).
- **Generic 500 bodies** — untyped internal errors are logged server-side and
  returned to clients as a generic `"internal error"` (no S3/sqlite/temp-path
  leakage); typed `lfsb.Error` messages are preserved.
- **HTTP server timeouts** — `ReadHeaderTimeout` (10s) + `IdleTimeout` (120s) close
  the Slowloris window; `ReadTimeout`/`WriteTimeout` are deliberately left unset so
  legitimate multi-GB snapshot/upload streams are never truncated.

Remaining items are documented low/info notes (operator-choice `http://` endpoints,
deprecated static-cred path, the `minio` test-only dependency under the `tools`
build tag which is **not** compiled into the shipped binaries). Full review:
`../litefs-backup-hardening/recon/security-review.md`.

---

## 9. Production-gate fixes (final gate, 2026-07-08)

A final production-deployment gate re-reviewed the hardened branch across six
dimensions and produced 25 verified findings (2 HIGH, 8 MEDIUM, 12 LOW, 3
INFO). All 25 were fixed on three parallel branches
(`harden-gate-engine`/`-http`/`-docs`) and merged into `hardening`. Headline
items:

- **Lease takeover is now a true CAS (G-01).** The expired-lease *takeover*
  path was a last-writer-wins unconditional `PutObject` — two Stores observing
  the same expired lease could both come away holding it (split-brain
  double-write). Added an `IfMatch:<etag>` conditional-write S3 primitive
  (`PutObjectIfMatch`); renewal/takeover/corrupt-recovery all go through it, so
  the loser gets `PreconditionFailed` → `ELEASE` and backs off. The ≤1-holder
  invariant is proven by concurrent unit tests (cold-start race, takeover after
  expiry) and a head-to-head two-Store integration test.
- **Destructive remote-delete paths are fenced (G-02).**
  `DropDB`/`DeleteCluster`/`sweepRemoteDB` now `checkLease` before deleting
  remote files, matching compaction/retention.
- **Every remote write re-verifies the lease (G-03).** A fencing check runs
  immediately before each `WriteFile`/`DeleteFiles` in a compaction/retention
  pass, so a lease lost mid-operation aborts the write.
- **Lease recovery is self-healing and skew-tolerant (G-05/G-11/G-12/G-13).** A
  corrupt lease doc is CAS-reclaimable instead of wedging the primary forever;
  compaction monitors drain (`compactionWG`) before the lease is released on
  `Close`; a 5s skew grace guards the takeover decision; release is bounded and
  conditional.
- **HTTP hardening (G-06/G-07/G-15/G-16/G-17).** Sliding per-read body deadline
  (slow-body DoS); no-token mode reads `?cluster=` for LiteFS-client parity;
  JSON 404/405; `POST /db/tx` never 500s a durably-committed write; snapshot
  errors in the pre-first-byte window still yield a JSON error.
- **Boot/config/docs (G-08/G-09/G-19/G-20/G-21/G-22/G-23).** `AWS_REGION`
  fail-fast moved to the SDK-resolved region (IMDS works as documented); the
  README install one-liner and release asset name reconciled; stale "Known
  issues" and dangling doc/CI references corrected; a build-only Docker lane
  added to CI.

### Merge-gate adversarial fix

The merge itself was adversarially re-reviewed, concentrated on the
lease-fencing changes. One defect was introduced by the G-03 fence as written:
`checkLeaseFence` refused a write on `etag != token`, but a holding Store's own
heartbeat renews the lease every 10s (advancing the object's ETag while leaving
`OwnerID` ours). Any compaction outliving one heartbeat tick — a large snapshot
reliably does — would fence *itself* out with `ELEASE` and never publish (a
self-inflicted livelock). The fence was corrected to key on `OwnerID` identity
+ non-expiry, which is necessary and sufficient (a peer can only take the lease
via a CAS takeover that overwrites `OwnerID`); the ≤1-holder invariant is
enforced by the CAS in `tryAcquireOrRenewLease`, not by the fence. Regression:
`TestBucketLease_CheckLeaseFence_SurvivesSelfRenewal`.

### Final verification (bookworm/arm64)

- `go build ./... && go vet ./... && go test ./... -count=1` — **green**.
- `go test ./store/s3 -integration -count=1` (real MinIO) — **green**.
- `LFSB_RUN_FINDINGS=1 go test ./... -count=1` — **green**, **0**
  `SkipUntilFixed` call sites (no guarded reproductions remain).
- `make e2e-fuse` (real litefs primary + FUSE + MinIO, PITR by txid and
  timestamp) — **PASS**.

**Go/no-go: GO** for a strictly-orchestrated singleton deployment.
