# Runbook: point-in-time restore (PITR) with lfsb

Operational runbook for restoring a backed-up LiteFS database to an earlier point in time using
the `lfsb` CLI against the singleton `lfsb-server`. Read
[`DEPLOYMENT.md`](./DEPLOYMENT.md) first for how the server and clusters are set up.

**One cluster per DB service** (five: `zeno-cloud-zeconnect-server`, `cloud-zeno-scanner`,
`cloud-multi-modal-billing-service`, `zeno-cloud-slackbot-station`, `zeno-cloud-map-locations`).
Restore is **per database**, driven by the operator against lfsb — lfsb never pushes to a LiteFS
node.

---

## 0. Before you touch anything — read this

Three properties of lfsb restore that change how you plan a recovery:

1. **Restore is forward-only.** A "restore" does not rewind the database in place. lfsb
   reconstructs the database as it was at the target position and **appends it as a new
   transaction** on top of current history (`RestoreToTx` writes a snapshot at the target TXID,
   then `WriteTx(..., AppendSnapshot: true)` at `now`). You cannot restore to a TXID *newer* than
   what exists (that returns `ErrTxNotAvailable`); you move the tip back to old *contents* by
   writing a new tip. History is never truncated, so a restore is always safe to redo/undo by
   restoring again.

2. **Timestamp granularity is 5 minutes (the L2 level).** Timestamp-addressable restore points
   come from level-2 compaction, whose interval is **5 minutes** (retention 30 days). So
   `--timestamp` lands on a 5-minute boundary at or before the time you ask for. For
   finer-grained recovery you must use `--txid` (raw txids are retained ~1 hour at L0/L1).

3. **The first ~5 minutes of a database's life are txid-only (finding E9).** Until the first L2
   compaction runs, a new db has no timestamp-addressable restore point — `lfsb info` shows a
   `txid` but an empty/blank `timestamp`. During that window you can only restore `--txid`, not
   `--timestamp`. This also means: right after enabling backup on a service, wait for L2 before
   relying on timestamp restores.

---

## 1. Set up the CLI

```sh
export LFSB_ENDPOINT="http://<lfsb-host>:2200"   # REQUIRED now — no default endpoint
export LFSB_TOKEN="<token>"                       # only if the server sets LFSB_AUTH_TOKEN
export LFSB_CLUSTER="cloud-zeno-scanner"           # or pass --cluster on each call
```

The endpoint and cluster are mandatory (`lfsb` errors out if either is missing). Verify
connectivity:

```sh
lfsb list                       # lists databases in the cluster
```

---

## 2. Inspect available restore points — `lfsb info`

```sh
lfsb info data.db               # earliest + latest restore points
lfsb info data.db --all         # every restore point
```

Output columns are `timestamp | txid | post-apply checksum`. Notes:

- A **blank `timestamp`** with a present `txid` means that restore point predates its first L2
  compaction (see §0.3) — restore it by `--txid`.
- The `txid` values are hex LTX transaction ids; the checksum is the post-apply CRC lfsb will
  verify the reconstruction against.
- Use `info` to choose your target: either a 5-minute timestamp boundary or an exact txid.

---

## 3. Dry-run the restore — `lfsb restore --check`

Always check first. `--check` resolves the target and reports the position lfsb *would* restore
to, **without writing anything**.

```sh
# by timestamp (RFC3339; lands on the <= 5-minute L2 boundary):
lfsb restore data.db --check --timestamp=2026-07-07T14:20:00Z

# or by exact txid (finer than 5 min; raw txids retained ~1h):
lfsb restore data.db --check --txid=0000000000000abc
```

The check prints `database | timestamp | pos`. Confirm the resolved timestamp/pos is the point
you intend (with `--timestamp`, the resolved timestamp may be *earlier* than what you asked for
because of the 5-minute granularity). You cannot pass both `--timestamp` and `--txid`.

---

## 4. Coordinate with the live primary — the DELETE / resurrection gotcha (E14a)

`restore` writes a new tip to the backup. The **live LiteFS primary keeps streaming its own
writes** to the same cluster/db concurrently. That is fine for a normal roll-back-in-place
restore (the restore appends; the primary picks it up like any other tx). But two situations
need care:

- **You are restoring a database the primary is actively writing:** the safest sequence for a
  clean recovery is to **quiesce writers first** — stop the application traffic (or the LiteFS
  primary for that service) so the primary is not racing your restore, perform the restore, then
  bring writers back. Otherwise application writes committed after your target time will continue
  to land and interleave with the restored tip.

- **You are trying to DELETE a database (`lfsb delete <db>`):** if the LiteFS **primary is still
  live and streaming**, it will simply re-create ("resurrect") the database on its next backup
  push right after you delete it. For a *true* delete you must **stop that service's LiteFS
  primary first** (`sudo systemctl stop litefs@<service>` on the current primary host), then run
  `lfsb delete <db>`. Only then is the deletion durable. (This is finding E14a: delete-then-live-
  primary resurrection.)

Determine the current primary by IP: each service's `litefs@<service>.service` is configured
with `LITEFS_LEADER_IP`, and the host whose IMDS IP matches that value is primary — currently
`172.31.31.11`.

---

## 5. Execute the restore

```sh
# by timestamp:
lfsb restore data.db --timestamp=2026-07-07T14:20:00Z

# or by txid:
lfsb restore data.db --txid=0000000000000abc
```

On success lfsb prints `database | pos` where `pos` is the **new** tip (a fresh txid, higher than
before — remember §0.1, restore is forward-only). If you targeted a txid newer than the current
tip, lfsb refuses with `ErrTxNotAvailable`; pick an existing point from `lfsb info`.

The restored contents propagate to the LiteFS cluster the same way any backup write does: the
primary syncs the new tip and replicas follow.

---

## 6. Verify the restored database

Pull the reconstructed database down and check it independently before trusting the recovery.

```sh
# export the current snapshot lfsb now holds (this is the restored tip):
lfsb export data.db > /tmp/data.restored.db

# structural integrity:
sqlite3 /tmp/data.restored.db 'PRAGMA integrity_check;'   # expect: ok

# spot-check content is from the intended point in time:
sqlite3 /tmp/data.restored.db 'SELECT max(rowid), count(*) FROM <a_key_table>;'
```

`PRAGMA integrity_check` returning `ok` confirms the page structure is sound. Follow with an
application-level sanity query (row counts, a known recent record present/absent) to confirm you
landed on the right point in time — the 5-minute timestamp granularity means you may be up to
~5 minutes earlier than the timestamp you typed.

If verification fails or you overshot, restore again to a different point (history is intact;
restores are re-doable).

---

## Retention & granularity (reference)

lfsb's compaction schedule (from `store/store.go`) determines what you can restore to and for how
long:

| Level | Interval | Retention | Use for |
|-------|----------|-----------|---------|
| L0 (raw) | per-tx | ~1 hour | exact recent txids |
| L1 | 10 s | ~1 hour | exact recent txids |
| **L2** | **5 min** | **30 days** | **timestamp restore points** |
| L3 | 1 hour | 30 days | coarse timestamp restore |
| Snapshot | 24 hour | 30 days | full daily snapshots |

Implications:
- **Timestamp restore = 5-minute granularity, up to 30 days back.**
- **Sub-5-minute / very recent recovery = use `--txid`**, available for roughly the last hour.
- Anything older than 30 days is beyond retention and not restorable.

---

## Quick reference

```sh
lfsb list                                            # databases in the cluster
lfsb info <db> [--all]                               # restore points
lfsb restore <db> --check --timestamp=<RFC3339>      # dry-run (5-min boundary)
lfsb restore <db> --check --txid=<txid>              # dry-run (exact)
lfsb restore <db> --timestamp=<RFC3339>              # execute (forward-only append)
lfsb restore <db> --txid=<txid>                      # execute (exact)
lfsb export <db> > out.db                            # pull current tip to verify
# DELETE requires stopping the live primary first (E14a):
sudo systemctl stop litefs@<service>   # on the current primary host
lfsb delete <db>
```
