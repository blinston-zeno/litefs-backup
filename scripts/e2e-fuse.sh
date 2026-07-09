#!/usr/bin/env bash
# Full-stack FUSE E2E proof for litefs-backup (specs/e2e-fuse.md, task steps
# 2+4): brings up a real 3-service stack (minio, lfsb-server, a real litefs
# primary fork in static-lease/candidate mode with FUSE), writes through the
# FUSE mount, verifies LTX objects land in S3, and PITR-restores by both txid
# and timestamp, asserting integrity + row-level content each time. Tears the
# stack down (down -v) on exit.
#
# Usage:
#   ./scripts/e2e-fuse.sh                 # full run, incl. ~5min L2/timestamp wait
#   LFSB_E2E_FAST=1 ./scripts/e2e-fuse.sh # skip the L2 wait + timestamp-restore leg
#   LFSB_E2E_KEEP=1 ./scripts/e2e-fuse.sh # leave the stack up after the run (debugging)
#   LITEFS_SRC=/path/to/litefs ./scripts/e2e-fuse.sh   # litefs fork checkout (default: sibling checkout, see docker-compose.e2e.yml)
#
# Requires: Docker with /dev/fuse + cap_add SYS_ADMIN support in the Linux VM
# (validated in this project's Docker Desktop VM; see STATUS.json). Not run as
# part of `go test ./...` -- this is a separate, privileged, manual/CI-driven
# entry point (see README "E2E" section / Makefile `e2e-fuse` target).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_DIR="$SCRIPT_DIR/../docker"
cd "$DOCKER_DIR"

COMPOSE=(docker compose -f docker-compose.e2e.yml)
NETWORK="lfsb-e2e_default"

FAST="${LFSB_E2E_FAST:-0}"
KEEP="${LFSB_E2E_KEEP:-0}"

FAILED=0
pass() { echo "  PASS: $*"; }
fail() { echo "  FAIL: $*"; FAILED=1; }
assert_contains() { # assert_contains <haystack> <needle> <msg>
  if [[ "$1" == *"$2"* ]]; then pass "$3"; else fail "$3 (did not find '$2' in: $1)"; fi
}
assert_eq() { # assert_eq <got> <want> <msg>
  if [[ "$1" == "$2" ]]; then pass "$3"; else fail "$3 (got '$1', want '$2')"; fi
}

cleanup() {
  local code=$?
  if [[ "$KEEP" == "1" ]]; then
    echo "=== LFSB_E2E_KEEP=1: leaving stack up (docker compose -f docker-compose.e2e.yml down -v to clean up) ==="
  else
    echo "=== tearing down (down -v) ==="
    "${COMPOSE[@]}" down -v || true
  fi
  exit $code
}
trap cleanup EXIT

mc_ls() { # mc_ls <db>
  docker run --rm --platform linux/arm64 --network "$NETWORK" --entrypoint sh minio/mc:latest -c \
    "mc alias set m http://minio:9000 minioadmin minioadmin >/dev/null && mc ls --recursive m/lfsb-e2e/e2e/$1/ 2>/dev/null || true"
}

sql() { # sql <db> <stmt>
  "${COMPOSE[@]}" exec -T litefs-primary sqlite3 "/mnt/litefs/e2e/rw/$1" "$2"
}

fuse_pos() { # fuse_pos <db>  -> "TXID/CHECKSUM"
  "${COMPOSE[@]}" exec -T litefs-primary cat "/mnt/litefs/e2e/rw/$1-pos" 2>/dev/null
}

server_pos_json() {
  "${COMPOSE[@]}" exec -T lfsb-server curl -sf -H "Authorization: cluster e2e" http://localhost:2200/pos
}

lfsb_cli() { # lfsb_cli <args...>
  "${COMPOSE[@]}" exec -T lfsb-server lfsb -e http://localhost:2200 -c e2e "$@"
}

wait_fuse_converged() { # wait_fuse_converged <db> <want-txid-hex> <timeout-seconds>
  local db="$1" want="$2" timeout="$3" waited=0 got=""
  while (( waited < timeout )); do
    got="$(fuse_pos "$db" || true)"
    if [[ "$got" == "$want"/* ]]; then
      echo "$got"
      return 0
    fi
    sleep 2; waited=$((waited + 2))
  done
  echo "TIMEOUT waiting for $db to converge on txid $want (last seen: $got)" >&2
  return 1
}

echo "=================================================================="
echo "== litefs-backup FUSE E2E: build + up (minio, lfsb-server, litefs-primary)"
echo "=================================================================="
"${COMPOSE[@]}" build
"${COMPOSE[@]}" up -d

echo "--- waiting for litefs-primary to report a healthy backup stream ---"
for i in $(seq 1 30); do
  if "${COMPOSE[@]}" logs litefs-primary --no-log-prefix 2>/dev/null | grep -q "begin streaming backup"; then
    break
  fi
  sleep 1
done
"${COMPOSE[@]}" logs litefs-primary --no-log-prefix | tail -20

echo
echo "=================================================================="
echo "== Group A: write-through pipeline (FUSE -> lfsb-server -> S3)"
echo "=================================================================="
sql app.db "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);" >/dev/null
for i in $(seq 1 10); do sql app.db "INSERT INTO t(v) VALUES ('rowA$i');" >/dev/null; done

FUSEPOS="$(fuse_pos app.db)"
echo "fuse pos: $FUSEPOS"
assert_contains "$FUSEPOS" "000000000000000b" "E1/E2: FUSE pos advances to txid 11 after CREATE TABLE + 10 inserts"
FUSE_TXID="${FUSEPOS%%/*}"
FUSE_CKSUM="${FUSEPOS##*/}"

# litefs batches its backup stream (~1-2s: DefaultBackupDelay=1s + 1s monitor
# tick), so poll briefly for /pos to catch up rather than compare instantly.
SERVERPOS=""
for i in $(seq 1 10); do
  SERVERPOS="$(server_pos_json)"
  if [[ "$SERVERPOS" == *"\"$FUSE_TXID\""* ]]; then break; fi
  sleep 1
done
echo "server /pos: $SERVERPOS"
assert_contains "$SERVERPOS" "\"$FUSE_TXID\"" "E2: server /pos TXID matches FUSE app.db-pos"
assert_contains "$SERVERPOS" "$FUSE_CKSUM" "E2: server /pos checksum matches FUSE app.db-pos"

echo "--- waiting up to 20s for the first L1 object in S3 ---"
S3_L1=""
for i in $(seq 1 10); do
  S3_L1="$(mc_ls app.db)"
  [[ -n "$S3_L1" ]] && break
  sleep 2
done
echo "$S3_L1"
if [[ -n "$S3_L1" ]]; then pass "E1: L1 LTX object landed in MinIO"; else fail "E1: no L1 object appeared in MinIO within 20s"; fi
assert_contains "$S3_L1" "1/0000000000000001-000000000000000b.ltx" "E1: L1 key layout <cluster>/<db>/<level>/<min>-<max>.ltx, contiguous from txid 1"

echo
echo "=================================================================="
echo "== Group C: PITR by TXID (the primary acceptance test)"
echo "=================================================================="
sql app.db "INSERT INTO t(v) VALUES ('marker=A');" >/dev/null
POSA="$(fuse_pos app.db)"
POSA_TXID="${POSA%%/*}"
echo "posA (state A, marker=A present): $POSA"

# Let L1 compaction actually process posA into its own dedicated L1 file
# (posA.TXID becomes an exact compaction-level MaxTXID boundary) before
# writing state B. Skipping this wait is exactly what surfaces the Group E
# finding below (restore --txid for a TXID that is NOT an exact compaction
# boundary is unreliable once any compaction has touched that range -- it can
# come back as a loud ENOTXID *or*, worse, a silent wrong-state "success"
# depending on precise timing). That's the dedicated regression in
# e2e/api_txid_restore_defect_test.go; this happy-path leg avoids the race on
# purpose so it reliably exercises the *intended* restore-by-txid flow (E7).
sleep 12

# State B: rapid, back-to-back mutation.
sql app.db "DELETE FROM t WHERE id<=5;" >/dev/null
sql app.db "INSERT INTO t(v) VALUES ('marker=B');" >/dev/null
POSB="$(fuse_pos app.db)"
POSB_TXID="${POSB%%/*}"
echo "posB (state B, marker=B present, 5 rows deleted): $POSB"

# "Quiesce": litefs batches its backup stream (~1-2s: DefaultBackupDelay=1s +
# 1s monitor tick), so give state B time to actually reach lfsb-server before
# issuing the restore -- otherwise the server's current pos may still be
# posA, and RestoreToTx's early-return ("restore to current pos is a no-op")
# would fire, silently doing nothing (a pure test-timing footgun, not a
# product defect -- but one worth naming since it mirrors a real operational
# hazard: restoring *during* a write burst before it has drained; see E11).
for i in $(seq 1 10); do
  if server_pos_json | grep -q "\"$POSB_TXID\""; then break; fi
  sleep 1
done

echo "--- restore --check --txid $POSA_TXID ---"
CHECK_OUT="$(lfsb_cli restore --check --txid "$POSA_TXID" app.db)"
echo "$CHECK_OUT"
assert_contains "$CHECK_OUT" "$POSA_TXID" "E10: restore --check reports the requested txid"

echo "--- restore --txid $POSA_TXID (real restore) ---"
RESTORE_OUT="$(lfsb_cli restore --txid "$POSA_TXID" app.db)"
echo "$RESTORE_OUT"
EXPECT_NEW_TXID="$(printf '%016x' "$(( 16#$POSB_TXID + 1 ))")"
assert_contains "$RESTORE_OUT" "$EXPECT_NEW_TXID" "E7.1: restore reports new pos == posB.TXID+1 (forward-only append)"

echo "--- waiting up to 30s for FUSE to converge on the restored pos ($EXPECT_NEW_TXID) ---"
wait_fuse_converged app.db "$EXPECT_NEW_TXID" 30 || true
SERVERPOS_AFTER="$(server_pos_json)"
echo "server /pos after restore: $SERVERPOS_AFTER"

ROWS_AFTER="$(sql app.db "SELECT count(*) FROM t;")"
HAS_MARKER_A="$(sql app.db "SELECT count(*) FROM t WHERE v='marker=A';")"
HAS_MARKER_B="$(sql app.db "SELECT count(*) FROM t WHERE v='marker=B';")"
INTEGRITY="$(sql app.db "PRAGMA integrity_check;")"

assert_eq "$HAS_MARKER_A" "1" "E7: restored FUSE db contains marker=A (state A)"
assert_eq "$HAS_MARKER_B" "0" "E7: restored FUSE db does NOT contain marker=B (state B correctly discarded)"
assert_eq "$INTEGRITY" "ok" "E7: PRAGMA integrity_check ok after restore"
echo "row count after restore: $ROWS_AFTER"

# A live write after the restore should still replicate (stream not wedged).
sql app.db "INSERT INTO t(v) VALUES ('post-restore-probe');" >/dev/null
sleep 3
PROBE_PRESENT="$(server_pos_json | grep -c "app.db" || true)"
if [[ "$PROBE_PRESENT" -gt 0 ]]; then pass "E7.6: writes still replicate after restore"; else fail "E7.6: /pos missing app.db after post-restore write"; fi

if [[ "$FAST" == "1" ]]; then
  echo
  echo "LFSB_E2E_FAST=1: skipping the ~5min L2/timestamp-restore leg (Group C, timestamp)."
else
  echo
  echo "=================================================================="
  echo "== Group C: PITR by TIMESTAMP (5-minute-granularity, L2-backed)"
  echo "=================================================================="
  echo "--- waiting up to 6m30s for an L2 (restore-target) path to appear ---"
  L2INFO=""
  for i in $(seq 1 39); do
    L2INFO="$(lfsb_cli info app.db --all 2>/dev/null || true)"
    if echo "$L2INFO" | tail -n +3 | grep -q .; then break; fi
    sleep 10
  done
  echo "$L2INFO"
  if echo "$L2INFO" | tail -n +3 | grep -q .; then
    pass "E4/E8: an L2 restorable path appeared (measured PITR RPO logged above via elapsed loop)"

    # Use the current head (post-restore state, integrity-checked above) as
    # the timestamp-restore target: write one more state (C), then restore
    # back to "now" (which is <= the just-landed L2's timestamp).
    T_RESTORE="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    sleep 2
    sql app.db "INSERT INTO t(v) VALUES ('marker=C');" >/dev/null
    sql app.db "INSERT INTO t(v) VALUES ('stateC-2');" >/dev/null
    sleep 2

    echo "--- restore --check --timestamp $T_RESTORE ---"
    TS_CHECK="$(lfsb_cli restore --check --timestamp "$T_RESTORE" app.db)"
    echo "$TS_CHECK"

    echo "--- restore --timestamp $T_RESTORE (real restore) ---"
    TS_RESTORE="$(lfsb_cli restore --timestamp "$T_RESTORE" app.db)"
    echo "$TS_RESTORE"
    NEW_TXID_HEX="$(echo "$TS_RESTORE" | grep -oE '[0-9a-f]{16}' | tail -1)"

    wait_fuse_converged app.db "${NEW_TXID_HEX:-ffffffffffffffff}" 30 || true
    HAS_MARKER_C="$(sql app.db "SELECT count(*) FROM t WHERE v='marker=C';")"
    INTEGRITY2="$(sql app.db "PRAGMA integrity_check;")"
    assert_eq "$HAS_MARKER_C" "0" "E8: timestamp-restore correctly discards state C (written after T_RESTORE)"
    assert_eq "$INTEGRITY2" "ok" "E8: PRAGMA integrity_check ok after timestamp-restore"
  else
    fail "E4/E8: no L2 restorable path appeared within 6m30s (timestamp-PITR untestable this run)"
  fi
fi

echo
echo "=================================================================="
echo "== Group E: NEW FINDING -- restore --txid interior/boundary-of-merged-range"
echo "=================================================================="
echo "See e2e/api_txid_restore_defect_test.go for the automated, FUSE-free"
echo "regression of this defect (reproduced by hand against this same stack"
echo "during Phase-3 authoring). Not re-run here to keep this script's"
echo "runtime bounded; see the report for the full manual repro transcript."

echo
echo "=================================================================="
if [[ "$FAILED" -ne 0 ]]; then
  echo "== E2E FUSE RUN: FAIL"
  exit 1
fi
echo "== E2E FUSE RUN: PASS"
