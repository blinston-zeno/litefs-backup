//go:build e2e

package e2e

import (
	"context"
	"net/url"
	"testing"
	"time"

	lfsbclient "github.com/stephen/litefs-backup/cmd/lfsb/cmd/client"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/superfly/ltx"
)

// TestE2E_TxidRestore_CheckMatchesRestore pins, end to end against the real
// lfsb-server + MinIO stack, the invariant that closes the txid-restore defect
// family (F-02 silent stale data + F-21 check/restore disagreement):
//
//	`restore --check --txid N` and the real `restore --txid N` MUST agree, and
//	whenever a txid restore succeeds it MUST land on EXACTLY the requested
//	transaction's post-apply state -- never a silently older, merged-range
//	boundary.
//
// Background. L1 compaction ticks routinely and merges whatever transactions
// landed in its window into ONE multi-txn LTX range (e.g. "1-2" then "3-5"). A
// txid N that is not itself the exact MaxTXID of some compaction-level file used
// to behave two different, both-wrong ways:
//
//   - the dry-run `restore --check` planned REMOTE-ONLY (CalcSnapshotPlan), so it
//     could 404 (ENOTXID) a txid that the real `restore` would happily serve from
//     the local L0 window -- a check/restore disagreement in the safe direction
//     (F-21); and
//   - a txid strictly inside a merged range with an earlier valid boundary could
//     SILENTLY restore to that older boundary with HTTP 200 and echo the
//     requested txid back, handing the operator an older-but-plausible database
//     with no error (F-02).
//
// The fixes: CalcSnapshotPlan now requires the assembled plan to land EXACTLY on
// the requested txid (else ENOTXID), and handleGetRestoreCheck resolves the
// target LOCAL-FIRST via Store.FindRestoreTargetByTXID -- the same order
// RestoreToTx/WriteSnapshotTo use. So check and restore now make the identical
// decision, and neither can quietly substitute an older state.
//
// This test asserts that invariant directly (agreement + exactness), which is
// robust regardless of whether a given txid happens to still be held in local
// L0 or only in remote storage: either both succeed and the restored checksum is
// exact, or both fail loudly. A regression in EITHER direction fails the test.
func TestE2E_TxidRestore_CheckMatchesRestore(t *testing.T) {
	lfsb := startLFSB(t)
	cluster := clusterName(t)
	c := apiClient(lfsb, cluster)
	tc := testingutil.NewClientForCluster(t, url.URL{Scheme: "http", Host: lfsb.addr}, cluster)
	ctx := context.Background()

	// assertCheckRestoreAgree runs `restore --check --txid` and the real
	// `restore --txid` for target.TXID and asserts (1) they agree on whether the
	// txid is restorable, (2) on success the check certifies exactly the
	// requested txid, and (3) on success the restored database is EXACTLY the
	// requested txid's post-apply state (no silent older boundary). Each call
	// uses its own db, since restore mutates the database's position.
	assertCheckRestoreAgree := func(t *testing.T, db string, target ltx.Pos) {
		t.Helper()
		txidStr := target.TXID.String()

		chk, checkErr := c.CheckRestoreDatabase(ctx, db, lfsbclient.RestoreByTXID(txidStr))
		newPos, restoreErr := c.RestoreDatabase(ctx, db, lfsbclient.RestoreByTXID(txidStr))

		// (1) check and restore must reach the same verdict.
		if (checkErr == nil) != (restoreErr == nil) {
			t.Fatalf("check/restore DISAGREE for txid %s: checkErr=%v restoreErr=%v", txidStr, checkErr, restoreErr)
		}
		if checkErr != nil {
			// Both failed loudly for the same txid -- acceptable (they agree),
			// and neither silently substituted an older state.
			t.Logf("txid %s not restorable; check and restore both failed loudly (agree): check=%v restore=%v", txidStr, checkErr, restoreErr)
			return
		}

		// (2) the dry-run must certify exactly the requested txid.
		if chk.TXID != target.TXID {
			t.Errorf("restore --check certified txid %s, want %s", chk.TXID, target.TXID)
		}
		t.Logf("restore --txid %s reported success: new pos=%s", txidStr, newPos)

		// (3) the restored state must match the requested txid EXACTLY.
		after, err := c.Pos(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := after[db].PostApplyChecksum; got != target.PostApplyChecksum {
			t.Errorf("restore --txid %s produced checksum %s, want %s "+
				"(F-02 regression: silently restored to an older merged-range boundary)",
				txidStr, got, target.PostApplyChecksum)
		}
	}

	// Scenario A: txid is the MinTXID of a merged range ("3-5") AND an earlier
	// valid boundary ("1-2") exists -- the exact shape that used to silently
	// restore to the older "1-2" state (F-02).
	t.Run("InteriorOfMergedRange_WithEarlierBoundary", func(t *testing.T) {
		const db = "race.db"
		blob := testingutil.NewStatefulBlob(1, 4096)
		mustWriteTx := func(sz int64) {
			t.Helper()
			r := blob.Extend(t, sz)
			if err := tc.WriteTx(ctx, db, r); err != nil {
				t.Fatalf("WriteTx(%s, size=%d): %s", db, sz, err)
			}
		}

		// Group 1: txid 1,2 -> merges into L1 file "1-2".
		mustWriteTx(4096 * 2) // txid 1
		mustWriteTx(4096 * 2) // txid 2 (extend again so it's a distinct commit)
		time.Sleep(12 * time.Second)

		// Group 2: txid 3,4,5 -> merges into ONE L1 file "3-5". txid 3 is the
		// restore target: interior/min of the merged range, earlier boundary
		// exists.
		mustWriteTx(4096 * 3) // txid 3 <- target
		target := blob.Pos()
		mustWriteTx(4096 * 4) // txid 4
		mustWriteTx(4096 * 5) // txid 5
		t.Logf("target(txid=%s checksum=%s)", target.TXID, target.PostApplyChecksum)
		time.Sleep(12 * time.Second)

		assertCheckRestoreAgree(t, db, target)
	})

	// Scenario B: txid is the MinTXID of a merged range ("1-3") with NO earlier
	// boundary at all. Guards the other branch so a future change can't mask a
	// regression by silently substituting or by disagreeing between check and
	// restore.
	t.Run("MinTXIDOfMergedRange_NoEarlierBoundary", func(t *testing.T) {
		const db = "race-noearlier.db"
		blob := testingutil.NewStatefulBlob(2, 4096)
		mustWriteTx := func(sz int64) {
			t.Helper()
			r := blob.Extend(t, sz)
			if err := tc.WriteTx(ctx, db, r); err != nil {
				t.Fatalf("WriteTx(%s, size=%d): %s", db, sz, err)
			}
		}

		mustWriteTx(4096 * 1) // txid 1 <- target
		target := blob.Pos()
		mustWriteTx(4096 * 2)        // txid 2
		mustWriteTx(4096 * 3)        // txid 3
		time.Sleep(12 * time.Second) // merges 1-3 into one file, no earlier boundary

		assertCheckRestoreAgree(t, db, target)
	})
}
