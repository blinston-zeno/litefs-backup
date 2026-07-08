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

// TestE2E_TxidRestore_SilentStaleData_Defect is a NEW finding surfaced by this
// E2E work (not in specs/e2e-fuse.md's known-defect index): once L1
// compaction has merged several individual transactions into ONE multi-txn
// LTX range (which happens routinely -- L1 ticks every 10s and merges
// whatever landed in that window), `restore --txid <N>` for a TXID N that is
// NOT itself the exact MaxTXID of some compaction-level file behaves
// inconsistently:
//
//   - if N falls strictly *inside* a merged range with no earlier preserved
//     boundary, the server correctly fails loudly (404 ENOTXID) -- see the
//     "NoEarlierBoundary_FailsLoudly" subtest below;
//   - but if N is the exact MinTXID of a merged range (or any point inside
//     it) and an EARLIER valid compaction boundary exists, RestoreToTx/
//     CalcSnapshotPlan SILENTLY restores to that earlier, OLDER boundary
//     instead -- HTTP 200, no error, and `restore --check`/`restore` both
//     *report back the originally-requested TXID* as if it had succeeded
//     exactly. The operator gets a different (older, silently wrong)
//     database state than requested, with zero indication.
//
// Root cause (server/handler.go handleGetRestoreCheck + handlePostRestore,
// store/remote_storage.go CalcSnapshotPlan, store/txn.go findTxnByMaxTXID):
// CalcSnapshotPlan's per-level filter is `p.MaxTXID <= txID`, so a merged
// file whose MaxTXID exceeds the requested txID is correctly excluded -- but
// the walk simply keeps whatever earlier file chain it already had instead
// of treating "no file's MaxTXID exactly equals txID" as a hard error. The
// non-timestamp branch of handleGetRestoreCheck also never reassigns its
// `txID` local from the resolved `path.MaxTXID` the way the timestamp branch
// does, so the reported response is doubly misleading.
//
// Reproduced 3x by hand against the real 3-service FUSE stack during this
// task (see report) before being pinned here as an automated, FUSE-free
// regression case. Marked EXPECTED-FAIL per the harden-e2e convention (see
// specs/e2e-fuse.md E18): the core assertion below is written to hold once
// Phase-4 fixes the behavior, and currently fails loudly to prove the defect
// is real, not a test bug.
func TestE2E_TxidRestore_SilentStaleData_Defect(t *testing.T) {
	lfsb := startLFSB(t)
	cluster := clusterName(t)
	c := apiClient(lfsb, cluster)
	tc := testingutil.NewClientForCluster(t, url.URL{Scheme: "http", Host: lfsb.addr}, cluster)
	ctx := context.Background()
	const db = "race.db"

	blob := testingutil.NewStatefulBlob(1, 4096)
	mustWriteTx := func(name string, sz int64) {
		t.Helper()
		r := blob.Extend(t, sz)
		if err := tc.WriteTx(ctx, name, r); err != nil {
			t.Fatalf("WriteTx(%s, size=%d): %s", name, sz, err)
		}
	}

	// Group 1: two txns (txid 1,2) written back-to-back -- these merge into
	// one L1 file "1-2" once the L1 tick fires.
	mustWriteTx(db, 4096*2) // txid 1
	posAfterGroup1 := blob.Pos()

	t.Logf("group1 written, pos=%s", posAfterGroup1)
	time.Sleep(12 * time.Second) // let L1 merge group 1 into its own file

	// Group 2: three MORE txns (txid 3,4,5) written back-to-back with no gap
	// -- these merge into ONE L1 file "3-5" (mirrors the exact shape
	// manually reproduced against app.db in the FUSE stack: "1-2" then "3-5").
	mustWriteTx(db, 4096*3) // txid 3 <- restore TARGET
	targetPos := blob.Pos() // txid 3, the boundary under test
	mustWriteTx(db, 4096*4) // txid 4
	mustWriteTx(db, 4096*5) // txid 5
	finalPos := blob.Pos()

	t.Logf("group2 written, target(txid=%s checksum=%s) final=%s", targetPos.TXID, targetPos.PostApplyChecksum, finalPos)
	time.Sleep(12 * time.Second) // let L1 merge group 2 ("3-5") into one file

	// --- Sanity: an interior point of a merged range with NO earlier
	// boundary fails loudly (this direction is correct today; kept as a
	// guard so a future fix to the other branch doesn't mask a regression
	// here). Uses a second, independent db with only one merged group. ---
	t.Run("NoEarlierBoundary_FailsLoudly", func(t *testing.T) {
		const db2 = "race-noearlier.db"
		b2 := testingutil.NewStatefulBlob(2, 4096)
		writeB2 := func(sz int64) {
			t.Helper()
			r := b2.Extend(t, sz)
			if err := tc.WriteTx(ctx, db2, r); err != nil {
				t.Fatalf("WriteTx(%s): %s", db2, err)
			}
		}
		writeB2(4096 * 1) // txid 1
		writeB2(4096 * 2) // txid 2
		writeB2(4096 * 3) // txid 3
		time.Sleep(12 * time.Second) // merges 1-3 into one file, no earlier boundary exists

		_, err := c.CheckRestoreDatabase(ctx, db2, lfsbclient.RestoreByTXID(ltx.TXID(1).String()))
		if err == nil {
			t.Fatalf("restore --check --txid 1 for a freshly-merged range with no earlier boundary unexpectedly succeeded; if this now passes, the underlying quantization bug may have changed shape -- re-triage this whole test")
		}
		t.Logf("confirmed loud failure as expected: %s", err)
	})

	// --- The actual defect: txid 3 is the MinTXID of the merged "3-5" file,
	// and an earlier boundary ("1-2") DOES exist. This should either (a)
	// restore to the CORRECT state at txid 3, or (b) fail loudly. Instead,
	// current code silently returns the state at txid 2. ---
	t.Run("SilentlyRestoresToWrongOlderState_EXPECTED_FAIL", func(t *testing.T) {
		chk, err := c.CheckRestoreDatabase(ctx, db, lfsbclient.RestoreByTXID(targetPos.TXID.String()))
		if err != nil {
			t.Fatalf("restore --check --txid %s: unexpected error %s (if this now fails loudly, the bug may be fixed -- flip this test to assert success+correctness)", targetPos.TXID, err)
		}
		if chk.TXID != targetPos.TXID {
			t.Errorf("check reported txid %s, want %s (may itself be a symptom of the same defect)", chk.TXID, targetPos.TXID)
		}

		newTX, err := c.RestoreDatabase(ctx, db, lfsbclient.RestoreByTXID(targetPos.TXID.String()))
		if err != nil {
			t.Fatalf("restore --txid %s: unexpected error %s", targetPos.TXID, err)
		}
		t.Logf("restore reported success: new pos=%s", newTX)

		after, err := c.Pos(ctx)
		if err != nil {
			t.Fatal(err)
		}
		gotChecksum := after[db].PostApplyChecksum

		if gotChecksum != targetPos.PostApplyChecksum {
			t.Errorf("DEFECT CONFIRMED: restore --txid %s silently produced checksum %s "+
				"(the state as of an EARLIER txid, from before the merged L1 range began) "+
				"instead of the requested txid's checksum %s -- restore reported success "+
				"with the wrong-but-plausible-looking database content and no error",
				targetPos.TXID, gotChecksum, targetPos.PostApplyChecksum)
		}
	})
}
