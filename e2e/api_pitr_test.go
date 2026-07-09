//go:build e2e

package e2e

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	lfsbclient "github.com/stephen/litefs-backup/cmd/lfsb/cmd/client"
	"github.com/superfly/ltx"
)

// exportDB downloads the current (or just-restored) database in sqlite
// format via GET /db/snapshot?format=sqlite and writes it to outPath.
func exportDB(t testing.TB, c *lfsbclient.Client, db, outPath string) {
	t.Helper()
	rc, err := c.ExportDatabase(context.Background(), db, "sqlite")
	if err != nil {
		t.Fatalf("export %s: %s", db, err)
	}
	defer func() { _ = rc.Close() }()

	f, err := os.Create(outPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	if _, err := io.Copy(f, rc); err != nil {
		t.Fatalf("write export to %s: %s", outPath, err)
	}
}

// TestE2E_API_BackupCompactionPITR is the API-level (no FUSE) proof required
// by the task: real lfsb-server + lfsb CLI/client against real MinIO --
//   1. write a sequence of LTX txns (via the real "import" path, so each is a
//      genuine WriteTx{AppendSnapshot} through server/handler.go+store/store.go),
//   2. let L1/L2 compaction run for real (wall-clock, no mocks),
//   3. PITR-restore to an earlier TXID, then to an earlier TIMESTAMP,
//   4. assert the restored SQLite file opens, passes PRAGMA integrity_check,
//      and its row-level content equals the *historical* state -- not just a
//      checksum match.
//
// This isolates lfsb-server/store/S3 from litefs entirely (no FUSE): the
// full-stack proof that a real litefs primary feeds this same pipeline lives
// in scripts/e2e-fuse.sh (docker/docker-compose.e2e.yml).
func TestE2E_API_BackupCompactionPITR(t *testing.T) {
	lfsb := startLFSB(t)
	cluster := clusterName(t)
	c := apiClient(lfsb, cluster)
	ctx := context.Background()
	const db = "app.db"

	dir := t.TempDir()

	// --- State A: rows 1..20 + a marker row, imported as the DB's first
	// generation (txid 1, AppendSnapshot). ---
	stateA := []rowSpec{{21, "marker=A"}}
	for i := 1; i <= 20; i++ {
		stateA = append(stateA, rowSpec{i, "rowA"})
	}
	genAPath := filepath.Join(dir, "genA.db")
	makeSQLiteDB(t, genAPath, stateA)

	fA, err := os.Open(genAPath)
	if err != nil {
		t.Fatal(err)
	}
	posATXID, err := c.ImportDatabase(ctx, db, fA)
	_ = fA.Close()
	if err != nil {
		t.Fatalf("import state A: %s", err)
	}
	t.Logf("state A imported at txid %s", posATXID)

	// Force L1 compaction to actually run (10s wall-clock tick) before
	// writing state B, so state A gets its own contiguous L1 history.
	time.Sleep(12 * time.Second)

	// --- Wait for an L2 (restore-target) path to cover state A. This is the
	// real, measured PITR RPO for timestamp-based restores (spec §1: up to
	// ~5m, wall-clock aligned). Record it. ---
	rpoElapsed, found := waitForRestorablePath(t, c, db, posATXID.String(), 6*time.Minute+30*time.Second)
	if !found {
		t.Fatalf("no L2 restorable path covering state A (txid %s) appeared within 6m30s", posATXID)
	}
	t.Logf("MEASURED PITR RPO (state A commit -> first L2/restorable path): %s", rpoElapsed)

	// tRestore: strictly after state A's L2 metadata timestamp, strictly
	// before state B is written below.
	tRestore := time.Now().UTC()
	time.Sleep(1500 * time.Millisecond)

	// --- State B: delete half of A's rows, add a different marker; imported
	// as a second generation (forward-only AppendSnapshot, txid = posA+1). ---
	stateB := []rowSpec{{21, "marker=B"}}
	for i := 11; i <= 20; i++ {
		stateB = append(stateB, rowSpec{i, "rowB"})
	}
	genBPath := filepath.Join(dir, "genB.db")
	makeSQLiteDB(t, genBPath, stateB)

	fB, err := os.Open(genBPath)
	if err != nil {
		t.Fatal(err)
	}
	posBTXID, err := c.ImportDatabase(ctx, db, fB)
	_ = fB.Close()
	if err != nil {
		t.Fatalf("import state B: %s", err)
	}
	t.Logf("state B imported at txid %s", posBTXID)
	if posBTXID <= posATXID {
		t.Fatalf("expected posB (%s) > posA (%s): imports must be forward-only", posBTXID, posATXID)
	}

	assertRestoredMatchesStateA := func(t *testing.T, label, outPath string) {
		t.Helper()
		rows, ok := readSQLiteRows(t, outPath)
		if !ok {
			t.Errorf("%s: PRAGMA integrity_check did not return ok", label)
		}
		wantRows, _ := readSQLiteRows(t, genAPath)
		if len(rows) != len(wantRows) {
			t.Fatalf("%s: row count = %d, want %d (state A)", label, len(rows), len(wantRows))
		}
		for i := range rows {
			if rows[i] != wantRows[i] {
				t.Errorf("%s: row %d = %+v, want %+v (state A)", label, i, rows[i], wantRows[i])
			}
		}
		for _, r := range rows {
			if r.V == "marker=B" || r.V == "rowB" {
				t.Errorf("%s: found state-B content (%+v) after restoring to state A", label, r)
			}
		}
	}

	// ================= PITR by TXID =================
	t.Run("RestoreByTXID", func(t *testing.T) {
		before, err := c.Pos(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("/pos before restore: %+v", before)

		chk, err := c.CheckRestoreDatabase(ctx, db, lfsbclient.RestoreByTXID(posATXID.String()))
		if err != nil {
			t.Fatalf("restore --check --txid %s: %s", posATXID, err)
		}
		if chk.TXID != posATXID {
			t.Errorf("check reported txid %s, want %s", chk.TXID, posATXID)
		}

		newTX, err := c.RestoreDatabase(ctx, db, lfsbclient.RestoreByTXID(posATXID.String()))
		if err != nil {
			t.Fatalf("restore --txid %s: %s", posATXID, err)
		}
		if want := posBTXID + 1; newTX != want {
			t.Errorf("restore returned new txid %s, want %s (posB+1, forward-only append)", newTX, want)
		}

		out := filepath.Join(dir, "restored_by_txid.db")
		exportDB(t, c, db, out)
		assertRestoredMatchesStateA(t, "RestoreByTXID", out)

		// db must still be writable/consistent afterwards (posA restore
		// didn't wedge the replication chain).
		after, err := c.Pos(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if after[db].TXID != newTX {
			t.Errorf("/pos[%s].TXID = %s after restore, want %s", db, after[db].TXID, newTX)
		}
	})

	// ================= PITR by TIMESTAMP =================
	// Runs after RestoreByTXID above (current head is already state A at
	// this point); it still exercises the distinct FindTXIDByTimestamp code
	// path and independently proves tRestore resolves to state A's txid.
	t.Run("RestoreByTimestamp", func(t *testing.T) {
		chk, err := c.CheckRestoreDatabase(ctx, db, lfsbclient.RestoreByTimestamp(tRestore))
		if err != nil {
			t.Fatalf("restore --check --timestamp %s: %s", ltx.FormatTimestamp(tRestore), err)
		}
		if chk.TXID != posATXID {
			t.Errorf("timestamp check resolved txid %s, want %s (state A)", chk.TXID, posATXID)
		}
		t.Logf("timestamp restore resolves to txid=%s timestamp=%s (requested tRestore=%s)",
			chk.TXID, chk.Timestamp, tRestore)

		newTX, err := c.RestoreDatabase(ctx, db, lfsbclient.RestoreByTimestamp(tRestore))
		if err != nil {
			t.Fatalf("restore --timestamp %s: %s", ltx.FormatTimestamp(tRestore), err)
		}

		out := filepath.Join(dir, "restored_by_timestamp.db")
		exportDB(t, c, db, out)
		assertRestoredMatchesStateA(t, "RestoreByTimestamp", out)
		t.Logf("restore-by-timestamp new pos: %s", newTX)
	})
}
