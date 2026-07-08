package store

import (
	"context"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/db/sqliteutil"
	"github.com/superfly/ltx"
)

// skipUntilFixed is a package-local copy of testingutil.SkipUntilFixed's
// logic (see internal/testingutil/skip.go). It can't simply be imported
// here: this file is part of package "store" itself (white-box internal
// tests), and testingutil imports "store" (for FileStorageClient), which
// the Go toolchain rejects as an import cycle for in-package test files.
// Behavior is identical: skips unless LFSB_RUN_FINDINGS=1 is set.
func skipUntilFixed(tb testing.TB, id string) {
	tb.Helper()
	if os.Getenv("LFSB_RUN_FINDINGS") == "1" {
		return
	}
	tb.Skipf("known defect %s (set LFSB_RUN_FINDINGS=1 to reproduce)", id)
}

// noopStorageClient is a zero-op StorageClient. mock.StorageClient (from the
// "mock" package) would be the natural fit here, but package store's
// internal ([package store], not store_test) test binary cannot import
// "mock" since mock imports "store" itself -- Go's toolchain treats that as
// an import cycle for in-package tests. None of these white-box tests ever
// invoke RemoteClient methods (Store.Open only checks it's non-nil), so a
// trivial local stub is sufficient.
type noopStorageClient struct{}

func (noopStorageClient) Close() error                                   { return nil }
func (noopStorageClient) Clusters(ctx context.Context) ([]string, error) { return nil, nil }
func (noopStorageClient) Databases(ctx context.Context, cluster string) ([]string, error) {
	return nil, nil
}
func (noopStorageClient) Levels(ctx context.Context, cluster, database string) ([]int, error) {
	return nil, nil
}
func (noopStorageClient) Metadata(ctx context.Context, path StoragePath) (StorageMetadata, error) {
	return StorageMetadata{}, nil
}
func (noopStorageClient) OpenFile(ctx context.Context, path StoragePath) (io.ReadCloser, error) {
	return nil, os.ErrNotExist
}
func (noopStorageClient) WriteFile(ctx context.Context, path StoragePath, r io.Reader) error {
	return nil
}
func (noopStorageClient) DeleteFiles(ctx context.Context, paths []StoragePath) error { return nil }
func (noopStorageClient) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	return nil
}
func (noopStorageClient) GetObject(ctx context.Context, key string) ([]byte, error) {
	return nil, os.ErrNotExist
}
func (noopStorageClient) PutObject(ctx context.Context, key string, data []byte) error { return nil }
func (noopStorageClient) DeleteObject(ctx context.Context, key string) error           { return nil }
func (noopStorageClient) Iterator(ctx context.Context, cluster, database string, level int) (StoragePathIterator, error) {
	return NewStoragePathSliceIterator(nil), nil
}

// newInternalStore returns a minimal, opened Store suitable for white-box
// tests of unexported helpers. Its RemoteClient is a no-op stub since these
// tests never exercise compaction/remote-storage codepaths.
func newInternalStore(t *testing.T) *Store {
	t.Helper()

	s := NewStore(&lfsb.Config{Path: filepath.Join(t.TempDir(), "data")})
	s.CompactionEnabled = false
	s.RemoteClient = noopStorageClient{}
	s.Levels = []*CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
	}
	if err := s.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

// seedInternalDB creates a database row and returns its ID.
func seedInternalDB(t *testing.T, s *Store, cluster, name string) int {
	t.Helper()
	var id int
	s.WithTestTx(t, func(tx *sql.Tx) {
		db := &DB{Cluster: cluster, Name: name}
		if err := createDB(context.Background(), tx, db); err != nil {
			t.Fatalf("create db: %v", err)
		}
		id = db.ID
	})
	return id
}

// insertInternalPage inserts a raw pages row, bypassing insertPages entirely.
func insertInternalPage(t *testing.T, tx *sql.Tx, dbID int, pgno uint32, minTXID, maxTXID ltx.TXID, data []byte) {
	t.Helper()
	chk := ltx.ChecksumPage(pgno, data)
	if _, err := tx.ExecContext(context.Background(), `
		INSERT INTO pages (db_id, pgno, min_txid, max_txid, chksum, data)
		VALUES (?, ?, ?, ?, ?, ?)
	`,
		dbID, pgno, minTXID, maxTXID, sqliteutil.Checksum(chk), data,
	); err != nil {
		t.Fatalf("insert page: %v", err)
	}
}

// TestStoreEngine_Internal_FindPageAtTXID pins findPageAtTXID's behavior,
// including the documented subtlety that it only filters on min_txid <= txID
// (page.go L27-28): a compacted row whose range starts at-or-before txID is
// returned even if its true validity window (via max_txid) extends further.
// Callers are responsible for separately verifying the txn exists.
//
// Note: findPageAtTXID / findPagesChangedSinceTXID have no non-test callers
// in the module (verified by grep) -- dead code candidates for the
// hardening report.
func TestStoreEngine_Internal_FindPageAtTXID(t *testing.T) {
	s := newInternalStore(t)
	dbID := seedInternalDB(t, s, "bkt", "db")

	dataA := []byte("A")
	dataB := []byte("B")
	dataC := []byte("C")

	s.WithTestTx(t, func(tx *sql.Tx) {
		insertInternalPage(t, tx, dbID, 1, 1, 1, dataA)
		insertInternalPage(t, tx, dbID, 1, 2, 2, dataB)
		insertInternalPage(t, tx, dbID, 1, 3, 5, dataC) // compacted range
	})

	tests := []struct {
		name    string
		txID    ltx.TXID
		pgno    uint32
		want    []byte
		wantErr error
	}{
		{name: "TXID1", txID: 1, pgno: 1, want: dataA},
		{name: "TXID2", txID: 2, pgno: 1, want: dataB},
		{
			// txID 3 falls within the [3,5] compacted row's range (min_txid
			// <= 3) even though that row's *true* state as of exactly TXID
			// 3 coincides with its max_txid (5) state -- there's no way to
			// tell from this query alone whether TXID 3 itself committed
			// this data or merely falls within its retained span. The
			// caller must separately verify the txn exists.
			name: "TXID3_CompactedRangeSubtlety", txID: 3, pgno: 1, want: dataC,
		},
		{name: "UnknownTXID", txID: 1, pgno: 9, wantErr: lfsb.ErrPageNotFound},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var page *Page
			var err error
			s.WithTestTx(t, func(tx *sql.Tx) {
				page, err = findPageAtTXID(context.Background(), tx, dbID, tc.txID, tc.pgno)
			})

			if tc.wantErr != nil {
				if err != tc.wantErr {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if string(page.Data) != string(tc.want) {
				t.Fatalf("data = %q, want %q", page.Data, tc.want)
			}
		})
	}
}

// TestStoreEngine_Internal_FindPagesChangedSinceTXID pins findPagesChangedSinceTXID:
// DISTINCT pgnos with max_txid > since, sorted ascending.
func TestStoreEngine_Internal_FindPagesChangedSinceTXID(t *testing.T) {
	s := newInternalStore(t)
	dbID := seedInternalDB(t, s, "bkt", "db")

	s.WithTestTx(t, func(tx *sql.Tx) {
		insertInternalPage(t, tx, dbID, 1, 1, 1, []byte("a"))
		insertInternalPage(t, tx, dbID, 2, 2, 2, []byte("b"))
		insertInternalPage(t, tx, dbID, 3, 3, 3, []byte("c"))
		insertInternalPage(t, tx, dbID, 2, 4, 4, []byte("b2"))
	})

	tests := []struct {
		name  string
		since ltx.TXID
		want  []uint32
	}{
		{name: "Since0", since: 0, want: []uint32{1, 2, 3}},
		{name: "Since2", since: 2, want: []uint32{2, 3}},
		{name: "Since4", since: 4, want: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got []uint32
			var err error
			s.WithTestTx(t, func(tx *sql.Tx) {
				got, err = findPagesChangedSinceTXID(context.Background(), tx, dbID, tc.since)
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got = %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("got = %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// TestStoreEngine_Internal_FindMaxTxnBeforeTimestamp pins findMaxTxnBeforeTimestamp's
// strict "<" boundary and ORDER BY max_txid DESC semantics -- the latter is
// exactly what makes the C2/J3 retention timestamp-skew hazard possible: a
// txn with an older max_txid but *newer* wall-clock timestamp can still be
// preferred over one with a smaller max_txid, if a *third*, higher max_txid
// row also qualifies.
func TestStoreEngine_Internal_FindMaxTxnBeforeTimestamp(t *testing.T) {
	s := newInternalStore(t)
	dbID := seedInternalDB(t, s, "bkt", "db")

	baseTS := time.Date(2023, time.June, 15, 14, 0, 0, 0, time.UTC)

	seedTxn := func(tx *sql.Tx, minTXID, maxTXID ltx.TXID, ts time.Time) {
		txn := &Txn{
			DBID:              dbID,
			MinTXID:           minTXID,
			MaxTXID:           maxTXID,
			PageSize:          512,
			Commit:            1,
			Timestamp:         ts,
			PreApplyChecksum:  ltx.ChecksumFlag | 1,
			PostApplyChecksum: ltx.ChecksumFlag | 2,
		}
		if err := createTxn(context.Background(), tx, txn); err != nil {
			t.Fatalf("create txn: %v", err)
		}
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		seedTxn(tx, 1, 1, baseTS)
		seedTxn(tx, 2, 2, baseTS.Add(10*time.Second))
	})

	t.Run("ExactBoundaryExcluded", func(t *testing.T) {
		s.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := findMaxTxnBeforeTimestamp(context.Background(), tx, dbID, baseTS); err != lfsb.ErrTxNotAvailable {
				t.Fatalf("err = %v, want ErrTxNotAvailable", err)
			}
		})
	})

	t.Run("JustAfterFirst", func(t *testing.T) {
		s.WithTestTx(t, func(tx *sql.Tx) {
			txn, err := findMaxTxnBeforeTimestamp(context.Background(), tx, dbID, baseTS.Add(time.Millisecond))
			if err != nil {
				t.Fatal(err)
			}
			if txn.MaxTXID != 1 {
				t.Fatalf("MaxTXID = %s, want 1", txn.MaxTXID)
			}
		})
	})

	t.Run("JustAfterSecond", func(t *testing.T) {
		s.WithTestTx(t, func(tx *sql.Tx) {
			txn, err := findMaxTxnBeforeTimestamp(context.Background(), tx, dbID, baseTS.Add(11*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			if txn.MaxTXID != 2 {
				t.Fatalf("MaxTXID = %s, want 2", txn.MaxTXID)
			}
		})
	})

	t.Run("SkewedOldRowPreferredByMaxTXIDOrdering", func(t *testing.T) {
		s.WithTestTx(t, func(tx *sql.Tx) {
			seedTxn(tx, 3, 3, baseTS.Add(-1*time.Hour)) // clock went backwards
		})

		s.WithTestTx(t, func(tx *sql.Tx) {
			txn, err := findMaxTxnBeforeTimestamp(context.Background(), tx, dbID, baseTS.Add(time.Millisecond))
			if err != nil {
				t.Fatal(err)
			}
			// Txn 1 also qualifies (ts < cutoff) but txn 3 has the highest
			// max_txid among qualifying rows, so ORDER BY max_txid DESC
			// LIMIT 1 returns txn 3 instead.
			if txn.MaxTXID != 3 {
				t.Fatalf("MaxTXID = %s, want 3 (highest qualifying max_txid, not most recent wall-clock ts)", txn.MaxTXID)
			}
		})
	})
}

// TestStoreEngine_Internal_CreateTxn_OverlapGuard pins createTxn's overlap
// guard (txn.go). This branch is unreachable through WriteTx because the
// pos-contiguity check precedes createTxn, so white-box is the only way to
// cover it.
//
// The "OverlapMiddle" case ([7,8] against an existing [5,10] row) used to be
// a defect-exposing subtest (J4-OverlapMiddle): the guard's SQL only flagged
// an overlap when an *existing* row's own min_txid or max_txid fell within
// the new [min,max] window (`min_txid BETWEEN ? AND ? OR max_txid BETWEEN ?
// AND ?`), missing a new range strictly contained inside a wider existing
// range (touching neither of its boundaries). Fixed by adding a containment
// clause (`min_txid <= ? AND max_txid >= ?`) to the guard.
func TestStoreEngine_Internal_CreateTxn_OverlapGuard(t *testing.T) {
	s := newInternalStore(t)
	dbID := seedInternalDB(t, s, "bkt", "db")

	mk := func(minTXID, maxTXID ltx.TXID) *Txn {
		return &Txn{
			DBID:              dbID,
			MinTXID:           minTXID,
			MaxTXID:           maxTXID,
			PageSize:          512,
			Commit:            1,
			Timestamp:         time.Unix(0, 0).UTC(),
			PreApplyChecksum:  ltx.ChecksumFlag | 1,
			PostApplyChecksum: ltx.ChecksumFlag | 2,
		}
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		if err := createTxn(context.Background(), tx, mk(5, 10)); err != nil {
			t.Fatalf("seed [5,10]: %v", err)
		}
	})

	tests := []struct {
		name       string
		minTXID    ltx.TXID
		maxTXID    ltx.TXID
		wantErrSub string
		defect     string // non-empty: guarded RED, documents desired (not actual) behavior
	}{
		{name: "OverlapMiddle", minTXID: 7, maxTXID: 8, wantErrSub: "overlapping txid range"},
		{name: "OverlapMax", minTXID: 10, maxTXID: 12, wantErrSub: "overlapping txid range"},
		{name: "OverlapMin", minTXID: 1, maxTXID: 5, wantErrSub: "overlapping txid range"},
		{name: "AdjacentBelow", minTXID: 3, maxTXID: 4},
		{name: "AdjacentAbove", minTXID: 11, maxTXID: 12},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.defect != "" {
				skipUntilFixed(t, tc.defect)
			}

			// Each subtest runs in its own tx and rolls back so the seeded
			// [5,10] row (and prior successful subtests) doesn't interfere.
			tx, err := sqliteutil.BeginImmediate(s.db)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()

			err = createTxn(context.Background(), tx, mk(tc.minTXID, tc.maxTXID))
			if tc.wantErrSub != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErrSub) {
					t.Fatalf("err = %v, want containing %q", err, tc.wantErrSub)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// TestStoreEngine_Internal_DeleteTxnsBeforeMaxTXID_KeepsLast pins the
// keep-at-least-one guard (txn.go L190-196). The guard deletes first and
// checks after -- it is only safe because every caller (e.g.
// EnforceL0Retention) wraps the call in an enclosing transaction and rolls
// back on error. This test documents that contract explicitly.
func TestStoreEngine_Internal_DeleteTxnsBeforeMaxTXID_KeepsLast(t *testing.T) {
	s := newInternalStore(t)
	dbID := seedInternalDB(t, s, "bkt", "db")

	seedTxn := func(tx *sql.Tx, minTXID, maxTXID ltx.TXID) {
		txn := &Txn{
			DBID:              dbID,
			MinTXID:           minTXID,
			MaxTXID:           maxTXID,
			PageSize:          512,
			Commit:            1,
			Timestamp:         time.Unix(0, 0).UTC(),
			PreApplyChecksum:  ltx.ChecksumFlag | 1,
			PostApplyChecksum: ltx.ChecksumFlag | 2,
		}
		if err := createTxn(context.Background(), tx, txn); err != nil {
			t.Fatalf("create txn: %v", err)
		}
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		seedTxn(tx, 1, 1)
		seedTxn(tx, 2, 2)
		seedTxn(tx, 3, 3)
	})

	countTxns := func() int {
		var n int
		s.WithTestTx(t, func(tx *sql.Tx) {
			if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM txns WHERE db_id = ?`, dbID).Scan(&n); err != nil {
				t.Fatal(err)
			}
		})
		return n
	}

	// Delete before 3: rows [1,1] and [2,2] should go, [3,3] survives.
	s.WithTestTx(t, func(tx *sql.Tx) {
		if err := deleteTxnsBeforeMaxTXID(context.Background(), tx, dbID, 3); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	if got, want := countTxns(), 1; got != want {
		t.Fatalf("count after delete before 3 = %d, want %d", got, want)
	}

	// Delete before 99 would delete everything -- expect the guard to
	// error. Run it in a standalone tx that we roll back ourselves (mirrors
	// the enclosing-tx contract every real caller relies on) and confirm
	// the row is still present afterward.
	tx, err := sqliteutil.BeginImmediate(s.db)
	if err != nil {
		t.Fatal(err)
	}
	err = deleteTxnsBeforeMaxTXID(context.Background(), tx, dbID, 99)
	if err == nil || !strings.Contains(err.Error(), "cannot delete all txns") {
		_ = tx.Rollback()
		t.Fatalf("err = %v, want containing %q", err, "cannot delete all txns")
	}
	_ = tx.Rollback()

	if got, want := countTxns(), 1; got != want {
		t.Fatalf("count after rolled-back delete-all attempt = %d, want %d (rollback should have restored it)", got, want)
	}
}

// TestStoreEngine_Internal_IncreaseHWM_Monotonic pins increaseHWM's
// monotonic (only-increase) semantics.
func TestStoreEngine_Internal_IncreaseHWM_Monotonic(t *testing.T) {
	s := newInternalStore(t)
	dbID := seedInternalDB(t, s, "bkt", "db")

	getHWM := func() ltx.TXID {
		var db *DB
		var err error
		s.WithTestTx(t, func(tx *sql.Tx) {
			db, err = findDB(context.Background(), tx, dbID)
		})
		if err != nil {
			t.Fatal(err)
		}
		return db.HWM
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		if err := increaseHWM(context.Background(), tx, dbID, 5); err != nil {
			t.Fatal(err)
		}
	})
	if got, want := getHWM(), ltx.TXID(5); got != want {
		t.Fatalf("HWM = %s, want %s", got, want)
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		if err := increaseHWM(context.Background(), tx, dbID, 3); err != nil {
			t.Fatal(err)
		}
	})
	if got, want := getHWM(), ltx.TXID(5); got != want {
		t.Fatalf("HWM after lower value = %s, want %s (must not decrease)", got, want)
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		if err := increaseHWM(context.Background(), tx, dbID, 7); err != nil {
			t.Fatal(err)
		}
	})
	if got, want := getHWM(), ltx.TXID(7); got != want {
		t.Fatalf("HWM after higher value = %s, want %s", got, want)
	}
}

// TestStoreEngine_Internal_CompactPagesBefore pins compactPagesBefore: for
// pgnos with more than one retained row whose min_txid <= txID, all but the
// newest (highest max_txid) row is deleted; singleton rows are spared by the
// HAVING COUNT(*) > 1 clause; rows starting after txID are left untouched.
func TestStoreEngine_Internal_CompactPagesBefore(t *testing.T) {
	s := newInternalStore(t)
	dbID := seedInternalDB(t, s, "bkt", "db")

	s.WithTestTx(t, func(tx *sql.Tx) {
		insertInternalPage(t, tx, dbID, 1, 1, 1, []byte("a1"))
		insertInternalPage(t, tx, dbID, 1, 2, 2, []byte("a2"))
		insertInternalPage(t, tx, dbID, 1, 3, 3, []byte("a3"))
		insertInternalPage(t, tx, dbID, 2, 1, 1, []byte("b1")) // singleton
	})

	countPagesForPgno := func(pgno uint32) int {
		var n int
		s.WithTestTx(t, func(tx *sql.Tx) {
			if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM pages WHERE db_id = ? AND pgno = ?`, dbID, pgno).Scan(&n); err != nil {
				t.Fatal(err)
			}
		})
		return n
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		if err := compactPagesBefore(context.Background(), tx, dbID, 3); err != nil {
			t.Fatal(err)
		}
	})

	if got, want := countPagesForPgno(1), 1; got != want {
		t.Fatalf("pgno 1 rows = %d, want %d (only newest retained)", got, want)
	}
	if got, want := countPagesForPgno(2), 1; got != want {
		t.Fatalf("pgno 2 (singleton) rows = %d, want %d (spared)", got, want)
	}

	// A pgno whose only row starts after txID is left untouched even though
	// it would otherwise look like a compaction candidate once more rows
	// accumulate.
	s.WithTestTx(t, func(tx *sql.Tx) {
		insertInternalPage(t, tx, dbID, 3, 5, 5, []byte("c5"))
	})
	s.WithTestTx(t, func(tx *sql.Tx) {
		if err := compactPagesBefore(context.Background(), tx, dbID, 3); err != nil {
			t.Fatal(err)
		}
	})
	if got, want := countPagesForPgno(3), 1; got != want {
		t.Fatalf("pgno 3 rows = %d, want %d (min_txid > txID, untouched)", got, want)
	}
}
