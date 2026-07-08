package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
	"golang.org/x/sync/errgroup"
)

// -----------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------

// newRetentionStore returns an instance of Store with a caller-supplied set
// of compaction levels and the directory backing remote storage (so tests
// can touchRemote() individual objects). The store is not yet Open()'d;
// callers open it explicitly (some need to set CompactionEnabled/SnapshotInterval
// first, per Group G).
func newRetentionStore(tb testing.TB, levels []*store.CompactionLevel) (s *store.Store, remoteDir string) {
	tb.Helper()
	remoteDir = tb.TempDir()
	s = store.NewStore(&lfsb.Config{Path: filepath.Join(tb.TempDir(), "data")})
	s.CompactionEnabled = false
	s.RemoteClient = NewFileStorageClient(remoteDir)
	s.Levels = levels
	return s, remoteDir
}

// mustOpen opens s, failing the test on error. Small local convenience so
// every case doesn't have to repeat the same three lines.
func mustOpen(tb testing.TB, s *store.Store) {
	tb.Helper()
	if err := s.Open(context.Background()); err != nil {
		tb.Fatal(err)
	}
}

// touchRemote sets the mtime (= CreatedAt for FileStorageClient) of a stored object.
func touchRemote(tb testing.TB, remoteDir string, p store.StoragePath, mtime time.Time) {
	tb.Helper()
	filename, err := store.FormatStoragePath(p, os.PathSeparator)
	if err != nil {
		tb.Fatal(err)
	}
	full := filepath.Join(remoteDir, filename)
	if err := os.Chtimes(full, mtime, mtime); err != nil {
		tb.Fatal(err)
	}
}

// putRemote writes raw bytes as an object at path (level>=1 skips LTX
// verification, so junk bytes are fine for pure retention/GC cases; real LTX
// is required when the file will later be read by a compactor).
func putRemote(tb testing.TB, c store.StorageClient, p store.StoragePath, b []byte) {
	tb.Helper()
	if err := c.WriteFile(context.Background(), p, bytes.NewReader(b)); err != nil {
		tb.Fatal(err)
	}
}

// levelPaths lists a level, sorted, via FindStoragePaths with a nil filter.
func levelPaths(tb testing.TB, c store.StorageClient, cluster, db string, level int) []store.StoragePath {
	tb.Helper()
	paths, err := store.FindStoragePaths(context.Background(), c, cluster, db, level, nil)
	if err != nil {
		tb.Fatal(err)
	}
	return paths
}

// rangeStr formats a TXID range the same way FormatLTXFilename does, minus
// the ".ltx" extension (e.g. "0000000000000001-0000000000000003").
func rangeStr(min, max ltx.TXID) string {
	return strings.TrimSuffix(lfsb.FormatLTXFilename(min, max), ".ltx")
}

// assertLevel asserts the exact "min-max" ranges present on a level.
func assertLevel(tb testing.TB, c store.StorageClient, cluster, db string, level int, want []string) {
	tb.Helper()
	paths := levelPaths(tb, c, cluster, db, level)
	got := make([]string, len(paths))
	for i, p := range paths {
		got[i] = rangeStr(p.MinTXID, p.MaxTXID)
	}
	if !reflect.DeepEqual(got, want) {
		tb.Fatalf("level %d = %v, want %v", level, got, want)
	}
}

// assertContiguous asserts that, for i>0, paths[i].MinTXID == paths[i-1].MaxTXID+1.
func assertContiguous(tb testing.TB, paths []store.StoragePath) {
	tb.Helper()
	for i := 1; i < len(paths); i++ {
		if paths[i].MinTXID != paths[i-1].MaxTXID+1 {
			tb.Fatalf("non-contiguous paths at index %d: %s -> %s", i, paths[i-1], paths[i])
		}
	}
}

// compactionRequests returns the pending compaction_requests rows for a
// cluster/db as level -> idempotency_key.
func compactionRequests(tb testing.TB, s *store.Store, cluster, db string) map[int]int {
	tb.Helper()
	m := make(map[int]int)
	s.WithTestTx(tb, func(tx *sql.Tx) {
		rows, err := tx.Query(`
			SELECT level, idempotency_key
			FROM compaction_requests cr
			JOIN databases d ON cr.db_id = d.id
			WHERE d.cluster = ? AND d.name = ?
		`, cluster, db)
		if err != nil {
			tb.Fatal(err)
		}
		defer func() { _ = rows.Close() }()

		for rows.Next() {
			var level, key int
			if err := rows.Scan(&level, &key); err != nil {
				tb.Fatal(err)
			}
			m[level] = key
		}
		if err := rows.Err(); err != nil {
			tb.Fatal(err)
		}
	})
	return m
}

// localTxnAvailable is true iff WriteLocalSnapshotTo(txid) succeeds; false if
// it fails with ENOTXID; any other error is fatal.
func localTxnAvailable(tb testing.TB, s *store.Store, cluster, db string, txid ltx.TXID) bool {
	tb.Helper()
	var buf bytes.Buffer
	err := s.WriteLocalSnapshotTo(context.Background(), cluster, db, txid, &buf)
	if err == nil {
		return true
	}
	if errors.Is(err, lfsb.ErrTxNotAvailable) {
		return false
	}
	tb.Fatalf("unexpected error: %v", err)
	return false
}

// waitFor polls fn every 25ms until true or deadline; fails the test on timeout.
func waitFor(tb testing.TB, timeout time.Duration, msg string, fn func() bool) {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			tb.Fatalf("timeout waiting for: %s", msg)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// retentionHookClient delegates to an inner StorageClient but lets a test override
// individual methods.
type retentionHookClient struct {
	store.StorageClient
	writeFile   func(ctx context.Context, p store.StoragePath, r io.Reader) error
	deleteFiles func(ctx context.Context, paths []store.StoragePath) error
}

func (h *retentionHookClient) WriteFile(ctx context.Context, p store.StoragePath, r io.Reader) error {
	if h.writeFile != nil {
		return h.writeFile(ctx, p, r)
	}
	return h.StorageClient.WriteFile(ctx, p, r)
}

func (h *retentionHookClient) DeleteFiles(ctx context.Context, paths []store.StoragePath) error {
	if h.deleteFiles != nil {
		return h.deleteFiles(ctx, paths)
	}
	return h.StorageClient.DeleteFiles(ctx, paths)
}

// writeBlobTx extends blob to n pages (512B page size) and writes the
// resulting single-tx LTX file, overriding the txn timestamp when ts is
// non-zero. This is the injection point for L0-retention aging; no sleeps.
func writeBlobTx(tb testing.TB, s *store.Store, cluster, db string, blob *testingutil.StatefulBlob, n int, ts time.Time) ltx.Pos {
	tb.Helper()
	r := blob.Extend(tb, int64(n)*512)
	pos, err := s.WriteTx(context.Background(), cluster, db, r, &store.WriteTxOptions{Timestamp: ts})
	if err != nil {
		tb.Fatal(err)
	}
	return pos
}

// checksumTracker replicates the rolling post-apply-checksum math performed
// by insertPages (store/page.go) so tests can compute the correct trailer
// checksum for hand-built ltx.FileSpec page rewrites, rather than hard-coding
// hex constants.
type checksumTracker struct{ cur ltx.Checksum }

// write records a brand new page (no previous version to remove).
func (c *checksumTracker) write(pgno uint32, data []byte) {
	c.cur = ltx.ChecksumFlag | (c.cur ^ ltx.ChecksumPage(pgno, data))
}

// rewrite records a page replacing a previous version (removes the old
// page's contribution before adding the new one).
func (c *checksumTracker) rewrite(pgno uint32, oldData, newData []byte) {
	c.cur = ltx.ChecksumFlag | (c.cur ^ ltx.ChecksumPage(pgno, oldData))
	c.write(pgno, newData)
}

// -----------------------------------------------------------------------
// Group A - schedule math (pure functions, no store Open)
// -----------------------------------------------------------------------

func TestCompactionLevel_NextCompactionAt(t *testing.T) {
	tests := []struct {
		name     string
		interval time.Duration
		now      time.Time
		want     time.Time
	}{
		{
			name:     "MidInterval",
			interval: 10 * time.Second,
			now:      time.Date(2026, 7, 7, 12, 0, 7, 0, time.UTC),
			want:     time.Date(2026, 7, 7, 12, 0, 10, 0, time.UTC),
		},
		{
			name:     "ExactBoundary",
			interval: 10 * time.Second,
			now:      time.Date(2026, 7, 7, 12, 0, 10, 0, time.UTC),
			want:     time.Date(2026, 7, 7, 12, 0, 20, 0, time.UTC),
		},
		{
			name:     "SubSecond",
			interval: 100 * time.Millisecond,
			now:      time.Date(2026, 7, 7, 12, 0, 0, 30_000_000, time.UTC),
			want:     time.Date(2026, 7, 7, 12, 0, 0, 100_000_000, time.UTC),
		},
		{
			name:     "FiveMinutes",
			interval: 5 * time.Minute,
			now:      time.Date(2026, 7, 7, 12, 3, 0, 0, time.UTC),
			want:     time.Date(2026, 7, 7, 12, 5, 0, 0, time.UTC),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lvl := &store.CompactionLevel{Level: 1, Interval: tt.interval}
			if got := lvl.NextCompactionAt(tt.now); !got.Equal(tt.want) {
				t.Fatalf("got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestStore_NextCompactionAt(t *testing.T) {
	t.Run("Level1", func(t *testing.T) {
		s := newStore(t, t.TempDir())
		fixed := time.Date(2026, 7, 7, 12, 0, 7, 0, time.UTC)
		s.Now = func() time.Time { return fixed }
		want := time.Date(2026, 7, 7, 12, 1, 0, 0, time.UTC)
		if got := s.NextCompactionAt(1); !got.Equal(want) {
			t.Fatalf("got %s, want %s", got, want)
		}
	})

	t.Run("Snapshot24h", func(t *testing.T) {
		s := newStore(t, t.TempDir())
		s.SnapshotInterval = 24 * time.Hour
		fixed := time.Date(2026, 7, 7, 13, 45, 0, 0, time.UTC)
		s.Now = func() time.Time { return fixed }
		want := time.Date(2026, 7, 8, 0, 0, 0, 0, time.UTC)
		if got := s.NextCompactionAt(lfsb.CompactionLevelSnapshot); !got.Equal(want) {
			t.Fatalf("got %s, want %s", got, want)
		}
	})

	t.Run("SnapshotShort", func(t *testing.T) {
		s := newStore(t, t.TempDir())
		s.SnapshotInterval = 1 * time.Hour
		fixed := time.Date(2026, 7, 7, 13, 45, 0, 0, time.UTC)
		s.Now = func() time.Time { return fixed }
		want := time.Date(2026, 7, 7, 14, 0, 0, 0, time.UTC)
		if got := s.NextCompactionAt(lfsb.CompactionLevelSnapshot); !got.Equal(want) {
			t.Fatalf("got %s, want %s", got, want)
		}
	})
}

// -----------------------------------------------------------------------
// Group B - EnforceRemoteRetention (unit; direct calls)
// -----------------------------------------------------------------------

func TestStore_EnforceRemoteRetention(t *testing.T) {
	newLevels := func(retention time.Duration) []*store.CompactionLevel {
		return []*store.CompactionLevel{
			{Level: 0},
			{Level: 1, Interval: time.Minute, Retention: retention},
			{Level: 2, Interval: 10 * time.Minute},
			{Level: 3, Interval: 20 * time.Minute},
		}
	}

	ranges := [][2]ltx.TXID{{1, 2}, {3, 4}, {5, 6}, {7, 8}, {9, 10}}

	seed := func(tb testing.TB, s *store.Store, remoteDir string, mtimes []time.Time) {
		tb.Helper()
		for i, r := range ranges {
			p := store.NewStoragePath("bkt", "db", 1, r[0], r[1])
			putRemote(tb, s.RemoteClient, p, []byte("junk"))
			touchRemote(tb, remoteDir, p, mtimes[i])
		}
	}

	t.Run("DeletesAgedPrefix", func(t *testing.T) {
		s, remoteDir := newRetentionStore(t, newLevels(time.Hour))
		mustOpen(t, s)
		now := time.Now()
		aged := now.Add(-2 * time.Hour)
		seed(t, s, remoteDir, []time.Time{aged, aged, aged, now, now})

		if err := s.EnforceRemoteRetention(context.Background(), "bkt", "db", 1, ltx.TXID(9)); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(7, 8), rangeStr(9, 10)})
		assertContiguous(t, levelPaths(t, s.RemoteClient, "bkt", "db", 1))
	})

	t.Run("StopsAtFirstRetainedNoGap", func(t *testing.T) {
		s, remoteDir := newRetentionStore(t, newLevels(time.Hour))
		mustOpen(t, s)
		now := time.Now()
		aged := now.Add(-2 * time.Hour)
		seed(t, s, remoteDir, []time.Time{aged, now, aged, aged, now})

		if err := s.EnforceRemoteRetention(context.Background(), "bkt", "db", 1, ltx.TXID(9)); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(3, 4), rangeStr(5, 6), rangeStr(7, 8), rangeStr(9, 10)})
	})

	t.Run("MaxTXIDBoundary", func(t *testing.T) {
		s, remoteDir := newRetentionStore(t, newLevels(time.Hour))
		mustOpen(t, s)
		aged := time.Now().Add(-2 * time.Hour)
		seed(t, s, remoteDir, []time.Time{aged, aged, aged, aged, aged})

		if err := s.EnforceRemoteRetention(context.Background(), "bkt", "db", 1, ltx.TXID(5)); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(5, 6), rangeStr(7, 8), rangeStr(9, 10)})
	})

	t.Run("ZeroRetentionDeletesAllCandidates", func(t *testing.T) {
		s, remoteDir := newRetentionStore(t, newLevels(0))
		mustOpen(t, s)
		now := time.Now()
		seed(t, s, remoteDir, []time.Time{now, now, now, now, now})

		if err := s.EnforceRemoteRetention(context.Background(), "bkt", "db", 1, ltx.TXID(9)); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(9, 10)})
	})

	t.Run("NoCandidates_NoDeleteCall", func(t *testing.T) {
		s, remoteDir := newRetentionStore(t, newLevels(time.Hour))
		mustOpen(t, s)
		aged := time.Now().Add(-2 * time.Hour)
		seed(t, s, remoteDir, []time.Time{aged, aged, aged, aged, aged})

		var calls int
		inner := s.RemoteClient
		s.RemoteClient = &retentionHookClient{StorageClient: inner, deleteFiles: func(ctx context.Context, paths []store.StoragePath) error {
			calls++
			return inner.DeleteFiles(ctx, paths)
		}}

		if err := s.EnforceRemoteRetention(context.Background(), "bkt", "db", 1, ltx.TXID(1)); err != nil {
			t.Fatal(err)
		}
		if calls != 0 {
			t.Fatalf("calls = %d, want 0", calls)
		}
	})

	t.Run("DeleteErrorPropagates", func(t *testing.T) {
		s, remoteDir := newRetentionStore(t, newLevels(time.Hour))
		mustOpen(t, s)
		aged := time.Now().Add(-2 * time.Hour)
		seed(t, s, remoteDir, []time.Time{aged, aged, aged, aged, aged})

		s.RemoteClient = &retentionHookClient{StorageClient: s.RemoteClient, deleteFiles: func(ctx context.Context, paths []store.StoragePath) error {
			return errors.New("boom")
		}}

		err := s.EnforceRemoteRetention(context.Background(), "bkt", "db", 1, ltx.TXID(9))
		if err == nil || !strings.Contains(err.Error(), "delete files:") || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("UsesInjectedClock", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "DEF-4: EnforceRemoteRetention computes its retention window from time.Now() instead of s.Now(), so it cannot be driven by the injected clock")
		s, remoteDir := newRetentionStore(t, newLevels(time.Hour))
		mustOpen(t, s)
		now := time.Now()
		seed(t, s, remoteDir, []time.Time{now, now, now, now, now})
		s.Now = func() time.Time { return time.Now().Add(3 * time.Hour) }

		if err := s.EnforceRemoteRetention(context.Background(), "bkt", "db", 1, ltx.TXID(9)); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(9, 10)})
	})

	t.Run("StraddlingFileFailsSafe", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "DEF-5: EnforceRemoteRetention's candidate filter (MinTXID<maxTXID) deletes a file whose range straddles maxTXID instead of failing safe, creating a gap")
		s, remoteDir := newRetentionStore(t, newLevels(time.Hour))
		mustOpen(t, s)
		aged := time.Now().Add(-2 * time.Hour)

		p1 := store.NewStoragePath("bkt", "db", 1, 1, 3)
		p2 := store.NewStoragePath("bkt", "db", 1, 4, 7)
		p3 := store.NewStoragePath("bkt", "db", 1, 8, 9)
		for _, p := range []store.StoragePath{p1, p2, p3} {
			putRemote(t, s.RemoteClient, p, []byte("junk"))
			touchRemote(t, remoteDir, p, aged)
		}

		if err := s.EnforceRemoteRetention(context.Background(), "bkt", "db", 1, ltx.TXID(7)); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(4, 7), rangeStr(8, 9)})
	})
}

// -----------------------------------------------------------------------
// Group C - EnforceL0Retention (unit; via WithTestTx)
// -----------------------------------------------------------------------

func TestStore_EnforceL0Retention(t *testing.T) {
	setup := func(tb testing.TB) (s *store.Store, db *store.DB, now time.Time, pos3 ltx.Pos) {
		tb.Helper()
		s = newOpenStore(tb, tb.TempDir())
		now = time.Now().UTC()
		blob := testingutil.NewStatefulBlob(0, 512)
		writeBlobTx(tb, s, "bkt", "db", blob, 1, now.Add(-2*time.Hour))
		writeBlobTx(tb, s, "bkt", "db", blob, 2, now.Add(-30*time.Minute))
		pos3 = writeBlobTx(tb, s, "bkt", "db", blob, 3, now.Add(-1*time.Minute))

		var err error
		db, err = s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			tb.Fatal(err)
		}
		return s, db, now, pos3
	}

	t.Run("NoTxnBeforeWindow", func(t *testing.T) {
		s, db, now, _ := setup(t)
		var err error
		s.WithTestTx(t, func(tx *sql.Tx) {
			err = s.EnforceL0Retention(context.Background(), tx, db, 3, now.Add(-3*time.Hour))
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, txid := range []ltx.TXID{1, 2, 3} {
			if !localTxnAvailable(t, s, "bkt", "db", txid) {
				t.Fatalf("txid %d should still be locally available", txid)
			}
		}
		var n int
		s.WithTestTx(t, func(tx *sql.Tx) {
			if err := tx.QueryRow(`SELECT COUNT(*) FROM txns`).Scan(&n); err != nil {
				t.Fatal(err)
			}
		})
		if n != 3 {
			t.Fatalf("txns = %d, want 3", n)
		}
	})

	t.Run("BoundaryNotYetCompacted", func(t *testing.T) {
		s, db, now, _ := setup(t)
		var err error
		s.WithTestTx(t, func(tx *sql.Tx) {
			err = s.EnforceL0Retention(context.Background(), tx, db, 0, now.Add(-1*time.Hour))
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, txid := range []ltx.TXID{1, 2, 3} {
			if !localTxnAvailable(t, s, "bkt", "db", txid) {
				t.Fatalf("txid %d should still be locally available", txid)
			}
		}
	})

	t.Run("InWindowTxnsSurvive", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "DEF-1: EnforceL0Retention deletes all txns before the L1-compacted maxTXID rather than before the retention-window boundary txn, wiping local txns still inside the retention window")
		s, db, now, _ := setup(t)
		var err error
		s.WithTestTx(t, func(tx *sql.Tx) {
			err = s.EnforceL0Retention(context.Background(), tx, db, 3, now.Add(-1*time.Hour))
		})
		if err != nil {
			t.Fatal(err)
		}
		if !localTxnAvailable(t, s, "bkt", "db", 2) {
			t.Fatal("txid 2 (30m old, inside the 1h retention window) should remain locally restorable")
		}
	})

	t.Run("OldTxnsDeletedLatestIntact", func(t *testing.T) {
		s, db, now, pos3 := setup(t)
		var err error
		s.WithTestTx(t, func(tx *sql.Tx) {
			err = s.EnforceL0Retention(context.Background(), tx, db, 3, now.Add(-1*time.Hour))
		})
		if err != nil {
			t.Fatal(err)
		}
		if localTxnAvailable(t, s, "bkt", "db", 1) {
			t.Fatal("txid 1 (2h old) should have been deleted")
		}
		if !localTxnAvailable(t, s, "bkt", "db", 3) {
			t.Fatal("txid 3 (latest) should remain")
		}

		var buf bytes.Buffer
		if err := s.WriteLocalSnapshotTo(context.Background(), "bkt", "db", 3, &buf); err != nil {
			t.Fatal(err)
		}
		dec := ltx.NewDecoder(&buf)
		if err := dec.Verify(); err != nil {
			t.Fatal(err)
		}
		if dec.Trailer().PostApplyChecksum != pos3.PostApplyChecksum {
			t.Fatalf("checksum = %016x, want %016x", dec.Trailer().PostApplyChecksum, pos3.PostApplyChecksum)
		}
	})

	t.Run("CannotDeleteAllTxnsGuard", func(t *testing.T) {
		s, db, now, _ := setup(t)
		var err error
		s.WithTestTx(t, func(tx *sql.Tx) {
			err = s.EnforceL0Retention(context.Background(), tx, db, 99, now.Add(-1*time.Minute))
		})
		if err == nil || !strings.Contains(err.Error(), "cannot delete all txns") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("PageVersionsCompacted", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		now := time.Now().UTC()
		page := func(b byte) []byte { return bytes.Repeat([]byte{b}, 512) }

		p1 := page('1')
		p2v1 := page('2')
		p2v2 := page('3')
		p2v3 := page('4')

		var cs checksumTracker
		cs.write(1, p1)
		cs.write(2, p2v1)
		tx1Checksum := cs.cur

		if _, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header: ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 1, MaxTXID: 1},
			Pages: []ltx.PageSpec{
				{Header: ltx.PageHeader{Pgno: 1}, Data: p1},
				{Header: ltx.PageHeader{Pgno: 2}, Data: p2v1},
			},
			Trailer: ltx.Trailer{PostApplyChecksum: tx1Checksum},
		}), &store.WriteTxOptions{Timestamp: now.Add(-2 * time.Hour)}); err != nil {
			t.Fatal(err)
		}

		cs.rewrite(2, p2v1, p2v2)
		tx2Checksum := cs.cur
		if _, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header: ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: tx1Checksum},
			Pages: []ltx.PageSpec{
				{Header: ltx.PageHeader{Pgno: 2}, Data: p2v2},
			},
			Trailer: ltx.Trailer{PostApplyChecksum: tx2Checksum},
		}), &store.WriteTxOptions{Timestamp: now.Add(-90 * time.Minute)}); err != nil {
			t.Fatal(err)
		}

		cs.rewrite(2, p2v2, p2v3)
		tx3Checksum := cs.cur
		if _, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header: ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 3, MaxTXID: 3, PreApplyChecksum: tx2Checksum},
			Pages: []ltx.PageSpec{
				{Header: ltx.PageHeader{Pgno: 2}, Data: p2v3},
			},
			Trailer: ltx.Trailer{PostApplyChecksum: tx3Checksum},
		}), &store.WriteTxOptions{Timestamp: now.Add(-1 * time.Minute)}); err != nil {
			t.Fatal(err)
		}

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}

		s.WithTestTx(t, func(tx *sql.Tx) {
			if err := s.EnforceL0Retention(context.Background(), tx, db, 3, now.Add(-1*time.Hour)); err != nil {
				t.Fatal(err)
			}

			var count int
			var maxTXID ltx.TXID
			if err := tx.QueryRow(`SELECT COUNT(*), MAX(max_txid) FROM pages WHERE db_id = ? AND pgno = 2`, db.ID).Scan(&count, &maxTXID); err != nil {
				t.Fatal(err)
			}
			if count != 1 {
				t.Fatalf("pages(pgno=2) count = %d, want 1", count)
			}
			if maxTXID != 3 {
				t.Fatalf("pages(pgno=2) max_txid = %s, want 3", maxTXID)
			}
		})

		var buf bytes.Buffer
		if err := s.WriteLocalSnapshotTo(context.Background(), "bkt", "db", 3, &buf); err != nil {
			t.Fatal(err)
		}
		if err := ltx.NewDecoder(&buf).Verify(); err != nil {
			t.Fatal(err)
		}
	})
}

// -----------------------------------------------------------------------
// Group D - L1 compaction, HWM advance, request chaining
// -----------------------------------------------------------------------

func TestStore_L1Compaction(t *testing.T) {
	t.Run("HWMAdvances", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 3, time.Time{})

		if err := s.ProcessCompactions(context.Background(), 1); err != nil {
			t.Fatal(err)
		}

		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(1, 3)})

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.HWM != 3 {
			t.Fatalf("HWM = %s, want 3", db.HWM)
		}

		reqs := compactionRequests(t, s, "bkt", "db")
		if _, ok := reqs[1]; ok {
			t.Fatal("expected no level-1 request")
		}
		if _, ok := reqs[2]; !ok {
			t.Fatal("expected level-2 request (chained)")
		}
	})

	t.Run("NoNewData_HWMStable", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 3, time.Time{})

		if err := s.ProcessCompactions(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(1, 3)})

		if err := s.ProcessCompactions(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(1, 3)})

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.HWM != 3 {
			t.Fatalf("HWM = %s, want 3", db.HWM)
		}
		if _, ok := compactionRequests(t, s, "bkt", "db")[1]; ok {
			t.Fatal("expected no level-1 request")
		}
	})

	t.Run("HWMMonotonicAcrossRestore", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 3, time.Time{})
		if err := s.ProcessCompactions(context.Background(), 1); err != nil {
			t.Fatal(err)
		}

		newTXID, err := s.RestoreToTx(context.Background(), "bkt", "db", 2)
		if err != nil {
			t.Fatal(err)
		}
		if newTXID != 4 {
			t.Fatalf("newTXID = %s, want 4", newTXID)
		}

		if err := s.ProcessCompactions(context.Background(), 1); err != nil {
			t.Fatal(err)
		}

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.HWM != 4 {
			t.Fatalf("HWM = %s, want 4", db.HWM)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(1, 3), rangeStr(4, 4)})
		assertContiguous(t, levelPaths(t, s.RemoteClient, "bkt", "db", 1))
	})

	t.Run("L1ChainContiguity", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		for i := 1; i <= 5; i++ {
			writeBlobTx(t, s, "bkt", "db", blob, i, time.Time{})
			if err := s.ProcessCompactions(context.Background(), 1); err != nil {
				t.Fatal(err)
			}
		}

		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{
			rangeStr(1, 1), rangeStr(2, 2), rangeStr(3, 3), rangeStr(4, 4), rangeStr(5, 5),
		})
		assertContiguous(t, levelPaths(t, s.RemoteClient, "bkt", "db", 1))

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.HWM != 5 {
			t.Fatalf("HWM = %s, want 5", db.HWM)
		}
	})

	t.Run("ENOCOMPACTIONWithPendingRequest", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		ctx := context.Background()
		blob := testingutil.NewStatefulBlob(0, 512)

		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		if err := s.ProcessCompactions(ctx, 1); err != nil {
			t.Fatal(err)
		}

		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
		s.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", 1); err != nil {
				t.Fatal(err)
			}
		})

		if err := s.ProcessCompactions(ctx, 1); err != nil {
			t.Fatal(err)
		}

		if _, ok := compactionRequests(t, s, "bkt", "db")[1]; ok {
			t.Fatal("expected stale level-1 request to be consumed via ENOCOMPACTION")
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(1, 1), rangeStr(2, 2)})
	})
}

// -----------------------------------------------------------------------
// Group E - L2+ compaction, EPARTIALCOMPACTION, request lifecycle
// -----------------------------------------------------------------------

func TestStore_L2Compaction(t *testing.T) {
	ctx := context.Background()

	rounds := func(tb testing.TB, s *store.Store, blob *testingutil.StatefulBlob) {
		tb.Helper()
		n := 0
		for i := 0; i < 3; i++ {
			n++
			writeBlobTx(tb, s, "bkt", "db", blob, n, time.Time{})
			n++
			writeBlobTx(tb, s, "bkt", "db", blob, n, time.Time{})
			if err := s.ProcessCompactions(ctx, 1); err != nil {
				tb.Fatal(err)
			}
		}
	}

	t.Run("AlignsWithL1Boundaries", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		rounds(t, s, blob)
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(1, 2), rangeStr(3, 4), rangeStr(5, 6)})

		if err := s.ProcessCompactions(ctx, 2); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 2, []string{rangeStr(1, 6)})

		paths := levelPaths(t, s.RemoteClient, "bkt", "db", 2)
		md, err := s.RemoteClient.Metadata(ctx, paths[0])
		if err != nil {
			t.Fatal(err)
		}
		if md.PostApplyChecksum != blob.Pos().PostApplyChecksum {
			t.Fatalf("checksum = %016x, want %016x", md.PostApplyChecksum, blob.Pos().PostApplyChecksum)
		}

		if _, ok := compactionRequests(t, s, "bkt", "db")[3]; !ok {
			t.Fatal("expected level-3 request")
		}
	})

	t.Run("SourceRetentionAfterCompaction", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		rounds(t, s, blob)

		if err := s.ProcessCompactions(ctx, 2); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(5, 6)})
	})

	// PartialCompactionAt100Files and PartialCompactionRetryCompletes share
	// state (same store) across these two subtests, matching the spec's
	// "continue from E3" ordering. The store is built against the *parent*
	// test's TempDir (not a child subtest's) since testing.T.TempDir() is
	// cleaned up when the subtest that created it completes -- building it
	// inside one of the two sibling subtests would have it deleted before
	// the other one runs.
	partialS, _ := newRetentionStore(t, []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
		{Level: 2, Interval: 10 * time.Minute},
		{Level: 3, Interval: 20 * time.Minute},
	})
	mustOpen(t, partialS)
	partialBlob := testingutil.NewStatefulBlob(0, 512)

	t.Run("PartialCompactionAt100Files", func(t *testing.T) {
		if testing.Short() {
			t.Skip("timing/volume")
		}

		for i := 1; i <= 101; i++ {
			var buf bytes.Buffer
			r := io.TeeReader(partialBlob.Extend(t, int64(i)*512), &buf)
			if _, err := partialS.WriteTx(ctx, "bkt", "db", r, nil); err != nil {
				t.Fatal(err)
			}
			p := store.NewStoragePath("bkt", "db", 1, ltx.TXID(i), ltx.TXID(i))
			putRemote(t, partialS.RemoteClient, p, buf.Bytes())
		}

		var err error
		partialS.WithTestTx(t, func(tx *sql.Tx) {
			_, err = partialS.CompactDBToLevel(ctx, tx, "bkt", "db", 2)
		})
		if lfsb.ErrorCode(err) != lfsb.EPARTIALCOMPACTION {
			t.Fatalf("err = %v, want EPARTIALCOMPACTION", err)
		}

		assertLevel(t, partialS.RemoteClient, "bkt", "db", 2, []string{rangeStr(1, 100)})
		assertLevel(t, partialS.RemoteClient, "bkt", "db", 1, []string{rangeStr(100, 100), rangeStr(101, 101)})
	})

	t.Run("PartialCompactionRetryCompletes", func(t *testing.T) {
		if testing.Short() {
			t.Skip("timing/volume")
		}

		var err error
		var path store.StoragePath
		partialS.WithTestTx(t, func(tx *sql.Tx) {
			path, err = partialS.CompactDBToLevel(ctx, tx, "bkt", "db", 2)
		})
		if err != nil {
			t.Fatal(err)
		}
		if path.Level != 2 || path.MinTXID != 101 || path.MaxTXID != 101 {
			t.Fatalf("unexpected path: %#v", path)
		}

		assertLevel(t, partialS.RemoteClient, "bkt", "db", 2, []string{rangeStr(1, 100), rangeStr(101, 101)})
		assertContiguous(t, levelPaths(t, partialS.RemoteClient, "bkt", "db", 2))
		assertLevel(t, partialS.RemoteClient, "bkt", "db", 1, []string{rangeStr(101, 101)})

		var buf bytes.Buffer
		if err := partialS.WriteRemoteSnapshotTo(ctx, "bkt", "db", 101, &buf); err != nil {
			t.Fatal(err)
		}
		dec := ltx.NewDecoder(&buf)
		if err := dec.Verify(); err != nil {
			t.Fatal(err)
		}
		if dec.Trailer().PostApplyChecksum != partialBlob.Pos().PostApplyChecksum {
			t.Fatalf("checksum = %016x, want %016x", dec.Trailer().PostApplyChecksum, partialBlob.Pos().PostApplyChecksum)
		}
	})

	t.Run("PartialKeepsRequestPending", func(t *testing.T) {
		if testing.Short() {
			t.Skip("timing/volume")
		}
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)

		for i := 1; i <= 101; i++ {
			var buf bytes.Buffer
			r := io.TeeReader(blob.Extend(t, int64(i)*512), &buf)
			if _, err := s.WriteTx(ctx, "bkt", "db", r, nil); err != nil {
				t.Fatal(err)
			}
			p := store.NewStoragePath("bkt", "db", 1, ltx.TXID(i), ltx.TXID(i))
			putRemote(t, s.RemoteClient, p, buf.Bytes())
		}

		writeBlobTx(t, s, "bkt", "db", blob, 102, time.Time{})
		if err := s.ProcessCompactions(ctx, 1); err != nil {
			t.Fatal(err)
		}
		if _, ok := compactionRequests(t, s, "bkt", "db")[2]; !ok {
			t.Fatal("expected level-2 request after L1 compaction")
		}

		// Action 1: partial compaction.
		if err := s.ProcessCompactions(ctx, 2); err != nil {
			t.Fatal(err)
		}
		if _, ok := compactionRequests(t, s, "bkt", "db")[2]; !ok {
			t.Fatal("level-2 request should still be pending (EPARTIALCOMPACTION rolls back)")
		}
		if _, ok := compactionRequests(t, s, "bkt", "db")[3]; ok {
			t.Fatal("level-3 request should not be visible (rolled back with the tx)")
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 2, []string{rangeStr(1, 100)})

		// Action 2: retry completes.
		if err := s.ProcessCompactions(ctx, 2); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 2, []string{rangeStr(1, 100), rangeStr(101, 102)})
		assertContiguous(t, levelPaths(t, s.RemoteClient, "bkt", "db", 2))
		if _, ok := compactionRequests(t, s, "bkt", "db")[2]; ok {
			t.Fatal("expected level-2 request to be gone")
		}
		if _, ok := compactionRequests(t, s, "bkt", "db")[3]; !ok {
			t.Fatal("expected level-3 request")
		}
	})

	t.Run("CompactionErrorKeepsRequest", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
		if err := s.ProcessCompactions(ctx, 1); err != nil {
			t.Fatal(err)
		}

		var fail atomic.Bool
		fail.Store(true)
		inner := s.RemoteClient
		s.RemoteClient = &retentionHookClient{StorageClient: inner, writeFile: func(ctx context.Context, p store.StoragePath, r io.Reader) error {
			if p.Level == 2 && fail.Load() {
				return errors.New("s3 down")
			}
			return inner.WriteFile(ctx, p, r)
		}}

		if err := s.ProcessCompactions(ctx, 2); err != nil {
			t.Fatal(err)
		}
		if _, ok := compactionRequests(t, s, "bkt", "db")[2]; !ok {
			t.Fatal("expected level-2 request to remain after failed compaction")
		}
		if paths := levelPaths(t, s.RemoteClient, "bkt", "db", 2); len(paths) != 0 {
			t.Fatalf("unexpected L2 files: %v", paths)
		}

		fail.Store(false)
		if err := s.ProcessCompactions(ctx, 2); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 2, []string{rangeStr(1, 2)})
		if _, ok := compactionRequests(t, s, "bkt", "db")[2]; ok {
			t.Fatal("expected level-2 request to be gone")
		}
	})

	t.Run("ProcessCompactionsConcurrencySafe", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)

		n := 0
		for i := 0; i < 4; i++ {
			n++
			writeBlobTx(t, s, "bkt", "db", blob, n, time.Time{})

			var g errgroup.Group
			for j := 0; j < 8; j++ {
				g.Go(func() error {
					return s.ProcessCompactions(ctx, 1)
				})
			}
			if err := g.Wait(); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.ProcessCompactions(ctx, 1); err != nil {
			t.Fatal(err)
		}

		paths := levelPaths(t, s.RemoteClient, "bkt", "db", 1)
		assertContiguous(t, paths)
		if len(paths) == 0 || paths[0].MinTXID != 1 {
			t.Fatalf("unexpected L1 paths: %v", paths)
		}

		db, err := s.FindDBByName(ctx, "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.HWM != blob.Pos().TXID {
			t.Fatalf("HWM = %s, want %s", db.HWM, blob.Pos().TXID)
		}

		// Store still writable.
		n++
		writeBlobTx(t, s, "bkt", "db", blob, n, time.Time{})
	})

	t.Run("IdempotencyKeyRace_WriteDuringCompaction", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})

		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		inner := s.RemoteClient
		s.RemoteClient = &retentionHookClient{StorageClient: inner, writeFile: func(ctx context.Context, p store.StoragePath, r io.Reader) error {
			if p.Level == 1 {
				once.Do(func() { close(entered) })
				<-release
			}
			return inner.WriteFile(ctx, p, r)
		}}

		var g errgroup.Group
		g.Go(func() error {
			return s.ProcessCompactions(ctx, 1)
		})

		<-entered

		writeDone := make(chan error, 1)
		go func() {
			_, err := s.WriteTx(ctx, "bkt", "db", blob.Extend(t, 2*512), nil)
			writeDone <- err
		}()

		// Give the writer a moment to block behind the busy timeout before
		// unblocking the in-flight compaction's WriteFile.
		time.Sleep(300 * time.Millisecond)
		close(release)

		if err := g.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-writeDone; err != nil {
			t.Fatal(err)
		}

		if _, ok := compactionRequests(t, s, "bkt", "db")[1]; !ok {
			t.Fatal("expected level-1 request row to survive the idempotency-key mismatch")
		}

		if err := s.ProcessCompactions(ctx, 1); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(1, 1), rangeStr(2, 2)})

		db, err := s.FindDBByName(ctx, "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.HWM != 2 {
			t.Fatalf("HWM = %s, want 2", db.HWM)
		}
	})
}

// -----------------------------------------------------------------------
// Group F - snapshot level & top-level retention (unbounded-growth findings)
// -----------------------------------------------------------------------

func TestStore_SnapshotScheduling(t *testing.T) {
	t.Run("RequestChainReachesL9", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		ctx := context.Background()
		blob := testingutil.NewStatefulBlob(0, 512)
		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})

		for _, lvl := range []int{1, 2, 3} {
			if err := s.ProcessCompactions(ctx, lvl); err != nil {
				t.Fatal(err)
			}
		}
		if _, ok := compactionRequests(t, s, "bkt", "db")[lfsb.CompactionLevelSnapshot]; !ok {
			t.Fatal("expected level-9 request")
		}

		if err := s.ProcessCompactions(ctx, lfsb.CompactionLevelSnapshot); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", lfsb.CompactionLevelSnapshot, []string{rangeStr(1, 2)})
		if _, ok := compactionRequests(t, s, "bkt", "db")[lfsb.CompactionLevelSnapshot]; ok {
			t.Fatal("expected level-9 request to be consumed")
		}
	})
}

func TestStore_TopLevelRetention(t *testing.T) {
	ctx := context.Background()

	levels := func() []*store.CompactionLevel {
		return []*store.CompactionLevel{
			{Level: 0},
			{Level: 1, Interval: time.Minute},
			{Level: 2, Interval: 5 * time.Minute},
			{Level: 3, Interval: 20 * time.Minute, Retention: time.Hour},
		}
	}

	pipeline := func(tb testing.TB, s *store.Store) {
		tb.Helper()
		for _, lvl := range []int{1, 2, 3} {
			if err := s.ProcessCompactions(ctx, lvl); err != nil {
				tb.Fatal(err)
			}
		}
		if err := s.ProcessCompactions(ctx, lfsb.CompactionLevelSnapshot); err != nil {
			tb.Fatal(err)
		}
	}

	t.Run("MaxLevelIsGCed", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "DEF-2: no code path enforces retention on the highest non-snapshot level, so it grows without bound")
		s, remoteDir := newRetentionStore(t, levels())
		mustOpen(t, s)
		blob := testingutil.NewStatefulBlob(0, 512)

		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
		pipeline(t, s)
		assertLevel(t, s.RemoteClient, "bkt", "db", lfsb.CompactionLevelSnapshot, []string{rangeStr(1, 2)})
		assertLevel(t, s.RemoteClient, "bkt", "db", 3, []string{rangeStr(1, 2)})
		touchRemote(t, remoteDir, store.NewStoragePath("bkt", "db", 3, 1, 2), time.Now().Add(-2*time.Hour))

		writeBlobTx(t, s, "bkt", "db", blob, 3, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 4, time.Time{})
		pipeline(t, s)
		// (Snapshot-level GC is a separate finding, exercised by
		// SnapshotsAreGCed below; not asserted here since L9 [1-2] was
		// never aged in this subtest.)
		assertLevel(t, s.RemoteClient, "bkt", "db", 3, []string{rangeStr(1, 2), rangeStr(3, 4)})

		// Give current code every chance to GC the top level.
		pipeline(t, s)

		assertLevel(t, s.RemoteClient, "bkt", "db", 3, []string{rangeStr(3, 4)})
	})

	t.Run("SnapshotsAreGCed", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "DEF-2: no code path enforces retention on L9 snapshots, so old snapshots are never garbage collected")
		s, remoteDir := newRetentionStore(t, levels())
		mustOpen(t, s)
		blob := testingutil.NewStatefulBlob(0, 512)

		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
		pipeline(t, s)
		touchRemote(t, remoteDir, store.NewStoragePath("bkt", "db", lfsb.CompactionLevelSnapshot, 1, 2), time.Now().Add(-60*24*time.Hour))

		writeBlobTx(t, s, "bkt", "db", blob, 3, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 4, time.Time{})
		pipeline(t, s)

		// Give current code every chance to GC old snapshots.
		pipeline(t, s)

		assertLevel(t, s.RemoteClient, "bkt", "db", lfsb.CompactionLevelSnapshot, []string{rangeStr(1, 4)})
	})
}

func TestNewStore_DefaultLevelsOpen(t *testing.T) {
	testingutil.SkipUntilFixed(t, "DEF-8 (P0, CONFIRMED): store.NewStore's default Levels slice parks {Level:9} at index 4, which fails CompactionLevels.Validate (\"compaction level number out of order: 9, expected 4\"), so lfsb-server cannot boot with the shipped default configuration")

	s := store.NewStore(&lfsb.Config{Path: filepath.Join(t.TempDir(), "data")})
	s.RemoteClient = NewFileStorageClient(t.TempDir())
	s.CompactionEnabled = false

	if err := s.Open(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestStore_RetentionPreservesRestorability(t *testing.T) {
	ctx := context.Background()

	t.Run("RemoteSnapshotAfterGC", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)

		n := 0
		for i := 0; i < 3; i++ {
			n++
			writeBlobTx(t, s, "bkt", "db", blob, n, time.Time{})
			n++
			writeBlobTx(t, s, "bkt", "db", blob, n, time.Time{})
			if err := s.ProcessCompactions(ctx, 1); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.ProcessCompactions(ctx, 2); err != nil {
			t.Fatal(err)
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 2, []string{rangeStr(1, 6)})
		assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(5, 6)})

		db, err := s.FindDBByName(ctx, "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		s.WithTestTx(t, func(tx *sql.Tx) {
			if err := s.EnforceL0Retention(ctx, tx, db, 6, time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
		})

		var buf bytes.Buffer
		if err := s.WriteRemoteSnapshotTo(ctx, "bkt", "db", 6, &buf); err != nil {
			t.Fatal(err)
		}
		dec := ltx.NewDecoder(&buf)
		if err := dec.Verify(); err != nil {
			t.Fatal(err)
		}
		if dec.Trailer().PostApplyChecksum != blob.Pos().PostApplyChecksum {
			t.Fatalf("checksum = %016x, want %016x", dec.Trailer().PostApplyChecksum, blob.Pos().PostApplyChecksum)
		}

		newTXID, err := s.RestoreToTx(ctx, "bkt", "db", 6)
		if err != nil {
			t.Fatal(err)
		}
		if newTXID != 6 {
			t.Fatalf("newTXID = %s, want 6", newTXID)
		}
	})

	t.Run("PITRToL2Boundary", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)

		var blob4 *testingutil.StatefulBlob
		n := 0
		for i := 0; i < 3; i++ {
			n++
			writeBlobTx(t, s, "bkt", "db", blob, n, time.Time{})
			n++
			writeBlobTx(t, s, "bkt", "db", blob, n, time.Time{})
			if err := s.ProcessCompactions(ctx, 1); err != nil {
				t.Fatal(err)
			}
			if err := s.ProcessCompactions(ctx, 2); err != nil {
				t.Fatal(err)
			}
			if i == 1 {
				blob4 = blob.Clone()
			}
		}
		assertLevel(t, s.RemoteClient, "bkt", "db", 2, []string{rangeStr(1, 2), rangeStr(3, 4), rangeStr(5, 6)})

		db, err := s.FindDBByName(ctx, "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		s.WithTestTx(t, func(tx *sql.Tx) {
			if err := s.EnforceL0Retention(ctx, tx, db, 6, time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
		})

		newTXID, err := s.RestoreToTx(ctx, "bkt", "db", 4)
		if err != nil {
			t.Fatal(err)
		}
		if newTXID != 7 {
			t.Fatalf("newTXID = %s, want 7", newTXID)
		}

		var buf bytes.Buffer
		if err := s.WriteLocalSnapshotTo(ctx, "bkt", "db", newTXID, &buf); err != nil {
			t.Fatal(err)
		}
		dec := ltx.NewDecoder(&buf)
		if err := dec.Verify(); err != nil {
			t.Fatal(err)
		}
		if dec.Trailer().PostApplyChecksum != blob4.Pos().PostApplyChecksum {
			t.Fatalf("checksum = %016x, want %016x", dec.Trailer().PostApplyChecksum, blob4.Pos().PostApplyChecksum)
		}
	})
}

func TestStore_TwoLevelConfig_ChainToSnapshot(t *testing.T) {
	s, _ := newRetentionStore(t, []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
	})
	mustOpen(t, s)
	ctx := context.Background()
	blob := testingutil.NewStatefulBlob(0, 512)
	writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})

	if err := s.ProcessCompactions(ctx, 1); err != nil {
		t.Fatal(err)
	}

	// Documents the dead level-2 request row (current hardcoded behavior);
	// this part is expected to pass even before DEF-3 is fixed.
	if _, ok := compactionRequests(t, s, "bkt", "db")[2]; !ok {
		t.Fatal("expected dead level-2 request row (compactDBToL1 hardcodes level 2)")
	}

	testingutil.SkipUntilFixed(t, "DEF-3: compactDBToL1 hardcodes requestCompaction(...,2,...) instead of s.Levels.NextLevel(1), so a two-level {L0,L1} config never chains to snapshot compaction")

	if _, ok := compactionRequests(t, s, "bkt", "db")[lfsb.CompactionLevelSnapshot]; !ok {
		t.Fatal("expected level-9 request so snapshots (and L1 GC upstream of them) can ever run")
	}
}

// -----------------------------------------------------------------------
// Group G - time-driven scheduler (real timers)
// -----------------------------------------------------------------------

func schedulerLevels() []*store.CompactionLevel {
	return []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: 100 * time.Millisecond},
		{Level: 2, Interval: 200 * time.Millisecond},
		{Level: 3, Interval: 400 * time.Millisecond},
	}
}

func TestStore_Scheduler_EndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("timing/volume")
	}

	s, _ := newRetentionStore(t, schedulerLevels())
	s.SnapshotInterval = 500 * time.Millisecond
	s.CompactionEnabled = true

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.Open(ctx); err != nil {
		t.Fatal(err)
	}

	blob := testingutil.NewStatefulBlob(0, 512)
	writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
	writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
	writeBlobTx(t, s, "bkt", "db", blob, 3, time.Time{})

	waitFor(t, 10*time.Second, "scheduler compacts through all levels and snapshot", func() bool {
		for _, lvl := range []int{1, 2, 3} {
			paths := levelPaths(t, s.RemoteClient, "bkt", "db", lvl)
			if len(paths) == 0 || paths[len(paths)-1].MaxTXID != 3 {
				return false
			}
		}
		l9 := levelPaths(t, s.RemoteClient, "bkt", "db", lfsb.CompactionLevelSnapshot)
		if len(l9) == 0 || l9[0].MinTXID != 1 || l9[len(l9)-1].MaxTXID != 3 {
			return false
		}
		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.HWM != 3 {
			return false
		}
		return len(compactionRequests(t, s, "bkt", "db")) == 0
	})

	for _, lvl := range []int{1, 2, 3} {
		assertContiguous(t, levelPaths(t, s.RemoteClient, "bkt", "db", lvl))
	}
	if paths := levelPaths(t, s.RemoteClient, "bkt", "db", 1); len(paths) > 1 {
		t.Fatalf("expected L1 pruned to <=1 file, got %v", paths)
	}
	if paths := levelPaths(t, s.RemoteClient, "bkt", "db", 2); len(paths) > 1 {
		t.Fatalf("expected L2 pruned to <=1 file, got %v", paths)
	}
}

func TestStore_Scheduler_StopsOnContextCancel(t *testing.T) {
	if testing.Short() {
		t.Skip("timing/volume")
	}

	s, _ := newRetentionStore(t, schedulerLevels())
	s.SnapshotInterval = 500 * time.Millisecond
	s.CompactionEnabled = true

	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Open(ctx); err != nil {
		t.Fatal(err)
	}

	blob := testingutil.NewStatefulBlob(0, 512)
	writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})

	// Check L1 presence and HWM together (see the comment in
	// TestStore_Scheduler_RetriesAfterTransientFailure): we need the
	// compacting tx to have fully committed -- not just the remote file to
	// be visible -- before cancelling, or cancel() can race an in-flight
	// compaction and leave the HWM update unobserved forever.
	waitFor(t, 5*time.Second, "L1 compacts txn 1", func() bool {
		paths := levelPaths(t, s.RemoteClient, "bkt", "db", 1)
		if len(paths) != 1 || paths[0].MinTXID != 1 || paths[0].MaxTXID != 1 {
			return false
		}
		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		return db.HWM == 1
	})

	cancel()
	time.Sleep(300 * time.Millisecond) // let monitors observe cancellation (3 L1 intervals)

	writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
	time.Sleep(500 * time.Millisecond)

	assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(1, 1)})
	if _, ok := compactionRequests(t, s, "bkt", "db")[1]; !ok {
		t.Fatal("expected level-1 request row written by WriteTx but never consumed")
	}
	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if db.HWM != 1 {
		t.Fatalf("HWM = %s, want 1", db.HWM)
	}

	// Store is still usable; manual compaction still works.
	if err := s.ProcessCompactions(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	assertLevel(t, s.RemoteClient, "bkt", "db", 1, []string{rangeStr(1, 1), rangeStr(2, 2)})
}

func TestStore_Scheduler_RetriesAfterTransientFailure(t *testing.T) {
	if testing.Short() {
		t.Skip("timing/volume")
	}

	s, _ := newRetentionStore(t, schedulerLevels())
	s.SnapshotInterval = 500 * time.Millisecond
	s.CompactionEnabled = true

	var fail atomic.Bool
	fail.Store(true)
	baseClient := s.RemoteClient
	s.RemoteClient = &retentionHookClient{StorageClient: baseClient, writeFile: func(ctx context.Context, p store.StoragePath, r io.Reader) error {
		if p.Level == 1 && fail.Load() {
			return errors.New("s3 down")
		}
		return baseClient.WriteFile(ctx, p, r)
	}}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.Open(ctx); err != nil {
		t.Fatal(err)
	}

	blob := testingutil.NewStatefulBlob(0, 512)
	writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})

	time.Sleep(350 * time.Millisecond) // >= 3 failing ticks
	fail.Store(false)

	// Check L1 presence and HWM together: the remote file write and the
	// local HWM update are not committed atomically with each other (the
	// file becomes visible slightly before the enclosing sqlite tx
	// commits), so polling for the file alone can observe a state where
	// HWM hasn't caught up yet.
	waitFor(t, 5*time.Second, "L1 eventually compacts after transient failures", func() bool {
		paths := levelPaths(t, s.RemoteClient, "bkt", "db", 1)
		if len(paths) != 1 || paths[0].MinTXID != 1 || paths[0].MaxTXID != 1 {
			return false
		}
		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		return db.HWM == 1
	})

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if db.HWM != 1 {
		t.Fatalf("HWM = %s, want 1", db.HWM)
	}
	if _, ok := compactionRequests(t, s, "bkt", "db")[1]; ok {
		t.Fatal("expected level-1 request to be gone after eventual success")
	}
}

func TestStore_Scheduler_IdleTicksAreHarmless(t *testing.T) {
	if testing.Short() {
		t.Skip("timing/volume")
	}

	s, _ := newRetentionStore(t, schedulerLevels())
	s.SnapshotInterval = 500 * time.Millisecond
	s.CompactionEnabled = true

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.Open(ctx); err != nil {
		t.Fatal(err)
	}

	time.Sleep(600 * time.Millisecond) // multiple idle ticks on every level

	clusters, err := s.FindClusters(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(clusters) != 0 {
		t.Fatalf("expected no clusters, got %v", clusters)
	}

	blob := testingutil.NewStatefulBlob(0, 512)
	writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})

	waitFor(t, 5*time.Second, "write after idle period is still compacted", func() bool {
		paths := levelPaths(t, s.RemoteClient, "bkt", "db", 1)
		return len(paths) == 1 && paths[0].MinTXID == 1 && paths[0].MaxTXID == 1
	})
}

// -----------------------------------------------------------------------
// Group H - DropDB / DeleteCluster GC
// -----------------------------------------------------------------------

func TestStore_DropDB(t *testing.T) {
	ctx := context.Background()

	t.Run("RemovesAllLevelsAndLocalState", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})

		for _, lvl := range []int{1, 2, 3} {
			if err := s.ProcessCompactions(ctx, lvl); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.ProcessCompactions(ctx, lfsb.CompactionLevelSnapshot); err != nil {
			t.Fatal(err)
		}

		if err := s.DropDB(ctx, "bkt", "db"); err != nil {
			t.Fatal(err)
		}

		for _, lvl := range []int{1, 2, 3, lfsb.CompactionLevelSnapshot} {
			if paths := levelPaths(t, s.RemoteClient, "bkt", "db", lvl); len(paths) != 0 {
				t.Fatalf("level %d not empty: %v", lvl, paths)
			}
		}

		if _, err := s.FindDBByName(ctx, "bkt", "db"); !errors.Is(err, lfsb.ErrDatabaseNotFound) {
			t.Fatalf("unexpected error: %v", err)
		}

		clusters, err := s.FindClusters(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(clusters) != 0 {
			t.Fatalf("expected no clusters, got %v", clusters)
		}

		if _, err := s.WriteTx(ctx, "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: bytes.Repeat([]byte("1"), 512)}},
			Trailer: ltx.Trailer{PostApplyChecksum: 0xeb1a999231044ddd},
		}), nil); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("UnknownDatabase", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		if err := s.DropDB(ctx, "bkt", "nope"); !errors.Is(err, lfsb.ErrDatabaseNotFound) {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("RemoteDeleteErrorKeepsLocalState", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		blob := testingutil.NewStatefulBlob(0, 512)
		writeBlobTx(t, s, "bkt", "db", blob, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db", blob, 2, time.Time{})
		for _, lvl := range []int{1, 2, 3} {
			if err := s.ProcessCompactions(ctx, lvl); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.ProcessCompactions(ctx, lfsb.CompactionLevelSnapshot); err != nil {
			t.Fatal(err)
		}

		inner := s.RemoteClient
		s.RemoteClient = &retentionHookClient{StorageClient: inner, deleteFiles: func(ctx context.Context, paths []store.StoragePath) error {
			return errors.New("remote delete boom")
		}}

		if err := s.DropDB(ctx, "bkt", "db"); err == nil {
			t.Fatal("expected error")
		}

		if _, err := s.FindDBByName(ctx, "bkt", "db"); err != nil {
			t.Fatalf("local state should be untouched: %v", err)
		}

		s.RemoteClient = inner
		if err := s.DropDB(ctx, "bkt", "db"); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_DeleteCluster_Retention(t *testing.T) {
	t.Run("MultipleDBsAllLevels", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		ctx := context.Background()

		blob1 := testingutil.NewStatefulBlob(1, 512)
		writeBlobTx(t, s, "bkt", "db1", blob1, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db1", blob1, 2, time.Time{})
		for _, lvl := range []int{1, 2, 3} {
			if err := s.ProcessCompactions(ctx, lvl); err != nil {
				t.Fatal(err)
			}
		}

		blob2 := testingutil.NewStatefulBlob(2, 512)
		writeBlobTx(t, s, "bkt", "db2", blob2, 1, time.Time{})
		writeBlobTx(t, s, "bkt", "db2", blob2, 2, time.Time{})
		for _, lvl := range []int{1, 2, 3} {
			if err := s.ProcessCompactions(ctx, lvl); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.ProcessCompactions(ctx, lfsb.CompactionLevelSnapshot); err != nil {
			t.Fatal(err)
		}

		if err := s.DeleteCluster(ctx, "bkt"); err != nil {
			t.Fatal(err)
		}

		dbs, err := s.FindDBsByCluster(ctx, "bkt")
		if err != nil {
			t.Fatal(err)
		}
		if len(dbs) != 0 {
			t.Fatalf("expected no dbs, got %v", dbs)
		}

		for _, db := range []string{"db1", "db2"} {
			for _, lvl := range []int{1, 2, 3, lfsb.CompactionLevelSnapshot} {
				if paths := levelPaths(t, s.RemoteClient, "bkt", db, lvl); len(paths) != 0 {
					t.Fatalf("db %s level %d not empty: %v", db, lvl, paths)
				}
			}
		}

		// A second delete is a no-op.
		if err := s.DeleteCluster(ctx, "bkt"); err != nil {
			t.Fatal(err)
		}
	})
}
