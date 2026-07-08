package store_test

// This file implements the "large-db" hardening spec: backup, compaction,
// snapshot export, and restore/PITR *integrity at size* using the
// GenerateDBIfNotExists fixtures (10MB..1.5GB), plus memory/throughput
// sanity. See litefs-backup-hardening/specs/large-db.md for the full spec.
//
// Disk budget: fixtures are cached (and reused) under store/testdata/ across
// test runs: 10MB + 10MB-b + 100MB + 100MB-b + 1100MB + 1500MB + 500MB +
// 64K-page-variant (~1.1GB) ~= 4.5GB total. Tests that need "a second,
// distinct storage file at the same nominal size" reuse a canonical pair
// (e.g. "100mb"/"100mb-b") rather than minting a new fixture per test.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// -----------------------------------------------------------------------
// Helpers (spec section 2)
// -----------------------------------------------------------------------

// sizeLadder returns fixture sizes to run; only 10MB in -short mode. 10MB
// always; 100MB, 1100MB (crosses the 4KB-page lock page at pgno 262145), and
// 1500MB are gated behind !testing.Short().
func sizeLadder(t *testing.T) []int64 {
	t.Helper()
	sizes := []int64{10 << 20}
	if testing.Short() {
		return sizes
	}
	return append(sizes, 100<<20, 1100<<20, 1500<<20)
}

// sizeLabel returns a human-readable subtest name for a fixture size.
func sizeLabel(size int64) string {
	switch size {
	case 10 << 20:
		return "10MB"
	case 100 << 20:
		return "100MB"
	case 500 << 20:
		return "500MB"
	case 1100 << 20:
		return "1100MB"
	case 1500 << 20:
		return "1500MB"
	default:
		return fmt.Sprintf("%dB", size)
	}
}

// sharedTestDBMu serializes fixture generation across the package. Prevents
// the concurrent double-generation hazard: GenerateDBIfNotExists writes to
// path+".tmp" unconditionally, so two parallel callers on the same path
// corrupt each other. Tests using fixtures must not call t.Parallel() around
// generation.
var sharedTestDBMu sync.Mutex

// sharedTestDB serializes fixture generation and returns the path under
// store/testdata (e.g. "testdata/100mb.sqlite3").
func sharedTestDB(tb testing.TB, name string, size int64) string {
	tb.Helper()
	sharedTestDBMu.Lock()
	defer sharedTestDBMu.Unlock()

	path := filepath.Join("testdata", name+".sqlite3")
	testingutil.GenerateDBIfNotExists(tb, path, size)
	return path
}

// secondaryFixture returns the path to a second, distinct-file fixture to
// pair with the canonical fixture of the given primary size, reusing
// existing fixtures where possible to stay within the disk budget above.
func secondaryFixture(tb testing.TB, primarySize int64) string {
	tb.Helper()
	switch primarySize {
	case 10 << 20:
		return sharedTestDB(tb, "10mb-b", 10<<20)
	case 100 << 20:
		return sharedTestDB(tb, "100mb-b", 100<<20)
	case 1500 << 20:
		return sharedTestDB(tb, "500mb", 500<<20)
	default:
		tb.Fatalf("no secondary fixture defined for size %d", primarySize)
		return ""
	}
}

// sqliteHeaderPageSizeAndCount reads the page size & page count out of a raw
// SQLite database file header (offsets 16 and 28 respectively).
func sqliteHeaderPageSizeAndCount(tb testing.TB, path string) (pageSize, pageN uint32) {
	tb.Helper()
	f, err := os.Open(path)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	hdr := make([]byte, 100)
	if _, err := io.ReadFull(f, hdr); err != nil {
		tb.Fatal(err)
	}

	pageSize = uint32(binary.BigEndian.Uint16(hdr[16:]))
	if pageSize == 1 {
		pageSize = 65536
	}
	pageN = binary.BigEndian.Uint32(hdr[28:])
	return pageSize, pageN
}

// expectedPostApplyChecksum computes the LTX post-apply checksum of a raw
// SQLite file by streaming it page-by-page: XOR of ltx.ChecksumPage(pgno,
// data) for every pgno except ltx.LockPgno(pageSize), OR'd with
// ltx.ChecksumFlag. This is an independent oracle (does not use store code
// paths) computed in O(pageSize) memory.
func expectedPostApplyChecksum(tb testing.TB, path string) (checksum ltx.Checksum, pageSize, pageN uint32) {
	tb.Helper()

	pageSize, pageN = sqliteHeaderPageSizeAndCount(tb, path)

	f, err := os.Open(path)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	lockPgno := ltx.LockPgno(pageSize)
	data := make([]byte, pageSize)
	for pgno := uint32(1); pgno <= pageN; pgno++ {
		if _, err := io.ReadFull(f, data); err != nil {
			tb.Fatalf("read page %d: %s", pgno, err)
		}
		if pgno == lockPgno {
			continue
		}
		checksum = ltx.ChecksumFlag | (checksum ^ ltx.ChecksumPage(pgno, data))
	}
	return checksum, pageSize, pageN
}

// hashPagesExceptLockPage streams a SQLite file and returns SHA-256 over all
// pages with the lock-page region (byte offset 0x40000000, length pageSize)
// replaced by zeros. Used to compare original vs exported DB byte content
// without asserting on the lock page (SQLite never writes it; the store
// intentionally skips/zero-fills it).
func hashPagesExceptLockPage(tb testing.TB, path string) [32]byte {
	tb.Helper()

	pageSize, _ := sqliteHeaderPageSizeAndCount(tb, path)

	f, err := os.Open(path)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	const lockByteOffset = 0x40000000

	h := sha256.New()
	buf := make([]byte, pageSize)
	zero := make([]byte, pageSize)
	var offset int64
	for {
		n, err := io.ReadFull(f, buf)
		if n > 0 {
			if offset == lockByteOffset {
				h.Write(zero[:n])
			} else {
				h.Write(buf[:n])
			}
			offset += int64(n)
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		} else if err != nil {
			tb.Fatal(err)
		}
	}

	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

// storeDBFile opens path and stores it via s.StoreDatabase, streaming from
// an *os.File (not a fully-buffered reader) so the caller's own memory stays
// flat.
func storeDBFile(tb testing.TB, s *store.Store, cluster, database, path string) ltx.Pos {
	tb.Helper()

	f, err := os.Open(path)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	pos, err := s.StoreDatabase(context.Background(), cluster, database, f)
	if err != nil {
		tb.Fatal(err)
	}
	return pos
}

// writeDatabaseToTempFile streams store.WriteDatabaseTo into a temp file
// (never into RAM) and returns its path.
func writeDatabaseToTempFile(tb testing.TB, s *store.Store, cluster, database string, txid ltx.TXID) string {
	tb.Helper()

	f, err := os.CreateTemp(tb.TempDir(), "exported-*.sqlite3")
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	if err := s.WriteDatabaseTo(context.Background(), cluster, database, txid, f); err != nil {
		tb.Fatal(err)
	}
	return f.Name()
}

// integrityCheckOK opens path with the sqlite3 driver and asserts
// `PRAGMA integrity_check` returns exactly "ok".
func integrityCheckOK(tb testing.TB, path string) {
	tb.Helper()

	db, err := sql.Open("sqlite3", path)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	var result string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&result); err != nil {
		tb.Fatal(err)
	} else if result != "ok" {
		tb.Fatalf("integrity_check = %q, want ok", result)
	}
}

// startMemSampler samples runtime.ReadMemStats().HeapAlloc every 25ms in a
// goroutine and reports the peak heap delta observed above the baseline
// captured when startMemSampler is called. HeapAlloc is post-GC-truthy
// enough at 25ms cadence; bound assertions on the result should use
// generous margins to avoid flakes.
//
// Usage:
//
//	runtime.GC()
//	stop := startMemSampler()
//	<op>
//	peakDelta := stop()
func startMemSampler() (stop func() (peakDelta uint64)) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	base := m.HeapAlloc
	peak := base

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				if m.HeapAlloc > peak {
					peak = m.HeapAlloc
				}
			}
		}
	}()

	return func() uint64 {
		close(done)
		wg.Wait()

		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		if m.HeapAlloc > peak {
			peak = m.HeapAlloc
		}
		if peak < base {
			return 0
		}
		return peak - base
	}
}

// newOpenStoreWithL0Retention is newOpenStore but with Levels[0].Retention =
// 1h and a mutable clock (s.Now reads from the returned atomic pointer).
// Needed to force the EnforceL0Retention purge and the
// WriteRemoteSnapshotTo fallback deterministically.
func newOpenStoreWithL0Retention(tb testing.TB) (*store.Store, *atomic.Pointer[time.Time]) {
	tb.Helper()

	var now atomic.Pointer[time.Time]
	t0 := time.Now()
	now.Store(&t0)

	s := newOpenStore(tb, tb.TempDir(), func(s *store.Store) {
		s.Levels[0].Retention = 1 * time.Hour
		s.Now = func() time.Time { return *now.Load() }
	})
	return s, &now
}

// -----------------------------------------------------------------------
// Group B - store -> export round-trip integrity at size
// -----------------------------------------------------------------------

func TestLargeDB_RoundTrip(t *testing.T) {
	for _, size := range sizeLadder(t) {
		size := size
		t.Run(sizeLabel(size), func(t *testing.T) {
			path := sharedTestDB(t, strings.ToLower(sizeLabel(size)), size)

			wantChecksum, pageSize, pageN := expectedPostApplyChecksum(t, path)
			wantHash := hashPagesExceptLockPage(t, path)

			s := newOpenStore(t, t.TempDir())

			f, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = f.Close() }()

			pos, err := s.StoreDatabase(context.Background(), "bkt", "db", f)
			if err != nil {
				t.Fatal(err)
			}

			if got, want := pos.TXID, ltx.TXID(1); got != want {
				t.Fatalf("TXID = %s, want %s", got, want)
			}
			if got, want := pos.PostApplyChecksum, wantChecksum; got != want {
				t.Fatalf("PostApplyChecksum = %016x, want %016x", got, want)
			}

			exp := writeDatabaseToTempFile(t, s, "bkt", "db", 1)
			fi, err := os.Stat(exp)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := fi.Size(), int64(pageN)*int64(pageSize); got != want {
				t.Fatalf("exported size = %d, want %d", got, want)
			}
			if got, want := hashPagesExceptLockPage(t, exp), wantHash; got != want {
				t.Fatalf("exported content hash mismatch (got %x, want %x)", got, want)
			}
			integrityCheckOK(t, exp)
		})
	}
}

func TestLargeDB_SnapshotLTXVerify(t *testing.T) {
	sizes := []int64{10 << 20}
	if !testing.Short() {
		sizes = append(sizes, 100<<20)
	}

	for _, size := range sizes {
		size := size
		t.Run(sizeLabel(size), func(t *testing.T) {
			path := sharedTestDB(t, strings.ToLower(sizeLabel(size)), size)
			wantChecksum, pageSize, pageN := expectedPostApplyChecksum(t, path)

			s := newOpenStore(t, t.TempDir())
			storeDBFile(t, s, "bkt", "db", path)

			tmp, err := os.CreateTemp(t.TempDir(), "snapshot-*.ltx")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tmp.Close() }()

			if err := s.WriteSnapshotTo(context.Background(), "bkt", "db", 1, tmp); err != nil {
				t.Fatal(err)
			}
			if _, err := tmp.Seek(0, io.SeekStart); err != nil {
				t.Fatal(err)
			}

			dec := ltx.NewDecoder(tmp)
			if err := dec.Verify(); err != nil {
				t.Fatalf("verify: %s", err)
			}

			hdr := dec.Header()
			if hdr.MinTXID != 1 {
				t.Fatalf("MinTXID = %s, want 1", hdr.MinTXID)
			}
			if hdr.MaxTXID != 1 {
				t.Fatalf("MaxTXID = %s, want 1", hdr.MaxTXID)
			}
			if hdr.Commit != pageN {
				t.Fatalf("Commit = %d, want %d", hdr.Commit, pageN)
			}
			if hdr.PageSize != pageSize {
				t.Fatalf("PageSize = %d, want %d", hdr.PageSize, pageSize)
			}

			trailer := dec.Trailer()
			if trailer.PostApplyChecksum != wantChecksum {
				t.Fatalf("PostApplyChecksum = %016x, want %016x", trailer.PostApplyChecksum, wantChecksum)
			}
		})
	}
}

// -----------------------------------------------------------------------
// Group C - compaction at size
// -----------------------------------------------------------------------

func TestLargeDB_CompactionLevels(t *testing.T) {
	sizes := []int64{10 << 20}
	if !testing.Short() {
		sizes = append(sizes, 100<<20, 1500<<20)
	}

	for _, size := range sizes {
		size := size
		t.Run(sizeLabel(size), func(t *testing.T) {
			path := sharedTestDB(t, strings.ToLower(sizeLabel(size)), size)
			path2 := secondaryFixture(t, size)
			_, _, pageN2 := expectedPostApplyChecksum(t, path2)

			s := newOpenStore(t, t.TempDir())
			storeDBFile(t, s, "bkt", "db", path)
			storeDBFile(t, s, "bkt", "db", path2)

			compactUpToLevel(t, s, "bkt", "db", 3)

			for _, level := range []int{1, 2, 3} {
				paths, err := store.FindStoragePaths(context.Background(), s.RemoteClient, "bkt", "db", level, nil)
				if err != nil {
					t.Fatal(err)
				}
				if len(paths) != 1 {
					t.Fatalf("level %d: got %d paths, want 1", level, len(paths))
				}
				if paths[0].MinTXID != 1 || paths[0].MaxTXID != 2 {
					t.Fatalf("level %d: MinTXID/MaxTXID = %s/%s, want 1/2", level, paths[0].MinTXID, paths[0].MaxTXID)
				}

				md, err := s.RemoteClient.Metadata(context.Background(), paths[0])
				if err != nil {
					t.Fatalf("level %d: metadata: %s", level, err)
				}

				if level == 3 {
					db, err := s.FindDBByName(context.Background(), "bkt", "db")
					if err != nil {
						t.Fatal(err)
					}
					if md.PostApplyChecksum != db.Pos().PostApplyChecksum {
						t.Fatalf("L3 PostApplyChecksum = %016x, want %016x", md.PostApplyChecksum, db.Pos().PostApplyChecksum)
					}
					if md.Commit != pageN2 {
						t.Fatalf("L3 Commit = %d, want %d", md.Commit, pageN2)
					}
				}
			}

			db, err := s.FindDBByName(context.Background(), "bkt", "db")
			if err != nil {
				t.Fatal(err)
			}
			if db.HWM != 2 {
				t.Fatalf("HWM = %s, want 2", db.HWM)
			}
		})
	}
}

func TestLargeDB_SnapshotCompactionL9(t *testing.T) {
	sizes := []int64{10 << 20}
	if !testing.Short() {
		sizes = append(sizes, 100<<20)
	}

	for _, size := range sizes {
		size := size
		t.Run(sizeLabel(size), func(t *testing.T) {
			path := sharedTestDB(t, strings.ToLower(sizeLabel(size)), size)
			path2 := secondaryFixture(t, size)

			s := newOpenStore(t, t.TempDir())
			storeDBFile(t, s, "bkt", "db", path)
			storeDBFile(t, s, "bkt", "db", path2)

			compactUpToLevel(t, s, "bkt", "db", 3)

			var snapPath store.StoragePath
			s.WithTestTx(t, func(tx *sql.Tx) {
				p, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", lfsb.CompactionLevelSnapshot)
				if err != nil {
					t.Fatal(err)
				}
				snapPath = p
			})

			if snapPath.Level != lfsb.CompactionLevelSnapshot || snapPath.MinTXID != 1 || snapPath.MaxTXID != 2 {
				t.Fatalf("snapshot path = %+v, want {Level:9 MinTXID:1 MaxTXID:2}", snapPath)
			}

			md, err := s.RemoteClient.Metadata(context.Background(), snapPath)
			if err != nil {
				t.Fatal(err)
			}

			db, err := s.FindDBByName(context.Background(), "bkt", "db")
			if err != nil {
				t.Fatal(err)
			}
			if md.PostApplyChecksum != db.Pos().PostApplyChecksum {
				t.Fatalf("snapshot checksum = %016x, want %016x", md.PostApplyChecksum, db.Pos().PostApplyChecksum)
			}

			s.WithTestTx(t, func(tx *sql.Tx) {
				_, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", lfsb.CompactionLevelSnapshot)
				if lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
					t.Fatalf("err = %v, want ENOCOMPACTION", err)
				}
			})
		})
	}
}

func TestLargeDB_PartialCompactionManyL1Files(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	b := testingutil.NewStatefulBlob(0, 512)

	for i := int64(1); i <= 105; i++ {
		r := b.Extend(t, i*512)
		if _, err := s.WriteTx(context.Background(), "bkt", "db", r, nil); err != nil {
			t.Fatalf("write tx %d: %s", i, err)
		}
		s.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 1); err != nil {
				t.Fatalf("compact tx %d to L1: %s", i, err)
			}
		})
	}

	var partialErr error
	s.WithTestTx(t, func(tx *sql.Tx) {
		_, partialErr = s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 2)
	})
	if lfsb.ErrorCode(partialErr) != lfsb.EPARTIALCOMPACTION {
		t.Fatalf("err = %v, want EPARTIALCOMPACTION", partialErr)
	}

	paths, err := store.FindStoragePaths(context.Background(), s.RemoteClient, "bkt", "db", 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 1 || paths[0].MinTXID != 1 || paths[0].MaxTXID != 100 {
		t.Fatalf("L2 paths = %+v, want single 1-100", paths)
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 2); err != nil {
			t.Fatalf("second L2 compaction: %s", err)
		}
	})

	paths, err = store.FindStoragePaths(context.Background(), s.RemoteClient, "bkt", "db", 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 2 || paths[1].MinTXID != 101 || paths[1].MaxTXID != 105 {
		t.Fatalf("L2 paths = %+v, want second file 101-105", paths)
	}

	if _, err := store.CalcSnapshotPlan(context.Background(), s.RemoteClient, "bkt", "db", 105); err != nil {
		t.Fatalf("calc snapshot plan: %s", err)
	}

	if err := s.WriteRemoteSnapshotTo(context.Background(), "bkt", "db", 105, io.Discard); err != nil {
		t.Fatalf("write remote snapshot: %s", err)
	}
}

func TestLargeDB_L0RetentionBoundsLocalState(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}

	pathA := sharedTestDB(t, "100mb", 100<<20)
	pathB := secondaryFixture(t, 100<<20)
	_, _, pageNB := expectedPostApplyChecksum(t, pathB)

	t0 := time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)
	s, now := newOpenStoreWithL0Retention(t)
	now.Store(&t0)

	storeDBFile(t, s, "bkt", "db", pathA)
	s.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 1); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatal(err)
		}
	})

	t1 := t0.Add(2 * time.Hour)
	now.Store(&t1)

	storeDBFile(t, s, "bkt", "db", pathB)
	s.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 1); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatal(err)
		}
	})

	s.WithTestTx(t, func(tx *sql.Tx) {
		var n int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM txns WHERE db_id = 1`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("txns count = %d, want 1 (only tx2 kept)", n)
		}

		if err := tx.QueryRow(`SELECT COUNT(*) FROM pages WHERE db_id = 1`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if uint32(n) > pageNB+8 {
			t.Fatalf("pages count = %d, want <= %d", n, pageNB+8)
		}
	})

	if err := s.WriteLocalSnapshotTo(context.Background(), "bkt", "db", 1, io.Discard); lfsb.ErrorCode(err) != "ENOTXID" {
		t.Fatalf("txid=1: err = %v, want ENOTXID", err)
	}
	if err := s.WriteLocalSnapshotTo(context.Background(), "bkt", "db", 2, io.Discard); err != nil {
		t.Fatalf("txid=2: %s", err)
	}
}

// -----------------------------------------------------------------------
// Group D - restore & PITR at size
// -----------------------------------------------------------------------

func TestLargeDB_RestoreContentIntegrity_Shrink(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}

	pathBig := sharedTestDB(t, "1500mb", 1500<<20)
	pathSmall := sharedTestDB(t, "500mb", 500<<20)

	wantChecksum, _, pageN := expectedPostApplyChecksum(t, pathBig)
	wantHash := hashPagesExceptLockPage(t, pathBig)

	s := newOpenStore(t, t.TempDir())
	storeDBFile(t, s, "bkt", "db", pathBig)
	storeDBFile(t, s, "bkt", "db", pathSmall)

	txid, err := s.RestoreToTx(context.Background(), "bkt", "db", 1)
	if err != nil {
		t.Fatal(err)
	}
	if txid != 3 {
		t.Fatalf("txid = %s, want 3", txid)
	}

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if db.Pos().PostApplyChecksum != wantChecksum {
		t.Fatalf("checksum = %016x, want %016x", db.Pos().PostApplyChecksum, wantChecksum)
	}
	if db.Commit != pageN {
		t.Fatalf("commit = %d, want %d", db.Commit, pageN)
	}

	exp := writeDatabaseToTempFile(t, s, "bkt", "db", 3)
	if hashPagesExceptLockPage(t, exp) != wantHash {
		t.Fatalf("restored content hash mismatch")
	}
	integrityCheckOK(t, exp)
}

func TestLargeDB_RestoreFromRemoteOnly(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}

	pathA := sharedTestDB(t, "100mb", 100<<20)
	pathB := secondaryFixture(t, 100<<20)
	wantHash := hashPagesExceptLockPage(t, pathA)

	t0 := time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)
	s, now := newOpenStoreWithL0Retention(t)
	now.Store(&t0)

	storeDBFile(t, s, "bkt", "db", pathA)
	compactUpToLevel(t, s, "bkt", "db", 2)

	t1 := t0.Add(2 * time.Hour)
	now.Store(&t1)

	storeDBFile(t, s, "bkt", "db", pathB)
	compactUpToLevel(t, s, "bkt", "db", 2)

	// Precondition: the local path is no longer available for tx1.
	if err := s.WriteLocalSnapshotTo(context.Background(), "bkt", "db", 1, io.Discard); lfsb.ErrorCode(err) != "ENOTXID" {
		t.Fatalf("precondition: err = %v, want ENOTXID", err)
	}

	txid, err := s.RestoreToTx(context.Background(), "bkt", "db", 1)
	if err != nil {
		t.Fatal(err)
	}
	if txid != 3 {
		t.Fatalf("txid = %s, want 3", txid)
	}

	exp := writeDatabaseToTempFile(t, s, "bkt", "db", 3)
	if hashPagesExceptLockPage(t, exp) != wantHash {
		t.Fatalf("restored content hash mismatch")
	}
	integrityCheckOK(t, exp)
}

func TestLargeDB_PITRByTimestamp(t *testing.T) {
	sizes := []int64{10 << 20}
	if !testing.Short() {
		sizes = append(sizes, 100<<20)
	}

	for _, size := range sizes {
		size := size
		t.Run(sizeLabel(size), func(t *testing.T) {
			pathA := sharedTestDB(t, strings.ToLower(sizeLabel(size)), size)
			pathB := secondaryFixture(t, size)
			wantHash := hashPagesExceptLockPage(t, pathA)

			t0 := time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)
			var cur time.Time
			s := newOpenStore(t, t.TempDir(), func(s *store.Store) {
				s.Now = func() time.Time { return cur }
			})

			cur = t0
			storeDBFile(t, s, "bkt", "db", pathA)
			compactUpToLevel(t, s, "bkt", "db", 2)

			cur = t0.Add(10 * time.Minute)
			storeDBFile(t, s, "bkt", "db", pathB)
			compactUpToLevel(t, s, "bkt", "db", 2)

			txid, err := s.FindTXIDByTimestamp(context.Background(), "bkt", "db", t0.Add(1*time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			if txid != 1 {
				t.Fatalf("txid = %s, want 1", txid)
			}

			restoredTxid, err := s.RestoreToTx(context.Background(), "bkt", "db", txid)
			if err != nil {
				t.Fatal(err)
			}

			exp := writeDatabaseToTempFile(t, s, "bkt", "db", restoredTxid)
			if hashPagesExceptLockPage(t, exp) != wantHash {
				t.Fatalf("restored content hash mismatch")
			}

			if _, err := s.FindTXIDByTimestamp(context.Background(), "bkt", "db", t0.Add(-1*time.Hour)); lfsb.ErrorCode(err) != "ENOTIMESTAMP" {
				t.Fatalf("err = %v, want ENOTIMESTAMP", err)
			}
		})
	}
}

func TestLargeDB_RestoreCheckDryRun(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}

	pathA := sharedTestDB(t, "100mb", 100<<20)
	pathB := secondaryFixture(t, 100<<20)

	t0 := time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)
	s, now := newOpenStoreWithL0Retention(t)
	now.Store(&t0)

	storeDBFile(t, s, "bkt", "db", pathA)
	compactUpToLevel(t, s, "bkt", "db", 2)

	t1 := t0.Add(2 * time.Hour)
	now.Store(&t1)
	storeDBFile(t, s, "bkt", "db", pathB)
	compactUpToLevel(t, s, "bkt", "db", 2)

	// Dry-run: remote-only txid should still succeed with output discarded
	// (this mirrors GET /db/restore/check).
	if err := s.WriteSnapshotTo(context.Background(), "bkt", "db", 1, io.Discard); err != nil {
		t.Fatalf("dry run: %s", err)
	}

	// Intra-L2 case: a distinct store where two txs are compacted together
	// into a single L2 file (1-2), so TXID 1 is not itself a range boundary.
	// Asking for a snapshot at TXID 1 must fail rather than silently return
	// the (wrong) snapshot at TXID 2.
	// Use a distinct cluster/db pair from the setup above: newOpenStore roots
	// its FileStorageClient at filepath.Dir(t.TempDir()), which is shared by
	// every t.TempDir() call within this same test, so reusing "bkt"/"db"
	// here would collide with the L2 files already written above.
	s2 := newOpenStore(t, t.TempDir())
	storeDBFile(t, s2, "bkt2", "db2", pathA)
	storeDBFile(t, s2, "bkt2", "db2", pathB)
	compactUpToLevel(t, s2, "bkt2", "db2", 2)

	paths, err := store.FindStoragePaths(context.Background(), s2.RemoteClient, "bkt2", "db2", 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 1 || paths[0].MinTXID != 1 || paths[0].MaxTXID != 2 {
		t.Fatalf("expected single L2 file 1-2, got %+v", paths)
	}

	if err := s2.WriteRemoteSnapshotTo(context.Background(), "bkt2", "db2", 1, io.Discard); err != lfsb.ErrTxNotAvailable {
		t.Fatalf("intra-L2 restore err = %v, want %v", err, lfsb.ErrTxNotAvailable)
	}
}

func TestLargeDB_InfoRestorablePaths(t *testing.T) {
	path := sharedTestDB(t, "10mb", 10<<20)
	path2 := secondaryFixture(t, 10<<20)

	s := newOpenStore(t, t.TempDir())

	storeDBFile(t, s, "bkt", "db", path)
	compactUpToLevel(t, s, "bkt", "db", 2)

	storeDBFile(t, s, "bkt", "db", path2)
	compactUpToLevel(t, s, "bkt", "db", 2)

	info, err := s.Info(context.Background(), "bkt", "db", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(info.RestorablePaths) != 2 {
		t.Fatalf("all=false: got %d paths, want 2 (first+last)", len(info.RestorablePaths))
	}
	if info.RestorablePaths[0].MinTXID != 1 || info.RestorablePaths[0].MaxTXID != 1 {
		t.Fatalf("first path = %+v, want 1-1", info.RestorablePaths[0])
	}
	if info.RestorablePaths[1].MinTXID != 2 || info.RestorablePaths[1].MaxTXID != 2 {
		t.Fatalf("last path = %+v, want 2-2", info.RestorablePaths[1])
	}
	for _, p := range info.RestorablePaths {
		if p.Metadata.IsZero() {
			t.Fatalf("path %+v has zero metadata", p)
		}
	}

	infoAll, err := s.Info(context.Background(), "bkt", "db", true)
	if err != nil {
		t.Fatal(err)
	}
	if len(infoAll.RestorablePaths) != 2 {
		t.Fatalf("all=true: got %d paths, want 2", len(infoAll.RestorablePaths))
	}
	for _, p := range infoAll.RestorablePaths {
		md, err := s.RemoteClient.Metadata(context.Background(), p)
		if err != nil {
			t.Fatal(err)
		}
		if p.Metadata.PostApplyChecksum != md.PostApplyChecksum {
			t.Fatalf("metadata mismatch for %+v", p)
		}
	}

	// Empty/uncompacted db (distinct cluster/db so it doesn't see the files
	// written above under the same FileStorageClient root): Info returns nil
	// RestorablePaths, no error.
	infoEmpty, err := s.Info(context.Background(), "bkt-empty", "db-empty", false)
	if err != nil {
		t.Fatal(err)
	}
	if infoEmpty.RestorablePaths != nil {
		t.Fatalf("expected nil RestorablePaths, got %+v", infoEmpty.RestorablePaths)
	}
}

// -----------------------------------------------------------------------
// Group E - corruption detection
// -----------------------------------------------------------------------

func TestLargeDB_DetectsLocalPageCorruption(t *testing.T) {
	path := sharedTestDB(t, "10mb", 10<<20)

	s := newOpenStore(t, t.TempDir())
	storeDBFile(t, s, "bkt", "db", path)

	s.WithTestTx(t, func(tx *sql.Tx) {
		var data []byte
		if err := tx.QueryRow(`SELECT data FROM pages WHERE db_id = 1 AND pgno = 1000`).Scan(&data); err != nil {
			t.Fatal(err)
		}
		data[0] ^= 0xFF // flip a byte, leave the chksum column untouched

		if _, err := tx.Exec(`UPDATE pages SET data = ? WHERE db_id = 1 AND pgno = 1000`, data); err != nil {
			t.Fatal(err)
		}
	})

	if err := s.WriteLocalSnapshotTo(context.Background(), "bkt", "db", 1, io.Discard); err == nil ||
		!strings.Contains(err.Error(), "stored page checksum does not match calculated") {
		t.Fatalf("err = %v, want error containing %q", err, "stored page checksum does not match calculated")
	}

	// Advance the db forward with a small append-only tx (a brand new page
	// beyond the current commit) so restoring to tx1 forces a re-snapshot
	// rather than short-circuiting as a no-op "restore to current position".
	// This deliberately avoids touching pgno 1000 again: re-writing it would
	// itself trip an (unrelated) EBADCHECKSUM error in insertPages, since it
	// recomputes the previous page's checksum from the now-corrupted stored
	// bytes rather than trusting the stored chksum column.
	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}

	newPgno := db.Commit + 1
	newPageData := bytes.Repeat([]byte("Z"), int(db.PageSize))
	postApplyChecksum := ltx.ChecksumFlag | (db.PostApplyChecksum ^ ltx.ChecksumPage(newPgno, newPageData))

	spec := &ltx.FileSpec{
		Header: ltx.Header{
			Version:          ltx.Version,
			PageSize:         db.PageSize,
			Commit:           newPgno,
			MinTXID:          db.TXID + 1,
			MaxTXID:          db.TXID + 1,
			PreApplyChecksum: db.PostApplyChecksum,
		},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: newPgno}, Data: newPageData}},
		Trailer: ltx.Trailer{PostApplyChecksum: postApplyChecksum},
	}

	if _, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, spec), nil); err != nil {
		t.Fatal(err)
	}

	if _, err := s.RestoreToTx(context.Background(), "bkt", "db", 1); err == nil {
		t.Fatalf("expected restore to fail due to corrupted page")
	}
}

func TestLargeDB_DetectsRemoteFileCorruption(t *testing.T) {
	path := sharedTestDB(t, "10mb", 10<<20)

	dir := t.TempDir()
	remoteDir := filepath.Dir(dir)
	s := newOpenStore(t, dir)

	storeDBFile(t, s, "bkt", "db", path)
	compactUpToLevel(t, s, "bkt", "db", 2)

	paths, err := store.FindStoragePaths(context.Background(), s.RemoteClient, "bkt", "db", 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 1 {
		t.Fatalf("expected 1 L2 file, got %d", len(paths))
	}

	relPath, err := store.FormatStoragePath(paths[0], os.PathSeparator)
	if err != nil {
		t.Fatal(err)
	}
	fullPath := filepath.Join(remoteDir, relPath)

	fi, err := os.Stat(fullPath)
	if err != nil {
		t.Fatal(err)
	}

	f, err := os.OpenFile(fullPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	mid := fi.Size() / 2
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, mid); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xFF
	if _, err := f.WriteAt(b, mid); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := s.WriteRemoteSnapshotTo(context.Background(), "bkt", "db", 1, io.Discard); err == nil {
		t.Fatalf("expected error from corrupted remote file")
	}
}

// -----------------------------------------------------------------------
// Group F - memory & throughput sanity
// -----------------------------------------------------------------------

func TestLargeDB_MemStoreDatabase(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}
	testingutil.SkipUntilFixed(t, "F1: Store.WriteTx (store/store.go) buffers the entire LTX page set in "+
		"memory before opening the sqlite tx, so StoreDatabase of an N-byte DB needs >= N bytes of heap; "+
		"an OOM risk on small EC2 instances for POST /db/upload of a large database")

	path := sharedTestDB(t, "100mb", 100<<20)
	s := newOpenStore(t, t.TempDir())

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	runtime.GC()
	stop := startMemSampler()
	if _, err := s.StoreDatabase(context.Background(), "bkt", "db", f); err != nil {
		t.Fatal(err)
	}
	peakDelta := stop()

	t.Logf("peakDelta = %d bytes (%.1f MB)", peakDelta, float64(peakDelta)/(1<<20))
	if peakDelta >= 64<<20 {
		t.Fatalf("peakDelta = %d, want < %d (64MB)", peakDelta, 64<<20)
	}
}

func TestLargeDB_MemRestore(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}
	testingutil.SkipUntilFixed(t, "F2: RestoreToTx streams the snapshot to a temp file but then feeds it "+
		"through WriteTx, which buffers every page in memory (same root cause as F1); PITR restore of a "+
		"large DB is an OOM risk exactly when you need it most")

	pathA := sharedTestDB(t, "100mb", 100<<20)
	pathB := secondaryFixture(t, 100<<20)

	s := newOpenStore(t, t.TempDir())
	storeDBFile(t, s, "bkt", "db", pathA)
	storeDBFile(t, s, "bkt", "db", pathB)

	runtime.GC()
	stop := startMemSampler()
	if _, err := s.RestoreToTx(context.Background(), "bkt", "db", 1); err != nil {
		t.Fatal(err)
	}
	peakDelta := stop()

	t.Logf("peakDelta = %d bytes (%.1f MB)", peakDelta, float64(peakDelta)/(1<<20))
	if peakDelta >= 64<<20 {
		t.Fatalf("peakDelta = %d, want < %d (64MB)", peakDelta, 64<<20)
	}
}

func TestLargeDB_MemSnapshotStreaming(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}

	path := sharedTestDB(t, "1500mb", 1500<<20)
	s := newOpenStore(t, t.TempDir())
	storeDBFile(t, s, "bkt", "db", path)

	f, err := os.CreateTemp(t.TempDir(), "snapshot-*.ltx")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	runtime.GC()
	stop := startMemSampler()
	if err := s.WriteSnapshotTo(context.Background(), "bkt", "db", 1, f); err != nil {
		t.Fatal(err)
	}
	peakDelta := stop()

	t.Logf("peakDelta = %d bytes (%.1f MB)", peakDelta, float64(peakDelta)/(1<<20))
	if peakDelta >= 256<<20 {
		t.Fatalf("peakDelta = %d, want < %d (256MB)", peakDelta, 256<<20)
	}
}

func TestLargeDB_Throughput(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}

	for _, size := range []int64{100 << 20, 1500 << 20} {
		size := size
		t.Run(sizeLabel(size), func(t *testing.T) {
			path := sharedTestDB(t, strings.ToLower(sizeLabel(size)), size)
			// A small second tx so RestoreToTx below exercises the full
			// snapshot + re-apply path rather than short-circuiting on
			// "already at requested position".
			path2 := sharedTestDB(t, "10mb", 10<<20)

			s := newOpenStore(t, t.TempDir())

			runStage := func(stage string, timeout time.Duration, fn func(ctx context.Context) error) {
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				defer cancel()

				start := time.Now()
				err := fn(ctx)
				elapsed := time.Since(start)
				if err != nil {
					t.Fatalf("%s: %s (after %s)", stage, err, elapsed)
				}

				mbps := float64(size) / (1 << 20) / elapsed.Seconds()
				t.Logf("%s: %.1f MB/s (%s)", stage, mbps, elapsed)
				if mbps < 0.5 {
					t.Fatalf("%s: throughput too low: %.2f MB/s", stage, mbps)
				}
			}

			runStage("StoreDatabase", 10*time.Minute, func(ctx context.Context) error {
				f, err := os.Open(path)
				if err != nil {
					return err
				}
				defer func() { _ = f.Close() }()
				_, err = s.StoreDatabase(ctx, "bkt", "db", f)
				return err
			})

			storeDBFile(t, s, "bkt", "db", path2)

			runStage("CompactToL3", 10*time.Minute, func(ctx context.Context) error {
				var firstErr error
				s.WithTestTx(t, func(tx *sql.Tx) {
					for lvl := 1; lvl <= 3; lvl++ {
						if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", lvl); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION && firstErr == nil {
							firstErr = err
						}
					}
				})
				return firstErr
			})

			runStage("WriteSnapshotTo", 10*time.Minute, func(ctx context.Context) error {
				return s.WriteSnapshotTo(ctx, "bkt", "db", 1, io.Discard)
			})

			runStage("RestoreToTx", 10*time.Minute, func(ctx context.Context) error {
				_, err := s.RestoreToTx(ctx, "bkt", "db", 1)
				return err
			})
		})
	}
}

// -----------------------------------------------------------------------
// Group G - malformed / boundary inputs
// -----------------------------------------------------------------------

func TestLargeDB_TruncatedInputFails(t *testing.T) {
	path := sharedTestDB(t, "10mb", 10<<20)

	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	truncPath := filepath.Join(t.TempDir(), "truncated.sqlite3")
	if err := os.WriteFile(truncPath, data[:fi.Size()-1000], 0o644); err != nil {
		t.Fatal(err)
	}

	s := newOpenStore(t, t.TempDir())

	f, err := os.Open(truncPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	if _, err := s.StoreDatabase(context.Background(), "bkt", "db", f); err == nil || !strings.Contains(err.Error(), "read page") {
		t.Fatalf("err = %v, want error containing %q", err, "read page")
	}

	if _, err := s.FindDBByName(context.Background(), "bkt", "db"); err != lfsb.ErrDatabaseNotFound {
		t.Fatalf("FindDBByName err = %v, want %v", err, lfsb.ErrDatabaseNotFound)
	}

	paths, err := store.FindStoragePaths(context.Background(), s.RemoteClient, "bkt", "db", 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 0 {
		t.Fatalf("expected no L1 files, got %d", len(paths))
	}
}

func TestLargeDB_InvalidHeaderFails(t *testing.T) {
	cases := map[string][]byte{
		"TooShort":   bytes.Repeat([]byte{0x01}, 50),
		"WrongMagic": bytes.Repeat([]byte{0x02}, 150),
	}

	for name, data := range cases {
		data := data
		t.Run(name, func(t *testing.T) {
			s := newOpenStore(t, t.TempDir())

			if _, err := s.StoreDatabase(context.Background(), "bkt", "db", bytes.NewReader(data)); lfsb.ErrorCode(err) != "EBADHEADER" {
				t.Fatalf("err = %v, want EBADHEADER", err)
			}

			if _, err := s.FindDBByName(context.Background(), "bkt", "db"); err != lfsb.ErrDatabaseNotFound {
				t.Fatalf("FindDBByName err = %v, want %v", err, lfsb.ErrDatabaseNotFound)
			}
		})
	}
}

func TestLargeDB_64KPageLockBoundary(t *testing.T) {
	if testing.Short() {
		t.Skip("needs ~4GB RAM and a ~1.1GB fixture, skipping in short mode")
	}

	sharedTestDBMu.Lock()
	path := filepath.Join("testdata", "64k-1gb.sqlite3")
	testingutil.GenerateDBWithPageSizeIfNotExists(t, path, 65536, 1100<<20)
	sharedTestDBMu.Unlock()

	wantChecksum, pageSize, pageN := expectedPostApplyChecksum(t, path)
	wantHash := hashPagesExceptLockPage(t, path)

	s := newOpenStore(t, t.TempDir())

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	pos, err := s.StoreDatabase(context.Background(), "bkt", "db", f)
	if err != nil {
		t.Fatal(err)
	}
	if pos.TXID != 1 {
		t.Fatalf("TXID = %s, want 1", pos.TXID)
	}
	if pos.PostApplyChecksum != wantChecksum {
		t.Fatalf("PostApplyChecksum = %016x, want %016x", pos.PostApplyChecksum, wantChecksum)
	}

	exp := writeDatabaseToTempFile(t, s, "bkt", "db", 1)
	fi, err := os.Stat(exp)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := fi.Size(), int64(pageN)*int64(pageSize); got != want {
		t.Fatalf("exported size = %d, want %d", got, want)
	}
	if hashPagesExceptLockPage(t, exp) != wantHash {
		t.Fatalf("exported content hash mismatch")
	}
	integrityCheckOK(t, exp)
}
