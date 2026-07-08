package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// newRawStore returns a fully-wired *store.Store (test compaction levels,
// CompactionEnabled=false) backed by sharedDir, without going through
// newStore/newOpenStore's TempDir()-derived remote path convention. Used by
// the singleton suite so that multiple independent Stores can be pointed at
// exactly the same remote directory.
func newRawStore(tb testing.TB, sharedDir string) *store.Store {
	tb.Helper()
	// NOTE: Store.Open() places server.db at filepath.Dir(Path), not Path
	// itself. testing.T.TempDir() calls within one test share a common
	// parent, so two stores built from `tb.TempDir()` directly would
	// silently share one sqlite database. Nest an extra path component so
	// each store's server.db parent is unique.
	s := store.NewStore(&lfsb.Config{Path: filepath.Join(tb.TempDir(), "data")})
	s.CompactionEnabled = false
	s.RemoteClient = NewFileStorageClient(sharedDir)
	s.Levels = []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: 1 * time.Minute},
		{Level: 2, Interval: 10 * time.Minute},
		{Level: 3, Interval: 20 * time.Minute},
	}
	if err := s.Open(context.Background()); err != nil {
		tb.Fatal(err)
	}
	return s
}

// ---------------------------------------------------------------------------
// Suite D - DropDB vs concurrent activity
// ---------------------------------------------------------------------------

func TestDefect_DropDBConcurrentCompactionLeavesOrphanRemoteFiles(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D3: DropDB sweeps remote storage before its sqlite tx (retention.go); a compaction interleaved after the sweep re-uploads a file, leaving an orphan remote file that poisons StorageTXIDRange seeding for a recreated db of the same name")

	dir := t.TempDir()
	s := newStore(t, dir)
	hc := newHookClient(NewFileStorageClient(filepath.Dir(dir)))
	s.RemoteClient = hc
	if err := s.Open(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	b := testingutil.NewStatefulBlob(0, 512)
	for i := 0; i < 3; i++ {
		if _, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, int64(i+1)*512), nil); err != nil {
			t.Fatal(err)
		}
	}
	compactUpToLevel(t, s, "bkt", "db", 1)

	if _, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, 4*512), nil); err != nil {
		t.Fatal(err)
	}

	swept := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	hc.setBeforeDeleteFiles(func(paths []store.StoragePath) {
		for _, p := range paths {
			if p.Level == 1 {
				once.Do(func() {
					close(swept)
					<-resume
				})
				return
			}
		}
	})

	dropDone := make(chan error, 1)
	go func() {
		dropDone <- s.DropDB(ctx, "bkt", "db")
	}()

	<-swept

	s.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 1); err != nil {
			t.Fatalf("racing compaction: %s", err)
		}
	})

	close(resume)

	if err := <-dropDone; err != nil {
		t.Fatalf("DropDB: %s", err)
	}

	paths, err := store.FindStoragePaths(ctx, hc, "bkt", "db", 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 0 {
		t.Fatalf("[D3] found orphan remote L1 file(s) after DropDB: %v", paths)
	}

	t.Run("corruption", func(t *testing.T) {
		newBlob := testingutil.NewStatefulBlob(99, 512)
		newHist := newPosHistory()
		for i := 0; i < 5; i++ {
			pos, err := s.WriteTx(ctx, "bkt", "db", newBlob.Extend(t, int64(i+1)*512), nil)
			if err != nil {
				t.Fatal(err)
			}
			newHist.record(pos)
			if err := s.ProcessCompactions(ctx, 1); err != nil {
				t.Fatalf("ProcessCompactions: %s", err)
			}
		}

		assertLevelInvariants(t, hc, "bkt", "db", 5)
		assertRestorable(t, s, "bkt", "db", 5, newHist)
	})
}

func TestConcurrency_DropDBVsWriteTx_NoResurrection(t *testing.T) {
	for iter := 0; iter < 25; iter++ {
		iter := iter
		t.Run(fmt.Sprintf("iter%d", iter), func(t *testing.T) {
			s := newOpenStore(t, t.TempDir())
			ctx := context.Background()

			b := testingutil.NewStatefulBlob(int64(iter), 512)
			for i := 0; i < 3; i++ {
				if _, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, int64(i+1)*512), nil); err != nil {
					t.Fatal(err)
				}
			}

			var wg sync.WaitGroup
			wg.Add(2)

			var dropErr error
			go func() {
				defer wg.Done()
				dropErr = s.DropDB(ctx, "bkt", "db")
			}()

			var writerErrs []error
			go func() {
				defer wg.Done()
				cur := b
				for attempt := 0; attempt < 10; attempt++ {
					size := int64(cur.Commit()+1) * 512
					_, err := s.WriteTx(ctx, "bkt", "db", cur.Extend(t, size), nil)
					writerErrs = append(writerErrs, err)
					if err == nil {
						return
					}

					var pmErr *ltx.PosMismatchError
					if errors.As(err, &pmErr) && pmErr.Pos == (ltx.Pos{}) {
						// The db row was wiped by a concurrent DropDB (FK CASCADE
						// zeroed pos); a fresh chain must start at MinTXID==1.
						cur = testingutil.NewStatefulBlob(int64(1000+attempt), 512)
						continue
					}

					t.Errorf("attempt %d: unexpected error: %s", attempt, err)
					return
				}
			}()

			wg.Wait()

			if dropErr != nil {
				t.Fatalf("DropDB: %s", dropErr)
			}

			for _, err := range writerErrs {
				if err == nil {
					continue
				}
				var pmErr *ltx.PosMismatchError
				if errors.As(err, &pmErr) {
					continue
				}
				t.Fatalf("unexpected non-PosMismatch error leaked from WriteTx: %s", err)
			}

			db, err := s.FindDBByName(ctx, "bkt", "db")
			if err != nil {
				if !errors.Is(err, lfsb.ErrDatabaseNotFound) {
					t.Fatalf("unexpected FindDBByName error: %s", err)
				}
				paths, ferr := store.FindStoragePaths(ctx, s.RemoteClient, "bkt", "db", 1, nil)
				if ferr != nil {
					t.Fatal(ferr)
				}
				if len(paths) != 0 {
					t.Fatalf("db gone locally but remote still has files: %v", paths)
				}
				return
			}

			if db.TXID == 0 {
				t.Fatal("db exists but has no txns")
			}
			s.WithTestTx(t, func(tx *sql.Tx) {
				assertTxnChainContiguous(t, tx, "bkt", "db")

				var minTXID ltx.TXID
				if err := tx.QueryRow(`
					SELECT MIN(t.min_txid) FROM txns t
					JOIN databases d ON d.id = t.db_id
					WHERE d.cluster = ? AND d.name = ?
				`, "bkt", "db").Scan(&minTXID); err != nil {
					t.Fatalf("query min txn: %s", err)
				}
				if minTXID != 1 {
					t.Fatalf("chain exists but does not start at TXID 1 (partial resurrection): min=%s", minTXID)
				}
			})
		})
	}
}

// ---------------------------------------------------------------------------
// Suite E - singleton assumption (two servers, one bucket / one volume)
// ---------------------------------------------------------------------------

func TestDefect_TwoStoresOneBucket_DivergentLineagesCorruptLevel(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D4: no singleton fencing for a bucket; WriteFile is a blind PUT (s3.go, FileStorageClient rename), so two Stores sharing one bucket interleave incompatible lineages under identical keys")

	runCase := func(t *testing.T, interleaved bool) {
		sharedDir := t.TempDir()
		ctx := context.Background()

		sA := newRawStore(t, sharedDir)
		sB := newRawStore(t, sharedDir)

		var hcA, hcB *hookClient
		if interleaved {
			// Wrap both stores' remote clients so we can force their
			// per-level compactions to actually race: each barrier below
			// releases only once BOTH sides have reached their WriteFile
			// call for that level, guaranteeing both computed their
			// (colliding) target key from the same pre-write remote state.
			hcA = newHookClient(NewFileStorageClient(sharedDir))
			hcB = newHookClient(NewFileStorageClient(sharedDir))
			sA.RemoteClient = hcA
			sB.RemoteClient = hcB
		}

		blobA := testingutil.NewStatefulBlob(1, 512)
		blobB := testingutil.NewStatefulBlob(2, 512)
		histA := newPosHistory()
		histB := newPosHistory()

		for i := 0; i < 4; i++ {
			pos, err := sA.WriteTx(ctx, "bkt", "db", blobA.Extend(t, int64(i+1)*512), nil)
			if err != nil {
				t.Fatal(err)
			}
			histA.record(pos)

			pos, err = sB.WriteTx(ctx, "bkt", "db", blobB.Extend(t, int64(i+1)*512), nil)
			if err != nil {
				t.Fatal(err)
			}
			histB.record(pos)
		}

		if interleaved {
			// Run each level's compaction for A and B truly concurrently (as
			// two goroutines) so their read-remote-state / write-remote-file
			// steps can actually race -- calling them back-to-back in program
			// order (as in the "Sequential" case below) never overlaps, so
			// the second store's minTXID computation always observes the
			// first's already-uploaded file and safely no-ops (ENOCOMPACTION)
			// instead of colliding.
			for lvl := 1; lvl <= 2; lvl++ {
				// Both sides block right before their WriteFile call (i.e.
				// after they've already read the -- identical, stale --
				// remote state and computed the same target key). Once both
				// have arrived, release A and let it finish its write
				// completely, THEN release B, so B deterministically
				// overwrites A's file (last-writer-wins) rather than leaving
				// the outcome to OS scheduling luck.
				atA := make(chan struct{})
				atB := make(chan struct{})
				releaseA := make(chan struct{})
				releaseB := make(chan struct{})
				var onceA, onceB sync.Once

				hcA.setBeforeWriteFile(func(p store.StoragePath) {
					if p.Level == lvl {
						onceA.Do(func() {
							close(atA)
							<-releaseA
						})
					}
				})
				hcB.setBeforeWriteFile(func(p store.StoragePath) {
					if p.Level == lvl {
						onceB.Do(func() {
							close(atB)
							<-releaseB
						})
					}
				})

				doneA := make(chan struct{})
				doneB := make(chan struct{})
				go func() {
					defer close(doneA)
					sA.WithTestTx(t, func(tx *sql.Tx) {
						if _, err := sA.CompactDBToLevel(ctx, tx, "bkt", "db", lvl); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
							t.Errorf("sA compact L%d: %s", lvl, err)
						}
					})
				}()
				go func() {
					defer close(doneB)
					sB.WithTestTx(t, func(tx *sql.Tx) {
						if _, err := sB.CompactDBToLevel(ctx, tx, "bkt", "db", lvl); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
							t.Errorf("sB compact L%d: %s", lvl, err)
						}
					})
				}()

				<-atA
				<-atB
				close(releaseA)
				<-doneA // A's write (and whole compaction tx) fully lands first.
				close(releaseB)
				<-doneB // B's write overwrites A's file, deterministically.
			}
		} else {
			compactUpToLevel(t, sA, "bkt", "db", 2)
			compactUpToLevel(t, sB, "bkt", "db", 2)
		}

		third := newRawStore(t, sharedDir)
		var buf bytes.Buffer
		err := third.WriteRemoteSnapshotTo(ctx, "bkt", "db", 4, &buf)
		if err == nil {
			dec := ltx.NewDecoder(bytes.NewReader(buf.Bytes()))
			if verr := dec.Verify(); verr != nil {
				t.Fatalf("[D4] a fresh third store's snapshot does not verify (mixed lineage): %s", verr)
			}
			got := dec.Trailer().PostApplyChecksum
			wantA, _ := histA.checksum(4)
			wantB, _ := histB.checksum(4)
			if got != wantA && got != wantB {
				t.Fatalf("[D4] third store's snapshot checksum %016x matches neither A (%016x) nor B (%016x) -- hybrid lineage", got, wantA, wantB)
			}
		} else {
			t.Logf("[D4] third store's snapshot failed outright (mixed-lineage checksum-chain break): %s", err)
		}

		// Even a "clean" full overwrite must not silently break the loser's own
		// ability to restore its own lineage from the (now shared, clobbered)
		// bucket -- assert via the remote path specifically (sA's local sqlite
		// still has its own data untouched and would otherwise mask this).
		var bufA bytes.Buffer
		if err := sA.WriteRemoteSnapshotTo(ctx, "bkt", "db", 4, &bufA); err != nil {
			t.Fatalf("[D4] sA cannot restore its own lineage from the now-shared bucket: %s", err)
		}
		decA := ltx.NewDecoder(bytes.NewReader(bufA.Bytes()))
		if err := decA.Verify(); err != nil {
			t.Fatalf("[D4] sA's remote snapshot does not verify: %s", err)
		}
		wantA, _ := histA.checksum(4)
		if got := decA.Trailer().PostApplyChecksum; got != wantA {
			t.Fatalf("[D4] sA's remote snapshot checksum=%016x, want %016x (own lineage clobbered by peer store)", got, wantA)
		}
	}

	t.Run("Sequential", func(t *testing.T) { runCase(t, false) })
	t.Run("Interleaved", func(t *testing.T) { runCase(t, true) })
}

func TestDefect_SecondServerFreshLocalState_CompactionLivelock(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D5: fresh-local-state server on a used bucket computes minTXID = remote L1 max + 1, which can fall inside the bootstrap snapshot txn; findTxnByMinTXID then fails forever and ProcessCompaction never marks the request complete, so L1 never advances though /pos keeps climbing")

	sharedDir := t.TempDir()
	ctx := context.Background()

	a := newRawStore(t, sharedDir)
	blobA := testingutil.NewStatefulBlob(1, 512)
	for i := 0; i < 10; i++ {
		if _, err := a.WriteTx(ctx, "bkt", "db", blobA.Extend(t, int64(i+1)*512), nil); err != nil {
			t.Fatal(err)
		}
	}
	compactUpToLevel(t, a, "bkt", "db", 1)

	for i := 10; i < 12; i++ {
		if _, err := a.WriteTx(ctx, "bkt", "db", blobA.Extend(t, int64(i+1)*512), nil); err != nil {
			t.Fatal(err)
		}
	}

	var snap bytes.Buffer
	if err := a.WriteSnapshotTo(ctx, "bkt", "db", 12, &snap); err != nil {
		t.Fatal(err)
	}

	b := newRawStore(t, sharedDir)
	pos, err := b.WriteTx(ctx, "bkt", "db", bytes.NewReader(snap.Bytes()), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := pos.TXID, ltx.TXID(12); got != want {
		t.Fatalf("bootstrap pos=%s, want %s", got, want)
	}

	if err := b.ProcessCompactions(ctx, 1); err != nil {
		t.Fatal(err)
	}

	// tx 13, continuing the same lineage as the transferred snapshot.
	if _, err := b.WriteTx(ctx, "bkt", "db", blobA.Extend(t, 13*512), nil); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2; i++ {
		if err := b.ProcessCompactions(ctx, 1); err != nil {
			t.Fatal(err)
		}
	}

	_, l1max, err := store.StorageTXIDRange(ctx, b.RemoteClient, "bkt", "db", 1)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := l1max, ltx.TXID(13); got != want {
		t.Fatalf("[D5] L1 max TXID=%s, want %s (compaction livelock: the L0->L1 floor fell inside the bootstrap snapshot txn)", got, want)
	}
	assertLevelInvariants(t, b.RemoteClient, "bkt", "db", 13)
}

func TestDefect_TwoStoresOneBucket_RetentionDeletesPeerFiles(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D6: a peer's retention horizon is applied without coordination and deletes files another instance's restore plans still need (retention.go EnforceRemoteRetention)")

	sharedDir := t.TempDir()
	ctx := context.Background()

	a := newRawStore(t, sharedDir)
	a.Levels[1].Retention = time.Nanosecond

	blob := testingutil.NewStatefulBlob(1, 512)
	for i := 0; i < 2; i++ {
		if _, err := a.WriteTx(ctx, "bkt", "db", blob.Extend(t, int64(i+1)*512), nil); err != nil {
			t.Fatal(err)
		}
	}
	a.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := a.CompactDBToLevel(ctx, tx, "bkt", "db", 1); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatal(err)
		}
	})

	for i := 2; i < 4; i++ {
		if _, err := a.WriteTx(ctx, "bkt", "db", blob.Extend(t, int64(i+1)*512), nil); err != nil {
			t.Fatal(err)
		}
	}
	a.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := a.CompactDBToLevel(ctx, tx, "bkt", "db", 1); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatal(err)
		}
	})

	// Compact both L1 files into L2; EnforceRemoteRetention (1ns) deletes both
	// source L1 files (1-2, 3-4).
	a.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := a.CompactDBToLevel(ctx, tx, "bkt", "db", 2); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatal(err)
		}
	})

	var snap bytes.Buffer
	if err := a.WriteSnapshotTo(ctx, "bkt", "db", 4, &snap); err != nil {
		t.Fatal(err)
	}
	b := newRawStore(t, sharedDir)
	if _, err := b.WriteTx(ctx, "bkt", "db", bytes.NewReader(snap.Bytes()), nil); err != nil {
		t.Fatal(err)
	}

	if err := b.WriteRemoteSnapshotTo(ctx, "bkt", "db", 2, io.Discard); err != nil {
		t.Fatalf("[D6] txid 2 was L2-aligned and restorable before A's peer retention pass, now: %s", err)
	}
}

func TestCompactionLevels_ValidateRetentionVsNextInterval(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D6b: CompactionLevels.Validate does not enforce Retention(L) > Interval(L+1), so a peer's aggressive L1 retention can silently undercut L2's restore granularity")

	levels := store.CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: 10 * time.Second, Retention: time.Nanosecond},
		{Level: 2, Interval: 10 * time.Minute, Retention: 30 * 24 * time.Hour},
	}

	if err := levels.Validate(); err == nil {
		t.Fatalf("[D6b] Validate() accepted L1 retention (1ns) <= L2 interval (10m); want rejection")
	}
}

func TestDefect_SecondOpenOnSameDataPath_NoGuardAndTempDirClobbered(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D8: Store.Open unconditionally os.RemoveAll(TempDir()) with no flock/pidfile guard, so a second opener on the same data path silently destroys the first server's in-flight temp files")

	dir := t.TempDir()
	cfg := &lfsb.Config{Path: dir}

	newWired := func() *store.Store {
		s := store.NewStore(cfg)
		s.CompactionEnabled = false
		s.RemoteClient = NewFileStorageClient(t.TempDir())
		s.Levels = []*store.CompactionLevel{
			{Level: 0},
			{Level: 1, Interval: 1 * time.Minute},
			{Level: 2, Interval: 10 * time.Minute},
			{Level: 3, Interval: 20 * time.Minute},
		}
		return s
	}

	s1 := newWired()
	if err := s1.Open(context.Background()); err != nil {
		t.Fatal(err)
	}

	f, err := os.CreateTemp(s1.TempDir(), "restore-*.ltx")
	if err != nil {
		t.Fatal(err)
	}
	sentinel := f.Name()
	_ = f.Close()

	s2 := newWired()
	s2.RemoteClient = s1.RemoteClient
	err = s2.Open(context.Background())

	_, statErr := os.Stat(sentinel)
	sentinelExists := statErr == nil

	if err == nil && !sentinelExists {
		t.Fatalf("[D8] second Store.Open on the same data path silently succeeded and clobbered the first opener's in-flight temp file %s", sentinel)
	}

	// Secondary [PASS-today] assertion: even in the defect case, the second
	// open must not corrupt server.db; sqlite's WAL mode tolerates the double open.
	s1.WithTestTx(t, func(tx *sql.Tx) {
		var res string
		if err := tx.QueryRow(`PRAGMA integrity_check`).Scan(&res); err != nil {
			t.Fatalf("integrity_check: %s", err)
		}
		if res != "ok" {
			t.Fatalf("integrity_check: %s", res)
		}
	})
}
