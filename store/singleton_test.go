package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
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
	// Nest an extra "data" path component under tb.TempDir() (harmless,
	// kept for historical parity with other callers in this package -
	// Store.Open() places server.db inside Path itself since F-11, so each
	// tb.TempDir() call already gets its own unique server.db regardless).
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

// TestDefect_TwoStoresOneBucket_DivergentLineagesCorruptLevel exercises D4:
// two *Store instances with distinct data paths (newRawStore) sharing one
// remote bucket used to interleave/clobber each other's compactions under
// identical remote keys, since the local flock (acquireSingletonLock) only
// protects a single data path.
//
// Fixed by the bucket-scoped singleton lease (store/lease.go): sA opens
// first and wins the lease the moment it first compacts; sB, sharing the
// same bucket, never holds it and so is refused (ELEASE) before it can ever
// call RemoteClient.WriteFile -- deterministically, whether or not the two
// stores' attempts are made to race head-on. sA's lineage and restorability
// are therefore never touched by sB, in contrast to the old assertion (that
// sB's write would corrupt/clobber sA's).
func TestDefect_TwoStoresOneBucket_DivergentLineagesCorruptLevel(t *testing.T) {
	runCase := func(t *testing.T, raceCompactions bool) {
		sharedDir := t.TempDir()
		ctx := context.Background()

		sA := newRawStore(t, sharedDir)
		sB := newRawStore(t, sharedDir)

		blobA := testingutil.NewStatefulBlob(1, 512)
		blobB := testingutil.NewStatefulBlob(2, 512)
		histA := newPosHistory()

		for i := 0; i < 4; i++ {
			pos, err := sA.WriteTx(ctx, "bkt", "db", blobA.Extend(t, int64(i+1)*512), nil)
			if err != nil {
				t.Fatal(err)
			}
			histA.record(pos)

			// sB's own local writes are unaffected by the bucket lease (they
			// never touch RemoteClient directly) -- only its later attempt to
			// actually publish/prune the SHARED bucket must be refused.
			if _, err := sB.WriteTx(ctx, "bkt", "db", blobB.Extend(t, int64(i+1)*512), nil); err != nil {
				t.Fatal(err)
			}
		}

		compactB := func(lvl int) error {
			var err error
			sB.WithTestTx(t, func(tx *sql.Tx) {
				_, err = sB.CompactDBToLevel(ctx, tx, "bkt", "db", lvl)
			})
			return err
		}

		if raceCompactions {
			// Establish sA as the lease holder first -- a real deployment's
			// active writer would already hold it long before a second
			// instance ever points at the same bucket -- then race a further
			// compaction round against sB's doomed attempt head-on, so the
			// check is proven to hold up even when both stores hit it at the
			// exact same instant, not just when sA has a comfortable head
			// start on the very first attempt (which one of them acquires
			// the never-yet-claimed lease is otherwise an inherent, and
			// uninteresting, race).
			compactUpToLevel(t, sA, "bkt", "db", 1)

			var wg sync.WaitGroup
			wg.Add(2)
			var errB error
			go func() {
				defer wg.Done()
				compactUpToLevel(t, sA, "bkt", "db", 2)
			}()
			go func() {
				defer wg.Done()
				errB = compactB(1)
			}()
			wg.Wait()
			if lfsb.ErrorCode(errB) != lfsb.ELEASE {
				t.Fatalf("[D4] sB compact L1 raced against sA: err=%v, want ELEASE", errB)
			}
		} else {
			compactUpToLevel(t, sA, "bkt", "db", 2)
		}

		// However/whenever sB tries, every level is refused -- it never
		// becomes the lease holder just because sA finished first.
		for _, lvl := range []int{1, 2} {
			if err := compactB(lvl); lfsb.ErrorCode(err) != lfsb.ELEASE {
				t.Fatalf("[D4] sB compact L%d: err=%v, want ELEASE (lease held by sA)", lvl, err)
			}
		}

		// The shared bucket contains ONLY sA's lineage: a fresh third store's
		// snapshot must verify and match sA's checksum exactly -- never a
		// hybrid, and never sB's.
		third := newRawStore(t, sharedDir)
		var buf bytes.Buffer
		if err := third.WriteRemoteSnapshotTo(ctx, "bkt", "db", 4, &buf); err != nil {
			t.Fatalf("[D4] third store's snapshot: %s", err)
		}
		dec := ltx.NewDecoder(bytes.NewReader(buf.Bytes()))
		if err := dec.Verify(); err != nil {
			t.Fatalf("[D4] third store's snapshot does not verify: %s", err)
		}
		wantA, _ := histA.checksum(4)
		if got := dec.Trailer().PostApplyChecksum; got != wantA {
			t.Fatalf("[D4] third store's snapshot checksum=%016x, want sA's %016x", got, wantA)
		}

		// sA's own restorability from the shared bucket is untouched by sB.
		var bufA bytes.Buffer
		if err := sA.WriteRemoteSnapshotTo(ctx, "bkt", "db", 4, &bufA); err != nil {
			t.Fatalf("[D4] sA cannot restore its own lineage from the shared bucket: %s", err)
		}
		decA := ltx.NewDecoder(bytes.NewReader(bufA.Bytes()))
		if err := decA.Verify(); err != nil {
			t.Fatalf("[D4] sA's remote snapshot does not verify: %s", err)
		}
		if got := decA.Trailer().PostApplyChecksum; got != wantA {
			t.Fatalf("[D4] sA's remote snapshot checksum=%016x, want %016x (own lineage clobbered by peer store)", got, wantA)
		}
	}

	t.Run("Sequential", func(t *testing.T) { runCase(t, false) })
	t.Run("Concurrent", func(t *testing.T) { runCase(t, true) })
}

func TestDefect_SecondServerFreshLocalState_CompactionLivelock(t *testing.T) {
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

	// This test models a genuine failover -- a fresh instance (b) taking
	// over the SAME bucket once the old primary (a) is actually gone, not a
	// second live writer racing it (that's D4/D6, guarded by the bucket
	// lease; see lease.go). Close a first so it releases the lease, exactly
	// as a real shutdown would, rather than leaving it held (and renewed)
	// out from under b.
	if err := a.Close(); err != nil {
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

// TestDefect_D5ReseedCrashBeforeDelete_OverlappingL1Reconciled exercises
// G-04: compactDBToL1's reseed (see TestDefect_SecondServerFreshLocalState_
// CompactionLivelock for the D5 setup that triggers it) writes its
// superseding L1 file BEFORE deleting the stale files it supersedes. A
// crash/S3 failure between those two remote calls leaves BOTH present as
// overlapping L1 ranges, and nothing on that path ever retries the cleanup
// (the reseed condition no longer holds once the superset file exists).
//
// Fixed by reconcileOverlappingLevel (compaction.go), which
// compactDBToLevel now runs defensively before selecting L1->L2 inputs:
// L1->L2 compaction must still succeed (rather than feeding
// ltx.NewCompactor overlapping inputs, wedging or corrupting the level),
// and the storage-level invariants (non-overlapping, contiguous levels;
// CalcSnapshotPlan) must hold afterward.
func TestDefect_D5ReseedCrashBeforeDelete_OverlappingL1Reconciled(t *testing.T) {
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
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	// b bootstraps fresh against the same bucket (a real failover), backed
	// by a FaultStorageClient so the reseed's stale-file cleanup delete can
	// be made to fail exactly once, simulating a crash/S3 failure after the
	// reseeded superset file is already durable but before its stale
	// siblings are removed.
	b := store.NewStore(&lfsb.Config{Path: filepath.Join(t.TempDir(), "data")})
	b.CompactionEnabled = false
	fc := &FaultStorageClient{Inner: NewFileStorageClient(sharedDir)}
	b.RemoteClient = fc
	b.Levels = []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: 1 * time.Minute},
		{Level: 2, Interval: 10 * time.Minute},
		{Level: 3, Interval: 20 * time.Minute},
	}
	if err := b.Open(ctx); err != nil {
		t.Fatal(err)
	}

	pos, err := b.WriteTx(ctx, "bkt", "db", bytes.NewReader(snap.Bytes()), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := pos.TXID, ltx.TXID(12); got != want {
		t.Fatalf("bootstrap pos=%s, want %s", got, want)
	}

	var failed atomic.Bool
	fc.DeleteFilesErr = func(paths []store.StoragePath) error {
		if failed.Load() {
			return nil
		}
		for _, p := range paths {
			if p.Level != 1 {
				return nil // not the reseed's stale-L1 cleanup; let it through
			}
		}
		failed.Store(true)
		return errors.New("simulated crash before delete")
	}

	// ProcessCompactions logs (rather than propagates) a per-request
	// failure, so the fault's occurrence is asserted via failed, not via
	// ProcessCompactions' return value.
	if err := b.ProcessCompactions(ctx, 1); err != nil {
		t.Fatalf("ProcessCompactions: %s", err)
	}
	if !failed.Load() {
		t.Fatal("DeleteFilesErr hook never fired -- test setup didn't reproduce the D5 reseed cleanup path")
	}

	// Both the reseeded superset file AND the stale files it was meant to
	// supersede are now present in L1 -- an overlapping range, exactly the
	// D5/G-04 defect.
	l1Paths, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	overlap := false
	for i := 1; i < len(l1Paths); i++ {
		if l1Paths[i].MinTXID <= l1Paths[i-1].MaxTXID {
			overlap = true
			break
		}
	}
	if !overlap {
		t.Fatalf("test setup didn't leave overlapping L1 files (fix this test): %v", l1Paths)
	}

	// tx 13, continuing the same lineage as the transferred snapshot.
	if _, err := b.WriteTx(ctx, "bkt", "db", blobA.Extend(t, 13*512), nil); err != nil {
		t.Fatal(err)
	}

	// [G-04] L1->L2 compaction must reconcile the overlap rather than
	// erroring/wedging or feeding ltx.NewCompactor overlapping inputs.
	b.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := b.CompactDBToLevel(ctx, tx, "bkt", "db", 2); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatalf("[G-04] L1->L2 compaction after crash-interrupted reseed: %s", err)
		}
	})

	assertLevelInvariants(t, fc, "bkt", "db", 12)
}

// TestDefect_TwoStoresOneBucket_RetentionDeletesPeerFiles exercises D6: an
// uncoordinated peer's retention horizon deleting files another instance's
// restore plan still needs, because EnforceRemoteRetention (like WriteFile)
// had no bucket-wide fencing -- only the same local-data-path flock as D4,
// which doesn't help two distinct data paths sharing one bucket.
//
// Fixed by the same bucket-scoped singleton lease as D4 (checkLease is the
// very first thing CompactDBToLevel's dispatcher does, and
// EnforceRemoteRetention is only ever reached through it): b, sharing sA's
// bucket but never holding its lease, is refused (ELEASE) before its own
// compaction+retention pass ever gets a chance to run -- let alone prune a
// file a's own restorability still depends on.
func TestDefect_TwoStoresOneBucket_RetentionDeletesPeerFiles(t *testing.T) {
	sharedDir := t.TempDir()
	ctx := context.Background()

	a := newRawStore(t, sharedDir) // opens first -> wins the bucket lease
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

	// b, sharing the same bucket, never becomes a legitimate writer: its own
	// compaction+retention pass (also armed with a 1ns retention -- exactly
	// the "uncoordinated peer's retention horizon" from the defect's
	// description) must be refused outright rather than racing a's.
	b := newRawStore(t, sharedDir)
	b.Levels[1].Retention = time.Nanosecond
	blobB := testingutil.NewStatefulBlob(99, 512)
	for i := 0; i < 4; i++ {
		if _, err := b.WriteTx(ctx, "bkt", "db", blobB.Extend(t, int64(i+1)*512), nil); err != nil {
			t.Fatal(err)
		}
	}
	b.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := b.CompactDBToLevel(ctx, tx, "bkt", "db", 1); lfsb.ErrorCode(err) != lfsb.ELEASE {
			t.Fatalf("[D6] b compact L1 without the bucket lease: err=%v, want ELEASE", err)
		}
	})

	// a's own L1 -> L2 compaction proceeds uncontested and prunes its own
	// superseded L1 sources per its retention policy -- legitimate, since a
	// is (and remains) the lease holder throughout.
	a.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := a.CompactDBToLevel(ctx, tx, "bkt", "db", 2); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatal(err)
		}
	})

	// b, still lease-less, is refused at L2 too -- its retention policy never
	// gets a chance to touch a's files.
	b.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := b.CompactDBToLevel(ctx, tx, "bkt", "db", 2); lfsb.ErrorCode(err) != lfsb.ELEASE {
			t.Fatalf("[D6] b compact L2 without the bucket lease: err=%v, want ELEASE", err)
		}
	})

	// a's own lineage remains fully restorable from the shared bucket,
	// undisturbed by b.
	var buf bytes.Buffer
	if err := a.WriteRemoteSnapshotTo(ctx, "bkt", "db", 4, &buf); err != nil {
		t.Fatalf("[D6] a cannot restore its own lineage from the shared bucket: %s", err)
	}
	dec := ltx.NewDecoder(bytes.NewReader(buf.Bytes()))
	if err := dec.Verify(); err != nil {
		t.Fatalf("[D6] a's remote snapshot does not verify: %s", err)
	}
}

// TestDefect_TwoStoresOneBucket_DropDBRefusedWithoutLease exercises G-02:
// DropDB/DeleteCluster reach sweepRemoteDB -> RemoteClient.DeleteFiles, a
// destructive remote-write path that (unlike compaction/retention) had NO
// lease check at all -- reachable in production via DELETE /db. A
// non-holder must refuse with ELEASE rather than racing the true holder's
// in-flight compaction, or leaving orphaned files for a "deleted" db behind
// (D3's zero-orphan-files invariant is contingent on holding the lease).
func TestDefect_TwoStoresOneBucket_DropDBRefusedWithoutLease(t *testing.T) {
	sharedDir := t.TempDir()
	ctx := context.Background()

	a := newRawStore(t, sharedDir) // opens first -> wins the bucket lease
	blob := testingutil.NewStatefulBlob(1, 512)
	if _, err := a.WriteTx(ctx, "bkt", "db", blob.Extend(t, 512), nil); err != nil {
		t.Fatal(err)
	}
	compactUpToLevel(t, a, "bkt", "db", 1)

	// b, sharing the same bucket, never becomes a legitimate writer (a
	// already holds the lease): its destructive DropDB/DeleteCluster calls
	// must be refused outright rather than racing a's compaction or
	// sweeping a's remote files out from under it.
	b := newRawStore(t, sharedDir)
	if _, err := b.WriteTx(ctx, "bkt", "otherdb", testingutil.NewStatefulBlob(2, 512).Extend(t, 512), nil); err != nil {
		t.Fatal(err)
	}

	if err := b.DropDB(ctx, "bkt", "db"); lfsb.ErrorCode(err) != lfsb.ELEASE {
		t.Fatalf("[G-02] b.DropDB(a's db) without the bucket lease: err=%v, want ELEASE", err)
	}
	if err := b.DeleteCluster(ctx, "bkt"); lfsb.ErrorCode(err) != lfsb.ELEASE {
		t.Fatalf("[G-02] b.DeleteCluster without the bucket lease: err=%v, want ELEASE", err)
	}

	// a's own lineage is completely undisturbed: still findable locally and
	// fully restorable from the shared bucket.
	if _, err := a.FindDBByName(ctx, "bkt", "db"); err != nil {
		t.Fatalf("[G-02] a's db row was affected by b's refused DropDB: %s", err)
	}
	var buf bytes.Buffer
	if err := a.WriteRemoteSnapshotTo(ctx, "bkt", "db", 1, &buf); err != nil {
		t.Fatalf("[G-02] a cannot restore its own lineage after b's refused DropDB/DeleteCluster: %s", err)
	}
	dec := ltx.NewDecoder(bytes.NewReader(buf.Bytes()))
	if err := dec.Verify(); err != nil {
		t.Fatalf("[G-02] a's remote snapshot does not verify: %s", err)
	}

	// The lease holder's own DropDB, by contrast, proceeds normally.
	if err := a.DropDB(ctx, "bkt", "db"); err != nil {
		t.Fatalf("a.DropDB (lease holder): %s", err)
	}
	if _, err := a.FindDBByName(ctx, "bkt", "db"); !errors.Is(err, lfsb.ErrDatabaseNotFound) {
		t.Fatalf("a's db still found after its own DropDB: err=%v, want ErrDatabaseNotFound", err)
	}
}

func TestCompactionLevels_ValidateRetentionVsNextInterval(t *testing.T) {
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
