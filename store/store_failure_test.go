package store_test

// Group H — store-level propagation & convergence tests for the
// s3-failure-injection spec area. These need neither MinIO nor the
// -integration flag: RemoteClient is a FaultStorageClient wrapping a
// FileStorageClient (harness B, see fault_storage_client_test.go).
import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/mock"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

func TestStoreS3Faults(t *testing.T) {
	t.Run("CompactL1WriteFileError", func(t *testing.T) {
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())

		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 3; k++ {
			if _, err := s.WriteTx(ctx, "bkt", "db", blob.Extend(t, 512*k), nil); err != nil {
				t.Fatalf("write tx %d: %s", k, err)
			}
		}

		errInjected := errors.New("injected write failure")
		fc.WriteFileErr = alwaysPathErr(errInjected)

		var compactErr error
		s.WithTestTx(t, func(tx *sql.Tx) {
			_, compactErr = s.CompactDBToLevel(ctx, tx, "bkt", "db", 1)
		})
		if compactErr == nil || !errors.Is(compactErr, errInjected) {
			t.Fatalf("expected error wrapping injected error, got %v", compactErr)
		}
		if got := compactErr.Error(); !contains(got, "write storage file") {
			t.Fatalf("expected %q to contain %q", got, "write storage file")
		}

		if paths, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 1, nil); err != nil {
			t.Fatal(err)
		} else if len(paths) != 0 {
			t.Fatalf("expected no L1 paths after failed compaction, got %v", paths)
		}

		// Heal and retry — the failed upload must have delayed, not corrupted, the ladder.
		fc.WriteFileErr = nil
		var path store.StoragePath
		s.WithTestTx(t, func(tx *sql.Tx) {
			path, compactErr = s.CompactDBToLevel(ctx, tx, "bkt", "db", 1)
		})
		if compactErr != nil {
			t.Fatalf("expected successful retry, got %s", compactErr)
		}
		if got, want := path, store.NewStoragePath("bkt", "db", 1, 1, 3); !got.Equal(want) {
			t.Fatalf("path=%s, want %s", got, want)
		}

		if _, err := store.CalcSnapshotPlan(ctx, fc, "bkt", "db", 3); err != nil {
			t.Fatalf("expected snapshot plan to succeed: %s", err)
		}
	})

	t.Run("CompactL1AmbiguousWriteConverges", func(t *testing.T) {
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())

		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 3; k++ {
			if _, err := s.WriteTx(ctx, "bkt", "db", blob.Extend(t, 512*k), nil); err != nil {
				t.Fatalf("write tx %d: %s", k, err)
			}
		}

		errInjected := errors.New("ambiguous write: response lost")
		fc.WriteFileErr = alwaysPathErr(errInjected)
		fc.WriteThrough = true // the file lands in storage despite the error return

		var err error
		s.WithTestTx(t, func(tx *sql.Tx) {
			_, err = s.CompactDBToLevel(ctx, tx, "bkt", "db", 1)
		})
		if err == nil || !errors.Is(err, errInjected) {
			t.Fatalf("expected error wrapping injected error, got %v", err)
		}

		// Heal: since the ambiguous write already landed, re-derived minTXID
		// (from remote storage) shows nothing new to compact.
		fc.WriteFileErr = nil
		fc.WriteThrough = false
		s.WithTestTx(t, func(tx *sql.Tx) {
			_, err = s.CompactDBToLevel(ctx, tx, "bkt", "db", 1)
		})
		if lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatalf("expected ENOCOMPACTION on second attempt (already covered by ambiguous write), got %v", err)
		}

		// Write more data and compact again.
		for k := int64(4); k <= 6; k++ {
			if _, err := s.WriteTx(ctx, "bkt", "db", blob.Extend(t, 512*k), nil); err != nil {
				t.Fatalf("write tx %d: %s", k, err)
			}
		}
		s.WithTestTx(t, func(tx *sql.Tx) {
			_, err = s.CompactDBToLevel(ctx, tx, "bkt", "db", 1)
		})
		if err != nil {
			t.Fatalf("expected successful compaction: %s", err)
		}

		// No overlap, no gap in the L1 ladder.
		paths, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) == 0 {
			t.Fatal("expected L1 paths")
		}
		if got, want := paths[0].MinTXID, ltx.TXID(1); got != want {
			t.Fatalf("first path MinTXID=%s, want %s", got, want)
		}
		for i := 1; i < len(paths); i++ {
			if got, want := paths[i].MinTXID, paths[i-1].MaxTXID+1; got != want {
				t.Fatalf("non-contiguous ladder: paths[%d].MinTXID=%s, want %s (prev max=%s)", i, got, want, paths[i-1].MaxTXID)
			}
		}

		if _, err := store.CalcSnapshotPlan(ctx, fc, "bkt", "db", 6); err != nil {
			t.Fatalf("expected snapshot plan at head TXID to succeed: %s", err)
		}
	})

	t.Run("CompactL2OpenFileErrorClosesReaders", func(t *testing.T) {
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())
		blob := seedThreeLevels(t, s)
		writeAndCompactL1(t, ctx, s, blob, 512*7)
		writeAndCompactL1(t, ctx, s, blob, 512*8)

		before, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}

		errInjected := errors.New("injected open failure")
		var openN int
		fc.OpenFileErr = func(p store.StoragePath) error {
			if p.Level != 1 {
				return nil
			}
			openN++
			if openN == 2 {
				return errInjected
			}
			return nil
		}

		var compactErr error
		s.WithTestTx(t, func(tx *sql.Tx) {
			_, compactErr = s.CompactDBToLevel(ctx, tx, "bkt", "db", 2)
		})
		if compactErr == nil || !errors.Is(compactErr, errInjected) {
			t.Fatalf("expected error wrapping injected error, got %v", compactErr)
		}
		if got := compactErr.Error(); !contains(got, "open storage file") {
			t.Fatalf("expected %q to contain %q", got, "open storage file")
		}
		if fc.CloseCount != fc.OpenCount {
			t.Fatalf("fd leak: OpenCount=%d, CloseCount=%d", fc.OpenCount, fc.CloseCount)
		}

		after, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(after) != len(before) {
			t.Fatalf("expected no new L2 file after failed compaction, before=%d after=%d", len(before), len(after))
		}
	})

	t.Run("CompactL2TruncatedSourceAborts", func(t *testing.T) {
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())
		blob := seedThreeLevels(t, s)
		writeAndCompactL1(t, ctx, s, blob, 512*7)
		writeAndCompactL1(t, ctx, s, blob, 512*8)

		before, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}

		var truncN int
		fc.TruncateOpenAt = func(p store.StoragePath) int64 {
			if p.Level != 1 {
				return 0
			}
			truncN++
			if truncN != 2 {
				return 0
			}
			sz := fileSize(t, fc, p)
			return sz / 2
		}

		var compactErr error
		s.WithTestTx(t, func(tx *sql.Tx) {
			_, compactErr = s.CompactDBToLevel(ctx, tx, "bkt", "db", 2)
		})
		if compactErr == nil {
			t.Fatal("expected error from truncated source read")
		}
		if got := compactErr.Error(); !contains(got, "compact ltx file") {
			t.Fatalf("expected %q to contain %q", got, "compact ltx file")
		}

		after, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(after) != len(before) {
			t.Fatalf("expected no committed L2 output after truncated read, before=%d after=%d", len(before), len(after))
		}

		// Heal and retry — must succeed and produce a verifiable L2 file.
		fc.TruncateOpenAt = nil
		var path store.StoragePath
		s.WithTestTx(t, func(tx *sql.Tx) {
			path, compactErr = s.CompactDBToLevel(ctx, tx, "bkt", "db", 2)
		})
		if compactErr != nil {
			t.Fatalf("expected successful retry, got %s", compactErr)
		}

		rc, err := fc.OpenFile(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rc.Close() }()
		if err := ltx.NewDecoder(rc).Verify(); err != nil {
			t.Fatalf("expected healed L2 file to verify, got %s", err)
		}
	})

	t.Run("IteratorCtorErrorPropagates", func(t *testing.T) {
		ctx := context.Background()
		errInjected := errors.New("injected iterator ctor failure")
		mockClient := &mock.StorageClient{
			IteratorFunc: func(ctx context.Context, cluster, database string, level int) (store.StoragePathIterator, error) {
				return nil, errInjected
			},
		}

		if _, err := store.FindStoragePaths(ctx, mockClient, "bkt", "db", 1, nil); !errors.Is(err, errInjected) {
			t.Fatalf("expected error wrapping injected error, got %v", err)
		}

		s := newStore(t, t.TempDir())
		s.RemoteClient = mockClient
		if err := s.Open(ctx); err != nil {
			t.Fatal(err)
		}

		var compactErr error
		s.WithTestTx(t, func(tx *sql.Tx) {
			_, compactErr = s.CompactDBToLevel(ctx, tx, "bkt", "db", 2)
		})
		if compactErr == nil || !errors.Is(compactErr, errInjected) {
			t.Fatalf("expected error wrapping injected error, got %v", compactErr)
		}
		// [G-04] compactDBToLevel now lists srcLevel a second time up front
		// (reconcileOverlappingLevel, to self-heal a crash-interrupted D5
		// reseed before reading the level's high-water mark), so the
		// injected iterator failure now surfaces from that earlier listing
		// rather than from StorageTXIDRange's "level max transaction id".
		// Either way it's the same injected error, just labeled at the
		// point it's actually first hit.
		if got := compactErr.Error(); !contains(got, "reconcile overlapping level") {
			t.Fatalf("expected %q to contain %q", got, "reconcile overlapping level")
		}
	})

	t.Run("RetentionDeleteErrorSurfacesButUploadStands", func(t *testing.T) {
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())
		blob := seedThreeLevels(t, s) // L1(1-6), L2(1-6)
		writeAndCompactL1(t, ctx, s, blob, 512*7)

		l1Before, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		lastMinTXID := l1Before[len(l1Before)-1].MinTXID // the batch about to be compacted away (7)

		errInjected := errors.New("injected delete failure")
		fc.DeleteFilesErr = alwaysPathsErr(errInjected)

		l2Before, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}

		var compactErr error
		s.WithTestTx(t, func(tx *sql.Tx) {
			_, compactErr = s.CompactDBToLevel(ctx, tx, "bkt", "db", 2)
		})
		if compactErr == nil || !errors.Is(compactErr, errInjected) {
			t.Fatalf("expected error wrapping injected error, got %v", compactErr)
		}
		if got := compactErr.Error(); !contains(got, "enforce retention") {
			t.Fatalf("expected %q to contain %q", got, "enforce retention")
		}

		l2After, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(l2After) != len(l2Before)+1 {
			t.Fatalf("expected the new L2 output to exist despite the retention failure: before=%d after=%d", len(l2Before), len(l2After))
		}

		// Heal: retry the retention step directly.
		fc.DeleteFilesErr = nil
		if err := s.EnforceRemoteRetention(ctx, "bkt", "db", 1, lastMinTXID); err != nil {
			t.Fatalf("expected healed retention to succeed: %s", err)
		}

		l1After, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 1, func(p store.StoragePath) (bool, error) {
			return p.MinTXID < lastMinTXID, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(l1After) != 0 {
			t.Fatalf("expected superseded L1 files to be deleted after healed retention, got %v", l1After)
		}

		if _, err := store.CalcSnapshotPlan(ctx, fc, "bkt", "db", 7); err != nil {
			t.Fatalf("expected snapshot plan to remain valid: %s", err)
		}
	})

	t.Run("DropDBDeleteErrorKeepsRecord", func(t *testing.T) {
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())
		seedThreeLevels(t, s)

		errInjected := errors.New("injected delete failure")
		fc.DeleteFilesErr = alwaysPathsErr(errInjected)

		if err := s.DropDB(ctx, "bkt", "db"); !errors.Is(err, errInjected) {
			t.Fatalf("expected error wrapping injected error, got %v", err)
		}
		if _, err := s.FindDBByName(ctx, "bkt", "db"); err != nil {
			t.Fatalf("expected sqlite record to survive a failed remote delete: %s", err)
		}

		fc.DeleteFilesErr = nil
		if err := s.DropDB(ctx, "bkt", "db"); err != nil {
			t.Fatalf("expected healed DropDB to succeed: %s", err)
		}
		for level := 1; level <= lfsb.CompactionLevelSnapshot; level++ {
			paths, err := store.FindStoragePaths(ctx, fc, "bkt", "db", level, nil)
			if err != nil {
				t.Fatal(err)
			} else if len(paths) != 0 {
				t.Fatalf("expected level %d to be empty after DropDB, got %v", level, paths)
			}
		}
		if _, err := s.FindDBByName(ctx, "bkt", "db"); lfsb.ErrorCode(err) != "ENODB" {
			t.Fatalf("expected ENODB after DropDB, got %v", err)
		}
	})

	t.Run("DropDBSilentPartialDeleteLeaksObjects", func(t *testing.T) {
		// Companion to E1 (s3/failure_test.go): models the interface-boundary
		// consequence of S3-DELETE-PARTIAL (S3's DeleteObjects silently
		// dropping per-key errors) without depending on the real S3 client.
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())
		seedThreeLevels(t, s)
		fc.DeleteThrough = true

		if err := s.DropDB(ctx, "bkt", "db"); err != nil {
			t.Fatalf("DropDB with a silently-partial delete client should still report success, got %s", err)
		}
		if _, err := s.FindDBByName(ctx, "bkt", "db"); lfsb.ErrorCode(err) != "ENODB" {
			t.Fatalf("expected the sqlite record to be gone, got %v", err)
		}

		var leaked int
		for level := 1; level <= lfsb.CompactionLevelSnapshot; level++ {
			paths, err := store.FindStoragePaths(ctx, fc, "bkt", "db", level, nil)
			if err != nil {
				t.Fatal(err)
			}
			leaked += len(paths)
		}
		if leaked == 0 {
			t.Fatal("expected DropDB to leak at least one remote file under a silently-partial delete client (XFAIL(S3-DELETE-PARTIAL) blast radius)")
		}
		t.Logf("leaked %d remote file(s) after DropDB reported success", leaked)
	})

	t.Run("RestoreToTxTruncatedSnapshotLeavesPosUnchanged", func(t *testing.T) {
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())
		s.Levels[0].Retention = 1 * time.Nanosecond // force aggressive local L0 pruning

		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 6; k++ {
			if _, err := s.WriteTx(ctx, "bkt", "db", blob.Extend(t, 512*k), nil); err != nil {
				t.Fatalf("write tx %d: %s", k, err)
			}
		}
		compactUpToLevel(t, s, "bkt", "db", 2) // L1(1-6), L2(1-6); prunes local txns 1..5 (keeps 6)

		// One more write + L1-only compaction prunes local history down to
		// just txid 7, forcing a restore-to-6 to go through remote storage.
		if _, err := s.WriteTx(ctx, "bkt", "db", blob.Extend(t, 512*7), nil); err != nil {
			t.Fatal(err)
		}
		s.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", 1); err != nil {
				t.Fatal(err)
			}
		})

		const targetTXID = ltx.TXID(6)

		before, err := s.FindDBByName(ctx, "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		beforePos := before.Pos()

		l2Paths, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(l2Paths) != 1 {
			t.Fatalf("expected exactly one L2 file, got %d", len(l2Paths))
		}
		l2Path := l2Paths[0]

		fc.TruncateOpenAt = func(p store.StoragePath) int64 {
			if !p.Equal(l2Path) {
				return 0
			}
			return fileSize(t, fc, p) / 2
		}

		if _, err := s.RestoreToTx(ctx, "bkt", "db", targetTXID); err == nil {
			t.Fatal("expected restore to fail against a truncated remote snapshot source")
		}
		if fc.OpenCount == 0 {
			t.Fatal("expected the restore to have exercised the remote branch (OpenCount > 0)")
		}

		after, err := s.FindDBByName(ctx, "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if got, want := after.Pos(), beforePos; got != want {
			t.Fatalf("db position moved after a failed restore: got %s, want %s", got, want)
		}

		// Heal and retry — must succeed and move forward only.
		fc.TruncateOpenAt = nil
		newTXID, err := s.RestoreToTx(ctx, "bkt", "db", targetTXID)
		if err != nil {
			t.Fatalf("expected healed restore to succeed: %s", err)
		}
		if got, want := newTXID, beforePos.TXID+1; got != want {
			t.Fatalf("newTXID=%s, want %s (forward-only restore)", got, want)
		}
	})

	t.Run("RestoreCheckTimestampRetentionRace", func(t *testing.T) {
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())
		seedThreeLevels(t, s)

		// Models retention deleting the file concurrently with the timestamp lookup.
		fc.MetadataErr = alwaysPathErr(os.ErrNotExist)

		txID, err := s.FindTXIDByTimestamp(ctx, "bkt", "db", time.Now())
		if err != nil {
			t.Fatalf("desired: lookup should tolerate a vanished path and still resolve, got error: %s", err)
		}
		if got, want := txID, ltx.TXID(6); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}
	})

	t.Run("OutageDoesNotWedgeWrites", func(t *testing.T) {
		ctx := context.Background()
		s, fc := newFaultStore(t, t.TempDir())

		errInjected := errors.New("total s3 outage")
		fc.WriteFileErr = alwaysPathErr(errInjected)
		fc.IteratorErr = alwaysLevelErr(errInjected)
		fc.MetadataErr = alwaysPathErr(errInjected)
		fc.DeleteFilesErr = alwaysPathsErr(errInjected)

		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 5; k++ {
			if _, err := s.WriteTx(ctx, "bkt", "db", blob.Extend(t, 512*k), nil); err != nil {
				t.Fatalf("write tx %d during outage: %s", k, err)
			}
		}

		if err := s.ProcessCompactions(ctx, 1); err != nil {
			t.Fatalf("ProcessCompactions must log-and-continue during an outage, got %s", err)
		}
		// Note: we can't assert "no L1 file" via FindStoragePaths here — the
		// remote is totally down, so even listing fails (IteratorErr). The
		// pending-request convergence is asserted below, after healing.

		var buf bytes.Buffer
		if err := s.WriteSnapshotTo(ctx, "bkt", "db", blob.Pos().TXID, &buf); err != nil {
			t.Fatalf("expected local (L0) snapshot to succeed during an outage: %s", err)
		}
		if fc.OpenCount != 0 {
			t.Fatalf("expected the L0 snapshot path to make zero remote calls, OpenCount=%d", fc.OpenCount)
		}

		// Heal — the pending compaction request must self-heal.
		fc.WriteFileErr = nil
		fc.IteratorErr = nil
		fc.MetadataErr = nil
		fc.DeleteFilesErr = nil
		if err := s.ProcessCompactions(ctx, 1); err != nil {
			t.Fatalf("expected healed ProcessCompactions to succeed: %s", err)
		}
		paths, err := store.FindStoragePaths(ctx, fc, "bkt", "db", 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) != 1 || paths[0].MinTXID != 1 {
			t.Fatalf("expected a single contiguous L1 file starting at txid 1 after healing, got %v", paths)
		}
		if _, err := store.CalcSnapshotPlan(ctx, fc, "bkt", "db", blob.Pos().TXID); err != nil {
			t.Fatalf("expected snapshot plan to be valid after healing: %s", err)
		}
	})
}

func TestAttachMetadata_Faults(t *testing.T) {
	t.Run("WorkerErrorCancelsGroup", func(t *testing.T) {
		baseline := runtime.NumGoroutine()

		const n = 64
		paths := make([]store.StoragePath, n)
		for i := range paths {
			paths[i] = store.NewStoragePath("c", "d", 1, ltx.TXID(i+1), ltx.TXID(i+1))
		}

		errInjected := errors.New("injected metadata failure")
		client := &mock.StorageClient{
			MetadataFunc: func(ctx context.Context, p store.StoragePath) (store.StorageMetadata, error) {
				if p.MinTXID == 6 {
					return store.StorageMetadata{}, errInjected
				}
				select {
				case <-time.After(10 * time.Millisecond):
				case <-ctx.Done():
					return store.StorageMetadata{}, ctx.Err()
				}
				return store.StorageMetadata{}, nil
			},
		}

		start := time.Now()
		err := store.AttachMetadata(context.Background(), client, paths, 8)
		elapsed := time.Since(start)

		if !errors.Is(err, errInjected) {
			t.Fatalf("expected error wrapping injected error, got %v", err)
		}
		if elapsed > 300*time.Millisecond {
			t.Fatalf("AttachMetadata took %s, expected prompt cancellation well under %d*10ms", elapsed, n)
		}

		assertNoGoroutineGrowthStore(t, baseline)
	})

	t.Run("ContextCanceledMidway", func(t *testing.T) {
		paths := make([]store.StoragePath, 8)
		for i := range paths {
			paths[i] = store.NewStoragePath("c", "d", 1, ltx.TXID(i+1), ltx.TXID(i+1))
		}

		ctx, cancel := context.WithCancel(context.Background())
		var once sync.Once
		client := &mock.StorageClient{
			MetadataFunc: func(ctx context.Context, p store.StoragePath) (store.StorageMetadata, error) {
				once.Do(cancel)
				<-ctx.Done()
				return store.StorageMetadata{}, ctx.Err()
			},
		}

		err := store.AttachMetadata(ctx, client, paths, 1)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("ParallelismClampedToOne", func(t *testing.T) {
		paths := make([]store.StoragePath, 3)
		for i := range paths {
			paths[i] = store.NewStoragePath("c", "d", 1, ltx.TXID(i+1), ltx.TXID(i+1))
		}

		client := &mock.StorageClient{
			MetadataFunc: func(ctx context.Context, p store.StoragePath) (store.StorageMetadata, error) {
				return store.StorageMetadata{PageSize: 512}, nil
			},
		}

		if err := store.AttachMetadata(context.Background(), client, paths, 0); err != nil {
			t.Fatalf("expected parallelism=0 to clamp to 1 and succeed, got %s", err)
		}
		for i, p := range paths {
			if p.Metadata.PageSize != 512 {
				t.Fatalf("path %d metadata not attached: %#v", i, p)
			}
		}
	})
}

// --- small local helpers ---

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (substr == "" || indexOf(s, substr) >= 0)
}

func indexOf(s, substr string) int {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return i
		}
	}
	return -1
}

// writeAndCompactL1 extends blob to the given absolute size (adding one more
// transaction), commits it, and compacts alone into a new L1 file. Used to
// build multi-file L1 fixtures on top of seedThreeLevels.
func writeAndCompactL1(tb testing.TB, ctx context.Context, s *store.Store, blob *testingutil.StatefulBlob, size int64) {
	tb.Helper()
	if _, err := s.WriteTx(ctx, "bkt", "db", blob.Extend(tb, size), nil); err != nil {
		tb.Fatalf("write tx: %s", err)
	}
	s.WithTestTx(tb, func(tx *sql.Tx) {
		if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", 1); err != nil {
			tb.Fatal(err)
		}
	})
}

func fileSize(tb testing.TB, fc *FaultStorageClient, p store.StoragePath) int64 {
	tb.Helper()
	ffc, ok := fc.Inner.(*FileStorageClient)
	if !ok {
		tb.Fatalf("fileSize: inner client is not a FileStorageClient")
	}
	f, err := ffc.OpenOSFile(context.Background(), p)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		tb.Fatal(err)
	}
	return fi.Size()
}

// assertNoGoroutineGrowthStore mirrors store/s3's assertNoGoroutineGrowth
// (duplicated here since Go test helpers aren't shared across packages).
func assertNoGoroutineGrowthStore(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var last int
	for time.Now().Before(deadline) {
		last = runtime.NumGoroutine()
		if last <= baseline+2 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("goroutine growth detected: baseline=%d, final=%d", baseline, last)
}
