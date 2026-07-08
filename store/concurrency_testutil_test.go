package store_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// restoreToTxWithRetry calls RestoreToTx, retrying (against a freshly
// re-observed position) whenever it reports a *ltx.PosMismatchError -- the
// expected, typed conflict signal (D1/EPOSMISMATCH) when some other commit
// (another restore, or a plain write) lands between this restore's position
// read and its own append. This is exactly what a real caller is expected to
// do on that error; it is not a workaround for flakiness.
func restoreToTxWithRetry(ctx context.Context, s *store.Store, cluster, database string, txID ltx.TXID) (ltx.TXID, error) {
	var lastErr error
	for attempt := 0; attempt < 50; attempt++ {
		newTX, err := s.RestoreToTx(ctx, cluster, database, txID)
		var pmErr *ltx.PosMismatchError
		if errors.As(err, &pmErr) {
			lastErr = err
			continue
		}
		return newTX, err
	}
	return 0, lastErr
}

// hookClient wraps an inner store.StorageClient with optional interception
// points. Prefer this over mock.StorageClient when only 1-2 methods need
// hooks; everything else is delegated to the embedded client.
type hookClient struct {
	store.StorageClient

	mu                sync.Mutex
	beforeOpenFile    func(p store.StoragePath) error
	beforeWriteFile   func(p store.StoragePath)
	beforeDeleteFiles func(paths []store.StoragePath)
}

func newHookClient(inner store.StorageClient) *hookClient {
	return &hookClient{StorageClient: inner}
}

func (c *hookClient) setBeforeOpenFile(fn func(store.StoragePath) error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.beforeOpenFile = fn
}

func (c *hookClient) setBeforeWriteFile(fn func(store.StoragePath)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.beforeWriteFile = fn
}

func (c *hookClient) setBeforeDeleteFiles(fn func([]store.StoragePath)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.beforeDeleteFiles = fn
}

func (c *hookClient) OpenFile(ctx context.Context, p store.StoragePath) (io.ReadCloser, error) {
	c.mu.Lock()
	fn := c.beforeOpenFile
	c.mu.Unlock()

	if fn != nil {
		if err := fn(p); err != nil {
			return nil, err
		}
	}
	return c.StorageClient.OpenFile(ctx, p)
}

func (c *hookClient) WriteFile(ctx context.Context, p store.StoragePath, r io.Reader) error {
	c.mu.Lock()
	fn := c.beforeWriteFile
	c.mu.Unlock()

	if fn != nil {
		fn(p)
	}
	return c.StorageClient.WriteFile(ctx, p, r)
}

func (c *hookClient) DeleteFiles(ctx context.Context, paths []store.StoragePath) error {
	c.mu.Lock()
	fn := c.beforeDeleteFiles
	c.mu.Unlock()

	if fn != nil {
		fn(paths)
	}
	return c.StorageClient.DeleteFiles(ctx, paths)
}

// posHistory records blob positions after every accepted WriteTx. It is the
// ground-truth oracle for every restore/snapshot assertion in this package.
type posHistory struct {
	mu sync.Mutex
	m  map[ltx.TXID]ltx.Checksum
}

func newPosHistory() *posHistory {
	return &posHistory{m: make(map[ltx.TXID]ltx.Checksum)}
}

// record stores the post-apply checksum for pos.TXID.
func (h *posHistory) record(pos ltx.Pos) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.m[pos.TXID] = pos.PostApplyChecksum
}

// checksum returns the recorded post-apply checksum for txid.
func (h *posHistory) checksum(txid ltx.TXID) (ltx.Checksum, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c, ok := h.m[txid]
	return c, ok
}

// maxTXID returns the highest recorded TXID.
func (h *posHistory) maxTXID() ltx.TXID {
	h.mu.Lock()
	defer h.mu.Unlock()
	var max ltx.TXID
	for txid := range h.m {
		if txid > max {
			max = txid
		}
	}
	return max
}

// keys returns all recorded TXIDs.
func (h *posHistory) keys() []ltx.TXID {
	h.mu.Lock()
	defer h.mu.Unlock()
	a := make([]ltx.TXID, 0, len(h.m))
	for txid := range h.m {
		a = append(a, txid)
	}
	return a
}

// assertLevelInvariants walks every remote level (1..3, 9) of cluster/db and
// fails if TXID ranges within a level overlap, are non-contiguous (except a
// single leading gap allowed by retention), or if the metadata checksum
// chain is broken between adjacent files. It also fails if
// CalcSnapshotPlan(client, cluster, db, maxTXID) errors.
func assertLevelInvariants(tb testing.TB, c store.StorageClient, cluster, db string, maxTXID ltx.TXID) {
	tb.Helper()
	ctx := context.Background()

	for _, level := range []int{1, 2, 3, lfsb.CompactionLevelSnapshot} {
		paths, err := store.FindStoragePaths(ctx, c, cluster, db, level, nil)
		if err != nil {
			tb.Fatalf("assertLevelInvariants: level %d: find storage paths: %s", level, err)
		}

		// The snapshot level is cumulative: every file is a full-database
		// dump starting at MinTXID==1, so multiple snapshot files legitimately
		// overlap. Only levels 1..3 (incremental compaction ranges) must be
		// non-overlapping and contiguous.
		if level == lfsb.CompactionLevelSnapshot {
			for _, p := range paths {
				if _, err := c.Metadata(ctx, p); err != nil {
					tb.Fatalf("assertLevelInvariants: level %d: metadata(%s): %s", level, p, err)
				}
			}
			continue
		}

		for i, p := range paths {
			if i == 0 {
				continue
			}
			prev := paths[i-1]

			if p.MinTXID <= prev.MaxTXID {
				tb.Fatalf("assertLevelInvariants: level %d: overlapping ranges %s and %s", level, prev, p)
			}
			if p.MinTXID != prev.MaxTXID+1 {
				tb.Fatalf("assertLevelInvariants: level %d: non-contiguous ranges %s -> %s", level, prev, p)
			}

			pmd, err := c.Metadata(ctx, p)
			if err != nil {
				tb.Fatalf("assertLevelInvariants: level %d: metadata(%s): %s", level, p, err)
			}
			prevmd, err := c.Metadata(ctx, prev)
			if err != nil {
				tb.Fatalf("assertLevelInvariants: level %d: metadata(%s): %s", level, prev, err)
			}
			if pmd.PreApplyChecksum != prevmd.PostApplyChecksum {
				tb.Fatalf("assertLevelInvariants: level %d: checksum chain broken between %s (post=%016x) and %s (pre=%016x)",
					level, prev, prevmd.PostApplyChecksum, p, pmd.PreApplyChecksum)
			}
		}
	}

	if maxTXID > 0 {
		if _, err := store.CalcSnapshotPlan(ctx, c, cluster, db, maxTXID); err != nil {
			tb.Fatalf("assertLevelInvariants: CalcSnapshotPlan(%s): %s", maxTXID, err)
		}
	}
}

// assertRestorable restores/exports at txid and compares the resulting
// post-apply checksum against posHistory.
func assertRestorable(tb testing.TB, s *store.Store, cluster, db string, txid ltx.TXID, h *posHistory) {
	tb.Helper()

	want, ok := h.checksum(txid)
	if !ok {
		tb.Fatalf("assertRestorable: posHistory missing txid %s", txid)
	}

	var buf bytes.Buffer
	if err := s.WriteSnapshotTo(context.Background(), cluster, db, txid, &buf); err != nil {
		tb.Fatalf("assertRestorable: WriteSnapshotTo(%s): %s", txid, err)
	}

	dec := ltx.NewDecoder(bytes.NewReader(buf.Bytes()))
	if err := dec.Verify(); err != nil {
		tb.Fatalf("assertRestorable: verify(%s): %s", txid, err)
	}

	if got := dec.Trailer().PostApplyChecksum; got != want {
		tb.Fatalf("assertRestorable: checksum mismatch at %s: got %016x, want %016x", txid, got, want)
	}
}

// mustPos is a small helper for error-checking WriteTx calls in table-driven
// / goroutine-heavy tests where inline error checks would be noisy.
func mustPos(tb testing.TB, pos ltx.Pos, err error) ltx.Pos {
	tb.Helper()
	if err != nil {
		tb.Fatalf("unexpected error: %s", err)
	}
	return pos
}
