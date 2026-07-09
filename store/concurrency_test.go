package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/db/sqliteutil"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
	"golang.org/x/sync/errgroup"
)

// assertTxnChainContiguous walks the local txns table for cluster/database and
// fails unless each row's min_txid == prev.max_txid+1 with
// pre_apply_checksum == prev.post_apply_checksum (a single leading gap, e.g.
// from L0 retention, is tolerated since we only compare adjacent rows).
func assertTxnChainContiguous(tb testing.TB, tx *sql.Tx, cluster, database string) {
	tb.Helper()

	rows, err := tx.Query(`
		SELECT t.min_txid, t.max_txid, t.pre_apply_checksum, t.post_apply_checksum
		FROM txns t
		JOIN databases d ON d.id = t.db_id
		WHERE d.cluster = ? AND d.name = ?
		ORDER BY t.min_txid
	`, cluster, database)
	if err != nil {
		tb.Fatalf("assertTxnChainContiguous: query: %s", err)
	}
	defer func() { _ = rows.Close() }()

	type row struct {
		minTXID, maxTXID      ltx.TXID
		preChksum, postChksum ltx.Checksum
	}
	var prev *row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.minTXID, &r.maxTXID, (*sqliteutil.Checksum)(&r.preChksum), (*sqliteutil.Checksum)(&r.postChksum)); err != nil {
			tb.Fatalf("assertTxnChainContiguous: scan: %s", err)
		}
		if prev != nil {
			if r.minTXID != prev.maxTXID+1 {
				tb.Fatalf("assertTxnChainContiguous: non-contiguous: %s-%s -> %s-%s", prev.minTXID, prev.maxTXID, r.minTXID, r.maxTXID)
			}
			if r.preChksum != prev.postChksum {
				tb.Fatalf("assertTxnChainContiguous: checksum break: %s-%s post=%016x -> %s-%s pre=%016x",
					prev.minTXID, prev.maxTXID, prev.postChksum, r.minTXID, r.maxTXID, r.preChksum)
			}
		}
		rowCopy := r
		prev = &rowCopy
	}
	if err := rows.Err(); err != nil {
		tb.Fatalf("assertTxnChainContiguous: rows: %s", err)
	}
}

// ---------------------------------------------------------------------------
// Suite A - concurrent writers across many dbs/clusters
// ---------------------------------------------------------------------------

func TestConcurrency_WriteTx_ManyDBsManyClusters(t *testing.T) {
	type tc struct {
		clusters, dbsPerCluster, txPerDB int
		pageSize                         uint32
		short                            bool
	}
	cases := []tc{
		{clusters: 2, dbsPerCluster: 2, txPerDB: 10, pageSize: 512},
		{clusters: 4, dbsPerCluster: 8, txPerDB: 25, pageSize: 4096, short: true},
	}

	for _, c := range cases {
		c := c
		name := fmt.Sprintf("%dx%dx%d@%d", c.clusters, c.dbsPerCluster, c.txPerDB, c.pageSize)
		t.Run(name, func(t *testing.T) {
			if c.short && testing.Short() {
				t.Skip("skipping large case in short mode")
			}

			s := newOpenStore(t, t.TempDir())
			ctx := context.Background()

			type dbKey struct{ cluster, db string }
			histories := make(map[dbKey]*posHistory)
			blobs := make(map[dbKey]*testingutil.StatefulBlob)

			var g errgroup.Group
			seed := int64(0)
			for ci := 0; ci < c.clusters; ci++ {
				cluster := fmt.Sprintf("cluster%d", ci)
				for di := 0; di < c.dbsPerCluster; di++ {
					db := fmt.Sprintf("db%d", di)
					key := dbKey{cluster, db}
					blob := testingutil.NewStatefulBlob(seed, c.pageSize)
					hist := newPosHistory()
					histories[key] = hist
					blobs[key] = blob
					seed++

					g.Go(func() error {
						size := int64(0)
						for k := 0; k < c.txPerDB; k++ {
							size += int64(c.pageSize) * 4
							pos, err := s.WriteTx(ctx, cluster, db, blob.Extend(t, size), nil)
							if err != nil {
								return fmt.Errorf("%s/%s tx %d: %w", cluster, db, k, err)
							}
							if pos != blob.Pos() {
								return fmt.Errorf("%s/%s tx %d: pos=%s, want %s", cluster, db, k, pos, blob.Pos())
							}
							hist.record(pos)
						}
						return nil
					})
				}
			}

			if err := g.Wait(); err != nil {
				t.Fatal(err)
			}

			for key, blob := range blobs {
				db, err := s.FindDBByName(ctx, key.cluster, key.db)
				if err != nil {
					t.Fatalf("FindDBByName(%s/%s): %s", key.cluster, key.db, err)
				}
				if got, want := db.Pos(), blob.Pos(); got != want {
					t.Fatalf("%s/%s: Pos=%s, want %s", key.cluster, key.db, got, want)
				}
			}

			for ci := 0; ci < c.clusters; ci++ {
				cluster := fmt.Sprintf("cluster%d", ci)
				dbs, err := s.FindDBsByCluster(ctx, cluster)
				if err != nil {
					t.Fatal(err)
				}
				if got, want := len(dbs), c.dbsPerCluster; got != want {
					t.Fatalf("cluster %s: len(dbs)=%d, want %d", cluster, got, want)
				}
			}

			clusters, err := s.FindClusters(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := len(clusters), c.clusters; got != want {
				t.Fatalf("len(clusters)=%d, want %d", got, want)
			}

			// Spot-check 3 (arbitrary, via map iteration order) dbs end-to-end.
			n := 0
			for key, hist := range histories {
				if n >= 3 {
					break
				}
				n++
				assertRestorable(t, s, key.cluster, key.db, hist.maxTXID(), hist)
			}
		})
	}
}

func TestConcurrency_WriteTx_SameDB_OneWinnerPerTXID(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	ctx := context.Background()

	b := testingutil.NewStatefulBlob(0, 512)
	pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, 512), nil)
	if err != nil {
		t.Fatal(err)
	}
	hist := newPosHistory()
	hist.record(pos)

	for round := 0; round < 10; round++ {
		const n = 4
		clones := make([]*testingutil.StatefulBlob, n)
		readers := make([]io.Reader, n)
		for i := range clones {
			clones[i] = b.Clone()
			readers[i] = clones[i].Extend(t, int64(b.Commit()+uint32(i)+1)*512)
		}

		type result struct {
			pos ltx.Pos
			err error
		}
		results := make([]result, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				pos, err := s.WriteTx(ctx, "bkt", "db", readers[i], nil)
				results[i] = result{pos, err}
			}(i)
		}
		wg.Wait()

		var winners []int
		for i, r := range results {
			if r.err == nil {
				winners = append(winners, i)
			}
		}
		if len(winners) != 1 {
			t.Fatalf("round %d: got %d winners, want 1 (%+v)", round, len(winners), results)
		}
		winner := winners[0]
		winnerPos := results[winner].pos
		if winnerPos != clones[winner].Pos() {
			t.Fatalf("round %d: winner pos=%s, want %s", round, winnerPos, clones[winner].Pos())
		}

		for i, r := range results {
			if i == winner {
				continue
			}
			var pmErr *ltx.PosMismatchError
			if !errors.As(r.err, &pmErr) {
				t.Fatalf("round %d: loser %d got non-PosMismatch error: %v", round, i, r.err)
			}
			if pmErr.Pos != winnerPos {
				t.Fatalf("round %d: loser %d pos=%s, want winner pos %s", round, i, pmErr.Pos, winnerPos)
			}
		}

		hist.record(winnerPos)
		b = clones[winner]
	}

	assertRestorable(t, s, "bkt", "db", b.Pos().TXID, hist)
}

func TestConcurrency_WriteTx_StalledClientDoesNotBlockOthers(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	ctx := context.Background()

	b := testingutil.NewStatefulBlob(0, 4096)
	if _, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, 4096), nil); err != nil {
		t.Fatal(err)
	}

	b0 := b.Clone()
	b1 := b.Clone()

	rr := testingutil.NewResumableReader()
	data, err := io.ReadAll(b0.Extend(t, 10<<20))
	if err != nil {
		t.Fatal(err)
	}
	r := io.MultiReader(bytes.NewReader(data[:len(data)/2]), rr, bytes.NewReader(data[len(data)/2:]))

	writerDone := make(chan error, 1)
	go func() {
		_, err := s.WriteTx(ctx, "bkt", "db", r, nil)
		writerDone <- err
	}()

	<-rr.Reading()

	start := time.Now()
	for i := 0; i < 20; i++ {
		size := int64(b1.Commit()+1) * 4096
		if _, err := s.WriteTx(ctx, "bkt", "db", b1.Extend(t, size), nil); err != nil {
			t.Fatalf("write %d while stalled: %s", i, err)
		}
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("20 writes took %s while writer 1 was stalled, want < 5s", elapsed)
	}

	rr.Resume(nil)

	var pmErr *ltx.PosMismatchError
	if err := <-writerDone; !errors.As(err, &pmErr) {
		t.Fatalf("expected PosMismatchError from stalled writer, got %v", err)
	}

	db, err := s.FindDBByName(ctx, "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := db.Pos(), b1.Pos(); got != want {
		t.Fatalf("final pos=%s, want %s", got, want)
	}
}

// waitForCompactionQuiescence drives ProcessCompactions at each level for
// cluster/db until two consecutive passes produce no change in the file
// counts at any (db, level) pair, or timeout elapses.
func waitForCompactionQuiescence(tb testing.TB, s *store.Store, cluster string, dbs []string, levels []int, timeout time.Duration) {
	tb.Helper()
	ctx := context.Background()

	type key struct {
		db    string
		level int
	}
	last := make(map[key]int)
	stable := 0
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		for _, lvl := range levels {
			if err := s.ProcessCompactions(ctx, lvl); err != nil {
				tb.Fatalf("ProcessCompactions(%d): %s", lvl, err)
			}
		}

		changed := false
		for _, db := range dbs {
			for _, lvl := range levels {
				paths, err := store.FindStoragePaths(ctx, s.RemoteClient, cluster, db, lvl, nil)
				if err != nil {
					tb.Fatalf("FindStoragePaths(%s, %d): %s", db, lvl, err)
				}
				k := key{db, lvl}
				if last[k] != len(paths) {
					changed = true
				}
				last[k] = len(paths)
			}
		}

		if !changed {
			stable++
			if stable >= 2 {
				return
			}
		} else {
			stable = 0
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestConcurrency_WriteTx_WithBackgroundCompactionMonitors(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}

	s := newStore(t, t.TempDir())
	s.CompactionEnabled = true
	s.SnapshotInterval = 2 * time.Second
	s.Levels = []*store.CompactionLevel{
		{Level: 0, Retention: 500 * time.Millisecond},
		{Level: 1, Interval: 250 * time.Millisecond, Retention: 1 * time.Second},
		{Level: 2, Interval: 500 * time.Millisecond, Retention: 24 * time.Hour},
		{Level: 3, Interval: 1 * time.Second, Retention: 24 * time.Hour},
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		time.Sleep(50 * time.Millisecond) // O-1: Store has no Close; monitors only stop via ctx.
	})

	if err := s.Open(ctx); err != nil {
		t.Fatal(err)
	}

	const numDBs = 3
	dbs := make([]string, numDBs)
	histories := make([]*posHistory, numDBs)
	blobs := make([]*testingutil.StatefulBlob, numDBs)
	for i := range dbs {
		dbs[i] = fmt.Sprintf("db%d", i)
		histories[i] = newPosHistory()
		blobs[i] = testingutil.NewStatefulBlob(int64(i), 512)
	}

	var g errgroup.Group
	deadline := time.Now().Add(5 * time.Second)
	for i := 0; i < numDBs; i++ {
		i := i
		g.Go(func() error {
			size := int64(0)
			for time.Now().Before(deadline) {
				size += 512 * 4
				pos, err := s.WriteTx(ctx, "bkt", dbs[i], blobs[i].Extend(t, size), nil)
				if err != nil {
					return fmt.Errorf("db%d: %w", i, err)
				}
				histories[i].record(pos)
				time.Sleep(20 * time.Millisecond)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}

	waitForCompactionQuiescence(t, s, "bkt", dbs, []int{1, 2, 3}, 10*time.Second)

	for i, db := range dbs {
		assertLevelInvariants(t, s.RemoteClient, "bkt", db, histories[i].maxTXID())
		assertRestorable(t, s, "bkt", db, histories[i].maxTXID(), histories[i])

		info, err := s.Info(ctx, "bkt", db, true)
		if err != nil {
			t.Fatalf("Info(%s): %s", db, err)
		}
		if len(info.RestorablePaths) > 0 {
			assertRestorable(t, s, "bkt", db, info.RestorablePaths[0].MaxTXID, histories[i])
		}
	}
}

// ---------------------------------------------------------------------------
// Suite B - restore during write
// ---------------------------------------------------------------------------

func bumpMax(a *atomic.Uint64, v ltx.TXID) {
	for {
		cur := a.Load()
		if uint64(v) <= cur {
			return
		}
		if a.CompareAndSwap(cur, uint64(v)) {
			return
		}
	}
}

func TestConcurrency_RestoreVsWrite_ChainInvariant(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}

	s := newOpenStore(t, t.TempDir())
	ctx := context.Background()

	b := testingutil.NewStatefulBlob(0, 512)
	hist := newPosHistory()
	for i := 0; i < 5; i++ {
		pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, int64(i+1)*512), nil)
		if err != nil {
			t.Fatal(err)
		}
		hist.record(pos)
	}
	compactUpToLevel(t, s, "bkt", "db", 2)

	var maxSeen atomic.Uint64
	maxSeen.Store(uint64(b.Pos().TXID))

	keys := hist.keys()

	var wg sync.WaitGroup
	wg.Add(2)

	writerStopped := make(chan struct{})
	go func() {
		defer wg.Done()
		defer close(writerStopped)
		for i := 0; i < 100; i++ {
			size := int64(b.Commit()+1) * 512
			pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, size), nil)
			if err != nil {
				var pmErr *ltx.PosMismatchError
				if errors.As(err, &pmErr) {
					return // a concurrent restore landed; stop, per spec.
				}
				t.Errorf("writer: unexpected error: %s", err)
				return
			}
			hist.record(pos)
			bumpMax(&maxSeen, pos.TXID)
		}
	}()

	go func() {
		defer wg.Done()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			select {
			case <-writerStopped:
				return
			default:
			}

			target := keys[rand.Intn(len(keys))]
			newTXID, err := s.RestoreToTx(ctx, "bkt", "db", target)
			if err != nil {
				if lfsb.ErrorCode(err) == "ENOTXID" {
					// D2 surfacing probabilistically; not hard-failed here (see B3).
					time.Sleep(5 * time.Millisecond)
					continue
				}
				var pmErr *ltx.PosMismatchError
				if errors.As(err, &pmErr) {
					// D1: a plain write landed between this restore's pos
					// read and its own append -- the expected typed conflict
					// (EPOSMISMATCH), not a silent overwrite. No txn was
					// committed; retry against a fresh position, exactly as
					// the writer above is expected to do when a restore beats
					// it (see writerStopped).
					time.Sleep(5 * time.Millisecond)
					continue
				}
				t.Errorf("restore(%s): unexpected error: %s", target, err)
				return
			}

			if uint64(newTXID) < maxSeen.Load() {
				t.Errorf("restore returned non-monotonic txid %s (max so far %d)", newTXID, maxSeen.Load())
				return
			}
			bumpMax(&maxSeen, newTXID)

			if targetChecksum, ok := hist.checksum(target); ok {
				hist.record(ltx.Pos{TXID: newTXID, PostApplyChecksum: targetChecksum})
			}

			time.Sleep(5 * time.Millisecond)
		}
	}()

	wg.Wait()

	db, err := s.FindDBByName(ctx, "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if uint64(db.TXID) != maxSeen.Load() {
		t.Fatalf("final TXID=%s, want %d", db.TXID, maxSeen.Load())
	}

	assertRestorable(t, s, "bkt", "db", db.TXID, hist)

	s.WithTestTx(t, func(tx *sql.Tx) {
		assertTxnChainContiguous(t, tx, "bkt", "db")
	})
}

// signalOnFinalReadReader closes sig once the wrapped reader's final Read
// (the one that drains the last byte of the underlying buffer) has been
// observed. Note that LTX framing embeds its own end-of-page zero-header
// terminator inside the byte stream, so a decoder reading this file to
// completion never actually sees io.EOF from the underlying reader -- it
// simply stops issuing reads once all bytes are consumed. We therefore key
// off bytes.Reader.Len() reaching zero rather than waiting for io.EOF.
type signalOnFinalReadReader struct {
	r    *bytes.Reader
	sig  chan struct{}
	once sync.Once
}

func (s *signalOnFinalReadReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if s.r.Len() == 0 {
		s.once.Do(func() { close(s.sig) })
	}
	return n, err
}

func TestDefect_RestoreSilentlyDiscardsConcurrentWrite(t *testing.T) {
	dir := t.TempDir()
	s := newStore(t, dir)
	hc := newHookClient(NewFileStorageClient(filepath.Dir(dir)))
	s.RemoteClient = hc
	s.Levels[0].Retention = time.Nanosecond
	if err := s.Open(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	b := testingutil.NewStatefulBlob(0, 512)
	hist := newPosHistory()

	// tx 1-2, then compact to L1+L2 so a boundary lands exactly at tx 2.
	for i := 0; i < 2; i++ {
		pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, int64(i+1)*512), nil)
		if err != nil {
			t.Fatal(err)
		}
		hist.record(pos)
	}
	compactUpToLevel(t, s, "bkt", "db", 2)

	// tx 3-4, then compact again, giving a second L1/L2 file (3-4).
	for i := 2; i < 4; i++ {
		pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, int64(i+1)*512), nil)
		if err != nil {
			t.Fatal(err)
		}
		hist.record(pos)
	}
	compactUpToLevel(t, s, "bkt", "db", 2)

	// Confirm local snapshot at tx 2 is now pruned (ENOTXID), forcing the
	// restore onto the remote path so the hook point is exercised.
	if err := s.WriteLocalSnapshotTo(ctx, "bkt", "db", 2, io.Discard); lfsb.ErrorCode(err) != "ENOTXID" {
		t.Fatalf("expected local snapshot at tx 2 to be pruned (ENOTXID), got %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	hc.setBeforeOpenFile(func(p store.StoragePath) error {
		if p.Level == 2 {
			once.Do(func() {
				close(entered)
				<-release
			})
		}
		return nil
	})

	type restoreResult struct {
		txid ltx.TXID
		err  error
	}
	restoreDone := make(chan restoreResult, 1)
	go func() {
		txid, err := s.RestoreToTx(ctx, "bkt", "db", 2)
		restoreDone <- restoreResult{txid, err}
	}()

	<-entered

	pos5, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, 5*512), nil)
	if err != nil {
		t.Fatalf("concurrent write tx 5: %s", err)
	}
	hist.record(pos5)

	close(release)
	res := <-restoreDone

	if res.err != nil {
		t.Logf("restore returned an error (acceptable per the desired contract): %v", res.err)
		return
	}

	var minTXID ltx.TXID
	s.WithTestTx(t, func(tx *sql.Tx) {
		if err := tx.QueryRow(`
			SELECT t.min_txid FROM txns t
			JOIN databases d ON d.id = t.db_id
			WHERE d.cluster = ? AND d.name = ? AND t.max_txid = ?
		`, "bkt", "db", res.txid).Scan(&minTXID); err != nil {
			t.Fatalf("query restore row: %s", err)
		}
	})

	if minTXID != 5 {
		t.Fatalf("[D1] restore (observed pos 4, requested target 2) committed as min_txid=%s (anchored on tx 5) instead of 5 -- tx 5 was silently shadowed with no conflict signal", minTXID)
	}
}

func TestDefect_RestoreStalePosReadReturnsTxNotAvailable(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	s := newOpenStore(t, t.TempDir())
	ctx := context.Background()

	b := testingutil.NewStatefulBlob(0, 512)
	if _, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, 512), nil); err != nil {
		t.Fatal(err)
	}

	var falseNotAvailable atomic.Int64
	deadline := time.Now().Add(5 * time.Second)

	for i := 2; time.Now().Before(deadline); i++ {
		var committed atomic.Bool
		sig := make(chan struct{})
		size := int64(i) * 512
		data, err := io.ReadAll(b.Extend(t, size))
		if err != nil {
			t.Fatal(err)
		}
		r := &signalOnFinalReadReader{r: bytes.NewReader(data), sig: sig}
		target := ltx.TXID(i)

		var wgOuter sync.WaitGroup
		wgOuter.Add(2)

		go func() {
			defer wgOuter.Done()
			if _, err := s.WriteTx(ctx, "bkt", "db", r, nil); err != nil {
				t.Errorf("writer tx %d: %s", i, err)
			}
			committed.Store(true)
		}()

		go func() {
			defer wgOuter.Done()
			<-sig
			_, err := s.RestoreToTx(ctx, "bkt", "db", target)
			if committed.Load() && lfsb.ErrorCode(err) == "ENOTXID" {
				falseNotAvailable.Add(1)
			}
		}()

		wgOuter.Wait()
	}

	if n := falseNotAvailable.Load(); n == 0 {
		t.Skip("PLAUSIBLE: race window not observed in this run (timing-dependent); see D2 in the defect register")
	}
	t.Fatalf("[D2] observed %d spurious ErrTxNotAvailable response(s) for txids that existed at commit time", falseNotAvailable.Load())
}

func TestConcurrency_ConcurrentRestores_ForwardOnlyChain(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	ctx := context.Background()

	b := testingutil.NewStatefulBlob(0, 512)
	hist := newPosHistory()
	for i := 0; i < 6; i++ {
		pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, int64(i+1)*512), nil)
		if err != nil {
			t.Fatal(err)
		}
		hist.record(pos)
	}
	compactUpToLevel(t, s, "bkt", "db", 2)

	targets := [2]ltx.TXID{2, 4}

	for round := 0; round < 20; round++ {
		before, err := s.FindDBByName(ctx, "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		prevPos := before.TXID

		// Two concurrent restores race like a restore racing a plain write
		// (D1): whichever commits second finds it observed a now-stale
		// position and gets a *ltx.PosMismatchError instead of silently
		// re-anchoring past the winner. restoreToTxWithRetry retries on that
		// conflict -- what a real caller is expected to do -- so both still
		// land, serialized, at distinct forward txids.
		var results [2]struct {
			txid ltx.TXID
			err  error
		}
		var wg sync.WaitGroup
		for i, target := range targets {
			i, target := i, target
			wg.Add(1)
			go func() {
				defer wg.Done()
				txid, err := restoreToTxWithRetry(ctx, s, "bkt", "db", target)
				results[i].txid, results[i].err = txid, err
			}()
		}
		wg.Wait()

		var succeeded [2]ltx.TXID
		for i, r := range results {
			if r.err != nil {
				t.Fatalf("round %d: restore(%d): unexpected error: %s", round, targets[i], r.err)
			}
			succeeded[i] = r.txid
			if r.txid < prevPos {
				t.Fatalf("round %d: restore(%d) returned %s, behind pre-round pos %s", round, targets[i], r.txid, prevPos)
			}
		}
		if succeeded[0] == succeeded[1] {
			t.Fatalf("round %d: both restores returned the same txid %s, want distinct forward appends", round, succeeded[0])
		}

		final, err := s.FindDBByName(ctx, "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}

		winnerIdx := 0
		if succeeded[1] > succeeded[0] {
			winnerIdx = 1
		}
		wantChecksum, _ := hist.checksum(targets[winnerIdx])
		if final.PostApplyChecksum != wantChecksum {
			t.Fatalf("round %d: final checksum=%016x, want %016x (winner target %d)", round, final.PostApplyChecksum, wantChecksum, targets[winnerIdx])
		}
		hist.record(final.Pos())

		s.WithTestTx(t, func(tx *sql.Tx) {
			assertTxnChainContiguous(t, tx, "bkt", "db")
		})
		assertRestorable(t, s, "bkt", "db", final.TXID, hist)

		// Grow history for the next round with a single-page write built
		// directly on top of `final` -- whichever restore committed second,
		// `b` (which only tracks the original, now-diverged, straight-line
		// lineage) is no longer contiguous with the actual db content.
		pgno := final.Commit + 1
		data := bytes.Repeat([]byte{byte(round + 1)}, 512)
		postApplyChecksum := ltx.ChecksumFlag | (final.PostApplyChecksum ^ ltx.ChecksumPage(pgno, data))
		pos, err := s.WriteTx(ctx, "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header: ltx.Header{
				Version:          1,
				PageSize:         512,
				Commit:           pgno,
				MinTXID:          final.TXID + 1,
				MaxTXID:          final.TXID + 1,
				PreApplyChecksum: final.PostApplyChecksum,
			},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: pgno}, Data: data}},
			Trailer: ltx.Trailer{PostApplyChecksum: postApplyChecksum},
		}), nil)
		if err != nil {
			t.Fatal(err)
		}
		hist.record(pos)
	}
}

// ---------------------------------------------------------------------------
// Suite C - compaction vs write/restore races, compactionMus
// ---------------------------------------------------------------------------

func TestConcurrency_ProcessCompactions_SameLevelSerialized(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	ctx := context.Background()

	const numDBs = 3
	dbs := make([]string, numDBs)
	blobs := make([]*testingutil.StatefulBlob, numDBs)
	histories := make([]*posHistory, numDBs)
	for i := range dbs {
		dbs[i] = fmt.Sprintf("db%d", i)
		blobs[i] = testingutil.NewStatefulBlob(int64(i), 512)
		histories[i] = newPosHistory()
		for k := 0; k < 5; k++ {
			pos, err := s.WriteTx(ctx, "bkt", dbs[i], blobs[i].Extend(t, int64(k+1)*512), nil)
			if err != nil {
				t.Fatal(err)
			}
			histories[i].record(pos)
		}
	}

	runConcurrent := func() {
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := s.ProcessCompactions(ctx, 1); err != nil {
					t.Errorf("ProcessCompactions: %s", err)
				}
			}()
		}
		wg.Wait()
	}

	runConcurrent()

	for i := range dbs {
		for k := 5; k < 10; k++ {
			pos, err := s.WriteTx(ctx, "bkt", dbs[i], blobs[i].Extend(t, int64(k+1)*512), nil)
			if err != nil {
				t.Fatal(err)
			}
			histories[i].record(pos)
		}
	}

	runConcurrent()

	for i, db := range dbs {
		paths, err := store.FindStoragePaths(ctx, s.RemoteClient, "bkt", db, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := len(paths), 2; got > want {
			t.Fatalf("db %s: got %d L1 files, want <= %d", db, got, want)
		}

		var unionMin, unionMax ltx.TXID
		for j, p := range paths {
			if j == 0 {
				unionMin = p.MinTXID
			} else {
				prev := paths[j-1]
				if p.MinTXID <= prev.MaxTXID {
					t.Fatalf("db %s: overlapping L1 ranges %s, %s", db, prev, p)
				}
				if p.MinTXID != prev.MaxTXID+1 {
					t.Fatalf("db %s: non-contiguous L1 ranges %s -> %s", db, prev, p)
				}
			}
			unionMax = p.MaxTXID

			md, err := s.RemoteClient.Metadata(ctx, p)
			if err != nil {
				t.Fatal(err)
			}
			want, ok := histories[i].checksum(p.MaxTXID)
			if !ok || md.PostApplyChecksum != want {
				t.Fatalf("db %s: file %s PostApplyChecksum=%016x, want %016x", db, p, md.PostApplyChecksum, want)
			}
		}

		if unionMin != 1 || unionMax != 10 {
			t.Fatalf("db %s: L1 union=%s-%s, want 1-10", db, unionMin, unionMax)
		}

		assertLevelInvariants(t, s.RemoteClient, "bkt", db, 10)
	}
}

func TestConcurrency_ParallelLevels_PipelineInvariant(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}

	t.Run("Pipeline", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		ctx := context.Background()
		b := testingutil.NewStatefulBlob(0, 512)
		hist := newPosHistory()

		writerDone := make(chan struct{})
		writeErr := make(chan error, 1)
		go func() {
			defer close(writerDone)
			for i := 0; i < 200; i++ {
				size := int64(i+1) * 512
				pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, size), nil)
				if err != nil {
					writeErr <- fmt.Errorf("write %d: %w", i, err)
					return
				}
				hist.record(pos)
				time.Sleep(time.Millisecond)
			}
		}()

		compactorLoop := func(level int) {
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-writerDone:
					return
				case <-ticker.C:
					s.WithTestTx(t, func(tx *sql.Tx) {
						if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", level); err != nil &&
							lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION && lfsb.ErrorCode(err) != lfsb.EPARTIALCOMPACTION {
							t.Errorf("CompactDBToLevel(%d): %s", level, err)
						}
					})
				}
			}
		}

		var compactorsWG sync.WaitGroup
		for _, lvl := range []int{1, 2, 3} {
			lvl := lvl
			compactorsWG.Add(1)
			go func() {
				defer compactorsWG.Done()
				compactorLoop(lvl)
			}()
		}

		<-writerDone
		select {
		case err := <-writeErr:
			t.Fatal(err)
		default:
		}
		compactorsWG.Wait()

		for _, lvl := range []int{1, 2, 3} {
			s.WithTestTx(t, func(tx *sql.Tx) {
				if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", lvl); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
					t.Fatalf("final CompactDBToLevel(%d): %s", lvl, err)
				}
			})
		}

		assertLevelInvariants(t, s.RemoteClient, "bkt", "db", hist.maxTXID())

		_, l1max, err := store.StorageTXIDRange(ctx, s.RemoteClient, "bkt", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		_, l2max, err := store.StorageTXIDRange(ctx, s.RemoteClient, "bkt", "db", 2)
		if err != nil {
			t.Fatal(err)
		}
		if l1max != hist.maxTXID() || l2max != hist.maxTXID() {
			t.Fatalf("L1max=%s L2max=%s, want both == %s", l1max, l2max, hist.maxTXID())
		}

		assertRestorable(t, s, "bkt", "db", hist.maxTXID(), hist)

		paths, err := store.FindStoragePaths(ctx, s.RemoteClient, "bkt", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range paths {
			assertRestorable(t, s, "bkt", "db", p.MaxTXID, hist)
		}

		info, err := s.Info(ctx, "bkt", "db", true)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range info.RestorablePaths {
			if p.Metadata.IsZero() {
				t.Fatalf("path %s has zero metadata after AttachMetadata", p)
			}
		}
	})

	t.Run("PartialCompaction", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		ctx := context.Background()
		b := testingutil.NewStatefulBlob(0, 512)
		hist := newPosHistory()

		for i := 0; i < 120; i++ {
			size := int64(i+1) * 512
			pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, size), nil)
			if err != nil {
				t.Fatal(err)
			}
			hist.record(pos)

			s.WithTestTx(t, func(tx *sql.Tx) {
				if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", 1); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
					t.Fatalf("compact L1 (tx %d): %s", i, err)
				}
			})
		}

		var firstErr error
		s.WithTestTx(t, func(tx *sql.Tx) {
			_, firstErr = s.CompactDBToLevel(ctx, tx, "bkt", "db", 2)
		})
		if lfsb.ErrorCode(firstErr) != lfsb.EPARTIALCOMPACTION {
			t.Fatalf("expected EPARTIALCOMPACTION on first L2 pass, got %v", firstErr)
		}

		s.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", 2); err != nil {
				t.Fatalf("second L2 pass: %s", err)
			}
		})

		paths, err := store.FindStoragePaths(ctx, s.RemoteClient, "bkt", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) == 0 {
			t.Fatal("expected L2 files after two compaction passes")
		}
		if got, want := paths[0].MinTXID, ltx.TXID(1); got != want {
			t.Fatalf("L2 first file MinTXID=%s, want %s", got, want)
		}
		if got, want := paths[len(paths)-1].MaxTXID, hist.maxTXID(); got != want {
			t.Fatalf("L2 last file MaxTXID=%s, want %s", got, want)
		}

		assertLevelInvariants(t, s.RemoteClient, "bkt", "db", hist.maxTXID())
	})
}

func TestConcurrency_CompactionRequestNotLostDuringConcurrentWrite(t *testing.T) {
	dir := t.TempDir()
	s := newStore(t, dir)
	hc := newHookClient(NewFileStorageClient(filepath.Dir(dir)))
	s.RemoteClient = hc
	if err := s.Open(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	b := testingutil.NewStatefulBlob(0, 512)
	for i := 0; i < 2; i++ {
		if _, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, int64(i+1)*512), nil); err != nil {
			t.Fatal(err)
		}
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	hc.setBeforeWriteFile(func(p store.StoragePath) {
		if p.Level == 1 {
			once.Do(func() {
				close(entered)
				<-release
			})
		}
	})

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- s.ProcessCompactions(ctx, 1)
	}()

	<-entered

	writeDone := make(chan error, 1)
	go func() {
		_, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, 3*512), nil)
		writeDone <- err
	}()

	time.Sleep(100 * time.Millisecond) // let the write queue up on the sqlite write lock.
	close(release)

	if err := <-firstDone; err != nil {
		t.Fatalf("first ProcessCompactions: %s", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("write tx 3: %s", err)
	}

	if err := s.ProcessCompactions(ctx, 1); err != nil {
		t.Fatalf("second ProcessCompactions: %s", err)
	}

	_, max, err := store.StorageTXIDRange(ctx, s.RemoteClient, "bkt", "db", 1)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := max, ltx.TXID(3); got != want {
		t.Fatalf("L1 max TXID=%s, want %s (compaction request for tx 3 was lost)", got, want)
	}
}

func TestConcurrency_CompactionDuringStalledMultibatchWrite_L2(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	s.Levels[0].Retention = 1 * time.Millisecond
	ctx := context.Background()

	b := testingutil.NewStatefulBlob(0, 4096)
	if _, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, 1<<20), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, 2<<20), nil); err != nil {
		t.Fatal(err)
	}
	lastCommittedPos := b.Pos()

	rr := testingutil.NewResumableReader()
	var g errgroup.Group
	g.Go(func() error {
		data, _ := io.ReadAll(b.Extend(t, 10<<20))
		r := io.MultiReader(bytes.NewReader(data[:len(data)/2]), rr, bytes.NewReader(data[len(data)/2:]))
		if _, err := s.WriteTx(ctx, "bkt", "db", r, nil); err != nil {
			return fmt.Errorf("unexpected error: %s", err)
		}
		return nil
	})

	<-rr.Reading()
	time.Sleep(1 * time.Second)

	var once sync.Once
	defer once.Do(func() { rr.Resume(nil) })

	s.WithTestTx(t, func(tx *sql.Tx) {
		path, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := path.MaxTXID, lastCommittedPos.TXID; got != want {
			t.Fatalf("L1 TXID=%s, want %s", got, want)
		}
	})

	s.WithTestTx(t, func(tx *sql.Tx) {
		path, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 2)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := path.MaxTXID, lastCommittedPos.TXID; got != want {
			t.Fatalf("first L2 file MaxTXID=%s, want %s", got, want)
		}
		if got, want := path.Metadata.PostApplyChecksum, lastCommittedPos.PostApplyChecksum; got != want {
			t.Fatalf("first L2 file PostApplyChecksum=%016x, want %016x", got, want)
		}
	})

	once.Do(func() { rr.Resume(nil) })
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)

	s.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 1); err != nil {
			t.Fatal(err)
		}
	})
	s.WithTestTx(t, func(tx *sql.Tx) {
		path, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 2)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := path.MaxTXID, b.Pos().TXID; got != want {
			t.Fatalf("second L2 file MaxTXID=%s, want %s", got, want)
		}
	})

	_, l2max, err := store.StorageTXIDRange(ctx, s.RemoteClient, "bkt", "db", 2)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := l2max, b.Pos().TXID; got != want {
		t.Fatalf("L2 max=%s, want %s", got, want)
	}

	assertLevelInvariants(t, s.RemoteClient, "bkt", "db", b.Pos().TXID)
}

func TestDefect_RetentionDeletesFilesUnderActiveSnapshotPlan(t *testing.T) {
	dir := t.TempDir()
	s := newStore(t, dir)
	hc := newHookClient(NewFileStorageClient(filepath.Dir(dir)))
	s.RemoteClient = hc
	// Practically-instant L1 retention to force EnforceRemoteRetention to
	// race the snapshot plan below. L2's interval is lowered to match so
	// this still satisfies CompactionLevels.Validate's Retention(L1) >
	// Interval(L2) invariant (D6b) while remaining effectively immediate
	// relative to real wall-clock test execution.
	s.Levels[1].Retention = 2 * time.Nanosecond
	s.Levels[2].Interval = time.Nanosecond
	if err := s.Open(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	b := testingutil.NewStatefulBlob(0, 512)
	hist := newPosHistory()
	for i := 0; i < 2; i++ {
		pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, int64(i+1)*512), nil)
		if err != nil {
			t.Fatal(err)
		}
		hist.record(pos)
	}
	s.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", 1); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatal(err)
		}
	})

	for i := 2; i < 4; i++ {
		pos, err := s.WriteTx(ctx, "bkt", "db", b.Extend(t, int64(i+1)*512), nil)
		if err != nil {
			t.Fatal(err)
		}
		hist.record(pos)
	}
	s.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := s.CompactDBToLevel(ctx, tx, "bkt", "db", 1); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatal(err)
		}
	})

	// Use a CAS flag rather than sync.Once: the racing L2 compaction we
	// trigger below itself opens level-1 source files, which would
	// re-enter this same hook from within its own body and deadlock a
	// plain sync.Once (it is not reentrant).
	var triggered atomic.Bool
	hc.setBeforeOpenFile(func(p store.StoragePath) error {
		if p.Level == 1 && triggered.CompareAndSwap(false, true) {
			s.WithTestTx(t, func(tx *sql.Tx) {
				if _, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 2); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
					t.Errorf("racing L2 compaction: %s", err)
				}
			})
		}
		return nil
	})

	var buf bytes.Buffer
	err := s.WriteRemoteSnapshotTo(ctx, "bkt", "db", 4, &buf)

	if err == nil {
		dec := ltx.NewDecoder(bytes.NewReader(buf.Bytes()))
		if verr := dec.Verify(); verr != nil {
			t.Fatalf("snapshot failed to verify: %s", verr)
		}
		want, _ := hist.checksum(4)
		if got := dec.Trailer().PostApplyChecksum; got != want {
			t.Fatalf("snapshot checksum=%016x, want %016x (silent corruption)", got, want)
		}
		return
	}

	if code := lfsb.ErrorCode(err); code == "EINTERNAL" {
		t.Fatalf("[D7] WriteRemoteSnapshotTo returned an untyped error mapping to EINTERNAL: %v", err)
	}
}
