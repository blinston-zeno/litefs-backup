package server_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/superfly/ltx"
)

// ---------------------------------------------------------------------------
// Group K - Concurrency hazards (run with -race)
// ---------------------------------------------------------------------------

func TestConcurrency(t *testing.T) {
	t.Run("ConcurrentIdenticalWrites", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))

		tx2Bytes, err := io.ReadAll(blob.Extend(t, 1024))
		if err != nil {
			t.Fatal(err)
		}

		const n = 8
		var wg sync.WaitGroup
		statuses := make([]int, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(tx2Bytes))
				statuses[i] = resp.StatusCode
				_ = resp.Body.Close()
			}(i)
		}
		wg.Wait()

		var okN, conflictN int
		for _, s := range statuses {
			switch s {
			case http.StatusOK:
				okN++
			case http.StatusConflict:
				conflictN++
			default:
				t.Fatalf("unexpected status %d", s)
			}
		}
		if got, want := okN, 1; got != want {
			t.Fatalf("okN=%d, want %d", got, want)
		}
		if got, want := conflictN, n-1; got != want {
			t.Fatalf("conflictN=%d, want %d", got, want)
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m[defaultDB].TXID, ltx.TXID(2); got != want {
			t.Fatalf("txid=%s, want %s", got, want)
		}
	})

	t.Run("ConcurrentWritesDifferentDBs", func(t *testing.T) {
		ts := newTestServer(t)
		dbs := []string{"db-A", "db-B", "db-C", "db-D"}
		blobs := make(map[string]*testingutil.StatefulBlob, len(dbs))
		for i, db := range dbs {
			blobs[db] = testingutil.NewStatefulBlob(int64(i), 512)
		}

		var wg sync.WaitGroup
		errs := make(chan error, len(dbs))
		for _, db := range dbs {
			db := db
			blob := blobs[db]
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := int64(1); k <= 5; k++ {
					resp, err := ts.client(defaultCluster).WriteTxRaw(context.Background(), db, blob.Extend(t, 512*k))
					if err != nil {
						errs <- err
						return
					}
					if resp.StatusCode != http.StatusOK {
						errs <- fmt.Errorf("db %s: status=%d", db, resp.StatusCode)
						_ = resp.Body.Close()
						return
					}
					_ = resp.Body.Close()
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, db := range dbs {
			if got, want := m[db].TXID, ltx.TXID(5); got != want {
				t.Fatalf("%s txid=%s, want %s", db, got, want)
			}
			if got, want := m[db], blobs[db].Pos(); got != want {
				t.Fatalf("%s pos=%s, want %s", db, got, want)
			}
		}
	})

	t.Run("SlowUploadDoesNotBlockOtherDB", func(t *testing.T) {
		ts := newTestServer(t)

		blob1 := testingutil.NewStatefulBlob(0, 512)
		data, err := io.ReadAll(blob1.Extend(t, 10<<20))
		if err != nil {
			t.Fatal(err)
		}

		rr := testingutil.NewResumableReader()
		r := io.MultiReader(bytes.NewReader(data[:len(data)/2]), rr, bytes.NewReader(data[len(data)/2:]))

		done := make(chan error, 1)
		go func() {
			resp, err := ts.client(defaultCluster).WriteTxRaw(context.Background(), "db1", r)
			if err != nil {
				done <- err
				return
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusOK {
				done <- fmt.Errorf("db1: status=%d", resp.StatusCode)
				return
			}
			done <- nil
		}()

		// Wait for the stalled read to begin.
		<-rr.Reading()

		blob2 := testingutil.NewStatefulBlob(1, 512)
		start := time.Now()
		ts.mustWriteTx(t, defaultCluster, "db2", blob2.Extend(t, 512))
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("db2 write took %s, want < 2s", elapsed)
		}

		rr.Resume(nil)

		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("db1 write did not complete")
		}
	})

	t.Run("RestoreVsWriteRace", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 4; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
			if k == 2 || k == 4 {
				ts.compactToLevel(t, defaultCluster, defaultDB, 2)
			}
		}

		for i := 0; i < 10; i++ {
			var wg sync.WaitGroup
			var restoreStatus, writeStatus int

			// Build a well-formed "next" tx off the writer's own tracked
			// position. Once a concurrent restore lands, the writer's local
			// blob state diverges from the server's (restored) position, so
			// this write will legitimately start conflicting -- that's fine,
			// the oracle only requires a well-formed response, never a 500.
			nextTx := blob.Extend(t, int64(blob.Commit())*512+512)

			wg.Add(2)
			go func() {
				defer wg.Done()
				resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"db": {defaultDB}, "txid": {"0000000000000002"}}, "cluster "+defaultCluster, nil)
				restoreStatus = resp.StatusCode
				_ = resp.Body.Close()
			}()
			go func() {
				defer wg.Done()
				resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nextTx)
				writeStatus = resp.StatusCode
				_ = resp.Body.Close()
			}()
			wg.Wait()

			for _, s := range []int{restoreStatus, writeStatus} {
				if s == http.StatusInternalServerError {
					t.Fatalf("round %d: got 500", i)
				}
				switch s {
				case http.StatusOK, http.StatusConflict, http.StatusNotFound:
				default:
					t.Fatalf("round %d: unexpected status %d", i, s)
				}
			}
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if err := ltx.NewDecoder(resp.Body).Verify(); err != nil {
			t.Fatalf("final snapshot doesn't verify: %v", err)
		}
	})

	t.Run("DeleteVsWriteRace", func(t *testing.T) {
		ts := newTestServer(t)

		for i := 0; i < 5; i++ {
			blob := testingutil.NewStatefulBlob(int64(i), 512)
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
			tx2 := blob.Extend(t, 1024)

			var wg sync.WaitGroup
			var deleteStatus, writeStatus int
			wg.Add(2)
			go func() {
				defer wg.Done()
				resp := ts.do(t, http.MethodDelete, "/db", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
				deleteStatus = resp.StatusCode
				_ = resp.Body.Close()
			}()
			go func() {
				defer wg.Done()
				resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, tx2)
				writeStatus = resp.StatusCode
				_ = resp.Body.Close()
			}()
			wg.Wait()

			for _, s := range []int{deleteStatus, writeStatus} {
				if s == http.StatusInternalServerError {
					t.Fatalf("round %d: got 500", i)
				}
				switch s {
				case http.StatusOK, http.StatusNotFound, http.StatusConflict:
				default:
					t.Fatalf("round %d: unexpected status %d", i, s)
				}
			}

			// Clean up whatever's left for the next round, tolerating either
			// outcome of the race (db may or may not still exist).
			_ = ts.client(defaultCluster).DeleteDB(context.Background(), defaultDB)
		}
	})
}
