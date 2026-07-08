package server_test

import (
	"context"
	"errors"
	"math/rand"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/server"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// newTestServer builds a store (test compaction levels, CompactionEnabled
// false, file-backed remote) and a Server bound to an ephemeral local port,
// waits for it to accept connections, and registers cleanup.
func newTestServer(tb testing.TB) (*server.Server, *store.Store) {
	tb.Helper()

	s := store.NewStore(&lfsb.Config{Path: tb.TempDir()})
	s.CompactionEnabled = false
	s.RemoteClient = testingutil.NewFileStorageClient(tb.TempDir())
	s.Levels = []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: 1 * time.Minute},
		{Level: 2, Interval: 10 * time.Minute},
		{Level: 3, Interval: 20 * time.Minute},
	}
	if err := s.Open(context.Background()); err != nil {
		tb.Fatal(err)
	}

	srv := server.NewServer(&lfsb.Config{Path: s.Path(), Address: "127.0.0.1:0"}, s)
	if err := srv.Open(); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := srv.Close(); err != nil {
			tb.Errorf("server close: %s", err)
		}
	})

	waitForServerReady(tb, srv.Addr().String())

	return srv, s
}

func waitForServerReady(tb testing.TB, addr string) {
	tb.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	tb.Fatalf("server not ready at %s", addr)
}

// isServerErr returns true if err is a typed lfsb.Error mapping to an
// "EINTERNAL" (HTTP 500) response.
func isServerErr(err error) bool {
	var lfscErr *lfsb.Error
	if errors.As(err, &lfscErr) {
		return lfscErr.Code == "EINTERNAL"
	}
	return false
}

func TestServer_ConcurrentMixedTraffic(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}

	srv, _ := newTestServer(t)
	baseURL := url.URL{Scheme: "http", Host: srv.Addr().String()}

	type dbKey struct{ cluster, db string }
	var keys []dbKey
	for _, c := range []string{"c0", "c1"} {
		for _, d := range []string{"db0", "db1"} {
			keys = append(keys, dbKey{c, d})
		}
	}

	var got500 atomic.Bool
	var got500Msg atomic.Pointer[string]
	recordServerErr := func(err error) {
		if isServerErr(err) {
			got500.Store(true)
			msg := err.Error()
			got500Msg.Store(&msg)
		}
	}

	deadline := time.Now().Add(5 * time.Second)

	var wg sync.WaitGroup
	for _, k := range keys {
		k := k
		client := testingutil.NewClientForCluster(t, baseURL, k.cluster)
		hist := newPosHistory()

		wg.Add(3)

		// writer
		go func() {
			defer wg.Done()
			blob := testingutil.NewStatefulBlob(0, 512)
			var maxHwm atomic.Uint64
			for time.Now().Before(deadline) {
				size := int64(blob.Commit()+1) * 512
				resp, err := client.WriteTxRaw(context.Background(), k.db, blob.Extend(t, size))
				if err != nil {
					var pmErr *ltx.PosMismatchError
					if errors.As(err, &pmErr) {
						return // 409: acceptable simplification, stop this writer.
					}
					recordServerErr(err)
					continue
				}
				hwm, herr := ltx.ParseTXID(resp.Header.Get("Litefs-Hwm"))
				_ = resp.Body.Close()
				if herr != nil {
					t.Errorf("%s/%s: bad Litefs-Hwm header: %s", k.cluster, k.db, herr)
					continue
				}
				if uint64(hwm) < maxHwm.Load() {
					t.Errorf("%s/%s: Litefs-Hwm went backwards: %s < %d", k.cluster, k.db, hwm, maxHwm.Load())
				}
				maxHwm.Store(uint64(hwm))
				hist.record(blob.Pos())
			}
		}()

		// reader
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				if _, err := client.PosMap(context.Background()); err != nil {
					recordServerErr(err)
				}

				if resp, err := client.Info(context.Background(), k.db, true); err != nil {
					recordServerErr(err)
				} else {
					_ = resp.Body.Close()
				}

				if resp, err := client.Snapshot(context.Background(), k.db, "ltx"); err != nil {
					recordServerErr(err)
				} else {
					dec := ltx.NewDecoder(resp.Body)
					verr := dec.Verify()
					_ = resp.Body.Close()
					if verr != nil {
						t.Errorf("%s/%s: snapshot failed to verify: %s", k.cluster, k.db, verr)
					}
				}

				time.Sleep(20 * time.Millisecond)
			}
		}()

		// chaos: restore + check
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				time.Sleep(500 * time.Millisecond)
				recorded := hist.keys()
				if len(recorded) == 0 {
					continue
				}
				target := recorded[rand.Intn(len(recorded))]
				q := url.Values{"txid": {target.String()}}
				if _, err := client.Restore(context.Background(), k.db, q); err != nil {
					recordServerErr(err)
				}
				if _, _, err := client.RestoreCheck(context.Background(), k.db, q); err != nil {
					recordServerErr(err)
				}
			}
		}()
	}

	wg.Wait()

	if got500.Load() {
		msg := ""
		if p := got500Msg.Load(); p != nil {
			msg = *p
		}
		t.Fatalf("observed a 500 (EINTERNAL) response during mixed traffic: %s", msg)
	}
}

func TestServer_HwmHeaderRaceIsBenign(t *testing.T) {
	srv, st := newTestServer(t)
	baseURL := url.URL{Scheme: "http", Host: srv.Addr().String()}
	client := testingutil.NewClientForCluster(t, baseURL, "bkt")

	stop := make(chan struct{})
	var compactWG sync.WaitGroup
	compactWG.Add(1)
	go func() {
		defer compactWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = st.ProcessCompactions(context.Background(), 1)
			time.Sleep(time.Millisecond)
		}
	}()

	blob := testingutil.NewStatefulBlob(0, 512)
	var maxHwm atomic.Uint64
	for i := 0; i < 100; i++ {
		size := int64(blob.Commit()+1) * 512
		resp, err := client.WriteTxRaw(context.Background(), "db", blob.Extend(t, size))
		if err != nil {
			t.Fatalf("write %d: %s", i, err)
		}
		hwm, herr := ltx.ParseTXID(resp.Header.Get("Litefs-Hwm"))
		_ = resp.Body.Close()
		if herr != nil {
			t.Fatalf("write %d: bad Litefs-Hwm header: %s", i, herr)
		}
		if uint64(hwm) < maxHwm.Load() {
			t.Fatalf("write %d: Litefs-Hwm went backwards: %s < %d", i, hwm, maxHwm.Load())
		}
		maxHwm.Store(uint64(hwm))

		db, err := st.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if hwm > db.TXID {
			t.Fatalf("write %d: Litefs-Hwm %s > current pos TXID %s", i, hwm, db.TXID)
		}
	}

	close(stop)
	compactWG.Wait()
}

func TestServer_DeleteDBWhileWriting(t *testing.T) {
	srv, _ := newTestServer(t)
	baseURL := url.URL{Scheme: "http", Host: srv.Addr().String()}
	client := testingutil.NewClientForCluster(t, baseURL, "bkt")

	for round := 0; round < 10; round++ {
		round := round
		blob := testingutil.NewStatefulBlob(int64(round), 512)

		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				size := int64(blob.Commit()+1) * 512
				resp, err := client.WriteTxRaw(context.Background(), "db", blob.Extend(t, size))
				if err != nil {
					if isServerErr(err) {
						t.Errorf("round %d: write %d: got 500: %s", round, i, err)
					}
					continue
				}
				_ = resp.Body.Close()
			}
		}()

		go func() {
			defer wg.Done()
			time.Sleep(2 * time.Millisecond)
			if err := client.DeleteDB(context.Background(), "db"); err != nil && isServerErr(err) {
				t.Errorf("round %d: DELETE /db: got 500: %s", round, err)
			}
		}()

		wg.Wait()

		resp, err := client.Info(context.Background(), "db", true)
		if err != nil {
			var lfscErr *lfsb.Error
			if !errors.As(err, &lfscErr) || lfscErr.Code != "ENODB" {
				t.Errorf("round %d: unexpected GET /db/info error: %s", round, err)
			}
		} else {
			_ = resp.Body.Close()
		}
	}
}

// posHistory mirrors store_test's helper of the same name (kept package-local
// here since server_test cannot import store_test's internal test files).
type posHistory struct {
	mu sync.Mutex
	m  map[ltx.TXID]ltx.Checksum
}

func newPosHistory() *posHistory {
	return &posHistory{m: make(map[ltx.TXID]ltx.Checksum)}
}

func (h *posHistory) record(pos ltx.Pos) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.m[pos.TXID] = pos.PostApplyChecksum
}

func (h *posHistory) keys() []ltx.TXID {
	h.mu.Lock()
	defer h.mu.Unlock()
	a := make([]ltx.TXID, 0, len(h.m))
	for txid := range h.m {
		a = append(a, txid)
	}
	return a
}
