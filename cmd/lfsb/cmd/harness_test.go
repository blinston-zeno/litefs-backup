package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/server"
	"github.com/stephen/litefs-backup/store"
)

// testServer wraps a real server.Server + store.Store bound to a local
// (no-S3) FileStorageClient backend, for exercising the CLI end-to-end
// without any network dependencies beyond loopback HTTP.
type testServer struct {
	Store   *store.Store
	Server  *server.Server
	URL     string // http://127.0.0.1:<port>
	Cluster string // "testcluster"
}

// startTestServer spins up a real server.Server + store.Store on an
// ephemeral loopback port and waits for it to become ready.
func startTestServer(t *testing.T) *testServer {
	t.Helper()

	cluster := "testcluster"

	cfg := &lfsb.Config{
		Path:    t.TempDir(),
		Address: "127.0.0.1:0",
	}

	st := store.NewStore(cfg)
	st.CompactionEnabled = false
	st.Levels = []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
		{Level: 2, Interval: 10 * time.Minute},
		{Level: 3, Interval: 20 * time.Minute},
	}
	st.RemoteClient = testingutil.NewFileStorageClient(t.TempDir())

	if err := st.Open(context.Background()); err != nil {
		t.Fatalf("open store: %s", err)
	}

	s := server.NewServer(cfg, st)
	if err := s.Open(); err != nil {
		t.Fatalf("open server: %s", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	ts := &testServer{
		Store:   st,
		Server:  s,
		URL:     "http://" + s.Addr().String(),
		Cluster: cluster,
	}

	waitForReady(t, ts)

	return ts
}

// waitForReady polls GET /pos until it returns 200 or a 2s deadline elapses.
func waitForReady(t *testing.T, ts *testServer) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		req, err := http.NewRequest(http.MethodGet, ts.URL+"/pos", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "cluster "+ts.Cluster)

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(10 * time.Millisecond)
			continue
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return
		}
		lastErr = nil
	}
	t.Fatalf("server did not become ready in time: %v", lastErr)
}

// uploadDB uploads raw sqlite bytes to the server via a plain HTTP POST to
// /db/upload, independent of the CLI code under test.
func uploadDB(t *testing.T, ts *testServer, name string, data []byte) {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/db/upload?db="+name, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "cluster "+ts.Cluster)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("seed upload failed (%d): %s", resp.StatusCode, body)
	}
}

// seedDB uploads `versions` sequential sqlite snapshots for `name`, each with
// different content (rows = 8*i), returning the raw bytes of each version for
// byte-equality oracles.
func seedDB(t *testing.T, ts *testServer, name string, versions int) [][]byte {
	t.Helper()

	out := make([][]byte, 0, versions)
	for i := 0; i < versions; i++ {
		data := testingutil.MakeSQLiteDB(t, 512, 8*i)
		uploadDB(t, ts, name, data)
		out = append(out, data)
	}
	return out
}

// compactToRestoreTarget compacts a database up through
// store.CompactionLevelRestoreTarget so that restore/info requests have a
// restore point to find (nothing lands there while CompactionEnabled=false
// unless compaction is driven manually).
func compactToRestoreTarget(t *testing.T, st *store.Store, cluster, db string) {
	t.Helper()

	for lvl := 1; lvl <= store.CompactionLevelRestoreTarget; lvl++ {
		st.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := st.CompactDBToLevel(context.Background(), tx, cluster, db, lvl); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
				t.Fatal(err)
			}
		})
	}
}

// tempFixture is a sqlite fixture written to disk for `import`-style tests
// that need a filesystem path rather than raw bytes.
type tempFixture struct {
	Path string
	Data []byte
}

// writeTempSQLite generates a real sqlite database (via testingutil.MakeSQLiteDB)
// and writes it to a temp file, returning the path + raw bytes.
func writeTempSQLite(t *testing.T, pageSize, rows int) tempFixture {
	t.Helper()

	data := testingutil.MakeSQLiteDB(t, pageSize, rows)
	path := filepath.Join(t.TempDir(), "fixture.db")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return tempFixture{Path: path, Data: data}
}

// restoreFixture spins up a harness with "mydb" imported at two versions
// (v1 then v2, txids 1 and 2), compacting to the restore target level after
// *each* write (mirroring store/store_test.go:TestStore_FindTXIDByTimestamp)
// so that txid=1 and txid=2 each get their own restorable boundary. A single
// compaction call after both writes would merge both txids into one L1/L2
// storage path spanning 1-2, which breaks exact-boundary lookups (e.g.
// CalcSnapshotPlan for a txid-based restore/check) for anything but the
// latest txid.
func restoreFixture(t *testing.T) (ts *testServer, v1, v2 []byte) {
	t.Helper()

	ts = startTestServer(t)
	v1 = testingutil.MakeSQLiteDB(t, 512, 8)
	v2 = testingutil.MakeSQLiteDB(t, 512, 16)

	uploadDB(t, ts, "mydb", v1)
	compactToRestoreTarget(t, ts.Store, ts.Cluster, "mydb")

	uploadDB(t, ts, "mydb", v2)
	compactToRestoreTarget(t, ts.Store, ts.Cluster, "mydb")

	return ts, v1, v2
}
