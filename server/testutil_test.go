package server_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/httputil"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/server"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// defaultCluster / defaultDB are the standard names used across most cases.
const (
	defaultCluster = "c1"
	defaultDB      = "db1"
)

// testServer wraps a real server.Server bound to an ephemeral loopback port,
// backed by a real store.Store (local SQLite) with a FileStorageClient fake
// as the "remote".
type testServer struct {
	tb        testing.TB
	store     *store.Store // grey-box handle: WithTestTx + CompactDBToLevel + RemoteClient swap
	srv       *server.Server
	baseURL   url.URL // http://127.0.0.1:<port>
	remoteDir string  // FileStorageClient root, for direct FS assertions
}

// testLevels mirrors store/testutil_test.go's newStore() compaction levels:
// deterministic, no time-based retention, so compaction is driven entirely by
// compactToLevel().
func testLevels() []*store.CompactionLevel {
	return []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: 1 * time.Minute},
		{Level: 2, Interval: 10 * time.Minute},
		{Level: 3, Interval: 20 * time.Minute},
	}
}

// newTestServer starts a test server. Optional configOpts mutate the
// *lfsb.Config before store/server Open() (e.g. to set MaxBodyBytes for the
// request-body-cap tests); most callers pass none and get the zero-value
// defaults (unlimited body size, auth disabled).
func newTestServer(tb testing.TB, configOpts ...func(*lfsb.Config)) *testServer {
	tb.Helper()

	remoteDir := tb.TempDir()
	config := &lfsb.Config{Path: tb.TempDir(), Address: "127.0.0.1:0"}
	for _, opt := range configOpts {
		opt(config)
	}
	st := store.NewStore(config)
	st.CompactionEnabled = false // deterministic; compaction driven via compactToLevel()
	st.RemoteClient = testingutil.NewFileStorageClient(remoteDir)
	st.Levels = testLevels()
	if err := st.Open(context.Background()); err != nil {
		tb.Fatal(err)
	}

	srv := server.NewServer(config, st)
	if err := srv.Open(); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := srv.Close(); err != nil {
			tb.Errorf("close server: %v", err) // exercises P0.2 fix
		}
	})

	u := url.URL{Scheme: "http", Host: srv.Addr().String()}
	return &testServer{tb: tb, store: st, srv: srv, baseURL: u, remoteDir: remoteDir}
}

// client returns a testingutil client authed as cluster (AuthToken = "cluster "+cluster).
func (ts *testServer) client(cluster string) *testingutil.Client {
	return testingutil.NewClientForCluster(ts.tb, ts.baseURL, cluster)
}

// do issues a raw request; used whenever the oracle is an exact status/header/body shape.
// authHeader "" means no Authorization header at all.
func (ts *testServer) do(tb testing.TB, method, path string, q url.Values, authHeader string, body io.Reader) *http.Response {
	tb.Helper()

	u := ts.baseURL
	u.Path = path
	if q != nil {
		u.RawQuery = q.Encode()
	}

	req, err := http.NewRequest(method, u.String(), body)
	if err != nil {
		tb.Fatal(err)
	}
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		tb.Fatal(err)
	}
	return resp
}

// decodeErr decodes an httputil.ErrorResponse body and returns (code, message, pos).
func decodeErr(tb testing.TB, resp *http.Response) (string, string, *ltx.Pos) {
	tb.Helper()
	defer func() { _ = resp.Body.Close() }()

	var e httputil.ErrorResponse
	if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
		tb.Fatalf("decode error response: %v", err)
	}
	return e.Code, e.Error, e.Pos
}

// compactToLevel mirrors store_test.compactUpToLevel: for lvl 1..level run
// ts.store.WithTestTx + ts.store.CompactDBToLevel, tolerating ENOCOMPACTION.
func (ts *testServer) compactToLevel(tb testing.TB, cluster, db string, level int) {
	tb.Helper()
	for lvl := 1; lvl <= level; lvl++ {
		ts.store.WithTestTx(tb, func(tx *sql.Tx) {
			if _, err := ts.store.CompactDBToLevel(context.Background(), tx, cluster, db, lvl); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
				tb.Fatal(err)
			}
		})
	}
}

// mustWriteTx pushes one blob.Extend(...) changeset via client and fails the test on error;
// returns the Litefs-Hwm header value.
func (ts *testServer) mustWriteTx(tb testing.TB, cluster, db string, r io.Reader) string {
	tb.Helper()

	c := ts.client(cluster)
	resp, err := c.WriteTxRaw(context.Background(), db, r)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.Header.Get("Litefs-Hwm")
}

// ltxSpecBytes returns the serialized bytes of spec.
func ltxSpecBytes(tb testing.TB, spec *ltx.FileSpec) []byte {
	tb.Helper()
	var buf bytes.Buffer
	if _, err := spec.WriteTo(&buf); err != nil {
		tb.Fatal(err)
	}
	return buf.Bytes()
}

// ltxSpecReader returns a spec as an io.Reader of its serialized bytes.
func ltxSpecReader(tb testing.TB, spec *ltx.FileSpec) io.Reader {
	tb.Helper()
	return bytes.NewReader(ltxSpecBytes(tb, spec))
}
