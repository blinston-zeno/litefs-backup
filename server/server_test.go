package server_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/server"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// ---------------------------------------------------------------------------
// Group J - Routing & lifecycle
// ---------------------------------------------------------------------------

func TestRouting(t *testing.T) {
	ts := newTestServer(t)

	t.Run("MethodNotAllowed", func(t *testing.T) {
		tests := []struct {
			method string
			path   string
		}{
			{http.MethodGet, "/db/tx"},
			{http.MethodPost, "/pos"},
			{http.MethodPut, "/db/snapshot"},
		}
		for _, tt := range tests {
			t.Run(tt.method+" "+tt.path, func(t *testing.T) {
				resp := ts.do(t, tt.method, tt.path, nil, "cluster "+defaultCluster, nil)
				defer func() { _ = resp.Body.Close() }()
				if got, want := resp.StatusCode, http.StatusMethodNotAllowed; got != want {
					t.Fatalf("status=%d, want %d", got, want)
				}
			})
		}
	})

	t.Run("UnknownPath", func(t *testing.T) {
		resp := ts.do(t, http.MethodGet, "/nope", nil, "cluster "+defaultCluster, nil)
		defer func() { _ = resp.Body.Close() }()
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
	})

	t.Run("AuthPrecedesRouting", func(t *testing.T) {
		resp := ts.do(t, http.MethodGet, "/nope", nil, "", nil)
		defer func() { _ = resp.Body.Close() }()
		if got, want := resp.StatusCode, http.StatusUnauthorized; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
	})

	t.Run("UnknownQueryParamsIgnored", func(t *testing.T) {
		resp := ts.do(t, http.MethodGet, "/pos", url.Values{"bogus": {"1"}, "db": {"irrelevant"}}, "cluster "+defaultCluster, nil)
		defer func() { _ = resp.Body.Close() }()
		if got, want := resp.StatusCode, http.StatusOK; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := strings.TrimSpace(string(buf)), "{}"; got != want {
			t.Fatalf("body=%q, want %q", got, want)
		}
	})

	t.Run("SuccessJSONIsIndented", func(t *testing.T) {
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))

		resp := ts.do(t, http.MethodGet, "/pos", nil, "cluster "+defaultCluster, nil)
		defer func() { _ = resp.Body.Close() }()
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(buf), "\n  ") {
			t.Fatalf("body not indented: %q", buf)
		}
	})
}

func TestServerLifecycle(t *testing.T) {
	t.Run("CloseReturnsNil", func(t *testing.T) {
		remoteDir := t.TempDir()
		config := &lfsb.Config{Path: t.TempDir(), Address: "127.0.0.1:0"}
		st := store.NewStore(config)
		st.CompactionEnabled = false
		st.RemoteClient = testingutil.NewFileStorageClient(remoteDir)
		st.Levels = testLevels()
		if err := st.Open(context.Background()); err != nil {
			t.Fatal(err)
		}

		srv := server.NewServer(config, st)
		if err := srv.Open(); err != nil {
			t.Fatal(err)
		}
		if err := srv.Close(); err != nil {
			t.Fatalf("Close() = %v, want nil", err)
		}
	})

	t.Run("CloseIdempotentUnderInflightRequest", func(t *testing.T) {
		// Built manually (not via newTestServer) so this test controls the
		// single Close() call itself and there's no double-close against
		// tb.Cleanup.
		remoteDir := t.TempDir()
		config := &lfsb.Config{Path: t.TempDir(), Address: "127.0.0.1:0"}
		st := store.NewStore(config)
		st.CompactionEnabled = false
		st.RemoteClient = testingutil.NewFileStorageClient(remoteDir)
		st.Levels = testLevels()
		if err := st.Open(context.Background()); err != nil {
			t.Fatal(err)
		}

		srv := server.NewServer(config, st)
		if err := srv.Open(); err != nil {
			t.Fatal(err)
		}

		u := url.URL{Scheme: "http", Host: srv.Addr().String()}
		client := testingutil.NewClientForCluster(t, u, defaultCluster)

		data := testingutil.MakeSQLiteDB(t, 512, 400)
		if _, err := client.Upload(context.Background(), defaultDB, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}

		resp, err := client.Snapshot(context.Background(), defaultDB, "sqlite")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()

		// Read one byte so the connection is mid-stream.
		one := make([]byte, 1)
		if _, err := resp.Body.Read(one); err != nil {
			t.Fatal(err)
		}

		done := make(chan error, 1)
		go func() {
			done <- srv.Close()
		}()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Close() = %v, want nil", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close() did not return within 5s")
		}
	})
}

// newRestoreServer starts a real *server.Server on a free port with the given
// StorageClient. Returns the base URL and the *store.Store (for driving
// compaction via WithTestTx).
//
// This is a separate helper from newTestServer/*testServer above (used by the
// rest of this package) because these restore-correctness tests were authored
// against a raw url.URL + *store.Store shape; kept as-is to avoid rewriting
// every call site, just renamed to dodge the name collision.
func newRestoreServer(tb testing.TB, client store.StorageClient) (url.URL, *store.Store) {
	tb.Helper()

	cfg := &lfsb.Config{Path: filepath.Join(tb.TempDir(), "data"), Address: "127.0.0.1:0"}
	s := store.NewStore(cfg)
	s.CompactionEnabled = false
	s.RemoteClient = client
	s.Levels = []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: 1 * time.Minute},
		{Level: 2, Interval: 10 * time.Minute},
		{Level: 3, Interval: 20 * time.Minute},
	}
	if err := s.Open(context.Background()); err != nil {
		tb.Fatal(err)
	}

	srv := server.NewServer(cfg, s)
	if err := srv.Open(); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := srv.Close(); err != nil {
			tb.Errorf("close server: %v", err)
		}
	})

	return url.URL{Scheme: "http", Host: srv.Addr().String()}, s
}

// newTestFileStorageClient returns a fresh FileStorageClient rooted at a
// unique temp directory.
func newTestFileStorageClient(tb testing.TB) store.StorageClient {
	tb.Helper()
	return testingutil.NewFileStorageClient(filepath.Join(tb.TempDir(), "remote"))
}

// compactUpToLevel is a package-local equivalent of store_test's helper of
// the same name (unexported, so it can't be imported across packages).
func compactUpToLevel(tb testing.TB, s *store.Store, cluster, database string, level int) {
	tb.Helper()
	for lvl := 1; lvl <= level; lvl++ {
		s.WithTestTx(tb, func(tx *sql.Tx) {
			if _, err := s.CompactDBToLevel(context.Background(), tx, cluster, database, lvl); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
				tb.Fatal(err)
			}
		})
	}
}

// historyPusher pushes testingutil.SQLiteVersion states to a server over
// HTTP (POST /db/tx), tracking the running pos so each diff is contiguous.
type historyPusher struct {
	tb       testing.TB
	client   *testingutil.Client
	name     string
	pageSize uint32

	pos  ltx.Pos
	prev []byte
}

func newHistoryPusher(tb testing.TB, client *testingutil.Client, name string, pageSize uint32) *historyPusher {
	tb.Helper()
	return &historyPusher{tb: tb, client: client, name: name, pageSize: pageSize}
}

func (p *historyPusher) push(ctx context.Context, v testingutil.SQLiteVersion, ts time.Time) ltx.Pos {
	p.tb.Helper()

	r, wantPos := testingutil.PageDiffLTX(p.tb, p.prev, v.Bytes, p.pageSize, p.pos, ts)
	if err := p.client.WriteTx(ctx, p.name, r); err != nil {
		p.tb.Fatalf("push sqlite history version over http: %v", err)
	}

	p.pos = wantPos
	p.prev = v.Bytes
	return wantPos
}

// doHTTP issues a raw HTTP request against the test server (bypassing the
// testingutil.Client's error-decoding, for tests that need to inspect the
// exact status code / JSON body).
func doHTTP(tb testing.TB, method string, u url.URL, query url.Values, authHeader string, body io.Reader) (status int, respBody []byte) {
	tb.Helper()

	uu := u
	uu.RawQuery = query.Encode()

	req, err := http.NewRequest(method, uu.String(), body)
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
	defer func() { _ = resp.Body.Close() }()

	b, err := io.ReadAll(resp.Body)
	if err != nil {
		tb.Fatal(err)
	}
	return resp.StatusCode, b
}

func assertErrorResponse(tb testing.TB, status int, body []byte, wantStatus int, wantCode string) {
	tb.Helper()
	if status != wantStatus {
		tb.Fatalf("status=%d, want %d (body=%s)", status, wantStatus, body)
	}
	var resp struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		tb.Fatalf("decode error response: %v (body=%s)", err, body)
	}
	if resp.Code != wantCode {
		tb.Fatalf("code=%q, want %q (body=%s)", resp.Code, wantCode, body)
	}
}

// ---------------------------------------------------------------------------
// G5 — HTTP API surface
// ---------------------------------------------------------------------------

func TestServerRestore_TxidEndToEnd(t *testing.T) {
	remote := newTestFileStorageClient(t)
	baseURL, _ := newRestoreServer(t, remote)
	client := testingutil.NewClientForCluster(t, baseURL, "cl")
	ctx := context.Background()

	versions := testingutil.MakeSQLiteHistory(t, 4096, 3, 30)
	pusher := newHistoryPusher(t, client, "db", 4096)
	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	for i, v := range versions {
		pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
	}

	u := baseURL
	u.Path = "/db/restore"

	// Decimal txid is rejected.
	status, body := doHTTP(t, http.MethodPost, u, url.Values{"db": {"db"}, "txid": {"1"}}, "cluster cl", nil)
	assertErrorResponse(t, status, body, http.StatusBadRequest, "EBADINPUT")

	// 16-hex-digit form succeeds.
	status, body = doHTTP(t, http.MethodPost, u, url.Values{"db": {"db"}, "txid": {"0000000000000001"}}, "cluster cl", nil)
	if status != http.StatusOK {
		t.Fatalf("status=%d, body=%s", status, body)
	}
	var respBody struct {
		TXID string `json:"txID"`
	}
	if err := json.Unmarshal(body, &respBody); err != nil {
		t.Fatalf("decode response: %v (body=%s)", err, body)
	}
	if want, got := "0000000000000004", respBody.TXID; want != got {
		t.Fatalf("txID=%q, want %q", got, want)
	}

	snap, err := client.Snapshot(ctx, "db", "sqlite")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Body.Close() }()
	snapBytes, err := io.ReadAll(snap.Body)
	if err != nil {
		t.Fatal(err)
	}
	testingutil.RequireSQLiteEqual(t, snapBytes, versions[0].Rows)

	posMap, err := client.PosMap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want, got := ltx.TXID(4), posMap["db"].TXID; want != got {
		t.Fatalf("pos txid=%s, want %s", got, want)
	}
}

func TestServerRestore_TimestampEndToEnd(t *testing.T) {
	remote := newTestFileStorageClient(t)
	baseURL, s := newRestoreServer(t, remote)
	client := testingutil.NewClientForCluster(t, baseURL, "cl")
	ctx := context.Background()

	versions := testingutil.MakeSQLiteHistory(t, 4096, 3, 31)
	pusher := newHistoryPusher(t, client, "db", 4096)
	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	tss := []time.Time{ts0, ts0.Add(5 * time.Minute), ts0.Add(10 * time.Minute)}
	for i, v := range versions {
		pusher.push(ctx, v, tss[i])
		compactUpToLevel(t, s, "cl", "db", 2)
	}

	newTX, err := client.Restore(ctx, "db", url.Values{"timestamp": {tss[0].Add(2 * time.Minute).UTC().Format(time.RFC3339)}})
	if err != nil {
		t.Fatal(err)
	}
	if want, got := ltx.TXID(4), newTX; want != got {
		t.Fatalf("txID=%s, want %s", got, want)
	}

	snap, err := client.Snapshot(ctx, "db", "sqlite")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Body.Close() }()
	snapBytes, err := io.ReadAll(snap.Body)
	if err != nil {
		t.Fatal(err)
	}
	testingutil.RequireSQLiteEqual(t, snapBytes, versions[0].Rows)
}

func TestServerRestore_ParamValidation(t *testing.T) {
	remote := newTestFileStorageClient(t)
	baseURL, _ := newRestoreServer(t, remote)
	client := testingutil.NewClientForCluster(t, baseURL, "cl")
	ctx := context.Background()

	versions := testingutil.MakeSQLiteHistory(t, 4096, 2, 32)
	pusher := newHistoryPusher(t, client, "db", 4096)
	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	for i, v := range versions {
		pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
	}

	tests := []struct {
		name             string
		query            url.Values
		wantStatus       int
		wantCode         string
		skipRestoreCheck bool // see TestServerRestore_UnknownDatabaseRestoreCheckDisagrees below
	}{
		{"missing-both", url.Values{"db": {"db"}}, http.StatusBadRequest, "EBADINPUT", false},
		{"both-txid-and-timestamp", url.Values{"db": {"db"}, "txid": {"0000000000000001"}, "timestamp": {"2025-01-01T00:00:00Z"}}, http.StatusBadRequest, "EBADINPUT", false},
		{"bad-txid", url.Values{"db": {"db"}, "txid": {"zzzz"}}, http.StatusBadRequest, "EBADINPUT", false},
		{"bad-timestamp", url.Values{"db": {"db"}, "timestamp": {"not-a-time"}}, http.StatusBadRequest, "EBADINPUT", false},
		{"missing-db", url.Values{"db": {""}, "txid": {"0000000000000001"}}, http.StatusBadRequest, "EBADDB", false},
		{"unknown-db", url.Values{"db": {"nope"}, "txid": {"0000000000000001"}}, http.StatusNotFound, "ENODB", true},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name+"/restore", func(t *testing.T) {
			u := baseURL
			u.Path = "/db/restore"
			status, body := doHTTP(t, http.MethodPost, u, tt.query, "cluster cl", nil)
			assertErrorResponse(t, status, body, tt.wantStatus, tt.wantCode)
		})
		if tt.skipRestoreCheck {
			continue
		}
		t.Run(tt.name+"/restore-check", func(t *testing.T) {
			u := baseURL
			u.Path = "/db/restore/check"
			status, body := doHTTP(t, http.MethodGet, u, tt.query, "cluster cl", nil)
			assertErrorResponse(t, status, body, tt.wantStatus, tt.wantCode)
		})
	}

	// txid ahead of pos: restore -> 404 ENOTXID. (restore/check's behavior for
	// this case is D2/case 6.3, a known defect exercised separately.)
	t.Run("txid-ahead/restore", func(t *testing.T) {
		u := baseURL
		u.Path = "/db/restore"
		status, body := doHTTP(t, http.MethodPost, u, url.Values{"db": {"db"}, "txid": {"00000000000000ff"}}, "cluster cl", nil)
		assertErrorResponse(t, status, body, http.StatusNotFound, "ENOTXID")
	})
}

// TestServerRestore_UnknownDatabaseRestoreCheckDisagrees is an additional
// defect found while implementing this spec (not in the D1-D3 ledger):
// handleGetRestoreCheck never calls FindDBByName, so for a totally unknown
// database it falls through to CalcSnapshotPlan, which reports 404 ENOTXID
// instead of the 404 ENODB that POST /db/restore correctly returns for the
// same input. The dry-run and the real restore disagree on the *reason* the
// operation is impossible, same class of bug as D2.
func TestServerRestore_UnknownDatabaseRestoreCheckDisagrees(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D4: GET /db/restore/check?db=<unknown-db> returns 404 ENOTXID instead of "+
		"404 ENODB (handleGetRestoreCheck never calls FindDBByName, unlike POST /db/restore)")

	remote := newTestFileStorageClient(t)
	baseURL, _ := newRestoreServer(t, remote)

	u := baseURL
	u.Path = "/db/restore/check"
	status, body := doHTTP(t, http.MethodGet, u, url.Values{"db": {"nope"}, "txid": {"0000000000000001"}}, "cluster cl", nil)
	assertErrorResponse(t, status, body, http.StatusNotFound, "ENODB")
}

func TestServerRestore_NoAuthHeader(t *testing.T) {
	remote := newTestFileStorageClient(t)
	baseURL, _ := newRestoreServer(t, remote)

	u := baseURL
	u.Path = "/db/restore"
	q := url.Values{"db": {"db"}, "txid": {"0000000000000001"}}

	tests := []struct {
		name       string
		authHeader string
		wantStatus int
		wantCode   string
	}{
		{"no-header", "", http.StatusUnauthorized, "EINVALIDAUTH"},
		{"bad-scheme", "bearer x", http.StatusUnauthorized, "EINVALIDAUTH"},
		{"bad-cluster-name", "cluster bad//name", http.StatusBadRequest, "EBADCLUSTER"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			status, body := doHTTP(t, http.MethodPost, u, q, tt.authHeader, nil)
			assertErrorResponse(t, status, body, tt.wantStatus, tt.wantCode)
		})
	}
}

func TestServerRestoreCheck_DryRunDoesNotMutate(t *testing.T) {
	remote := newTestFileStorageClient(t)
	baseURL, s := newRestoreServer(t, remote)
	client := testingutil.NewClientForCluster(t, baseURL, "cl")
	ctx := context.Background()

	versions := testingutil.MakeSQLiteHistory(t, 4096, 3, 33)
	pusher := newHistoryPusher(t, client, "db", 4096)
	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	tss := []time.Time{ts0, ts0.Add(5 * time.Minute), ts0.Add(10 * time.Minute)}
	for i, v := range versions {
		pusher.push(ctx, v, tss[i])
		compactUpToLevel(t, s, "cl", "db", 2)
	}

	capture := func() (map[string]ltx.Pos, int) {
		posMap, err := client.PosMap(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var txnCount int
		s.WithTestTx(t, func(tx *sql.Tx) {
			if err := tx.QueryRow(`SELECT COUNT(*) FROM txns`).Scan(&txnCount); err != nil {
				t.Fatal(err)
			}
		})
		return posMap, txnCount
	}

	before, beforeCount := capture()

	txid, ts, err := client.RestoreCheck(ctx, "db", url.Values{"txid": {"0000000000000001"}})
	if err != nil {
		t.Fatal(err)
	}
	if want, got := ltx.TXID(1), txid; want != got {
		t.Fatalf("txid=%s, want %s", got, want)
	}
	if ts.IsZero() {
		t.Fatal("expected a non-zero timestamp in the restore/check response")
	}

	txid2, _, err := client.RestoreCheck(ctx, "db", url.Values{"timestamp": {tss[0].UTC().Format(time.RFC3339)}})
	if err != nil {
		t.Fatal(err)
	}
	if want, got := ltx.TXID(1), txid2; want != got {
		t.Fatalf("txid=%s, want %s", got, want)
	}

	after, afterCount := capture()
	if before["db"] != after["db"] {
		t.Fatalf("pos changed after dry-run: before=%s, after=%s", before["db"], after["db"])
	}
	if beforeCount != afterCount {
		t.Fatalf("txn count changed after dry-run: before=%d, after=%d", beforeCount, afterCount)
	}
}

func TestServerSnapshot_FormatSqliteIntegrity(t *testing.T) {
	remote := newTestFileStorageClient(t)
	baseURL, _ := newRestoreServer(t, remote)
	client := testingutil.NewClientForCluster(t, baseURL, "cl")
	ctx := context.Background()

	versions := testingutil.MakeSQLiteHistory(t, 4096, 3, 34)
	pusher := newHistoryPusher(t, client, "db", 4096)
	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	for i, v := range versions {
		pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
	}

	sqliteResp, err := client.Snapshot(ctx, "db", "sqlite")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sqliteResp.Body.Close() }()
	sqliteBytes, err := io.ReadAll(sqliteResp.Body)
	if err != nil {
		t.Fatal(err)
	}
	testingutil.RequireSQLiteEqual(t, sqliteBytes, versions[2].Rows)
	if !bytes.Equal(sqliteBytes, versions[2].Bytes) {
		t.Fatal("sqlite snapshot bytes mismatch")
	}

	ltxResp, err := client.Snapshot(ctx, "db", "ltx")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ltxResp.Body.Close() }()
	ltxBytes, err := io.ReadAll(ltxResp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if err := ltx.NewDecoder(bytes.NewReader(ltxBytes)).Verify(); err != nil {
		t.Fatalf("verify failed: %v", err)
	}
	var decoded bytes.Buffer
	if err := ltx.NewDecoder(bytes.NewReader(ltxBytes)).DecodeDatabaseTo(&decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.Bytes(), versions[2].Bytes) {
		t.Fatal("ltx-decoded snapshot bytes mismatch")
	}

	u := baseURL
	u.Path = "/db/snapshot"
	status, body := doHTTP(t, http.MethodGet, u, url.Values{"db": {"db"}, "format": {"bogus"}}, "cluster cl", nil)
	assertErrorResponse(t, status, body, http.StatusBadRequest, "EBADFORMAT")
}
