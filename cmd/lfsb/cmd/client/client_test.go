package client_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stephen/litefs-backup/cmd/lfsb/cmd/client"
	"github.com/superfly/ltx"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/server"
	"github.com/stephen/litefs-backup/store"
)

// startServerForClientTests spins up a real server.Server + store.Store on
// an ephemeral loopback port, backed by a local FileStorageClient. Layer A's
// harness_test.go (package cmd) can't be imported from here (package
// client_test), so this is a small, intentionally-duplicated subset of it —
// just enough to prove the dead client methods 404 against a real server
// (C5).
func startServerForClientTests(t *testing.T) string {
	t.Helper()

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

	return "http://" + s.Addr().String()
}

func TestClientAuthHeader(t *testing.T) {
	t.Run("token_set", func(t *testing.T) {
		var gotAuth string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{}")
		}))
		defer srv.Close()

		c := &client.Client{URL: srv.URL, Token: "cluster foo"}
		if _, err := c.Pos(context.Background()); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if gotAuth != "cluster foo" {
			t.Errorf("Authorization = %q, want %q", gotAuth, "cluster foo")
		}
	})

	t.Run("token_empty", func(t *testing.T) {
		var sawHeader bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sawHeader = r.Header.Get("Authorization") != ""
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{}")
		}))
		defer srv.Close()

		c := &client.Client{URL: srv.URL}
		if _, err := c.Pos(context.Background()); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if sawHeader {
			t.Errorf("expected no Authorization header when Token is empty")
		}
	})
}

func TestClientBaseURLPathJoined(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	}))
	defer srv.Close()

	c := &client.Client{URL: srv.URL + "/lfsb"}
	if _, err := c.Pos(context.Background()); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if gotPath != "/lfsb/pos" {
		t.Errorf("path = %q, want /lfsb/pos", gotPath)
	}
}

func TestClientErrorDecoding(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		check  func(t *testing.T, err error)
	}{
		{
			name:   "not_found",
			status: http.StatusNotFound,
			body:   `{"code":"ENODB","error":"database not found"}`,
			check: func(t *testing.T, err error) {
				var ce *client.Error
				if !errors.As(err, &ce) {
					t.Fatalf("err = %v (%T), want *client.Error", err, err)
				}
				if err.Error() != "database not found [ENODB]" {
					t.Errorf("err = %q, want %q", err.Error(), "database not found [ENODB]")
				}
			},
		},
		{
			name:   "pos_mismatch_with_pos",
			status: http.StatusConflict,
			body:   `{"code":"EPOSMISMATCH","error":"position mismatch","pos":{"txid":"0000000000000005","postApplyChecksum":"8000000000000000"}}`,
			check: func(t *testing.T, err error) {
				var pmErr *ltx.PosMismatchError
				if !errors.As(err, &pmErr) {
					t.Fatalf("err = %v (%T), want *ltx.PosMismatchError", err, err)
				}
				if pmErr.Pos.TXID != 5 {
					t.Errorf("Pos.TXID = %d, want 5", pmErr.Pos.TXID)
				}
			},
		},
		{
			name:   "pos_mismatch_without_pos",
			status: http.StatusConflict,
			body:   `{"code":"EPOSMISMATCH","error":"position mismatch"}`,
			check: func(t *testing.T, err error) {
				var pmErr *ltx.PosMismatchError
				if !errors.As(err, &pmErr) {
					t.Fatalf("err = %v (%T), want *ltx.PosMismatchError", err, err)
				}
				if pmErr.Pos != (ltx.Pos{}) {
					t.Errorf("Pos = %+v, want zero value", pmErr.Pos)
				}
			},
		},
		{
			name:   "garbage_500",
			status: http.StatusInternalServerError,
			body:   "garbage",
			check: func(t *testing.T, err error) {
				if err == nil || err.Error() != "internal error: code=500" {
					t.Errorf("err = %v, want %q", err, "internal error: code=500")
				}
			},
		},
		{
			name:   "invalid_auth",
			status: http.StatusUnauthorized,
			body:   `{"code":"EINVALIDAUTH","error":"authorization header invalid format"}`,
			check: func(t *testing.T, err error) {
				want := "authorization header invalid format [EINVALIDAUTH]"
				if err == nil || err.Error() != want {
					t.Errorf("err = %v, want %q", err, want)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()

			c := &client.Client{URL: srv.URL, Token: "cluster x"}
			_, err := c.Pos(context.Background())
			tc.check(t, err)
		})
	}
}

func TestClientSuccessStatusRange(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Errorf("method = %q, want DELETE", r.Method)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	c := &client.Client{URL: srv.URL, Token: "cluster x"}
	if err := c.DeleteDB(context.Background(), "mydb"); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
}

func TestClientDeadEndpoints404(t *testing.T) {
	baseURL := startServerForClientTests(t)
	c := &client.Client{URL: baseURL, Token: "cluster testcluster"}
	ctx := context.Background()

	// hardening: delete these methods; see specs/cli.md B9. This test pins
	// their current dead-route behavior against the live server. HWM used
	// to be in this list too, but GET /hwm is now implemented (G-15), so
	// c.HWM() is covered by TestClientHWM instead.
	//
	// The exact error text pinned here changed under G-15: chi's
	// NotFoundHandler now emits the same {code,error} JSON contract as
	// every other error (server.Open, "ENOTFOUND"), which the client
	// decodes into a real *lfsb.Error instead of falling through
	// decodeResponseError's json-decode-failure fallback (the old, opaque
	// "internal error: code=404").
	tests := []struct {
		name string
		call func() error
	}{
		{"list_clusters", func() error { _, err := c.ListClusters(ctx, nil); return err }},
		{"regions", func() error { _, err := c.Regions(ctx); return err }},
		{"create_cluster", func() error { _, err := c.CreateCluster(ctx, "c", "r"); return err }},
		{"delete_cluster", func() error { return c.DeleteCluster(ctx, "c") }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			if err == nil || err.Error() != "no such route [ENOTFOUND]" {
				t.Errorf("err = %v, want %q", err, "no such route [ENOTFOUND]")
			}
		})
	}
}

// TestClientHWM proves GET /hwm is implemented (G-15: it used to be a dead
// client-method-without-endpoint - Client.HWM() called a route the server
// never registered, always 404ing). Mirrors Client.Pos()'s empty-cluster
// case: a cluster with no databases reports an empty map.
func TestClientHWM(t *testing.T) {
	baseURL := startServerForClientTests(t)
	c := &client.Client{URL: baseURL, Token: "cluster testcluster"}

	m, err := c.HWM(context.Background())
	if err != nil {
		t.Fatalf("HWM: %s", err)
	}
	if len(m) != 0 {
		t.Fatalf("HWM = %#v, want empty map for a cluster with no databases", m)
	}
}

// TestClientDeadEndpointsSuccessDecode exercises the success-path JSON
// decoding of the dead client methods (HWM, ListClusters, Regions) against a
// scripted mock, since no real server route ever returns a 2xx for them
// (see B9 / TestClientDeadEndpoints404).
func TestClientDeadEndpointsSuccessDecode(t *testing.T) {
	t.Run("hwm", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"mydb":"0000000000000005"}`)
		}))
		defer srv.Close()

		c := &client.Client{URL: srv.URL, Token: "cluster x"}
		m, err := c.HWM(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if m["mydb"] != ltx.TXID(5) {
			t.Errorf("HWM[mydb] = %v, want 5", m["mydb"])
		}
	})

	t.Run("list_clusters", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"offset":0,"limit":10,"total":1,"clusters":[{"orgID":1,"name":"c1","region":"iad"}]}`)
		}))
		defer srv.Close()

		c := &client.Client{URL: srv.URL, Token: "cluster x"}
		out, err := c.ListClusters(context.Background(), &client.ListClustersInput{Offset: 0, Limit: 10})
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if len(out.Clusters) != 1 || out.Clusters[0].Name != "c1" {
			t.Errorf("out = %+v, want a single cluster named c1", out)
		}
	})

	t.Run("create_cluster", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"orgID":1,"name":"c1","region":"iad"}`)
		}))
		defer srv.Close()

		c := &client.Client{URL: srv.URL, Token: "cluster x"}
		out, err := c.CreateCluster(context.Background(), "c1", "iad")
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if out.Name != "c1" || out.Region != "iad" {
			t.Errorf("out = %+v, want name=c1 region=iad", out)
		}
	})

	t.Run("regions", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"regions":["iad","lhr"]}`)
		}))
		defer srv.Close()

		c := &client.Client{URL: srv.URL, Token: "cluster x"}
		out, err := c.Regions(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if len(out) != 2 || out[0] != "iad" || out[1] != "lhr" {
			t.Errorf("out = %v, want [iad lhr]", out)
		}
	})
}

func TestClientDefaultURL(t *testing.T) {
	c := client.NewClient()
	if c.URL != client.DefaultURL {
		t.Errorf("NewClient().URL = %q, want client.DefaultURL", c.URL)
	}
	if client.DefaultURL != "https://litefs.fly.io" {
		t.Errorf("client.DefaultURL = %q, want %q (canary: changing this is a conscious act)", client.DefaultURL, "https://litefs.fly.io")
	}
}

func TestClientRestoreOptionValidation(t *testing.T) {
	// An unreachable address proves no request is attempted: the "expected
	// txid or timestamp" validation must short-circuit before any dial.
	c := &client.Client{URL: "http://127.0.0.1:1", Token: "cluster x"}

	if _, err := c.RestoreDatabase(context.Background(), "db", client.RestoreByTXID("")); err == nil || err.Error() != "expected txid or timestamp" {
		t.Errorf("RestoreDatabase err = %v, want %q", err, "expected txid or timestamp")
	}
	if _, err := c.CheckRestoreDatabase(context.Background(), "db", client.RestoreByTXID("")); err == nil || err.Error() != "expected txid or timestamp" {
		t.Errorf("CheckRestoreDatabase err = %v, want %q", err, "expected txid or timestamp")
	}
}

func TestClientInfoQueryShape(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"name":"mydb","restorablePaths":[]}`)
	}))
	defer srv.Close()

	c := &client.Client{URL: srv.URL, Token: "cluster x"}

	if _, err := c.Info(context.Background(), "mydb", true); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if !gotQuery.Has("all") {
		t.Errorf("expected 'all' query param present")
	}
	if gotQuery.Get("db") != "mydb" {
		t.Errorf("db = %q, want mydb", gotQuery.Get("db"))
	}

	if _, err := c.Info(context.Background(), "mydb", false); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if gotQuery.Has("all") {
		t.Errorf("expected 'all' query param absent")
	}
}

func TestClientExportBodyDelivery(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		var gotQuery url.Values
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotQuery = r.URL.Query()
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			for _, chunk := range []string{"chunk1-", "chunk2-", "chunk3"} {
				_, _ = io.WriteString(w, chunk)
				if fl != nil {
					fl.Flush()
				}
			}
		}))
		defer srv.Close()

		c := &client.Client{URL: srv.URL, Token: "cluster x"}
		rc, err := c.ExportDatabase(context.Background(), "mydb", "sqlite")
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		defer func() { _ = rc.Close() }()

		data, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("read body: %s", err)
		}
		if string(data) != "chunk1-chunk2-chunk3" {
			t.Errorf("body = %q, want %q", string(data), "chunk1-chunk2-chunk3")
		}
		if gotQuery.Get("db") != "mydb" || gotQuery.Get("format") != "sqlite" {
			t.Errorf("query = %v, want db=mydb&format=sqlite", gotQuery)
		}
	})

	t.Run("error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":"ENODB","error":"database not found"}`)
		}))
		defer srv.Close()

		c := &client.Client{URL: srv.URL, Token: "cluster x"}
		_, err := c.ExportDatabase(context.Background(), "mydb", "sqlite")

		var ce *client.Error
		if !errors.As(err, &ce) {
			t.Fatalf("err = %v (%T), want *client.Error", err, err)
		}
	})
}

func TestClientURLRequired(t *testing.T) {
	c := &client.Client{URL: ""}
	_, err := c.Pos(context.Background())
	if err == nil || err.Error() != "lfsc.Client: URL required" {
		t.Errorf("err = %v, want %q", err, "lfsc.Client: URL required")
	}
}

func TestClientImportRequestBodyStreamsExactBytes(t *testing.T) {
	payload := bytes.Repeat([]byte{0x42}, 4096)

	var gotBody []byte
	var gotPath, gotRawQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotRawQuery = r.URL.RawQuery
		var err error
		gotBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %s", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"txID":"0000000000000007"}`)
	}))
	defer srv.Close()

	c := &client.Client{URL: srv.URL, Token: "cluster x"}
	txid, err := c.ImportDatabase(context.Background(), "db", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	if !bytes.Equal(gotBody, payload) {
		t.Errorf("request body mismatch (got %d bytes, want %d)", len(gotBody), len(payload))
	}
	if gotPath != "/db/upload" {
		t.Errorf("path = %q, want /db/upload", gotPath)
	}
	if gotRawQuery != "db=db" {
		t.Errorf("query = %q, want db=db", gotRawQuery)
	}
	if txid != ltx.TXID(7) {
		t.Errorf("txid = %v, want 7", txid)
	}
}

func TestClientDeleteSendsDeleteToDBRoute(t *testing.T) {
	var gotMethod, gotPath, gotRawQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotRawQuery = r.URL.RawQuery
		w.WriteHeader(http.StatusOK) // empty body
	}))
	defer srv.Close()

	c := &client.Client{URL: srv.URL, Token: "cluster x"}
	if err := c.DeleteDB(context.Background(), "mydb"); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if gotMethod != http.MethodDelete {
		t.Errorf("method = %q, want DELETE", gotMethod)
	}
	if gotPath != "/db" {
		t.Errorf("path = %q, want /db", gotPath)
	}
	if gotRawQuery != "db=mydb" {
		t.Errorf("query = %q, want db=mydb", gotRawQuery)
	}
}

func TestClientRestoreSubsecondTimestampRoundtrip(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"txID":"0000000000000001"}`)
	}))
	defer srv.Close()

	c := &client.Client{URL: srv.URL, Token: "cluster x"}
	ts := time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.UTC)

	if _, err := c.RestoreDatabase(context.Background(), "mydb", client.RestoreByTimestamp(ts)); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	want := ts.Format(time.RFC3339Nano)
	got := gotQuery.Get("timestamp")
	if got != want {
		t.Errorf("timestamp query = %q, want %q", got, want)
	}
	if _, err := ltx.ParseTimestamp(got); err != nil {
		t.Errorf("ltx.ParseTimestamp(%q) failed: %s", got, err)
	}
}
