package server_test

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/server"
	"github.com/stephen/litefs-backup/store"
)

// newAuthTestServer is newTestServer (testutil_test.go) with one difference:
// the server is wired with the given AuthTokens, so the shared-secret auth
// layer (F-16) is enforced (or, with tokens == nil, explicitly left off).
func newAuthTestServer(tb testing.TB, tokens []string) *testServer {
	tb.Helper()

	remoteDir := tb.TempDir()
	config := &lfsb.Config{Path: tb.TempDir(), Address: "127.0.0.1:0", AuthTokens: tokens}
	st := store.NewStore(config)
	st.CompactionEnabled = false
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
			tb.Errorf("close server: %v", err)
		}
	})

	u := url.URL{Scheme: "http", Host: srv.Addr().String()}
	return &testServer{tb: tb, store: st, srv: srv, baseURL: u, remoteDir: remoteDir}
}

// TestServerAuth_EnforcementMatrix drives F-16's shared-secret auth layer
// end-to-end over real HTTP: {no header, 2-part, 3-part-wrong, 3-part-right}
// x {auth off, auth on}, against GET /pos, plus a DELETE /db check that a
// token is required for the most dangerous route when enforcement is on.
func TestServerAuth_EnforcementMatrix(t *testing.T) {
	const token = "e2e-secret-0123456789abcdef"

	t.Run("AuthDisabled", func(t *testing.T) {
		ts := newAuthTestServer(t, nil)

		cases := []struct {
			name       string
			auth       string
			wantStatus int
			wantCode   string
		}{
			{"no_header", "", http.StatusUnauthorized, "EINVALIDAUTH"},
			{"two_part", "cluster " + defaultCluster, http.StatusOK, ""},
			{"three_part_wrong_ignored", "cluster " + defaultCluster + " not-the-token", http.StatusOK, ""},
			{"three_part_right_ignored", "cluster " + defaultCluster + " " + token, http.StatusOK, ""},
		}
		for _, tt := range cases {
			t.Run(tt.name, func(t *testing.T) {
				resp := ts.do(t, http.MethodGet, "/pos", nil, tt.auth, nil)
				defer func() { _ = resp.Body.Close() }()
				if resp.StatusCode != tt.wantStatus {
					t.Fatalf("status=%d, want %d", resp.StatusCode, tt.wantStatus)
				}
				if tt.wantCode != "" {
					code, _, _ := decodeErr(t, resp)
					if code != tt.wantCode {
						t.Fatalf("code=%q, want %q", code, tt.wantCode)
					}
				}
			})
		}
	})

	// G-07: with auth disabled and no Authorization header, the cluster is
	// read from ?cluster= instead - the wire format the real LiteFS client
	// (litefs/lfsc.BackupClient) actually sends when no LITEFS_CLOUD_TOKEN
	// is configured. Without this, a token-less LiteFS deployment's real
	// requests would 401 forever even with auth intentionally off.
	t.Run("AuthDisabled_QueryClusterFallback", func(t *testing.T) {
		ts := newAuthTestServer(t, nil)

		resp := ts.do(t, http.MethodGet, "/pos", url.Values{"cluster": {defaultCluster}}, "", nil)
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d, want 200 (no Authorization header, ?cluster= set)", resp.StatusCode)
		}
	})

	t.Run("AuthEnabled", func(t *testing.T) {
		ts := newAuthTestServer(t, []string{token})

		cases := []struct {
			name       string
			auth       string
			wantStatus int
			wantCode   string
		}{
			{"no_header", "", http.StatusUnauthorized, "EINVALIDAUTH"},
			{"two_part_no_token", "cluster " + defaultCluster, http.StatusUnauthorized, "EAUTHREQUIRED"},
			{"three_part_wrong", "cluster " + defaultCluster + " wrong-token-value", http.StatusUnauthorized, "EBADTOKEN"},
			{"three_part_right", "cluster " + defaultCluster + " " + token, http.StatusOK, ""},
		}
		for _, tt := range cases {
			t.Run(tt.name, func(t *testing.T) {
				resp := ts.do(t, http.MethodGet, "/pos", nil, tt.auth, nil)
				defer func() { _ = resp.Body.Close() }()
				if resp.StatusCode != tt.wantStatus {
					t.Fatalf("status=%d, want %d", resp.StatusCode, tt.wantStatus)
				}
				if tt.wantCode != "" {
					code, _, _ := decodeErr(t, resp)
					if code != tt.wantCode {
						t.Fatalf("code=%q, want %q", code, tt.wantCode)
					}
				}
			})
		}

		t.Run("delete_db_requires_token", func(t *testing.T) {
			resp := ts.do(t, http.MethodDelete, "/db", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status=%d, want 401 (DELETE /db must not be reachable without a token)", resp.StatusCode)
			}
			code, _, _ := decodeErr(t, resp)
			if code != "EAUTHREQUIRED" {
				t.Fatalf("code=%q, want EAUTHREQUIRED", code)
			}
		})
	})

	t.Run("RotationAcceptsBothOldAndNew", func(t *testing.T) {
		const oldTok = "old-secret-0123456789abcdef"
		const newTok = "new-secret-0123456789abcdef"
		ts := newAuthTestServer(t, []string{newTok, oldTok})

		for _, tok := range []string{oldTok, newTok} {
			resp := ts.do(t, http.MethodGet, "/pos", nil, "cluster "+defaultCluster+" "+tok, nil)
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status=%d, want 200 for token %q", resp.StatusCode, tok)
			}
		}
	})
}

// TestServerAuth_TestingutilClientEndToEnd proves the testingutil.Client's
// Cluster+Token fields (F-16 / S6) authenticate against a real server with
// enforcement on - the same recipe LiteFS itself uses via LITEFS_CLOUD_TOKEN
// ("cluster <name> <token>", forwarded verbatim).
func TestServerAuth_TestingutilClientEndToEnd(t *testing.T) {
	const token = "e2e-secret-0123456789abcdef"
	ts := newAuthTestServer(t, []string{token})

	c, err := testingutil.NewClient(ts.baseURL)
	if err != nil {
		t.Fatal(err)
	}
	c.Cluster = defaultCluster

	// No token configured client-side: server requires one.
	if _, err := c.PosMap(context.Background()); err == nil {
		t.Fatal("expected PosMap to fail without a token while auth is enforced")
	} else if code := lfsb.ErrorCode(err); code != "EAUTHREQUIRED" {
		t.Fatalf("ErrorCode=%q, want EAUTHREQUIRED", code)
	}

	c.Token = token
	m, err := c.PosMap(context.Background())
	if err != nil {
		t.Fatalf("PosMap with correct token failed: %v", err)
	}
	if len(m) != 0 {
		t.Fatalf("PosMap() = %#v, want empty", m)
	}
}
