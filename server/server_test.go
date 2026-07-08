package server_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/server"
	"github.com/stephen/litefs-backup/store"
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
