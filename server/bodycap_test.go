package server_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"testing"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/superfly/ltx"
)

// ---------------------------------------------------------------------------
// Group K - LFSB_MAX_BODY_BYTES / request-body cap (disk-fill DoS hardening)
//
// POST /db/tx and POST /db/upload both spool the request body to a temp file
// before decoding it. With no cap, a client can fill the server's temp
// directory by streaming an unbounded body. Config.MaxBodyBytes (wired via
// server.capBody -> http.MaxBytesReader) rejects an over-cap body with a
// 400 EBODYTOOLARGE instead of a 500 or an unbounded disk write. A cap of 0
// (the default / most tests in this package) preserves the historical
// unlimited behavior other tests here (e.g. TestPostUpload) rely on.
// ---------------------------------------------------------------------------

func TestRequestBodyCap(t *testing.T) {
	t.Run("Tx", func(t *testing.T) {
		t.Run("UnderCapSucceeds", func(t *testing.T) {
			blob := testingutil.NewStatefulBlob(0, 512)
			data, err := io.ReadAll(blob.Extend(t, 512))
			if err != nil {
				t.Fatal(err)
			}

			ts := newTestServer(t, func(c *lfsb.Config) { c.MaxBodyBytes = int64(len(data)) + 4096 })
			resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(data))
			defer func() { _ = resp.Body.Close() }()
			if got, want := resp.StatusCode, http.StatusOK; got != want {
				t.Fatalf("status=%d, want %d", got, want)
			}

			m, err := ts.client(defaultCluster).PosMap(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if got, want := m[defaultDB], blob.Pos(); got != want {
				t.Fatalf("pos=%s, want %s", got, want)
			}
		})

		t.Run("OverCapRejected", func(t *testing.T) {
			blob := testingutil.NewStatefulBlob(0, 512)
			data, err := io.ReadAll(blob.Extend(t, 512))
			if err != nil {
				t.Fatal(err)
			}

			ts := newTestServer(t, func(c *lfsb.Config) { c.MaxBodyBytes = int64(len(data)) / 2 })
			resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(data))
			defer func() { _ = resp.Body.Close() }()
			if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
				t.Fatalf("status=%d, want %d", got, want)
			}
			code, _, _ := decodeErr(t, resp)
			if got, want := code, "EBODYTOOLARGE"; got != want {
				t.Fatalf("code=%q, want %q", got, want)
			}

			// The over-cap write must be rejected before any state mutation -
			// no database record should have been created.
			m, err := ts.client(defaultCluster).PosMap(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := m[defaultDB]; ok {
				t.Fatal("db should not exist after a rejected over-cap write")
			}
		})
	})

	t.Run("Upload", func(t *testing.T) {
		t.Run("UnderCapSucceeds", func(t *testing.T) {
			data := testingutil.MakeSQLiteDB(t, 512, 20)

			ts := newTestServer(t, func(c *lfsb.Config) { c.MaxBodyBytes = int64(len(data)) + 4096 })
			txID, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			if got, want := txID, ltx.TXID(1); got != want {
				t.Fatalf("txID=%s, want %s", got, want)
			}
		})

		t.Run("OverCapRejected", func(t *testing.T) {
			data := testingutil.MakeSQLiteDB(t, 512, 50)

			ts := newTestServer(t, func(c *lfsb.Config) { c.MaxBodyBytes = int64(len(data)) / 2 })
			resp := ts.do(t, http.MethodPost, "/db/upload", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(data))
			defer func() { _ = resp.Body.Close() }()
			if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
				t.Fatalf("status=%d, want %d", got, want)
			}
			code, _, _ := decodeErr(t, resp)
			if got, want := code, "EBODYTOOLARGE"; got != want {
				t.Fatalf("code=%q, want %q", got, want)
			}
		})
	})

	t.Run("ZeroMeansUnlimited", func(t *testing.T) {
		// Default config (MaxBodyBytes unset -> 0): a body far larger than
		// the caps exercised above still succeeds, preserving today's
		// unlimited behavior needed for legitimately large database uploads.
		ts := newTestServer(t)
		data := testingutil.MakeSQLiteDB(t, 512, 200)
		if _, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	})
}
