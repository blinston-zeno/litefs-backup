package server_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stephen/litefs-backup/httputil"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// ---------------------------------------------------------------------------
// Group A - Auth middleware
// ---------------------------------------------------------------------------

func TestAuthMiddleware(t *testing.T) {
	tests := []struct {
		name       string
		authHeader string
		wantStatus int
		wantCode   string
	}{
		{"NoHeader", "", http.StatusUnauthorized, "EINVALIDAUTH"},
		{"WrongScheme", "Bearer abc", http.StatusUnauthorized, "EINVALIDAUTH"},
		{"SchemeOnly", "cluster", http.StatusUnauthorized, "EINVALIDAUTH"},
		{"NameTooLong", "cluster " + strings.Repeat("a", 33), http.StatusBadRequest, "EBADCLUSTER"},
		{"NameBadChar", "cluster foo/bar", http.StatusBadRequest, "EBADCLUSTER"},
		{"NameLeadingDot", "cluster .hidden", http.StatusBadRequest, "EBADCLUSTER"},
		{"SchemeCaseInsensitive", "CLUSTER c1", http.StatusOK, ""},
		{"Valid", "cluster c1", http.StatusOK, ""},
		{"MaxLenName", "cluster " + strings.Repeat("a", 32), http.StatusOK, ""},
		// TooManyParts ("cluster c1 bar"): F-16 (specs/design-auth.md §3.2/
		// §9) makes this the 3-part "cluster <name> <token>" shape. With no
		// LFSB_AUTH_TOKEN configured (this test's server), the token is
		// accepted-and-ignored, so this now succeeds rather than 401ing -
		// the one pinned-behavior flip introduced by that change.
		{"TooManyParts", "cluster foo bar", http.StatusOK, ""},
	}

	ts := newTestServer(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := ts.do(t, http.MethodGet, "/pos", nil, tt.authHeader, nil)
			defer func() { _ = resp.Body.Close() }()

			if got, want := resp.StatusCode, tt.wantStatus; got != want {
				t.Fatalf("status=%d, want %d", got, want)
			}
			if got, want := resp.Header.Get("Content-Type"), "application/json"; got != want {
				t.Fatalf("content-type=%q, want %q", got, want)
			}

			if tt.wantStatus == http.StatusOK {
				buf, err := io.ReadAll(resp.Body)
				if err != nil {
					t.Fatal(err)
				}
				if got, want := strings.TrimSpace(string(buf)), "{}"; got != want {
					t.Fatalf("body=%q, want %q", got, want)
				}
				return
			}

			var e struct {
				Code  string `json:"code"`
				Error string `json:"error"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
				t.Fatalf("decode error body: %v", err)
			}
			if got, want := e.Code, tt.wantCode; got != want {
				t.Fatalf("code=%q, want %q", got, want)
			}
			if e.Error == "" {
				t.Fatal("expected non-empty error message")
			}
		})
	}

	t.Run("UnknownPathStill401", func(t *testing.T) {
		resp := ts.do(t, http.MethodGet, "/nope", nil, "", nil)
		defer func() { _ = resp.Body.Close() }()
		if got, want := resp.StatusCode, http.StatusUnauthorized; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
	})

	// EmptyName ("cluster " with a trailing space and nothing after it) can't
	// be produced over a real HTTP round-trip: RFC 7230 optional-whitespace
	// trimming (net/http's request-line parser) strips the trailing space in
	// transit, so the middleware would actually observe "cluster" (split len
	// 1, EINVALIDAUTH) rather than split-len-2 with an empty cluster name.
	// Invoke httputil.CheckClusterNoAuth directly (in-process, no wire) to
	// exercise the split-len-2/empty-name branch the spec calls out.
	t.Run("EmptyName", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/pos", nil)
		req.Header.Set("Authorization", "cluster ")

		httputil.CheckClusterNoAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Fatal("next handler should not be called")
		})).ServeHTTP(rec, req)

		resp := rec.Result()
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADCLUSTER"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})
}

// ---------------------------------------------------------------------------
// Group B - GET /pos
// ---------------------------------------------------------------------------

func TestGetPos(t *testing.T) {
	t.Run("EmptyCluster", func(t *testing.T) {
		ts := newTestServer(t)

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if m == nil {
			t.Fatal("expected non-nil map")
		}
		if len(m) != 0 {
			t.Fatalf("len(m)=%d, want 0", len(m))
		}

		resp := ts.do(t, http.MethodGet, "/pos", nil, "cluster "+defaultCluster, nil)
		defer func() { _ = resp.Body.Close() }()
		if got, want := resp.StatusCode, http.StatusOK; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		if got, want := resp.Header.Get("Content-Type"), "application/json"; got != want {
			t.Fatalf("content-type=%q, want %q", got, want)
		}
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := strings.TrimSpace(string(buf)), "{}"; got != want {
			t.Fatalf("body=%q, want %q", got, want)
		}
	})

	t.Run("SingleDB", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 3; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(m) != 1 {
			t.Fatalf("len(m)=%d, want 1", len(m))
		}
		if got, want := m[defaultDB], blob.Pos(); got != want {
			t.Fatalf("pos=%s, want %s", got, want)
		}
		if got, want := m[defaultDB].TXID, ltx.TXID(3); got != want {
			t.Fatalf("txid=%s, want %s", got, want)
		}
	})

	t.Run("MultipleDBs", func(t *testing.T) {
		ts := newTestServer(t)
		blob1 := testingutil.NewStatefulBlob(0, 512)
		blob2 := testingutil.NewStatefulBlob(1, 512)
		ts.mustWriteTx(t, defaultCluster, "db1", blob1.Extend(t, 512))
		ts.mustWriteTx(t, defaultCluster, "db1", blob1.Extend(t, 1024))
		ts.mustWriteTx(t, defaultCluster, "db2", blob2.Extend(t, 512))

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(m) != 2 {
			t.Fatalf("len(m)=%d, want 2", len(m))
		}
		if got, want := m["db1"], blob1.Pos(); got != want {
			t.Fatalf("db1 pos=%s, want %s", got, want)
		}
		if got, want := m["db2"], blob2.Pos(); got != want {
			t.Fatalf("db2 pos=%s, want %s", got, want)
		}
	})

	t.Run("ClusterIsolation", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))

		m, err := ts.client("c2").PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(m) != 0 {
			t.Fatalf("len(m)=%d, want 0", len(m))
		}
	})

	t.Run("ReflectsRestore", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		posByTXID := map[int]ltx.Pos{}
		for k := int64(1); k <= 4; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
			posByTXID[int(k)] = blob.Pos()
			if k == 2 || k == 4 {
				ts.compactToLevel(t, defaultCluster, defaultDB, 2)
			}
		}

		if _, err := ts.client(defaultCluster).Restore(context.Background(), defaultDB, url.Values{"txid": {"0000000000000002"}}); err != nil {
			t.Fatal(err)
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m[defaultDB].TXID, ltx.TXID(5); got != want {
			t.Fatalf("txid=%s, want %s", got, want)
		}
		if got, want := m[defaultDB].PostApplyChecksum, posByTXID[2].PostApplyChecksum; got != want {
			t.Fatalf("checksum=%s, want %s", got, want)
		}
	})
}

// ---------------------------------------------------------------------------
// Group C - POST /db/tx
// ---------------------------------------------------------------------------

var hwmFormat = regexp.MustCompile(`^[0-9a-f]{16}$`)

func TestPostTx(t *testing.T) {
	t.Run("CreateDatabase", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)

		resp, err := ts.client(defaultCluster).WriteTxRaw(context.Background(), defaultDB, blob.Extend(t, 512))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()

		if got, want := resp.StatusCode, http.StatusOK; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if len(buf) != 0 {
			t.Fatalf("body=%q, want empty", buf)
		}
		if got, want := resp.Header.Get("Litefs-Hwm"), "0000000000000000"; got != want {
			t.Fatalf("hwm=%q, want %q", got, want)
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m[defaultDB], blob.Pos(); got != want {
			t.Fatalf("pos=%s, want %s", got, want)
		}
	})

	t.Run("ContiguousAppends", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 3; k++ {
			resp, err := ts.client(defaultCluster).WriteTxRaw(context.Background(), defaultDB, blob.Extend(t, 512*k))
			if err != nil {
				t.Fatal(err)
			}
			if got, want := resp.StatusCode, http.StatusOK; got != want {
				t.Fatalf("status=%d, want %d", got, want)
			}
			_ = resp.Body.Close()
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m[defaultDB].TXID, ltx.TXID(3); got != want {
			t.Fatalf("txid=%s, want %s", got, want)
		}
		if got, want := m[defaultDB], blob.Pos(); got != want {
			t.Fatalf("pos=%s, want %s", got, want)
		}
	})

	t.Run("HwmAdvancesAfterL1Compaction", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 3; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
		}
		ts.compactToLevel(t, defaultCluster, defaultDB, 1)

		hwm := ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*4))
		if got, want := hwm, "0000000000000003"; got != want {
			t.Fatalf("hwm=%q, want %q", got, want)
		}
	})

	t.Run("HwmHeaderFormat", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		hwm := ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		if !hwmFormat.MatchString(hwm) {
			t.Fatalf("hwm=%q does not match %s", hwm, hwmFormat)
		}
	})

	t.Run("NonContiguousTXID", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 1024))
		pos2 := blob.Pos()

		clone := blob.Clone()
		clone.Extend(t, 1536)
		tx4Bytes, err := io.ReadAll(clone.Extend(t, 2048))
		if err != nil {
			t.Fatal(err)
		}

		resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(tx4Bytes))
		if got, want := resp.StatusCode, http.StatusConflict; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, pos := decodeErr(t, resp)
		if got, want := code, "EPOSMISMATCH"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if pos == nil || *pos != pos2 {
			t.Fatalf("pos=%v, want %v", pos, pos2)
		}

		var pmErr *ltx.PosMismatchError
		writeErr := ts.client(defaultCluster).WriteTx(context.Background(), defaultDB, bytes.NewReader(tx4Bytes))
		if writeErr == nil {
			t.Fatal("expected error")
		}
		if !errors.As(writeErr, &pmErr) {
			t.Fatalf("expected *ltx.PosMismatchError, got %#v", writeErr)
		}
		if pmErr.Pos != pos2 {
			t.Fatalf("pos=%v, want %v", pmErr.Pos, pos2)
		}
	})

	t.Run("DuplicateReplay", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		tx2Bytes, err := io.ReadAll(blob.Extend(t, 1024))
		if err != nil {
			t.Fatal(err)
		}
		ts.mustWriteTx(t, defaultCluster, defaultDB, bytes.NewReader(tx2Bytes))

		resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(tx2Bytes))
		if got, want := resp.StatusCode, http.StatusConflict; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, pos := decodeErr(t, resp)
		if got, want := code, "EPOSMISMATCH"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if pos == nil || pos.TXID != 2 {
			t.Fatalf("pos=%v, want TXID 2", pos)
		}
	})

	t.Run("WrongPreApplyChecksum", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		pos1 := blob.Pos()

		spec := &ltx.FileSpec{
			Header: ltx.Header{
				Version:          ltx.Version,
				PageSize:         512,
				Commit:           1,
				MinTXID:          2,
				MaxTXID:          2,
				PreApplyChecksum: pos1.PostApplyChecksum ^ 2,
			},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: bytes.Repeat([]byte("x"), 512)}},
			Trailer: ltx.Trailer{PostApplyChecksum: ltx.ChecksumFlag | 0x1234},
		}
		resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, ltxSpecReader(t, spec))
		if got, want := resp.StatusCode, http.StatusConflict; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EPOSMISMATCH"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("BadPostApplyChecksum", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		pos1 := blob.Pos()

		// Non-snapshot (MinTXID != 1) so ltx.Decoder.Close()'s own
		// snapshot-only post-apply-checksum check is skipped and the flagged-
		// but-wrong checksum instead reaches store.WriteTx's own comparison
		// (store/store.go:312-316), producing EBADCHECKSUM.
		data := bytes.Repeat([]byte("x"), 512)
		correct := ltx.ChecksumFlag | (pos1.PostApplyChecksum ^ ltx.ChecksumPage(1, data))
		spec := &ltx.FileSpec{
			Header: ltx.Header{
				Version:          ltx.Version,
				PageSize:         512,
				Commit:           1,
				MinTXID:          2,
				MaxTXID:          2,
				PreApplyChecksum: pos1.PostApplyChecksum,
			},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data}},
			Trailer: ltx.Trailer{PostApplyChecksum: correct ^ 2},
		}
		resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, ltxSpecReader(t, spec))
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADCHECKSUM"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("PageSizeMismatch", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		pos1 := blob.Pos()

		spec := &ltx.FileSpec{
			Header: ltx.Header{
				Version:          ltx.Version,
				PageSize:         1024,
				Commit:           1,
				MinTXID:          2,
				MaxTXID:          2,
				PreApplyChecksum: pos1.PostApplyChecksum,
			},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: bytes.Repeat([]byte("y"), 1024)}},
			Trailer: ltx.Trailer{PostApplyChecksum: ltx.ChecksumFlag | 0x5678},
		}
		resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, ltxSpecReader(t, spec))
		if got, want := resp.StatusCode, http.StatusUnprocessableEntity; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADHEADER"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("MissingDBParam", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodPost, "/db/tx", nil, "cluster "+defaultCluster, bytes.NewReader(nil))
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADDB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if got, want := msg, "database required"; got != want {
			t.Fatalf("message=%q, want %q", got, want)
		}
	})

	t.Run("InvalidDBName", func(t *testing.T) {
		ts := newTestServer(t)
		names := []string{".hidden", "a/b", strings.Repeat("a", 257), "sn☃w"}
		for _, name := range names {
			t.Run(name, func(t *testing.T) {
				resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {name}}, "cluster "+defaultCluster, bytes.NewReader(nil))
				if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
					t.Fatalf("status=%d, want %d", got, want)
				}
				code, _, _ := decodeErr(t, resp)
				if got, want := code, "EBADDB"; got != want {
					t.Fatalf("code=%q, want %q", got, want)
				}
			})
		}
	})

	t.Run("MalformedBody", func(t *testing.T) {
		t.Run("Garbage", func(t *testing.T) {
			ts := newTestServer(t)
			garbage := make([]byte, 1024)
			for i := range garbage {
				garbage[i] = byte(i * 7)
			}
			resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(garbage))
			if resp.StatusCode < 400 || resp.StatusCode >= 500 {
				t.Fatalf("status=%d, want 4xx", resp.StatusCode)
			}
		})

		t.Run("Empty", func(t *testing.T) {
			ts := newTestServer(t)
			resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(nil))
			if resp.StatusCode < 400 || resp.StatusCode >= 500 {
				t.Fatalf("status=%d, want 4xx", resp.StatusCode)
			}
		})

		t.Run("TruncatedMidPage", func(t *testing.T) {
			ts := newTestServer(t)
			spec := &ltx.FileSpec{
				Header: ltx.Header{Version: ltx.Version, PageSize: 512, Commit: 2, MinTXID: 1, MaxTXID: 1},
				Pages: []ltx.PageSpec{
					{Header: ltx.PageHeader{Pgno: 1}, Data: bytes.Repeat([]byte("a"), 512)},
					{Header: ltx.PageHeader{Pgno: 2}, Data: bytes.Repeat([]byte("b"), 512)},
				},
				Trailer: ltx.Trailer{PostApplyChecksum: ltx.ChecksumFlag},
			}
			full := ltxSpecBytes(t, spec)
			truncated := full[:len(full)/2]

			resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(truncated))
			if resp.StatusCode < 400 || resp.StatusCode >= 500 {
				t.Fatalf("status=%d, want 4xx", resp.StatusCode)
			}
		})
	})

	t.Run("ValidationBeforeBodyRead", func(t *testing.T) {
		ts := newTestServer(t)
		garbage := bytes.Repeat([]byte{0xff}, 1024)
		resp := ts.do(t, http.MethodPost, "/db/tx", nil, "cluster "+defaultCluster, bytes.NewReader(garbage))
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADDB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("SecondDatabaseIndependentPos", func(t *testing.T) {
		ts := newTestServer(t)
		blob1 := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 3; k++ {
			ts.mustWriteTx(t, defaultCluster, "db1", blob1.Extend(t, 512*k))
		}
		blob2 := testingutil.NewStatefulBlob(1, 512)
		ts.mustWriteTx(t, defaultCluster, "db2", blob2.Extend(t, 512))

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m["db1"].TXID, ltx.TXID(3); got != want {
			t.Fatalf("db1 txid=%s, want %s", got, want)
		}
		if got, want := m["db2"].TXID, ltx.TXID(1); got != want {
			t.Fatalf("db2 txid=%s, want %s", got, want)
		}
	})
}

// ---------------------------------------------------------------------------
// Group D - GET /db/snapshot
// ---------------------------------------------------------------------------

func TestGetSnapshot(t *testing.T) {
	t.Run("DefaultFormatIsLTX", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		var posByTXID = map[int]ltx.Pos{}
		for k := int64(1); k <= 3; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
			posByTXID[int(k)] = blob.Pos()
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if got, want := resp.Header.Get("Content-Type"), "application/octet-stream"; got != want {
			t.Fatalf("content-type=%q, want %q", got, want)
		}

		dec := ltx.NewDecoder(resp.Body)
		if err := dec.Verify(); err != nil {
			t.Fatal(err)
		}
		hdr := dec.Header()
		if got, want := hdr.MinTXID, ltx.TXID(1); got != want {
			t.Fatalf("MinTXID=%s, want %s", got, want)
		}
		if got, want := hdr.MaxTXID, ltx.TXID(3); got != want {
			t.Fatalf("MaxTXID=%s, want %s", got, want)
		}
		if got, want := dec.Trailer().PostApplyChecksum, posByTXID[3].PostApplyChecksum; got != want {
			t.Fatalf("checksum=%s, want %s", got, want)
		}
	})

	t.Run("ExplicitLTX", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 3; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "ltx")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		dec := ltx.NewDecoder(resp.Body)
		if err := dec.Verify(); err != nil {
			t.Fatal(err)
		}
		if got, want := dec.Header().MinTXID, ltx.TXID(1); got != want {
			t.Fatalf("MinTXID=%s, want %s", got, want)
		}
		if got, want := dec.Header().MaxTXID, ltx.TXID(3); got != want {
			t.Fatalf("MaxTXID=%s, want %s", got, want)
		}
		if got, want := dec.Trailer().PostApplyChecksum, blob.Pos().PostApplyChecksum; got != want {
			t.Fatalf("checksum=%s, want %s", got, want)
		}
	})

	t.Run("SQLiteFormat", func(t *testing.T) {
		ts := newTestServer(t)
		data := testingutil.MakeSQLiteDB(t, 512, 20)
		if _, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "sqlite")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if got, want := resp.Header.Get("Content-Type"), "application/octet-stream"; got != want {
			t.Fatalf("content-type=%q, want %q", got, want)
		}

		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.HasPrefix(buf, []byte("SQLite format 3\x00")) {
			t.Fatalf("body doesn't look like a sqlite database")
		}

		count := sqliteRowCount(t, buf)
		if got, want := count, 20; got != want {
			t.Fatalf("count=%d, want %d", got, want)
		}
	})

	t.Run("SQLiteRoundTripAfterWrites", func(t *testing.T) {
		ts := newTestServer(t)
		v1 := testingutil.MakeSQLiteDB(t, 512, 10)
		if _, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(v1)); err != nil {
			t.Fatal(err)
		}
		v2 := testingutil.MakeSQLiteDB(t, 512, 20)
		txID, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(v2))
		if err != nil {
			t.Fatal(err)
		}
		if got, want := txID, ltx.TXID(2); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "sqlite")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := sqliteRowCount(t, buf), 20; got != want {
			t.Fatalf("count=%d, want %d", got, want)
		}
	})

	t.Run("BadFormat", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))

		resp := ts.do(t, http.MethodGet, "/db/snapshot", url.Values{"db": {defaultDB}, "format": {"tarball"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		if got, want := resp.Header.Get("Content-Type"), "application/json"; got != want {
			t.Fatalf("content-type=%q, want %q", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADFORMAT"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("UnknownDB", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodGet, "/db/snapshot", url.Values{"db": {"nope"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENODB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("MissingDBParam", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodGet, "/db/snapshot", nil, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADDB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("SnapshotAtTip", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 3; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
		}

		resp1, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "")
		if err != nil {
			t.Fatal(err)
		}
		dec1 := ltx.NewDecoder(resp1.Body)
		if err := dec1.Verify(); err != nil {
			t.Fatal(err)
		}
		max1 := dec1.Header().MaxTXID
		_ = resp1.Body.Close()

		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*4))

		resp2, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp2.Body.Close() }()
		dec2 := ltx.NewDecoder(resp2.Body)
		if err := dec2.Verify(); err != nil {
			t.Fatal(err)
		}
		max2 := dec2.Header().MaxTXID

		if got, want := max1, ltx.TXID(3); got != want {
			t.Fatalf("first MaxTXID=%s, want %s", got, want)
		}
		if got, want := max2, ltx.TXID(4); got != want {
			t.Fatalf("second MaxTXID=%s, want %s", got, want)
		}
	})
}

func openSQLite(tb testing.TB, path string) *sql.DB {
	tb.Helper()
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		tb.Fatal(err)
	}
	return db
}

func sqliteRowCount(tb testing.TB, data []byte) int {
	tb.Helper()
	f, err := os.CreateTemp(tb.TempDir(), "snap-*.sqlite3")
	if err != nil {
		tb.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		tb.Fatal(err)
	}
	if err := f.Close(); err != nil {
		tb.Fatal(err)
	}

	db := openSQLite(tb, f.Name())
	defer func() { _ = db.Close() }()

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM test`).Scan(&count); err != nil {
		tb.Fatal(err)
	}
	return count
}

// ---------------------------------------------------------------------------
// Group E - GET /db/restore/check
// ---------------------------------------------------------------------------

var ts0 = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// restoreFixture builds the Group-E/F fixture: 4 txs at ts0+5m*k, compacting to
// L2 after tx2 and tx4, producing remote L2 files [1-2] (md ts=ts0+10m) and
// [3-4] (md ts=ts0+20m).
func restoreFixture(t *testing.T, ts *testServer) (blob *testingutil.StatefulBlob, posByTXID map[int]ltx.Pos) {
	t.Helper()
	blob = testingutil.NewStatefulBlob(0, 512)
	posByTXID = map[int]ltx.Pos{}
	for k := int64(1); k <= 4; k++ {
		r := blob.ExtendWithTimestamp(t, 512*k, ts0.Add(time.Duration(k)*5*time.Minute))
		ts.mustWriteTx(t, defaultCluster, defaultDB, r)
		posByTXID[int(k)] = blob.Pos()
		if k == 2 || k == 4 {
			ts.compactToLevel(t, defaultCluster, defaultDB, 2)
		}
	}
	return blob, posByTXID
}

func TestRestoreCheck(t *testing.T) {
	t.Run("ByTXIDHappyPath", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		txID, timestamp, err := ts.client(defaultCluster).RestoreCheck(context.Background(), defaultDB, url.Values{"txid": {"0000000000000002"}})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := txID, ltx.TXID(2); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}
		if got, want := timestamp.UTC(), ts0.Add(10*time.Minute); !got.Equal(want) {
			t.Fatalf("timestamp=%s, want %s", got, want)
		}
	})

	t.Run("ByTimestampHappyPath", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		txID, timestamp, err := ts.client(defaultCluster).RestoreCheck(context.Background(), defaultDB, url.Values{"timestamp": {"2000-01-01T00:12:00.000Z"}})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := txID, ltx.TXID(2); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}
		if got, want := timestamp.UTC(), ts0.Add(10*time.Minute); !got.Equal(want) {
			t.Fatalf("timestamp=%s, want %s", got, want)
		}
	})

	t.Run("TimestampAfterAllData", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		txID, _, err := ts.client(defaultCluster).RestoreCheck(context.Background(), defaultDB, url.Values{"timestamp": {"2001-01-01T00:00:00.000Z"}})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := txID, ltx.TXID(4); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}
	})

	t.Run("TimestampBeforeAllData", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"db": {defaultDB}, "timestamp": {"1999-01-01T00:00:00.000Z"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENOTIMESTAMP"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("BothParams", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"db": {defaultDB}, "txid": {"0000000000000002"}, "timestamp": {"2000-01-01T00:00:00.000Z"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADINPUT"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if !strings.Contains(msg, "can't specify both") {
			t.Fatalf("message=%q, want to contain %q", msg, "can't specify both")
		}
	})

	t.Run("NeitherParam", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADINPUT"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if !strings.Contains(msg, "required") {
			t.Fatalf("message=%q, want to contain %q", msg, "required")
		}
	})

	t.Run("InvalidTXID", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		for _, txid := range []string{"5", "xyzxyzxyzxyzxyzx", "00000000000000001"} {
			t.Run(txid, func(t *testing.T) {
				resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"db": {defaultDB}, "txid": {txid}}, "cluster "+defaultCluster, nil)
				if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
					t.Fatalf("status=%d, want %d", got, want)
				}
				code, msg, _ := decodeErr(t, resp)
				if got, want := code, "EBADINPUT"; got != want {
					t.Fatalf("code=%q, want %q", got, want)
				}
				if !strings.Contains(msg, "invalid txid") {
					t.Fatalf("message=%q, want to contain %q", msg, "invalid txid")
				}
			})
		}
	})

	t.Run("ZeroTXIDTreatedAsAbsent", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"db": {defaultDB}, "txid": {"0000000000000000"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADINPUT"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if !strings.Contains(msg, "required") {
			t.Fatalf("message=%q, want to contain %q", msg, "required")
		}
	})

	t.Run("InvalidTimestamp", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"db": {defaultDB}, "timestamp": {"yesterday"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADINPUT"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if !strings.Contains(msg, "invalid timestamp") {
			t.Fatalf("message=%q, want to contain %q", msg, "invalid timestamp")
		}
	})

	t.Run("TimestampRFC3339NanoAccepted", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		_, _, err := ts.client(defaultCluster).RestoreCheck(context.Background(), defaultDB, url.Values{"timestamp": {"2000-01-01T00:12:00.123456789Z"}})
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("IsDryRun", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		before, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		beforeFiles := listRemoteFiles(t, ts.remoteDir)

		for i := 0; i < 2; i++ {
			if _, _, err := ts.client(defaultCluster).RestoreCheck(context.Background(), defaultDB, url.Values{"txid": {"0000000000000002"}}); err != nil {
				t.Fatal(err)
			}
		}

		after, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if before[defaultDB] != after[defaultDB] {
			t.Fatalf("pos changed: before=%s after=%s", before[defaultDB], after[defaultDB])
		}
		afterFiles := listRemoteFiles(t, ts.remoteDir)
		if got, want := afterFiles, beforeFiles; !equalStrSlices(got, want) {
			t.Fatalf("remote files changed:\nbefore: %v\nafter:  %v", want, got)
		}
	})

	t.Run("FutureTXIDRejected", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"db": {defaultDB}, "txid": {"0000000000000009"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENOTXID"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("TXIDInsideL2RangeStillLocal", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		// txid=3 falls strictly inside the [3-4] L2 file's range, so no remote
		// plan lands exactly on it. But this fixture never enforces L0
		// retention, so the exact txid=3 txn is still held in the local L0
		// store -- which is precisely what POST /db/restore serves it from.
		// After the F-21 fix, restore/check resolves the target local-first
		// (FindRestoreTargetByTXID), so it now agrees with the real restore and
		// certifies txid=3 (200) instead of under-reporting ENOTXID.
		txID, _, err := ts.client(defaultCluster).RestoreCheck(context.Background(), defaultDB, url.Values{"txid": {"0000000000000003"}})
		if err != nil {
			t.Fatalf("restore/check: %v", err)
		}
		if got, want := txID, ltx.TXID(3); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}
		// And the real restore must succeed for the same txid (F-21: check and
		// restore agree).
		if _, err := ts.client(defaultCluster).Restore(context.Background(), defaultDB, url.Values{"txid": {"0000000000000003"}}); err != nil {
			t.Fatalf("restore: %v", err)
		}
	})

	t.Run("NoRemoteFilesLocalFirst", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 1024))

		// F-21 regression pin: a fresh db with no remote L2 files at all. The
		// old remote-only restore/check (CalcSnapshotPlan) 404'd here even
		// though the real POST /db/restore serves the txid from local L0. After
		// the fix restore/check resolves local-first, so it certifies txid=1
		// (200) and agrees with the real restore.
		txID, _, err := ts.client(defaultCluster).RestoreCheck(context.Background(), defaultDB, url.Values{"txid": {"0000000000000001"}})
		if err != nil {
			t.Fatalf("restore/check: %v", err)
		}
		if got, want := txID, ltx.TXID(1); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}
		// The real restore must also succeed for txid=1 (check == restore).
		if _, err := ts.client(defaultCluster).Restore(context.Background(), defaultDB, url.Values{"txid": {"0000000000000001"}}); err != nil {
			t.Fatalf("restore: %v", err)
		}
	})

	t.Run("UnknownDBByTXID", func(t *testing.T) {
		ts := newTestServer(t)
		// D4 fix: handleGetRestoreCheck now calls FindDBByName up front, so an
		// unknown db 404s as ENODB, consistent with POST /db/restore.
		resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"db": {"nope"}, "txid": {"0000000000000001"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENODB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("UnknownDBByTimestamp", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"db": {"nope"}, "timestamp": {"2000-01-01T00:00:00.000Z"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENOTIMESTAMP"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("MissingDBParam", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodGet, "/db/restore/check", url.Values{"txid": {"0000000000000001"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADDB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})
}

func listRemoteFiles(tb testing.TB, dir string) []string {
	tb.Helper()
	var files []string
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			rel, err := filepath.Rel(dir, path)
			if err != nil {
				return err
			}
			files = append(files, rel)
		}
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	return files
}

func equalStrSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := map[string]int{}
	for _, s := range a {
		seen[s]++
	}
	for _, s := range b {
		seen[s]--
	}
	for _, v := range seen {
		if v != 0 {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Group F - POST /db/restore
// ---------------------------------------------------------------------------

func TestPostRestore(t *testing.T) {
	t.Run("ByTXID", func(t *testing.T) {
		ts := newTestServer(t)
		_, posByTXID := restoreFixture(t, ts)

		newTX, timestamp, err := ts.client(defaultCluster).RestoreWithTimestamp(context.Background(), defaultDB, url.Values{"txid": {"0000000000000002"}})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := newTX, ltx.TXID(5); got != want {
			t.Fatalf("newTX=%s, want %s", got, want)
		}
		// [G-18] the resolved restore target's timestamp is returned
		// alongside the TXID, matching what GET /db/restore/check reports
		// for the same txid (see TestRestoreCheck/ByTXIDHappyPath).
		if got, want := timestamp.UTC(), ts0.Add(10*time.Minute); !got.Equal(want) {
			t.Fatalf("timestamp=%s, want %s", got, want)
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m[defaultDB].TXID, ltx.TXID(5); got != want {
			t.Fatalf("pos txid=%s, want %s", got, want)
		}
		if got, want := m[defaultDB].PostApplyChecksum, posByTXID[2].PostApplyChecksum; got != want {
			t.Fatalf("pos checksum=%s, want %s", got, want)
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		dec := ltx.NewDecoder(resp.Body)
		if err := dec.Verify(); err != nil {
			t.Fatal(err)
		}
		if got, want := dec.Trailer().PostApplyChecksum, posByTXID[2].PostApplyChecksum; got != want {
			t.Fatalf("snapshot checksum=%s, want %s", got, want)
		}
		if got, want := dec.Header().Commit, uint32(2); got != want {
			t.Fatalf("commit=%d, want %d", got, want)
		}
	})

	t.Run("ByTimestamp", func(t *testing.T) {
		ts := newTestServer(t)
		_, posByTXID := restoreFixture(t, ts)

		newTX, timestamp, err := ts.client(defaultCluster).RestoreWithTimestamp(context.Background(), defaultDB, url.Values{"timestamp": {"2000-01-01T00:12:00.000Z"}})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := newTX, ltx.TXID(5); got != want {
			t.Fatalf("newTX=%s, want %s", got, want)
		}
		// [G-18] the resolved restore target's ACTUAL timestamp (the file's
		// own metadata timestamp, ts0+10m) is returned, not the requested
		// one (ts0+12m) -- a timestamp restore lands on the nearest boundary
		// at or before the request.
		if got, want := timestamp.UTC(), ts0.Add(10*time.Minute); !got.Equal(want) {
			t.Fatalf("timestamp=%s, want %s", got, want)
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		dec := ltx.NewDecoder(resp.Body)
		if err := dec.Verify(); err != nil {
			t.Fatal(err)
		}
		if got, want := dec.Trailer().PostApplyChecksum, posByTXID[2].PostApplyChecksum; got != want {
			t.Fatalf("checksum=%s, want %s", got, want)
		}
	})

	t.Run("ToCurrentPosIsNoop", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		before, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}

		newTX, err := ts.client(defaultCluster).Restore(context.Background(), defaultDB, url.Values{"txid": {"0000000000000004"}})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := newTX, ltx.TXID(4); got != want {
			t.Fatalf("newTX=%s, want %s", got, want)
		}

		after, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if before[defaultDB] != after[defaultDB] {
			t.Fatalf("pos changed: before=%s after=%s", before[defaultDB], after[defaultDB])
		}
	})

	t.Run("FutureTXID", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"db": {defaultDB}, "txid": {"0000000000000009"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENOTXID"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("BothParams", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)
		resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"db": {defaultDB}, "txid": {"0000000000000002"}, "timestamp": {"2000-01-01T00:00:00.000Z"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADINPUT"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if !strings.Contains(msg, "can't specify both") {
			t.Fatalf("message=%q", msg)
		}
	})

	t.Run("NeitherParam", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)
		resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADINPUT"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if !strings.Contains(msg, "required") {
			t.Fatalf("message=%q", msg)
		}
	})

	t.Run("InvalidTXID", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)
		resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"db": {defaultDB}, "txid": {"xyzxyzxyzxyzxyzx"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADINPUT"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if !strings.Contains(msg, "invalid txid") {
			t.Fatalf("message=%q", msg)
		}
	})

	t.Run("InvalidTimestamp", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)
		resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"db": {defaultDB}, "timestamp": {"yesterday"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADINPUT"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if !strings.Contains(msg, "invalid timestamp") {
			t.Fatalf("message=%q", msg)
		}
	})

	t.Run("TimestampNotAvailable", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)
		resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"db": {defaultDB}, "timestamp": {"1999-01-01T00:00:00.000Z"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENOTIMESTAMP"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("UnknownDBByTXID", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"db": {"nope"}, "txid": {"0000000000000001"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENODB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("UnknownDBByTimestamp", func(t *testing.T) {
		ts := newTestServer(t)
		// Inconsistent with UnknownDBByTXID (F-7); assert current, §5 D-note-2.
		resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"db": {"nope"}, "timestamp": {"2000-01-01T00:00:00.000Z"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENOTIMESTAMP"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("WorksWithoutRemoteFiles", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 3; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
		}

		newTX, err := ts.client(defaultCluster).Restore(context.Background(), defaultDB, url.Values{"txid": {"0000000000000002"}})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := newTX, ltx.TXID(4); got != want {
			t.Fatalf("newTX=%s, want %s", got, want)
		}
	})

	t.Run("WriterMustResyncAfterRestore", func(t *testing.T) {
		ts := newTestServer(t)
		restoreFixture(t, ts)

		if _, err := ts.client(defaultCluster).Restore(context.Background(), defaultDB, url.Values{"txid": {"0000000000000002"}}); err != nil {
			t.Fatal(err)
		}

		// Build the blob's would-be tx5 against the old (pre-restore) pos.
		oldBlob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 4; k++ {
			oldBlob.ExtendWithTimestamp(t, 512*k, ts0.Add(time.Duration(k)*5*time.Minute))
		}
		tx5 := oldBlob.Extend(t, 512*5)

		resp := ts.do(t, http.MethodPost, "/db/tx", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, tx5)
		if got, want := resp.StatusCode, http.StatusConflict; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, pos := decodeErr(t, resp)
		if got, want := code, "EPOSMISMATCH"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if pos == nil || pos.TXID != 5 {
			t.Fatalf("pos=%v, want TXID 5", pos)
		}
	})

	t.Run("RestoreOfRestore", func(t *testing.T) {
		ts := newTestServer(t)
		_, posByTXID := restoreFixture(t, ts)

		if _, err := ts.client(defaultCluster).Restore(context.Background(), defaultDB, url.Values{"txid": {"0000000000000002"}}); err != nil {
			t.Fatal(err)
		}

		newTX, err := ts.client(defaultCluster).Restore(context.Background(), defaultDB, url.Values{"txid": {"0000000000000003"}})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := newTX, ltx.TXID(6); got != want {
			t.Fatalf("newTX=%s, want %s", got, want)
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		dec := ltx.NewDecoder(resp.Body)
		if err := dec.Verify(); err != nil {
			t.Fatal(err)
		}
		if got, want := dec.Trailer().PostApplyChecksum, posByTXID[3].PostApplyChecksum; got != want {
			t.Fatalf("checksum=%s, want %s", got, want)
		}
	})

	t.Run("MissingDBParam", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodPost, "/db/restore", url.Values{"txid": {"0000000000000001"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADDB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})
}

// ---------------------------------------------------------------------------
// Group G - POST /db/upload
// ---------------------------------------------------------------------------

func TestPostUpload(t *testing.T) {
	t.Run("CreateFromSQLite", func(t *testing.T) {
		ts := newTestServer(t)
		data := testingutil.MakeSQLiteDB(t, 512, 10)
		txID, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		if got, want := txID, ltx.TXID(1); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m[defaultDB].TXID, ltx.TXID(1); got != want {
			t.Fatalf("pos txid=%s, want %s", got, want)
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "sqlite")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := sqliteRowCount(t, buf), 10; got != want {
			t.Fatalf("count=%d, want %d", got, want)
		}
	})

	t.Run("OverwriteExisting", func(t *testing.T) {
		ts := newTestServer(t)
		v1 := testingutil.MakeSQLiteDB(t, 512, 10)
		if _, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(v1)); err != nil {
			t.Fatal(err)
		}
		v2 := testingutil.MakeSQLiteDB(t, 512, 20)
		txID, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(v2))
		if err != nil {
			t.Fatal(err)
		}
		if got, want := txID, ltx.TXID(2); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "sqlite")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := sqliteRowCount(t, buf), 20; got != want {
			t.Fatalf("count=%d, want %d", got, want)
		}
	})

	t.Run("UploadOverBlobDB", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 1024))

		data := testingutil.MakeSQLiteDB(t, 512, 5)
		txID, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		if got, want := txID, ltx.TXID(3); got != want {
			t.Fatalf("txID=%s, want %s", got, want)
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m[defaultDB].TXID, ltx.TXID(3); got != want {
			t.Fatalf("pos txid=%s, want %s", got, want)
		}
	})

	t.Run("BadMagic", func(t *testing.T) {
		ts := newTestServer(t)
		garbage := bytes.Repeat([]byte{0xff}, 200)
		resp := ts.do(t, http.MethodPost, "/db/upload", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(garbage))
		if got, want := resp.StatusCode, http.StatusUnprocessableEntity; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, msg, _ := decodeErr(t, resp)
		if got, want := code, "EBADHEADER"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if !strings.Contains(msg, "invalid database header") {
			t.Fatalf("message=%q", msg)
		}
	})

	t.Run("ShortHeader", func(t *testing.T) {
		ts := newTestServer(t)
		garbage := bytes.Repeat([]byte{0xaa}, 50)
		resp := ts.do(t, http.MethodPost, "/db/upload", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(garbage))
		if got, want := resp.StatusCode, http.StatusUnprocessableEntity; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADHEADER"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("EmptyBody", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodPost, "/db/upload", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(nil))
		if got, want := resp.StatusCode, http.StatusUnprocessableEntity; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADHEADER"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("TruncatedBody", func(t *testing.T) {
		ts := newTestServer(t)
		full := testingutil.MakeSQLiteDB(t, 512, 20)
		truncated := full[:100+256]
		resp := ts.do(t, http.MethodPost, "/db/upload", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(truncated))
		if resp.StatusCode < 400 || resp.StatusCode >= 500 {
			t.Fatalf("status=%d, want 4xx", resp.StatusCode)
		}
	})

	t.Run("PageSizeMismatchWithExisting", func(t *testing.T) {
		ts := newTestServer(t)
		v1 := testingutil.MakeSQLiteDB(t, 512, 10)
		if _, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(v1)); err != nil {
			t.Fatal(err)
		}
		v2 := testingutil.MakeSQLiteDB(t, 1024, 5)
		resp := ts.do(t, http.MethodPost, "/db/upload", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, bytes.NewReader(v2))
		if got, want := resp.StatusCode, http.StatusUnprocessableEntity; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADHEADER"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("MissingDBParam", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodPost, "/db/upload", nil, "cluster "+defaultCluster, bytes.NewReader(nil))
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADDB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("InvalidDBName", func(t *testing.T) {
		ts := newTestServer(t)
		names := []string{".hidden", "a/b", strings.Repeat("a", 257), "sn☃w"}
		for _, name := range names {
			t.Run(name, func(t *testing.T) {
				resp := ts.do(t, http.MethodPost, "/db/upload", url.Values{"db": {name}}, "cluster "+defaultCluster, bytes.NewReader(nil))
				if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
					t.Fatalf("status=%d, want %d", got, want)
				}
				code, _, _ := decodeErr(t, resp)
				if got, want := code, "EBADDB"; got != want {
					t.Fatalf("code=%q, want %q", got, want)
				}
			})
		}
	})

	t.Run("UploadRestoreRoundTrip", func(t *testing.T) {
		ts := newTestServer(t)
		v1 := testingutil.MakeSQLiteDB(t, 512, 7)
		if _, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(v1)); err != nil {
			t.Fatal(err)
		}
		v2 := testingutil.MakeSQLiteDB(t, 512, 20)
		if _, err := ts.client(defaultCluster).Upload(context.Background(), defaultDB, bytes.NewReader(v2)); err != nil {
			t.Fatal(err)
		}
		ts.compactToLevel(t, defaultCluster, defaultDB, 2)

		newTX, err := ts.client(defaultCluster).Restore(context.Background(), defaultDB, url.Values{"txid": {"0000000000000001"}})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := newTX, ltx.TXID(3); got != want {
			t.Fatalf("newTX=%s, want %s", got, want)
		}

		resp, err := ts.client(defaultCluster).Snapshot(context.Background(), defaultDB, "sqlite")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := sqliteRowCount(t, buf), 7; got != want {
			t.Fatalf("count=%d, want %d", got, want)
		}
	})
}

// ---------------------------------------------------------------------------
// Group H - GET /db/info
// ---------------------------------------------------------------------------

type infoResponsePath struct {
	MaxTXID           string  `json:"maxTxId"`
	MaxTimestamp      *string `json:"maxTimestamp"`
	PostApplyChecksum string  `json:"postApplyChecksum"`
}

type infoResponse struct {
	Name            string             `json:"name"`
	RestorablePaths []infoResponsePath `json:"restorablePaths"`
}

func decodeInfo(tb testing.TB, resp *http.Response) infoResponse {
	tb.Helper()
	defer func() { _ = resp.Body.Close() }()
	var out infoResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		tb.Fatalf("decode info response: %v", err)
	}
	return out
}

func TestGetDBInfo(t *testing.T) {
	t.Run("UnknownDB", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodGet, "/db/info", url.Values{"db": {"nope"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENODB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("NoL2FilesYet", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 1024))

		resp := ts.do(t, http.MethodGet, "/db/info", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusOK; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(buf, &raw); err != nil {
			t.Fatal(err)
		}
		if got, want := strings.TrimSpace(string(raw["restorablePaths"])), "[]"; got != want {
			t.Fatalf("restorablePaths=%q, want %q", got, want)
		}
	})

	t.Run("DefaultFirstAndLast", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		posByTXID := map[int]ltx.Pos{}
		for k := int64(1); k <= 6; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
			posByTXID[int(k)] = blob.Pos()
			if k == 2 || k == 4 || k == 6 {
				ts.compactToLevel(t, defaultCluster, defaultDB, 2)
			}
		}

		resp := ts.do(t, http.MethodGet, "/db/info", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
		info := decodeInfo(t, resp)
		if got, want := len(info.RestorablePaths), 2; got != want {
			t.Fatalf("len(paths)=%d, want %d", got, want)
		}
		if got, want := info.RestorablePaths[0].MaxTXID, "0000000000000002"; got != want {
			t.Fatalf("first maxTxId=%q, want %q", got, want)
		}
		if got, want := info.RestorablePaths[1].MaxTXID, "0000000000000006"; got != want {
			t.Fatalf("second maxTxId=%q, want %q", got, want)
		}
		for _, p := range info.RestorablePaths {
			if p.MaxTimestamp == nil {
				t.Fatalf("expected non-nil maxTimestamp for %q", p.MaxTXID)
			}
		}
		if got, want := info.RestorablePaths[0].PostApplyChecksum, posByTXID[2].PostApplyChecksum.String(); got != want {
			t.Fatalf("first checksum=%q, want %q", got, want)
		}
		if got, want := info.RestorablePaths[1].PostApplyChecksum, posByTXID[6].PostApplyChecksum.String(); got != want {
			t.Fatalf("second checksum=%q, want %q", got, want)
		}
	})

	t.Run("AllFlag", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 6; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
			if k == 2 || k == 4 || k == 6 {
				ts.compactToLevel(t, defaultCluster, defaultDB, 2)
			}
		}

		resp := ts.do(t, http.MethodGet, "/db/info", url.Values{"db": {defaultDB}, "all": {""}}, "cluster "+defaultCluster, nil)
		info := decodeInfo(t, resp)
		if got, want := len(info.RestorablePaths), 3; got != want {
			t.Fatalf("len(paths)=%d, want %d", got, want)
		}
		want := []string{"0000000000000002", "0000000000000004", "0000000000000006"}
		for i, w := range want {
			if got := info.RestorablePaths[i].MaxTXID; got != w {
				t.Fatalf("paths[%d].MaxTXID=%q, want %q", i, got, w)
			}
			if info.RestorablePaths[i].MaxTimestamp == nil {
				t.Fatalf("paths[%d].MaxTimestamp is nil", i)
			}
		}
	})

	t.Run("AllFlagWithValueFalse", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 6; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
			if k == 2 || k == 4 || k == 6 {
				ts.compactToLevel(t, defaultCluster, defaultDB, 2)
			}
		}

		resp := ts.do(t, http.MethodGet, "/db/info", url.Values{"db": {defaultDB}, "all": {"false"}}, "cluster "+defaultCluster, nil)
		info := decodeInfo(t, resp)
		if got, want := len(info.RestorablePaths), 3; got != want {
			t.Fatalf("len(paths)=%d, want %d", got, want)
		}
	})

	t.Run("SingleL2FileDefault", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 1024))
		ts.compactToLevel(t, defaultCluster, defaultDB, 2)

		resp := ts.do(t, http.MethodGet, "/db/info", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
		info := decodeInfo(t, resp)
		// Current behavior (cosmetic wart, §5 D-note-3): the single L2 file
		// appears twice (paths[0] and paths[len-1] are the same file).
		if got, want := len(info.RestorablePaths), 2; got != want {
			t.Fatalf("len(paths)=%d, want %d", got, want)
		}
		first, last := info.RestorablePaths[0], info.RestorablePaths[1]
		if first.MaxTXID != last.MaxTXID || first.PostApplyChecksum != last.PostApplyChecksum {
			t.Fatalf("expected duplicated entry, got %+v vs %+v", first, last)
		}
		if first.MaxTimestamp == nil || last.MaxTimestamp == nil || *first.MaxTimestamp != *last.MaxTimestamp {
			t.Fatalf("expected duplicated timestamp, got %+v vs %+v", first, last)
		}
	})

	t.Run("MissingDBParam", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodGet, "/db/info", nil, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADDB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("ChecksumAndTXIDFormats", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 6; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
			if k == 2 || k == 4 || k == 6 {
				ts.compactToLevel(t, defaultCluster, defaultDB, 2)
			}
		}

		resp := ts.do(t, http.MethodGet, "/db/info", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
		info := decodeInfo(t, resp)
		hexRe := regexp.MustCompile(`^[0-9a-f]{16}$`)
		for _, p := range info.RestorablePaths {
			if !hexRe.MatchString(p.MaxTXID) {
				t.Fatalf("maxTxId=%q doesn't match %s", p.MaxTXID, hexRe)
			}
			if !hexRe.MatchString(p.PostApplyChecksum) {
				t.Fatalf("postApplyChecksum=%q doesn't match %s", p.PostApplyChecksum, hexRe)
			}
			if p.MaxTimestamp == nil {
				t.Fatal("maxTimestamp is nil")
			}
			if _, err := time.Parse(time.RFC3339, *p.MaxTimestamp); err != nil {
				t.Fatalf("maxTimestamp=%q doesn't parse as RFC3339: %v", *p.MaxTimestamp, err)
			}
		}
	})
}

// ---------------------------------------------------------------------------
// Group I - DELETE /db
// ---------------------------------------------------------------------------

func TestDeleteDB(t *testing.T) {
	t.Run("HappyPath", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		for k := int64(1); k <= 4; k++ {
			ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512*k))
		}
		ts.compactToLevel(t, defaultCluster, defaultDB, 2)

		// Assert remote files exist for levels 1 & 2 first.
		for _, level := range []int{1, 2} {
			paths, err := store.FindStoragePaths(context.Background(), ts.store.RemoteClient, defaultCluster, defaultDB, level, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(paths) == 0 {
				t.Fatalf("expected remote files at level %d before delete", level)
			}
		}

		if err := ts.client(defaultCluster).DeleteDB(context.Background(), defaultDB); err != nil {
			t.Fatal(err)
		}

		resp := ts.do(t, http.MethodGet, "/db/info", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENODB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(m) != 0 {
			t.Fatalf("len(m)=%d, want 0", len(m))
		}

		for level := 1; level <= 9; level++ {
			paths, err := store.FindStoragePaths(context.Background(), ts.store.RemoteClient, defaultCluster, defaultDB, level, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(paths) != 0 {
				t.Fatalf("level %d: expected 0 paths after delete, got %d", level, len(paths))
			}
		}
	})

	t.Run("DBRecreatableAfterDelete", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))
		if err := ts.client(defaultCluster).DeleteDB(context.Background(), defaultDB); err != nil {
			t.Fatal(err)
		}

		newBlob := testingutil.NewStatefulBlob(1, 512)
		resp, err := ts.client(defaultCluster).WriteTxRaw(context.Background(), defaultDB, newBlob.Extend(t, 512))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if got, want := resp.StatusCode, http.StatusOK; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
	})

	t.Run("UnknownDB", func(t *testing.T) {
		ts := newTestServer(t)
		err := ts.client(defaultCluster).DeleteDB(context.Background(), "nope")
		if err == nil {
			t.Fatal("expected error")
		}
		resp := ts.do(t, http.MethodDelete, "/db", url.Values{"db": {"nope"}}, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusNotFound; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "ENODB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("MissingDBParam", func(t *testing.T) {
		ts := newTestServer(t)
		resp := ts.do(t, http.MethodDelete, "/db", nil, "cluster "+defaultCluster, nil)
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		code, _, _ := decodeErr(t, resp)
		if got, want := code, "EBADDB"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
	})

	t.Run("PathWithTrailingSlash", func(t *testing.T) {
		ts := newTestServer(t)
		blob := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob.Extend(t, 512))

		resp := ts.do(t, http.MethodDelete, "/db", url.Values{"db": {defaultDB}}, "cluster "+defaultCluster, nil)
		t.Logf("DELETE /db -> %d", resp.StatusCode)
		_ = resp.Body.Close()

		blob2 := testingutil.NewStatefulBlob(1, 512)
		ts.mustWriteTx(t, defaultCluster, "db2", blob2.Extend(t, 512))
		resp2 := ts.do(t, http.MethodDelete, "/db/", url.Values{"db": {"db2"}}, "cluster "+defaultCluster, nil)
		t.Logf("DELETE /db/ -> %d", resp2.StatusCode)
		_ = resp2.Body.Close()

		if got, want := resp2.StatusCode, http.StatusOK; got != want {
			t.Fatalf("DELETE /db/ status=%d, want %d", got, want)
		}
	})

	t.Run("ClusterIsolation", func(t *testing.T) {
		ts := newTestServer(t)
		blob1 := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, defaultDB, blob1.Extend(t, 512))
		blob2 := testingutil.NewStatefulBlob(1, 512)
		ts.mustWriteTx(t, "c2", defaultDB, blob2.Extend(t, 512))

		if err := ts.client(defaultCluster).DeleteDB(context.Background(), defaultDB); err != nil {
			t.Fatal(err)
		}

		m, err := ts.client("c2").PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m[defaultDB], blob2.Pos(); got != want {
			t.Fatalf("c2 pos=%s, want %s", got, want)
		}
	})

	t.Run("OtherDBUntouched", func(t *testing.T) {
		ts := newTestServer(t)
		blob1 := testingutil.NewStatefulBlob(0, 512)
		ts.mustWriteTx(t, defaultCluster, "db1", blob1.Extend(t, 512))
		blob2 := testingutil.NewStatefulBlob(1, 512)
		ts.mustWriteTx(t, defaultCluster, "db2", blob2.Extend(t, 512))

		if err := ts.client(defaultCluster).DeleteDB(context.Background(), "db1"); err != nil {
			t.Fatal(err)
		}

		m, err := ts.client(defaultCluster).PosMap(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := m["db2"], blob2.Pos(); got != want {
			t.Fatalf("db2 pos=%s, want %s", got, want)
		}
	})
}
