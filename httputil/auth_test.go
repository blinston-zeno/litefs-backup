package httputil_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/go-chi/chi/v5"
	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/httputil"
	"github.com/stephen/litefs-backup/internal/testingutil"
)

// sentinelKey is used to prove pre-existing context values survive the
// middleware (it derives from r.Context() rather than replacing it).
type sentinelKey struct{}

// nextRecorder is the sentinel "next" handler state.
type nextRecorder struct {
	called  bool
	cluster string // value seen via httputil.ClusterNameFromContext
	ctxOK   bool   // pre-existing ctx value survived
}

func newAuthChain(rec *nextRecorder) http.Handler {
	return httputil.CheckClusterNoAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.called = true
		rec.cluster = httputil.ClusterNameFromContext(r.Context())
		if v, _ := r.Context().Value(sentinelKey{}).(string); v == "sentinel" {
			rec.ctxOK = true
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
}

// doAuth runs one request through the middleware with the given raw
// Authorization value ("" == header omitted entirely when setHeader is
// false) and returns the recorder.
func doAuth(t *testing.T, authValue string, setHeader bool) (*httptest.ResponseRecorder, *nextRecorder) {
	t.Helper()

	rec := &nextRecorder{}
	chain := newAuthChain(rec)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	if setHeader {
		req.Header.Set("Authorization", authValue)
	}

	rr := httptest.NewRecorder()
	chain.ServeHTTP(rr, req)
	return rr, rec
}

// decodeErr decodes the body into httputil.ErrorResponse and asserts
// Content-Type == "application/json".
func decodeErr(t *testing.T, rr *httptest.ResponseRecorder) httputil.ErrorResponse {
	t.Helper()

	if ct := rr.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}

	var er httputil.ErrorResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &er); err != nil {
		t.Fatalf("decode error response: %v (body=%s)", err, rr.Body.String())
	}
	return er
}

type authCase struct {
	name        string
	auth        string // raw Authorization value
	omitHeader  bool
	wantStatus  int    // 200 / 400 / 401
	wantCode    string // "" for 200, else "EINVALIDAUTH" / "EBADCLUSTER"
	wantErrMsg  string // exact Error field, "" to skip
	wantCluster string // ctx value expected in next (200 only)
}

func runAuthCase(t *testing.T, tt authCase) {
	t.Helper()

	rr, rec := doAuth(t, tt.auth, !tt.omitHeader)

	if rr.Code != tt.wantStatus {
		t.Fatalf("status = %d, want %d", rr.Code, tt.wantStatus)
	}

	if tt.wantStatus == http.StatusOK {
		if !rec.called {
			t.Fatal("next handler was not called")
		}
		if rec.cluster != tt.wantCluster {
			t.Fatalf("cluster = %q, want %q", rec.cluster, tt.wantCluster)
		}
		if body := rr.Body.String(); body != "ok" {
			t.Fatalf("body = %q, want %q", body, "ok")
		}
		return
	}

	if rec.called {
		t.Fatal("next handler was called on an error path")
	}
	er := decodeErr(t, rr)
	if er.Code != tt.wantCode {
		t.Fatalf("code = %q, want %q", er.Code, tt.wantCode)
	}
	if tt.wantErrMsg != "" && er.Error != tt.wantErrMsg {
		t.Fatalf("error = %q, want %q", er.Error, tt.wantErrMsg)
	}
}

// T1: TestCheckClusterNoAuth_ValidHeader
func TestCheckClusterNoAuth_ValidHeader(t *testing.T) {
	cases := []authCase{
		{name: "simple", auth: "cluster foo", wantStatus: http.StatusOK, wantCluster: "foo"},
		{name: "scheme_upper", auth: "CLUSTER foo", wantStatus: http.StatusOK, wantCluster: "foo"},
		{name: "scheme_title", auth: "Cluster foo", wantStatus: http.StatusOK, wantCluster: "foo"},
		{name: "scheme_mixed", auth: "cLuStEr foo", wantStatus: http.StatusOK, wantCluster: "foo"},
		{name: "name_case_preserved", auth: "cluster FooBar", wantStatus: http.StatusOK, wantCluster: "FooBar"},
		{name: "name_punctuation", auth: "cluster foo-bar_2.baz", wantStatus: http.StatusOK, wantCluster: "foo-bar_2.baz"},
		{name: "name_max_len_32", auth: "cluster " + strings.Repeat("a", 32), wantStatus: http.StatusOK, wantCluster: strings.Repeat("a", 32)},
		{name: "name_single_char", auth: "cluster a", wantStatus: http.StatusOK, wantCluster: "a"},
		{name: "name_numeric", auth: "cluster 123", wantStatus: http.StatusOK, wantCluster: "123"},
		{name: "name_interior_dotdot", auth: "cluster a..b", wantStatus: http.StatusOK, wantCluster: "a..b"},
		{name: "name_trailing_dot", auth: "cluster a.", wantStatus: http.StatusOK, wantCluster: "a."},
		// three_parts ("cluster foo bar"): with authentication disabled
		// (CheckClusterNoAuth == CheckClusterAuth(nil)), a supplied third
		// part is accepted-and-ignored per specs/design-auth.md §3.2 - the
		// one pinned-behavior flip introduced by F-16 (see §9 of that doc:
		// this case moved here from TestCheckClusterNoAuth_InvalidFormat,
		// where it used to 401).
		{name: "three_parts", auth: "cluster foo bar", wantStatus: http.StatusOK, wantCluster: "foo"},
	}

	for _, tt := range cases {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runAuthCase(t, tt)
		})
	}
}

// T2: TestCheckClusterNoAuth_InvalidFormat
func TestCheckClusterNoAuth_InvalidFormat(t *testing.T) {
	const wantMsg = "authorization header invalid format"
	// With no Authorization header at all and enforcement off (CheckClusterNoAuth
	// == CheckClusterAuth(nil)), the middleware falls back to ?cluster= (G-07);
	// the request here has no query string either, so it's still rejected, but
	// with a message naming both ways to supply the cluster instead of implying
	// a malformed header that was never sent.
	const wantMsgNoCluster = "cluster required: set '?cluster=' or an 'Authorization: cluster <name>' header"

	cases := []authCase{
		{name: "missing_header", omitHeader: true, wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsgNoCluster},
		{name: "empty_value", auth: "", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsgNoCluster},
		{name: "scheme_bearer", auth: "Bearer foo", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		{name: "scheme_token", auth: "token foo", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		{name: "scheme_basic_b64", auth: "Basic Y2x1c3Rlcjpmb28=", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		{name: "scheme_only", auth: "cluster", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		{name: "scheme_only_trailing_removed", auth: "clusterfoo", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		// three_parts moved to TestCheckClusterNoAuth_ValidHeader: with
		// auth disabled a 3-part "cluster <name> <token>" header now
		// succeeds, token accepted-and-ignored (specs/design-auth.md §9).
		{name: "trailing_space", auth: "cluster foo ", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		{name: "double_space", auth: "cluster  foo", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		{name: "leading_space_direct", auth: " cluster foo", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		{name: "tab_separator", auth: "cluster\tfoo", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		{name: "nbsp_separator", auth: "cluster foo", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
		{name: "unicode_long_s_scheme", auth: "cluſter foo", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH", wantErrMsg: wantMsg},
	}

	for _, tt := range cases {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runAuthCase(t, tt)
		})
	}
}

// T3: TestCheckClusterNoAuth_InvalidClusterName
func TestCheckClusterNoAuth_InvalidClusterName(t *testing.T) {
	cases := []authCase{
		{name: "empty_name", auth: "cluster ", wantStatus: http.StatusBadRequest, wantCode: "EBADCLUSTER", wantErrMsg: "cluster required"},
		{name: "len_33", auth: "cluster " + strings.Repeat("a", 33), wantStatus: http.StatusBadRequest, wantCode: "EBADCLUSTER", wantErrMsg: "cluster invalid"},
		{name: "slash", auth: "cluster foo/bar", wantStatus: http.StatusBadRequest, wantCode: "EBADCLUSTER", wantErrMsg: "cluster invalid"},
		{name: "backslash", auth: "cluster foo\\bar", wantStatus: http.StatusBadRequest, wantCode: "EBADCLUSTER", wantErrMsg: "cluster invalid"},
		{name: "leading_dot", auth: "cluster .foo", wantStatus: http.StatusBadRequest, wantCode: "EBADCLUSTER", wantErrMsg: "cluster invalid"},
		{name: "dotdot_exact", auth: "cluster ..", wantStatus: http.StatusBadRequest, wantCode: "EBADCLUSTER", wantErrMsg: "cluster invalid"},
		{name: "non_ascii", auth: "cluster föö", wantStatus: http.StatusBadRequest, wantCode: "EBADCLUSTER", wantErrMsg: "cluster invalid"},
		{name: "nul_byte", auth: "cluster foo\x00bar", wantStatus: http.StatusBadRequest, wantCode: "EBADCLUSTER", wantErrMsg: "cluster invalid"},
		{name: "percent_encoding_not_decoded", auth: "cluster foo%2Fbar", wantStatus: http.StatusBadRequest, wantCode: "EBADCLUSTER", wantErrMsg: "cluster invalid"},
	}

	for _, tt := range cases {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runAuthCase(t, tt)
		})
	}
}

// T4: TestCheckClusterNoAuth_MultipleAuthorizationHeaders
func TestCheckClusterNoAuth_MultipleAuthorizationHeaders(t *testing.T) {
	t.Run("first_valid_wins", func(t *testing.T) {
		rec := &nextRecorder{}
		chain := newAuthChain(rec)

		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Add("Authorization", "cluster good")
		req.Header.Add("Authorization", "Bearer junk")

		rr := httptest.NewRecorder()
		chain.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rr.Code)
		}
		if !rec.called || rec.cluster != "good" {
			t.Fatalf("rec = %+v, want called with cluster=good", rec)
		}
	})

	t.Run("first_invalid_rejects", func(t *testing.T) {
		rec := &nextRecorder{}
		chain := newAuthChain(rec)

		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Add("Authorization", "Bearer junk")
		req.Header.Add("Authorization", "cluster good")

		rr := httptest.NewRecorder()
		chain.ServeHTTP(rr, req)

		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rr.Code)
		}
		if rec.called {
			t.Fatal("next handler should not have been called")
		}
		er := decodeErr(t, rr)
		if er.Code != "EINVALIDAUTH" {
			t.Fatalf("code = %q, want EINVALIDAUTH", er.Code)
		}
	})
}

// T5: TestCheckClusterNoAuth_PreservesRequestContext
func TestCheckClusterNoAuth_PreservesRequestContext(t *testing.T) {
	rec := &nextRecorder{}
	chain := newAuthChain(rec)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	ctx := context.WithValue(req.Context(), sentinelKey{}, "sentinel")
	req = req.WithContext(ctx)
	req.Header.Set("Authorization", "cluster foo")

	rr := httptest.NewRecorder()
	chain.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	if !rec.ctxOK {
		t.Fatal("sentinel context value did not survive the middleware")
	}
	if rec.cluster != "foo" {
		t.Fatalf("cluster = %q, want foo", rec.cluster)
	}
}

// T6: TestCheckClusterNoAuth_RawWire
func TestCheckClusterNoAuth_RawWire(t *testing.T) {
	cases := []struct {
		name       string
		hdrLine    string
		wantStatus int
	}{
		{"lowercase_header_name", "authorization: cluster foo\r\n", http.StatusOK},
		{"ows_after_colon_trimmed", "Authorization:    cluster foo\r\n", http.StatusOK},
		{"mixed_case_header_name", "AUTHORIZATION: cluster foo\r\n", http.StatusOK},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			rec := &nextRecorder{}
			srv := httptest.NewServer(newAuthChain(rec))
			defer srv.Close()

			conn, err := net.Dial("tcp", srv.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()

			raw := "GET / HTTP/1.1\r\nHost: t\r\n" + tt.hdrLine + "Connection: close\r\n\r\n"
			if _, err := conn.Write([]byte(raw)); err != nil {
				t.Fatal(err)
			}

			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != tt.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tt.wantStatus)
			}
			if tt.wantStatus == http.StatusOK && rec.cluster != "foo" {
				t.Fatalf("cluster = %q, want foo", rec.cluster)
			}
		})
	}
}

// T7: TestClusterNameContext_RoundTrip
func TestClusterNameContext_RoundTrip(t *testing.T) {
	ctx := httputil.ContextWithClusterName(context.Background(), "abc")
	if got := httputil.ClusterNameFromContext(ctx); got != "abc" {
		t.Fatalf("got %q, want abc", got)
	}

	ctxEmpty := httputil.ContextWithClusterName(context.Background(), "")
	if got := httputil.ClusterNameFromContext(ctxEmpty); got != "" {
		t.Fatalf("got %q, want empty string", got)
	}
}

// T8: TestClusterNameContext_Overwrite
func TestClusterNameContext_Overwrite(t *testing.T) {
	ctx := httputil.ContextWithClusterName(context.Background(), "a")
	ctx = httputil.ContextWithClusterName(ctx, "b")
	if got := httputil.ClusterNameFromContext(ctx); got != "b" {
		t.Fatalf("got %q, want b", got)
	}
}

// T9: TestClusterNameFromContext_PanicsWhenMissing
func TestClusterNameFromContext_PanicsWhenMissing(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	_ = httputil.ClusterNameFromContext(context.Background())
}

// T10: TestErrorTypeAuthHTTPMapping
func TestErrorTypeAuthHTTPMapping(t *testing.T) {
	t.Run("auth_to_401", func(t *testing.T) {
		if got := httputil.ErrorTypeToHTTPCode(lfsb.ErrorTypeAuth); got != http.StatusUnauthorized {
			t.Fatalf("got %d, want 401", got)
		}
	})
	t.Run("401_to_auth", func(t *testing.T) {
		if got := httputil.HTTPCodeToErrorType(http.StatusUnauthorized); got != lfsb.ErrorTypeAuth {
			t.Fatalf("got %q, want %q", got, lfsb.ErrorTypeAuth)
		}
	})
	t.Run("validation_to_400", func(t *testing.T) {
		if got := httputil.ErrorTypeToHTTPCode(lfsb.ErrorTypeValidation); got != http.StatusBadRequest {
			t.Fatalf("got %d, want 400", got)
		}
	})
	t.Run("unknown_code_to_unknown", func(t *testing.T) {
		if got := httputil.HTTPCodeToErrorType(418); got != lfsb.ErrorTypeUnknown {
			t.Fatalf("got %q, want %q", got, lfsb.ErrorTypeUnknown)
		}
	})
	t.Run("unknown_type_to_500", func(t *testing.T) {
		if got := httputil.ErrorTypeToHTTPCode(lfsb.ErrorType("nope")); got != http.StatusInternalServerError {
			t.Fatalf("got %d, want 500", got)
		}
	})
}

// T11: TestError_WritesAuthErrorResponse
func TestError_WritesAuthErrorResponse(t *testing.T) {
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)

	httputil.Error(rr, req, lfsb.Errorf(lfsb.ErrorTypeAuth, "EINVALIDAUTH", "authorization header invalid format"))

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rr.Code)
	}
	if ct := rr.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}

	body := rr.Body.String()
	if strings.Contains(body, "pos") {
		t.Fatalf("body unexpectedly contains a pos field: %s", body)
	}

	var er httputil.ErrorResponse
	if err := json.Unmarshal([]byte(body), &er); err != nil {
		t.Fatalf("decode: %v (body=%s)", err, body)
	}
	if er.Code != "EINVALIDAUTH" || er.Error != "authorization header invalid format" {
		t.Fatalf("decoded = %+v", er)
	}

	if want := `{"code":"EINVALIDAUTH","error":"authorization header invalid format"}`; strings.TrimSpace(body) != want {
		t.Fatalf("body = %s, want %s", body, want)
	}
}

// T12: TestErrorResponse_ErrRoundTrip
func TestErrorResponse_ErrRoundTrip(t *testing.T) {
	er := &httputil.ErrorResponse{Code: "EINVALIDAUTH", Error: "authorization header invalid format"}
	err := er.Err(http.StatusUnauthorized)

	var lfscErr *lfsb.Error
	if !errors.As(err, &lfscErr) {
		t.Fatalf("not an *lfsb.Error: %v", err)
	}
	if lfscErr.Type != lfsb.ErrorTypeAuth {
		t.Fatalf("type = %q, want %q", lfscErr.Type, lfsb.ErrorTypeAuth)
	}
	if lfscErr.Code != "EINVALIDAUTH" {
		t.Fatalf("code = %q, want EINVALIDAUTH", lfscErr.Code)
	}
	if lfscErr.Message != "authorization header invalid format" {
		t.Fatalf("message = %q", lfscErr.Message)
	}

	want := lfsb.Errorf(lfsb.ErrorTypeAuth, "EINVALIDAUTH", "authorization header invalid format")
	if !errors.Is(err, want) {
		t.Fatalf("errors.Is(%v, %v) = false, want true", err, want)
	}
}

// T13: TestCheckClusterNoAuth_ChiRouterIntegration
func TestCheckClusterNoAuth_ChiRouterIntegration(t *testing.T) {
	r := chi.NewRouter()
	r.Use(httputil.CheckClusterNoAuth)
	r.Get("/pos", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	srv := httptest.NewServer(r)
	defer srv.Close()

	client := srv.Client()

	cases := []struct {
		name       string
		method     string
		path       string
		auth       string
		wantStatus int
		wantCode   string
	}{
		{"pos_no_auth", http.MethodGet, "/pos", "", http.StatusUnauthorized, "EINVALIDAUTH"},
		{"pos_with_auth", http.MethodGet, "/pos", "cluster foo", http.StatusOK, ""},
		{"unknown_route_no_auth", http.MethodGet, "/nope", "", http.StatusUnauthorized, "EINVALIDAUTH"},
		{"unknown_route_with_auth", http.MethodGet, "/nope", "cluster foo", http.StatusNotFound, ""},
		{"method_not_allowed_with_auth", http.MethodPost, "/pos", "cluster foo", http.StatusMethodNotAllowed, ""},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(tt.method, srv.URL+tt.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tt.auth != "" {
				req.Header.Set("Authorization", tt.auth)
			}

			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != tt.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tt.wantStatus)
			}
			if tt.wantCode != "" {
				var er httputil.ErrorResponse
				if err := json.NewDecoder(resp.Body).Decode(&er); err != nil {
					t.Fatal(err)
				}
				if er.Code != tt.wantCode {
					t.Fatalf("code = %q, want %q", er.Code, tt.wantCode)
				}
			}
		})
	}
}

// T14: TestCheckClusterNoAuth_ConcurrentRequests
func TestCheckClusterNoAuth_ConcurrentRequests(t *testing.T) {
	chain := httputil.CheckClusterNoAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cluster := httputil.ClusterNameFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(cluster))
	}))

	const goroutines = 64
	const iterations = 50

	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			want := fmt.Sprintf("c%d", i)
			for j := 0; j < iterations; j++ {
				req := httptest.NewRequest(http.MethodGet, "/", nil)
				req.Header.Set("Authorization", "cluster "+want)

				rr := httptest.NewRecorder()
				chain.ServeHTTP(rr, req)

				if rr.Code != http.StatusOK {
					t.Errorf("goroutine %d iter %d: status = %d, want 200", i, j, rr.Code)
				}
				if body := rr.Body.String(); body != want {
					t.Errorf("goroutine %d iter %d: body = %q, want %q", i, j, body, want)
				}
			}
		}(i)
	}
	wg.Wait()
}

// T15: TestClusterNameFromContext_HandlerWithoutMiddleware
func TestClusterNameFromContext_HandlerWithoutMiddleware(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = httputil.ClusterNameFromContext(r.Context()) // panics: no middleware ran
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/")
	if err == nil {
		defer func() { _ = resp.Body.Close() }()
	}

	if err == nil && resp.StatusCode == http.StatusOK {
		t.Fatalf("expected the panic to surface as a client error or non-200 status, got 200 with no error")
	}
}

// ---- F-16: CheckClusterAuth (shared-secret auth layer) ----

// doAuthWithTokens is doAuth but against a middleware built with the given
// configured tokens instead of the always-disabled CheckClusterNoAuth.
func doAuthWithTokens(t *testing.T, tokens []string, authValue string, setHeader bool) (*httptest.ResponseRecorder, *nextRecorder) {
	t.Helper()

	rec := &nextRecorder{}
	chain := httputil.CheckClusterAuth(tokens)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.called = true
		rec.cluster = httputil.ClusterNameFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	if setHeader {
		req.Header.Set("Authorization", authValue)
	}

	rr := httptest.NewRecorder()
	chain.ServeHTTP(rr, req)
	return rr, rec
}

// TestCheckClusterAuth_Disabled proves CheckClusterAuth(nil) behaves exactly
// like CheckClusterNoAuth: 2-part and 3-part (token ignored) headers both
// succeed; malformed shapes (trailing/double space) remain 401.
func TestCheckClusterAuth_Disabled(t *testing.T) {
	cases := []struct {
		name        string
		auth        string
		wantStatus  int
		wantCode    string
		wantCluster string
	}{
		{name: "two_part", auth: "cluster foo", wantStatus: http.StatusOK, wantCluster: "foo"},
		{name: "three_part_garbage_token", auth: "cluster foo whatever-junk", wantStatus: http.StatusOK, wantCluster: "foo"},
		{name: "trailing_space", auth: "cluster foo ", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH"},
		{name: "double_space", auth: "cluster  foo", wantStatus: http.StatusUnauthorized, wantCode: "EINVALIDAUTH"},
	}

	for _, tt := range cases {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			rr, rec := doAuthWithTokens(t, nil, tt.auth, true)
			if rr.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rr.Code, tt.wantStatus)
			}
			if tt.wantStatus == http.StatusOK {
				if !rec.called || rec.cluster != tt.wantCluster {
					t.Fatalf("rec = %+v, want called with cluster=%q", rec, tt.wantCluster)
				}
				return
			}
			er := decodeErr(t, rr)
			if er.Code != tt.wantCode {
				t.Fatalf("code = %q, want %q", er.Code, tt.wantCode)
			}
		})
	}
}

// TestCheckClusterAuth_QueryClusterFallback exercises G-07: when
// enforcement is off and the request carries no Authorization header at
// all, the cluster name is read from "?cluster=" instead - the wire format
// the real LiteFS client (litefs/lfsc.BackupClient) actually sends when no
// LITEFS_CLOUD_TOKEN is configured (it always sets ?cluster=, and only sets
// the Authorization header when a token is present). Without this
// fallback, a token-less LiteFS node's real requests would 401 forever
// even though auth is intentionally disabled.
func TestCheckClusterAuth_QueryClusterFallback(t *testing.T) {
	t.Run("disabled_no_header_uses_query", func(t *testing.T) {
		rec := &nextRecorder{}
		chain := httputil.CheckClusterAuth(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rec.called = true
			rec.cluster = httputil.ClusterNameFromContext(r.Context())
			w.WriteHeader(http.StatusOK)
		}))

		req := httptest.NewRequest(http.MethodGet, "/pos?cluster=foo", nil)
		rr := httptest.NewRecorder()
		chain.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rr.Code)
		}
		if !rec.called || rec.cluster != "foo" {
			t.Fatalf("rec = %+v, want called with cluster=foo", rec)
		}
	})

	t.Run("disabled_no_header_no_query_still_rejected", func(t *testing.T) {
		rec := &nextRecorder{}
		chain := httputil.CheckClusterAuth(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rec.called = true
			w.WriteHeader(http.StatusOK)
		}))

		req := httptest.NewRequest(http.MethodGet, "/pos", nil)
		rr := httptest.NewRecorder()
		chain.ServeHTTP(rr, req)

		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rr.Code)
		}
		if rec.called {
			t.Fatal("next handler should not have been called")
		}
		er := decodeErr(t, rr)
		if er.Code != "EINVALIDAUTH" {
			t.Fatalf("code = %q, want EINVALIDAUTH", er.Code)
		}
	})

	t.Run("header_present_takes_priority_over_query", func(t *testing.T) {
		rec := &nextRecorder{}
		chain := httputil.CheckClusterAuth(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rec.called = true
			rec.cluster = httputil.ClusterNameFromContext(r.Context())
			w.WriteHeader(http.StatusOK)
		}))

		req := httptest.NewRequest(http.MethodGet, "/pos?cluster=fromquery", nil)
		req.Header.Set("Authorization", "cluster fromheader")
		rr := httptest.NewRecorder()
		chain.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rr.Code)
		}
		if rec.cluster != "fromheader" {
			t.Fatalf("cluster = %q, want fromheader (header takes priority over query)", rec.cluster)
		}
	})

	t.Run("enforced_no_header_query_cluster_not_enough", func(t *testing.T) {
		// With tokens configured, a missing header must still be rejected
		// even if ?cluster= is present - the fallback only applies when
		// enforcement is off, so a request without a token can't slip
		// through just by naming a cluster in the query string.
		const token = "tok-aaaaaaaaaaaaaaaa"
		rec := &nextRecorder{}
		chain := httputil.CheckClusterAuth([]string{token})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rec.called = true
			w.WriteHeader(http.StatusOK)
		}))

		req := httptest.NewRequest(http.MethodGet, "/pos?cluster=foo", nil)
		rr := httptest.NewRecorder()
		chain.ServeHTTP(rr, req)

		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rr.Code)
		}
		if rec.called {
			t.Fatal("next handler should not have been called")
		}
		er := decodeErr(t, rr)
		if er.Code != "EINVALIDAUTH" {
			t.Fatalf("code = %q, want EINVALIDAUTH", er.Code)
		}
	})
}

// TestCheckClusterAuth_Enabled exercises the enforcement matrix from
// specs/design-auth.md §3.2 with a single configured token.
func TestCheckClusterAuth_Enabled(t *testing.T) {
	const token = "tok-aaaaaaaaaaaaaaaa"
	tokens := []string{token}

	t.Run("no_token_required", func(t *testing.T) {
		rr, rec := doAuthWithTokens(t, tokens, "cluster foo", true)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rr.Code)
		}
		if rec.called {
			t.Fatal("next handler should not have been called")
		}
		er := decodeErr(t, rr)
		if er.Code != "EAUTHREQUIRED" {
			t.Fatalf("code = %q, want EAUTHREQUIRED", er.Code)
		}
	})

	t.Run("wrong_token", func(t *testing.T) {
		rr, rec := doAuthWithTokens(t, tokens, "cluster foo wrong-token-value", true)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rr.Code)
		}
		if rec.called {
			t.Fatal("next handler should not have been called")
		}
		er := decodeErr(t, rr)
		if er.Code != "EBADTOKEN" {
			t.Fatalf("code = %q, want EBADTOKEN", er.Code)
		}
		want := `{"code":"EBADTOKEN","error":"authentication failed: invalid token"}`
		if body := strings.TrimSpace(rr.Body.String()); body != want {
			t.Fatalf("body = %s, want %s", body, want)
		}
	})

	t.Run("right_token", func(t *testing.T) {
		rr, rec := doAuthWithTokens(t, tokens, "cluster foo "+token, true)
		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rr.Code)
		}
		if !rec.called || rec.cluster != "foo" {
			t.Fatalf("rec = %+v, want called with cluster=foo", rec)
		}
	})

	t.Run("wrong_token_invalid_cluster_returns_400_not_401", func(t *testing.T) {
		// Order pin: cluster-name validation happens before token
		// comparison, so a bad cluster name masks a bad token.
		rr, rec := doAuthWithTokens(t, tokens, "cluster foo/bar wrong", true)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rr.Code)
		}
		if rec.called {
			t.Fatal("next handler should not have been called")
		}
		er := decodeErr(t, rr)
		if er.Code != "EBADCLUSTER" {
			t.Fatalf("code = %q, want EBADCLUSTER", er.Code)
		}
	})

	t.Run("token_prefix_of_real_token_rejected", func(t *testing.T) {
		// Proves the comparison is a full hash compare, not a length-
		// truncated/prefix match.
		rr, _ := doAuthWithTokens(t, tokens, "cluster foo "+token[:len(token)-1], true)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rr.Code)
		}
	})

	t.Run("scheme_case_insensitive_with_token", func(t *testing.T) {
		rr, rec := doAuthWithTokens(t, tokens, "CLUSTER foo "+token, true)
		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rr.Code)
		}
		if !rec.called || rec.cluster != "foo" {
			t.Fatalf("rec = %+v, want called with cluster=foo", rec)
		}
	})
}

// TestCheckClusterAuth_MultipleTokens proves the rotation contract: both of
// two configured tokens are accepted, a third (unconfigured) is rejected.
func TestCheckClusterAuth_MultipleTokens(t *testing.T) {
	const tokA = "aaaaaaaaaaaaaaaaaaaa"
	const tokB = "bbbbbbbbbbbbbbbbbbbb"
	const tokC = "cccccccccccccccccccc"
	tokens := []string{tokA, tokB}

	for _, tok := range []string{tokA, tokB} {
		tok := tok
		t.Run("accepts_"+tok, func(t *testing.T) {
			rr, rec := doAuthWithTokens(t, tokens, "cluster foo "+tok, true)
			if rr.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rr.Code)
			}
			if !rec.called || rec.cluster != "foo" {
				t.Fatalf("rec = %+v, want called with cluster=foo", rec)
			}
		})
	}

	t.Run("rejects_unconfigured_third", func(t *testing.T) {
		rr, rec := doAuthWithTokens(t, tokens, "cluster foo "+tokC, true)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rr.Code)
		}
		if rec.called {
			t.Fatal("next handler should not have been called")
		}
		er := decodeErr(t, rr)
		if er.Code != "EBADTOKEN" {
			t.Fatalf("code = %q, want EBADTOKEN", er.Code)
		}
	})
}

// TestCheckClusterAuth_ChiIntegration mirrors T13 with enforcement on:
// every route (including unknown ones) is behind the auth check.
func TestCheckClusterAuth_ChiIntegration(t *testing.T) {
	const token = "chi-test-token-0123456789"

	r := chi.NewRouter()
	r.Use(httputil.CheckClusterAuth([]string{token}))
	r.Get("/pos", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	srv := httptest.NewServer(r)
	defer srv.Close()
	client := srv.Client()

	cases := []struct {
		name       string
		path       string
		auth       string
		wantStatus int
	}{
		{"unknown_route_no_token", "/nope", "cluster foo", http.StatusUnauthorized},
		{"unknown_route_with_token", "/nope", "cluster foo " + token, http.StatusNotFound},
		{"pos_no_token", "/pos", "cluster foo", http.StatusUnauthorized},
		{"pos_with_token", "/pos", "cluster foo " + token, http.StatusOK},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, srv.URL+tt.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", tt.auth)

			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != tt.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tt.wantStatus)
			}
		})
	}
}

// T16: TestTestingutilClient_ClusterFieldSendsAuth — was EXPECTED RED (defect
// N1: testingutil.Client.Cluster used to be sent as a ?cluster= query param
// the server never reads). Fixed by F-16 (S6): newRequest now builds the
// Authorization header from Cluster (+ optional Token) directly.
func TestTestingutilClient_ClusterFieldSendsAuth(t *testing.T) {
	rec := &nextRecorder{}
	srv := httptest.NewServer(httputil.CheckClusterNoAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.called = true
		rec.cluster = httputil.ClusterNameFromContext(r.Context())
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{}"))
	})))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	c, err := testingutil.NewClient(*u)
	if err != nil {
		t.Fatal(err)
	}
	c.Cluster = "foo"
	// c.AuthToken intentionally left empty.

	if _, err := c.PosMap(context.Background()); err != nil {
		t.Fatalf("PosMap failed: %v", err)
	}
	if !rec.called {
		t.Fatal("server never observed a successfully authenticated request")
	}
	if rec.cluster != "foo" {
		t.Fatalf("cluster = %q, want foo", rec.cluster)
	}
}

// Companion to T16: the currently-working recipe (AuthToken set directly).
func TestTestingutilClient_AuthTokenHeaderWorks(t *testing.T) {
	rec := &nextRecorder{}
	srv := httptest.NewServer(httputil.CheckClusterNoAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.called = true
		rec.cluster = httputil.ClusterNameFromContext(r.Context())
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{}"))
	})))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	c, err := testingutil.NewClient(*u)
	if err != nil {
		t.Fatal(err)
	}
	c.AuthToken = "cluster foo"

	if _, err := c.PosMap(context.Background()); err != nil {
		t.Fatalf("PosMap failed: %v", err)
	}
	if !rec.called || rec.cluster != "foo" {
		t.Fatalf("rec = %+v, want called with cluster=foo", rec)
	}
}
