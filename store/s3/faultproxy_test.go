package s3_test

// Fault-injection harness for the S3 storage client (Phase 1, s3-failure-injection area).
//
// faultProxy sits between store/s3.StorageClient and either (a) a real backend
// (MinIO, forwarded verbatim byte-for-byte so SigV4 signatures still validate)
// or (b) nothing (fully synthetic responses). Because s3.StorageClient.Open()
// honors Config.S3Endpoint with path-style addressing, pointing the client at
// the proxy requires zero production-code changes.
//
// Synthetic-only tests (backend == nil) are NOT gated behind -integration and
// run on any machine. MinIO-backed tests ARE gated behind -integration (same
// convention as store/s3/s3_test.go) since they need the docker compose
// harness. This deliberately diverges from an "everything gated" convention
// because the synthetic tests need no external services at all.
//
// Known hazard, not testable without further seams (documented, not tested):
// a panic inside StoragePathIterator's fetch goroutine would run
// sentry.Recover() and then the deferred close(itr.ch) — in that order the
// consumer would see a clean io.EOF instead of an error, silently truncating
// a listing. There's no way to inject a panic through the public API without
// production code changes, so this is a hardening review item, not a test.
import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/store/s3"
)

// v1's session defaulted to http.DefaultClient (aws/defaults.Config), whose
// Transport is nil and therefore falls back to http.DefaultTransport at
// request time - so mutating that process-global transport was enough to
// disable keep-alives for every v1 S3 client in the test binary. v2's
// Open() always builds its own private http.Client/Transport (store/s3/s3.go
// §Open), so that global mutation no longer reaches it; s3.
// SetDisableKeepAlivesForTesting is the v2-shaped replacement. Either way,
// the goal is the same: idle-connection readLoop/writeLoop goroutines must
// not linger past a request and pollute the goroutine-leak assertions used
// throughout this file (they're not iterator leaks — they're normal HTTP
// connection-pool housekeeping that just happens to still be alive at the
// moment we sample runtime.NumGoroutine()).
func init() {
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		t.DisableKeepAlives = true
	}
	s3.SetDisableKeepAlivesForTesting(true)
}

// s3Op identifies an S3 REST operation as classified from an incoming HTTP
// request (method + path-style path + query), matching the operations named
// in the spec.
type s3Op string

const (
	opListObjectsV2 s3Op = "ListObjectsV2"
	opHeadObject    s3Op = "HeadObject"
	opGetObject     s3Op = "GetObject"
	opPutObject     s3Op = "PutObject"
	opCreateMPU     s3Op = "CreateMultipartUpload"
	opUploadPart    s3Op = "UploadPart"
	opCompleteMPU   s3Op = "CompleteMultipartUpload"
	opAbortMPU      s3Op = "AbortMultipartUpload"
	opDeleteObjects s3Op = "DeleteObjects"
	opUnknown       s3Op = "Unknown"
)

// classifyOp derives the S3 operation + object key from a path-style request.
func classifyOp(r *http.Request) (op s3Op, key string) {
	q := r.URL.Query()

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.SplitN(trimmed, "/", 2)
	if len(parts) > 1 {
		key = parts[1]
	}

	switch r.Method {
	case http.MethodGet:
		if q.Get("list-type") == "2" {
			return opListObjectsV2, ""
		}
		return opGetObject, key
	case http.MethodHead:
		return opHeadObject, key
	case http.MethodPut:
		if q.Has("partNumber") && q.Has("uploadId") {
			return opUploadPart, key
		}
		return opPutObject, key
	case http.MethodPost:
		if q.Has("uploads") {
			return opCreateMPU, key
		}
		if q.Has("uploadId") {
			return opCompleteMPU, key
		}
		if q.Has("delete") {
			return opDeleteObjects, ""
		}
	case http.MethodDelete:
		if q.Has("uploadId") {
			return opAbortMPU, key
		}
	}
	return opUnknown, key
}

// requestLog records a single request seen by the proxy, for oracle assertions.
type requestLog struct {
	Op       s3Op
	Key      string
	UploadID string
	Body     []byte // captured only for DeleteObjects (small, useful for chunking oracles)
}

// faultHandler is the signature of a canned fault implementation. Returning
// true means the handler fully served the response (fault injected or
// synthetic response written); returning false falls through to the default
// passthrough (forward to backend, or 500 if there is no backend).
type faultHandler func(w http.ResponseWriter, r *http.Request, attempt int) bool

// faultRule matches requests by op (+ optional key glob) and applies Handle
// to the first N matching requests (N==0 means "always").
type faultRule struct {
	Op      s3Op
	KeyGlob string
	N       int
	Handle  faultHandler

	matched int // internal: number of times this rule has fired so far
}

type faultProxy struct {
	t       *testing.T
	backend *url.URL // nil => synthetic-only; rules must handle everything
	srv     *httptest.Server

	mu     sync.Mutex
	counts map[s3Op]int
	seen   []requestLog
	rules  []*faultRule
}

// newFaultProxy starts an httptest.Server that stands in for S3. backend may
// be nil for fully-synthetic tests.
func newFaultProxy(t *testing.T, backend *url.URL) *faultProxy {
	t.Helper()

	p := &faultProxy{
		t:       t,
		backend: backend,
		counts:  make(map[s3Op]int),
	}
	p.srv = httptest.NewServer(http.HandlerFunc(p.serveHTTP))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *faultProxy) URL() string { return p.srv.URL }

// Count returns the total number of requests seen for op (including faulted
// attempts) — the retry oracle.
func (p *faultProxy) Count(op s3Op) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.counts[op]
}

// Saw returns true if any request for op has been observed.
func (p *faultProxy) Saw(op s3Op) bool {
	return p.Count(op) > 0
}

// Requests returns a copy of the request log, for oracle assertions that need
// more than a count (e.g. asserting body contents per attempt).
func (p *faultProxy) Requests() []requestLog {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]requestLog, len(p.seen))
	copy(out, p.seen)
	return out
}

// AddRule registers a fault rule. Rules are matched in registration order;
// the first matching, not-yet-exhausted rule wins.
func (p *faultProxy) AddRule(r faultRule) {
	p.mu.Lock()
	defer p.mu.Unlock()
	rc := r
	p.rules = append(p.rules, &rc)
}

func globMatch(glob, key string) bool {
	if glob == "" {
		return true
	}
	ok, err := path.Match(glob, key)
	return err == nil && ok
}

func (p *faultProxy) serveHTTP(w http.ResponseWriter, r *http.Request) {
	op, key := classifyOp(r)

	q := r.URL.Query()
	uploadID := q.Get("uploadId")

	var body []byte
	if op == opDeleteObjects && r.Body != nil {
		body, _ = io.ReadAll(r.Body)
		r.Body = io.NopCloser(strings.NewReader(string(body)))
	}

	p.mu.Lock()
	p.counts[op]++
	p.seen = append(p.seen, requestLog{Op: op, Key: key, UploadID: uploadID, Body: body})

	var matched *faultRule
	for _, rule := range p.rules {
		if rule.Op != op {
			continue
		}
		if rule.KeyGlob != "" && !globMatch(rule.KeyGlob, key) {
			continue
		}
		if rule.N > 0 && rule.matched >= rule.N {
			continue
		}
		matched = rule
		break
	}
	var attempt int
	if matched != nil {
		matched.matched++
		attempt = matched.matched
	}
	p.mu.Unlock()

	if matched != nil && matched.Handle(w, r, attempt) {
		return
	}

	if p.backend == nil {
		http.Error(w, fmt.Sprintf("faultProxy: no backend and no rule handled %s %s", r.Method, r.URL), http.StatusInternalServerError)
		return
	}
	p.forwardRaw(w, r)
}

// doForward issues r against the backend verbatim, preserving the Host
// header the client actually signed (SigV4 includes Host in the signature,
// so we must not let the physical destination host leak into the header).
func (p *faultProxy) doForward(r *http.Request) (*http.Response, error) {
	u := *p.backend
	u.Path = r.URL.Path
	u.RawQuery = r.URL.RawQuery

	req, err := http.NewRequestWithContext(r.Context(), r.Method, u.String(), r.Body)
	if err != nil {
		return nil, err
	}
	req.Header = r.Header.Clone()
	req.Host = r.Host
	req.ContentLength = r.ContentLength

	return http.DefaultTransport.RoundTrip(req)
}

func (p *faultProxy) forwardRaw(w http.ResponseWriter, r *http.Request) {
	resp, err := p.doForward(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// --- canned Handle implementations ---

// respondStatus returns an S3-style XML error body with the given HTTP
// status and awserr code. HEAD requests get no body (matches real S3 HEAD
// semantics: no XML on 404/error responses to HEAD).
func respondStatus(code int, awsErrCode string) faultHandler {
	return func(w http.ResponseWriter, r *http.Request, attempt int) bool {
		if r.Method == http.MethodHead {
			w.WriteHeader(code)
			return true
		}
		body := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>injected fault</Message><RequestId>fault-proxy</RequestId><HostId>fault-proxy</HostId></Error>`, awsErrCode)
		w.Header().Set("Content-Type", "application/xml")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
		return true
	}
}

// blackhole never responds until release is closed (or nil, meaning "only
// the request's own context can unblock it"). Used for in-flight-cancel and
// hang tests.
func blackhole(release <-chan struct{}) faultHandler {
	return func(w http.ResponseWriter, r *http.Request, attempt int) bool {
		if release == nil {
			<-r.Context().Done()
			return true
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		return true
	}
}

// truncateBody forwards to the backend, copies the correct Content-Length,
// writes only frac of the body, then aborts the connection so the client
// sees an unexpected EOF instead of a clean short read.
func (p *faultProxy) truncateBody(frac float64) faultHandler {
	return func(w http.ResponseWriter, r *http.Request, attempt int) bool {
		resp, err := p.doForward(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return true
		}
		defer func() { _ = resp.Body.Close() }()

		body, err := io.ReadAll(resp.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return true
		}
		n := int(float64(len(body)) * frac)

		for k, vv := range resp.Header {
			if strings.EqualFold(k, "Content-Length") {
				continue
			}
			for _, v := range vv {
				w.Header().Add(k, v)
			}
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body[:n])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		// Force the connection closed so the client sees the short write as
		// a broken connection rather than a well-formed (if slow) response.
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
			}
		}
		return true
	}
}

// stallBody serves a synthetic response of the given total size, writes
// `after` bytes, then blocks until release fires or the request context is
// canceled.
func stallBody(total, after int, release <-chan struct{}) faultHandler {
	return func(w http.ResponseWriter, r *http.Request, attempt int) bool {
		w.Header().Set("Content-Length", strconv.Itoa(total))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, after))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		return true
	}
}

// forwardThen500 forwards the request to the backend (letting it actually
// commit), discards the backend's response, and reports 500 to the client —
// models an ambiguous "response lost" commit.
func (p *faultProxy) forwardThen500() faultHandler {
	return func(w http.ResponseWriter, r *http.Request, attempt int) bool {
		if resp, err := p.doForward(r); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		return respondStatus(http.StatusInternalServerError, "InternalError")(w, r, attempt)
	}
}

// syntheticListPage describes one page of keys for syntheticList.
type syntheticListPage = []string

// syntheticList serves crafted ListBucketResult XML pages without a backend,
// paginating via continuation-token. stallBeforePage, if >= 0, blocks
// (until the request ctx is canceled) before serving that page index.
func syntheticList(pages []syntheticListPage, stallBeforePage int) faultHandler {
	return func(w http.ResponseWriter, r *http.Request, attempt int) bool {
		idx := 0
		if tok := r.URL.Query().Get("continuation-token"); tok != "" {
			n, err := strconv.Atoi(tok)
			if err == nil {
				idx = n
			}
		}

		if stallBeforePage >= 0 && idx == stallBeforePage {
			<-r.Context().Done()
			return true
		}

		if idx >= len(pages) {
			writeListBucketResult(w, nil, false, "")
			return true
		}

		isTruncated := idx+1 < len(pages)
		nextToken := ""
		if isTruncated {
			nextToken = strconv.Itoa(idx + 1)
		}
		writeListBucketResult(w, pages[idx], isTruncated, nextToken)
		return true
	}
}

// syntheticListThenError serves firstPage (truncated, continuation token
// "1") for the initial request, then a 500 for every continuation request —
// covers error-after-partial-results (mid-stream pagination failure).
func syntheticListThenError(firstPage []string) faultHandler {
	return func(w http.ResponseWriter, r *http.Request, attempt int) bool {
		if r.URL.Query().Get("continuation-token") == "" {
			writeListBucketResult(w, firstPage, true, "1")
			return true
		}
		return respondStatus(http.StatusInternalServerError, "InternalError")(w, r, attempt)
	}
}

func writeListBucketResult(w http.ResponseWriter, keys []string, isTruncated bool, nextToken string) {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>`)
	for _, k := range keys {
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>%s</LastModified><Size>%d</Size><ETag>&quot;x&quot;</ETag></Contents>`,
			k, time.Now().UTC().Format(time.RFC3339), 100)
	}
	fmt.Fprintf(&b, `<IsTruncated>%t</IsTruncated>`, isTruncated)
	if nextToken != "" {
		fmt.Fprintf(&b, `<NextContinuationToken>%s</NextContinuationToken>`, nextToken)
	}
	b.WriteString(`</ListBucketResult>`)

	body := b.String()
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, body)
}

// syntheticDeleteResult serves an HTTP 200 <DeleteResult> with <Error>
// entries for errKeys (Quiet mode: successes are elided).
func syntheticDeleteResult(errKeys []string) faultHandler {
	return func(w http.ResponseWriter, r *http.Request, attempt int) bool {
		reqBody, _ := io.ReadAll(r.Body)

		errSet := make(map[string]bool, len(errKeys))
		for _, k := range errKeys {
			errSet[k] = true
		}

		var b strings.Builder
		b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult>`)
		for _, key := range extractDeleteKeys(string(reqBody)) {
			if errSet[key] {
				fmt.Fprintf(&b, `<Error><Key>%s</Key><Code>InternalError</Code><Message>injected fault</Message></Error>`, key)
			}
		}
		b.WriteString(`</DeleteResult>`)

		body := b.String()
		w.Header().Set("Content-Type", "application/xml")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)
		return true
	}
}

// extractDeleteKeys parses a <Delete><Object><Key>...</Key></Object>...
// request body to pull out the keys being deleted.
func extractDeleteKeys(body string) []string {
	var req struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Object"`
	}
	if err := xml.Unmarshal([]byte(body), &req); err != nil {
		return nil
	}
	keys := make([]string, 0, len(req.Objects))
	for _, o := range req.Objects {
		keys = append(keys, o.Key)
	}
	return keys
}

// --- goroutine-leak check ---

// assertNoGoroutineGrowth polls runtime.NumGoroutine every 50ms for 2s and
// fails the test if the final count exceeds baseline+2.
func assertNoGoroutineGrowth(t *testing.T, baseline int) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	var last int
	for time.Now().Before(deadline) {
		last = runtime.NumGoroutine()
		if last <= baseline+2 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("goroutine growth detected: baseline=%d, final=%d", baseline, last)
}

// --- client constructor ---

// newFaultS3Client points an s3.StorageClient at the proxy. Static creds +
// region are set via t.Setenv so synthetic tests run without real
// credentials or any ~/.aws state leaking in.
func newFaultS3Client(t *testing.T, p *faultProxy) *s3.StorageClient {
	t.Helper()

	t.Setenv("AWS_ACCESS_KEY_ID", "minioadmin")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", emptyCredsFile(t))
	t.Setenv("AWS_CONFIG_FILE", emptyCredsFile(t))

	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: Bucket, S3Endpoint: p.URL()})
	if err := client.Open(context.Background()); err != nil {
		t.Fatalf("cannot open fault-backed s3 client: %s", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func emptyCredsFile(t *testing.T) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "empty-creds-*")
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	return f.Name()
}
