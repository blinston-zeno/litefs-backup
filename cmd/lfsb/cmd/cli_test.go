package cmd

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stephen/litefs-backup/cmd/lfsb/cmd/client"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/superfly/ltx"
)

// TestMain ensures no developer-machine LFSB_CLUSTER/LFSB_ENDPOINT env leaks
// into these in-process tests. Belt-and-braces: resetCmds's DefValue rewrite
// is what actually matters since init() already baked env into DefValue by
// the time TestMain runs.
func TestMain(m *testing.M) {
	_ = os.Unsetenv("LFSB_CLUSTER")
	_ = os.Unsetenv("LFSB_ENDPOINT")
	os.Exit(m.Run())
}

// resetCmds restores every flag on rootCmd and all subcommands to its
// default and clears Changed, so table rows don't leak state (e.g.
// --check=true) between tests. It additionally forces the persistent-flag
// *values and DefValues* of cluster/endpoint to "" so a developer machine
// with LFSB_CLUSTER exported can't skew tests (init() already baked env into
// DefValue).
//
// Cobra state (rootCmd and subcommands) is package-global, so tests in this
// package must not run in parallel.
func resetCmds(t *testing.T) {
	t.Helper()

	seen := map[*pflag.FlagSet]bool{}
	resetSet := func(fs *pflag.FlagSet) {
		if seen[fs] {
			return
		}
		seen[fs] = true
		fs.VisitAll(func(f *pflag.Flag) {
			_ = f.Value.Set(f.DefValue)
			f.Changed = false
		})
	}

	var walk func(c *cobra.Command)
	visited := map[*cobra.Command]bool{}
	walk = func(c *cobra.Command) {
		if visited[c] {
			return
		}
		visited[c] = true

		resetSet(c.Flags())
		resetSet(c.PersistentFlags())

		for _, sub := range c.Commands() {
			walk(sub)
		}
	}
	walk(rootCmd)

	// Force cluster/endpoint's DefValue + current value to "" regardless of
	// what init() baked in from the environment at process start.
	for _, name := range []string{"cluster", "endpoint"} {
		if f := rootCmd.PersistentFlags().Lookup(name); f != nil {
			f.DefValue = ""
			_ = f.Value.Set("")
			f.Changed = false
		}
	}
}

// runCLIRaw resets state, executes rootCmd with args, and returns the
// captured raw bytes of os.Stdout (commands print via fmt.Printf/os.Stdout
// directly, so we swap the global via os.Pipe) plus the error returned by
// Execute.
func runCLIRaw(t *testing.T, args ...string) ([]byte, error) {
	t.Helper()
	resetCmds(t)

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %s", err)
	}

	origStdout := os.Stdout
	os.Stdout = w

	rootCmd.SetArgs(args)
	execErr := rootCmd.Execute()

	os.Stdout = origStdout
	if err := w.Close(); err != nil {
		t.Fatalf("close pipe writer: %s", err)
	}

	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read captured stdout: %s", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("close pipe reader: %s", err)
	}

	return out, execErr
}

// runCLI is runCLIRaw but returns captured stdout as a string, for tests
// that only care about text content (not byte-exact binary output).
func runCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	out, err := runCLIRaw(t, args...)
	return string(out), err
}

// recordedRequest captures the salient fields of an inbound mock-server
// request for assertion.
type recordedRequest struct {
	Method        string
	Path          string
	RawQuery      string
	Authorization string
	Body          []byte
}

// requestLog records every request an http.HandlerFunc built from it
// receives. Safe for concurrent use, though Layer A tests are strictly
// serial.
type requestLog struct {
	mu   sync.Mutex
	reqs []recordedRequest
}

func newRequestLog() *requestLog { return &requestLog{} }

func (l *requestLog) add(r *http.Request) recordedRequest {
	body, _ := io.ReadAll(r.Body)
	rr := recordedRequest{
		Method:        r.Method,
		Path:          r.URL.Path,
		RawQuery:      r.URL.RawQuery,
		Authorization: r.Header.Get("Authorization"),
		Body:          body,
	}

	l.mu.Lock()
	l.reqs = append(l.reqs, rr)
	l.mu.Unlock()

	return rr
}

func (l *requestLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.reqs)
}

func (l *requestLog) last() recordedRequest {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.reqs) == 0 {
		return recordedRequest{}
	}
	return l.reqs[len(l.reqs)-1]
}

// wrap records the request and then delegates to next.
func (l *requestLog) wrap(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		l.add(r)
		next(w, r)
	}
}

// handler records the request and replies with a scripted response.
func (l *requestLog) handler(status int, contentType, body string) http.HandlerFunc {
	return l.wrap(scripted(status, contentType, body))
}

// scripted returns an http.HandlerFunc replying with a fixed status/
// content-type/body.
func scripted(status int, contentType, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

// failIfHit fails the test if the handler is ever invoked. Use for
// preconditions that must short-circuit before any HTTP request.
func failIfHit(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request: %s %s", r.Method, r.URL.String())
		w.WriteHeader(http.StatusInternalServerError)
	}
}

// newMockServer returns an httptest.Server plus a helper that appends the
// standard "-c testcluster -e <server URL>" flags to a subcommand's args.
func newMockServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, func(args ...string) []string) {
	t.Helper()

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	return srv, func(args ...string) []string {
		out := make([]string, 0, len(args)+4)
		out = append(out, args...)
		out = append(out, "-c", "testcluster", "-e", srv.URL)
		return out
	}
}

// verticalValue extracts the value for `key` from a VerticalTable's
// "  key = value  " rendering.
func verticalValue(t *testing.T, out, key string) string {
	t.Helper()

	re := regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(key) + `\s*=\s*(\S+)`)
	m := re.FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("key %q not found in output:\n%s", key, out)
	}
	return m[1]
}

// tableDataLines returns the data rows (i.e. everything after the header
// line) of a Table()-rendered block, given its raw stdout capture.
func tableDataLines(out string) []string {
	trimmed := strings.TrimRight(out, "\n")
	if trimmed == "" {
		return nil
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) <= 1 {
		return nil
	}
	return lines[1:]
}

// splitRowFields splits a tab-separated table row and trims tablewriter's
// column padding from each field.
func splitRowFields(line string) []string {
	fields := strings.Split(line, "\t")
	out := make([]string, 0, len(fields))
	for _, f := range fields {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		out = append(out, f)
	}
	return out
}

// --- Group R: root flag/env resolution & global preconditions ---

func TestRootFlags(t *testing.T) {
	t.Run("endpoint_flag_reaches_server", func(t *testing.T) {
		log := newRequestLog()
		srv, _ := newMockServer(t, log.handler(http.StatusOK, "application/json", "{}"))

		_, err := runCLI(t, "list", "-c", "testcluster", "-e", srv.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if got := log.count(); got != 1 {
			t.Fatalf("expected 1 request, got %d", got)
		}
		got := log.last()
		if got.Path != "/pos" {
			t.Errorf("path = %q, want /pos", got.Path)
		}
		if got.Authorization != "cluster testcluster" {
			t.Errorf("authorization = %q, want %q", got.Authorization, "cluster testcluster")
		}
	})

	t.Run("endpoint_long_flag", func(t *testing.T) {
		log := newRequestLog()
		srv, _ := newMockServer(t, log.handler(http.StatusOK, "application/json", "{}"))

		_, err := runCLI(t, "list", "--cluster", "testcluster", "--endpoint", srv.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		got := log.last()
		if got.Path != "/pos" || got.Authorization != "cluster testcluster" {
			t.Errorf("got %+v", got)
		}
	})

	t.Run("missing_cluster_errors_before_any_request", func(t *testing.T) {
		log := newRequestLog()
		srv, _ := newMockServer(t, log.wrap(failIfHit(t)))

		_, err := runCLI(t, "list", "-e", srv.URL)
		if err == nil || err.Error() != "cluster must be specified" {
			t.Fatalf("err = %v, want %q", err, "cluster must be specified")
		}
		if got := log.count(); got != 0 {
			t.Fatalf("expected 0 requests, got %d", got)
		}
	})

	t.Run("default_endpoint_is_litefs_fly_io", func(t *testing.T) {
		_, err := runCLI(t, "list", "-c", "x")
		if err == nil {
			t.Fatal("expected a dial error, got nil")
		}
		if !strings.Contains(err.Error(), "litefs.fly.io") {
			t.Errorf("err = %v, want it to mention litefs.fly.io", err)
		}
		if u := Client().URL; u != client.DefaultURL {
			t.Errorf("Client().URL = %q, want %q (documents B4)", u, client.DefaultURL)
		}
	})

	t.Run("missing_endpoint_should_be_an_error", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "B4: client.DefaultURL silently sends requests (incl. cluster header & DB content) to a decommissioned third-party host when --endpoint/LFSB_ENDPOINT is unset")

		_, err := runCLI(t, "list", "-c", "x")
		if err == nil || !strings.Contains(err.Error(), "endpoint") {
			t.Fatalf("err = %v, want an endpoint-required error", err)
		}
	})

	t.Run("endpoint_path_prefix_preserved", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "B2: client.newRequest copies only Scheme/Host from --endpoint, silently dropping any path prefix")

		log := newRequestLog()
		srv, _ := newMockServer(t, log.handler(http.StatusOK, "application/json", "{}"))

		_, err := runCLI(t, "list", "-c", "x", "-e", srv.URL+"/prefix")
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if got := log.last().Path; got != "/prefix/pos" {
			t.Errorf("path = %q, want /prefix/pos", got)
		}
	})

	t.Run("invalid_endpoint_url", func(t *testing.T) {
		_, err := runCLI(t, "list", "-c", "x", "-e", "://bad")
		if err == nil || !strings.Contains(err.Error(), "missing protocol scheme") {
			t.Fatalf("err = %v, want it to contain %q", err, "missing protocol scheme")
		}
	})

	t.Run("cluster_with_space_rejected_locally", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "B8: no client-side lfsb.ValidateClusterName check; a cluster name with a space reaches the server and produces a confusing 401 instead of a local error")

		ts := startTestServer(t)

		_, err := runCLI(t, "list", "-c", "two words", "-e", ts.URL)
		if err == nil {
			t.Fatal("expected an error")
		}
		if !strings.Contains(err.Error(), "cluster invalid") {
			t.Errorf("err = %v, want a local 'cluster invalid' validation error", err)
		}
	})
}

// --- Group L: `lfsb list` ---

func TestList(t *testing.T) {
	t.Run("happy_path_two_dbs", func(t *testing.T) {
		ts := startTestServer(t)
		seedDB(t, ts, "alpha.db", 1)
		seedDB(t, ts, "beta.db", 1)

		out, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		for _, want := range []string{"DATABASE", "TXID", "CHECKSUM", "alpha.db", "beta.db", "0000000000000001"} {
			if !strings.Contains(out, want) {
				t.Errorf("output missing %q:\n%s", want, out)
			}
		}

		checksumRe := regexp.MustCompile(`^[0-9a-f]{16}$`)
		var sawChecksum bool
		for _, line := range tableDataLines(out) {
			fields := splitRowFields(line)
			if len(fields) < 3 {
				continue
			}
			if checksumRe.MatchString(fields[2]) {
				sawChecksum = true
			}
		}
		if !sawChecksum {
			t.Errorf("no row had a 16-hex checksum cell:\n%s", out)
		}
	})

	t.Run("empty_cluster", func(t *testing.T) {
		ts := startTestServer(t)

		out, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(out, "DATABASE") {
			t.Errorf("output missing header:\n%s", out)
		}
		if rows := tableDataLines(out); len(rows) != 0 {
			t.Errorf("expected no data rows, got %v", rows)
		}
	})

	t.Run("output_sorted_by_database_name", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "B6: list.go ranges a map, so row order is nondeterministic")

		ts := startTestServer(t)
		names := []string{"db-h", "db-g", "db-f", "db-e", "db-d", "db-c", "db-b", "db-a"}
		for _, n := range names {
			seedDB(t, ts, n, 1)
		}

		out, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		var got []string
		for _, line := range tableDataLines(out) {
			fields := splitRowFields(line)
			if len(fields) < 1 {
				continue
			}
			got = append(got, fields[0])
		}

		want := make([]string, len(names))
		copy(want, names)
		sort.Strings(want)

		if !stringSlicesEqual(got, want) {
			t.Errorf("rows not sorted by database name: got %v, want %v", got, want)
		}
	})

	t.Run("server_error_json", func(t *testing.T) {
		srv, argsFn := newMockServer(t, scripted(http.StatusInternalServerError, "application/json", `{"code":"EINTERNAL","error":"boom"}`))
		_ = srv

		_, err := runCLI(t, argsFn("list")...)
		if err == nil || err.Error() != "boom [EINTERNAL]" {
			t.Fatalf("err = %v, want %q", err, "boom [EINTERNAL]")
		}
	})

	t.Run("garbage_200_body", func(t *testing.T) {
		_, argsFn := newMockServer(t, scripted(http.StatusOK, "application/json", "not json"))

		_, err := runCLI(t, argsFn("list")...)
		if err == nil || !strings.Contains(err.Error(), "cannot parse response body (200)") {
			t.Fatalf("err = %v, want it to contain %q", err, "cannot parse response body (200)")
		}
	})

	t.Run("alias_l", func(t *testing.T) {
		ts := startTestServer(t)
		seedDB(t, ts, "alpha.db", 1)

		out, err := runCLI(t, "l", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(out, "alpha.db") {
			t.Errorf("output missing alpha.db:\n%s", out)
		}
	})
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// --- Group I: `lfsb info` ---

func TestInfo(t *testing.T) {
	t.Run("happy_path", func(t *testing.T) {
		ts := startTestServer(t)
		seedDB(t, ts, "mydb", 1)
		compactToRestoreTarget(t, ts.Store, ts.Cluster, "mydb")

		out, err := runCLI(t, "info", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		for _, want := range []string{"mydb", "TIMESTAMP", "TXID", "POST-APPLY CHECKSUM", "0000000000000001"} {
			if !strings.Contains(out, want) {
				t.Errorf("output missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("all_flag_sets_query_param", func(t *testing.T) {
		log := newRequestLog()
		srv, _ := newMockServer(t, log.handler(http.StatusOK, "application/json", `{"name":"mydb","restorablePaths":[]}`))

		if _, err := runCLI(t, "info", "mydb", "--all", "-c", "testcluster", "-e", srv.URL); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		q, err := url.ParseQuery(log.last().RawQuery)
		if err != nil {
			t.Fatal(err)
		}
		if !q.Has("all") {
			t.Errorf("expected 'all' query param present when --all is set")
		}
		if q.Get("db") != "mydb" {
			t.Errorf("db query param = %q, want mydb", q.Get("db"))
		}

		if _, err := runCLI(t, "info", "mydb", "-c", "testcluster", "-e", srv.URL); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		q, err = url.ParseQuery(log.last().RawQuery)
		if err != nil {
			t.Fatal(err)
		}
		if q.Has("all") {
			t.Errorf("expected 'all' query param absent when --all is not set")
		}
	})

	t.Run("alias_i", func(t *testing.T) {
		ts := startTestServer(t)
		seedDB(t, ts, "mydb", 1)
		compactToRestoreTarget(t, ts.Store, ts.Cluster, "mydb")

		out, err := runCLI(t, "i", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(out, "0000000000000001") {
			t.Errorf("output missing txid:\n%s", out)
		}
	})

	t.Run("db_not_found", func(t *testing.T) {
		ts := startTestServer(t)

		_, err := runCLI(t, "info", "ghost", "-c", ts.Cluster, "-e", ts.URL)
		if err == nil || err.Error() != "database not found [ENODB]" {
			t.Fatalf("err = %v, want %q", err, "database not found [ENODB]")
		}
	})

	t.Run("nil_timestamp_does_not_panic", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "B1: info.go calls p.Timestamp.String() on a *time.Time, which panics when maxTimestamp is absent from the response")

		_, argsFn := newMockServer(t, scripted(http.StatusOK, "application/json",
			`{"name":"mydb","restorablePaths":[{"maxTxId":"0000000000000005","postApplyChecksum":"8000000000000000"}]}`))

		var out string
		var err error
		func() {
			defer func() {
				if p := recover(); p != nil {
					t.Fatalf("CLI panicked: %v", p)
				}
			}()
			out, err = runCLI(t, argsFn("info", "mydb")...)
		}()

		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(out, "0000000000000005") {
			t.Errorf("output missing txid:\n%s", out)
		}
	})
}

// --- Group E: `lfsb export` ---

func TestExport(t *testing.T) {
	t.Run("sqlite_to_stdout", func(t *testing.T) {
		ts := startTestServer(t)
		orig := seedDB(t, ts, "mydb", 1)[0]

		out, err := runCLIRaw(t, "export", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !bytes.HasPrefix(out, []byte("SQLite format 3\x00")) {
			t.Errorf("output does not start with the sqlite magic header")
		}
		if !bytes.Equal(out, orig) {
			t.Errorf("exported bytes do not match original (len got=%d want=%d)", len(out), len(orig))
		}
	})

	t.Run("output_flag_writes_file", func(t *testing.T) {
		ts := startTestServer(t)
		orig := seedDB(t, ts, "mydb", 1)[0]
		path := filepath.Join(t.TempDir(), "out.db")

		out, err := runCLIRaw(t, "export", "mydb", "-o", path, "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if len(out) != 0 {
			t.Errorf("expected empty stdout, got %q", out)
		}

		fileBytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read output file: %s", err)
		}
		if !bytes.Equal(fileBytes, orig) {
			t.Errorf("file bytes do not match original (len got=%d want=%d)", len(fileBytes), len(orig))
		}
	})

	t.Run("format_ltx", func(t *testing.T) {
		ts := startTestServer(t)
		seedDB(t, ts, "mydb", 1)
		path := filepath.Join(t.TempDir(), "out.ltx")

		if _, err := runCLIRaw(t, "export", "mydb", "-f", "ltx", "-o", path, "-c", ts.Cluster, "-e", ts.URL); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		f, err := os.Open(path)
		if err != nil {
			t.Fatalf("open exported ltx file: %s", err)
		}
		defer func() { _ = f.Close() }()

		dec := ltx.NewDecoder(f)
		if err := dec.Verify(); err != nil {
			t.Fatalf("decode/verify ltx file: %s", err)
		}
		if dec.Header().MaxTXID != 1 {
			t.Errorf("MaxTXID = %d, want 1", dec.Header().MaxTXID)
		}
	})

	t.Run("invalid_format_rejected_locally", func(t *testing.T) {
		_, argsFn := newMockServer(t, failIfHit(t))

		_, err := runCLI(t, argsFn("export", "mydb", "-f", "xml")...)
		if err == nil || err.Error() != "invalid format: xml" {
			t.Fatalf("err = %v, want %q", err, "invalid format: xml")
		}
	})

	t.Run("db_not_found_no_file_created", func(t *testing.T) {
		ts := startTestServer(t)
		path := filepath.Join(t.TempDir(), "out.db")

		_, err := runCLI(t, "export", "ghost", "-o", path, "-c", ts.Cluster, "-e", ts.URL)
		if err == nil || err.Error() != "database not found [ENODB]" {
			t.Fatalf("err = %v, want %q", err, "database not found [ENODB]")
		}
		if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
			t.Errorf("expected output file to not exist, stat err = %v", statErr)
		}
	})

	t.Run("midstream_failure_detected", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "B3: export.go does no integrity check on the streamed body; a mid-stream server failure yields a truncated/corrupt export with exit 0")

		h := func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(bytes.Repeat([]byte{0x01}, 512))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			_, _ = io.WriteString(w, `{"code":"EINTERNAL","error":"snapshot failed"}`)
		}
		_, argsFn := newMockServer(t, h)

		path := filepath.Join(t.TempDir(), "out.db")
		_, err := runCLI(t, argsFn("export", "mydb", "-o", path)...)
		if err == nil {
			t.Fatal("expected the CLI to detect mid-stream corruption, got nil error")
		}
	})

	t.Run("output_path_unwritable", func(t *testing.T) {
		ts := startTestServer(t)
		seedDB(t, ts, "mydb", 1)

		_, err := runCLI(t, "export", "mydb", "-o", "/nonexistent-dir/out.db", "-c", ts.Cluster, "-e", ts.URL)
		if err == nil || !strings.Contains(err.Error(), "no such file or directory") {
			t.Fatalf("err = %v, want it to contain %q", err, "no such file or directory")
		}
	})

	t.Run("alias_e", func(t *testing.T) {
		ts := startTestServer(t)
		orig := seedDB(t, ts, "mydb", 1)[0]

		out, err := runCLIRaw(t, "e", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !bytes.Equal(out, orig) {
			t.Errorf("exported bytes do not match original")
		}
	})
}

// --- Group M: `lfsb import` ---

func TestImport(t *testing.T) {
	t.Run("happy_path_txid_1", func(t *testing.T) {
		ts := startTestServer(t)
		f := writeTempSQLite(t, 512, 8)

		out, err := runCLI(t, "import", "mydb", f.Path, "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		for _, want := range []string{"db imported", "database", "mydb", "txid", "0000000000000001"} {
			if !strings.Contains(out, want) {
				t.Errorf("output missing %q:\n%s", want, out)
			}
		}

		list, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(list, "mydb") || !strings.Contains(list, "0000000000000001") {
			t.Errorf("list output missing mydb @ txid 1:\n%s", list)
		}
	})

	t.Run("reimport_increments_txid", func(t *testing.T) {
		ts := startTestServer(t)
		f1 := writeTempSQLite(t, 512, 8)
		f2 := writeTempSQLite(t, 512, 16)

		if _, err := runCLI(t, "import", "mydb", f1.Path, "-c", ts.Cluster, "-e", ts.URL); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		out, err := runCLI(t, "import", "mydb", f2.Path, "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(out, "0000000000000002") {
			t.Errorf("output missing txid 2:\n%s", out)
		}

		exported, err := runCLIRaw(t, "export", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !bytes.Equal(exported, f2.Data) {
			t.Errorf("export does not match the second imported fixture")
		}
	})

	t.Run("non_sqlite_file_rejected_by_server", func(t *testing.T) {
		ts := startTestServer(t)
		path := filepath.Join(t.TempDir(), "garbage.db")
		if err := os.WriteFile(path, bytes.Repeat([]byte{0xAB}, 4096), 0o644); err != nil {
			t.Fatal(err)
		}

		_, err := runCLI(t, "import", "mydb", path, "-c", ts.Cluster, "-e", ts.URL)
		if err == nil {
			t.Fatal("expected an error")
		}
		if !regexp.MustCompile(`\[[A-Z]+\]$`).MatchString(err.Error()) {
			t.Errorf("err = %v, want it to end with a bracketed error code", err)
		}

		list, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if strings.Contains(list, "mydb") {
			t.Errorf("list should not contain mydb after a rejected import:\n%s", list)
		}
	})

	t.Run("missing_local_file", func(t *testing.T) {
		log := newRequestLog()
		srv, _ := newMockServer(t, log.wrap(failIfHit(t)))

		_, err := runCLI(t, "import", "mydb", "/does/not/exist", "-c", "testcluster", "-e", srv.URL)
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("err = %v, want it to wrap os.ErrNotExist", err)
		}
		if got := log.count(); got != 0 {
			t.Fatalf("expected 0 requests, got %d", got)
		}
	})

	t.Run("empty_file", func(t *testing.T) {
		ts := startTestServer(t)
		path := filepath.Join(t.TempDir(), "empty.db")
		if err := os.WriteFile(path, nil, 0o644); err != nil {
			t.Fatal(err)
		}

		_, err := runCLI(t, "import", "mydb", path, "-c", ts.Cluster, "-e", ts.URL)
		if err == nil {
			t.Fatal("expected an error for a 0-byte import")
		}

		list, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if strings.Contains(list, "mydb") {
			t.Errorf("list should not contain mydb after a rejected 0-byte import:\n%s", list)
		}
	})

	t.Run("invalid_db_name", func(t *testing.T) {
		ts := startTestServer(t)
		f := writeTempSQLite(t, 512, 8)

		_, err := runCLI(t, "import", "../evil", f.Path, "-c", ts.Cluster, "-e", ts.URL)
		if err == nil || !strings.Contains(err.Error(), "[EBADDB]") {
			t.Fatalf("err = %v, want it to contain %q", err, "[EBADDB]")
		}
	})

	t.Run("arg_count", func(t *testing.T) {
		_, err := runCLI(t, "import", "onlyone")
		if err == nil || !strings.Contains(err.Error(), "accepts 2 arg(s), received 1") {
			t.Fatalf("err = %v, want it to contain %q", err, "accepts 2 arg(s), received 1")
		}
	})
}

// --- Group D: `lfsb delete` ---

func TestDelete(t *testing.T) {
	t.Run("happy_path", func(t *testing.T) {
		ts := startTestServer(t)
		seedDB(t, ts, "mydb", 1)

		out, err := runCLI(t, "delete", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if out != "database deleted: mydb\n" {
			t.Errorf("out = %q, want %q", out, "database deleted: mydb\n")
		}

		list, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if strings.Contains(list, "mydb") {
			t.Errorf("list should not contain mydb after delete:\n%s", list)
		}

		_, err = runCLI(t, "info", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err == nil || err.Error() != "database not found [ENODB]" {
			t.Fatalf("err = %v, want %q", err, "database not found [ENODB]")
		}
	})

	t.Run("not_found", func(t *testing.T) {
		ts := startTestServer(t)

		_, err := runCLI(t, "delete", "ghost", "-c", ts.Cluster, "-e", ts.URL)
		if err == nil || err.Error() != "database not found [ENODB]" {
			t.Fatalf("err = %v, want %q", err, "database not found [ENODB]")
		}
	})
}

// --- Group S: `lfsb restore` (+ --check) ---

func TestRestore(t *testing.T) {
	t.Run("by_txid", func(t *testing.T) {
		ts, v1, _ := restoreFixture(t)

		out, err := runCLI(t, "restore", "mydb", "--txid", "0000000000000001", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(out, "db restored") || !strings.Contains(out, "0000000000000003") {
			t.Errorf("output missing expected content:\n%s", out)
		}

		exported, err := runCLIRaw(t, "export", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !bytes.Equal(exported, v1) {
			t.Errorf("exported bytes do not match v1 after restore")
		}
	})

	t.Run("by_timestamp", func(t *testing.T) {
		// A timestamp after both writes resolves to the *current* position
		// (txid 2). store.RestoreToTx treats restoring to the current
		// position as a no-op (returns the existing pos rather than
		// appending a new tx) -- confirmed against
		// store.Store.RestoreToTx's `txID == pos.TXID` short-circuit and by
		// store/store_test.go's own restore tests. So the oracle here is an
		// idempotent restore: no new tx, content unchanged.
		ts, _, v2 := restoreFixture(t)

		tstr := time.Now().UTC().Add(time.Minute).Format(time.RFC3339)
		out, err := runCLI(t, "restore", "mydb", "--timestamp", tstr, "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(out, "0000000000000002") {
			t.Errorf("output missing pos 0000000000000002 (restoring to the current position should be a no-op):\n%s", out)
		}

		exported, err := runCLIRaw(t, "export", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !bytes.Equal(exported, v2) {
			t.Errorf("exported bytes do not match v2 after restore")
		}
	})

	t.Run("check_by_txid_is_dry_run", func(t *testing.T) {
		ts, _, _ := restoreFixture(t)

		before, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		out, err := runCLI(t, "restore", "mydb", "--check", "--txid", "0000000000000001", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		for _, want := range []string{"db restore check", "mydb", "0000000000000001"} {
			if !strings.Contains(out, want) {
				t.Errorf("output missing %q:\n%s", want, out)
			}
		}
		if _, err := time.Parse(time.RFC3339, verticalValue(t, out, "timestamp")); err != nil {
			t.Errorf("timestamp column does not parse as RFC3339: %s", err)
		}

		after, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if before != after {
			t.Errorf("list output changed after a --check restore (not a dry run):\nbefore:\n%s\nafter:\n%s", before, after)
		}
	})

	t.Run("check_by_timestamp", func(t *testing.T) {
		ts, _, _ := restoreFixture(t)

		before, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		tstr := time.Now().UTC().Add(time.Minute).Format(time.RFC3339)
		out, err := runCLI(t, "restore", "mydb", "--check", "--timestamp", tstr, "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if pos := verticalValue(t, out, "pos"); pos != "0000000000000002" {
			t.Errorf("pos = %q, want 0000000000000002", pos)
		}
		if _, err := time.Parse(time.RFC3339, verticalValue(t, out, "timestamp")); err != nil {
			t.Errorf("timestamp column does not parse as RFC3339: %s", err)
		}

		after, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if before != after {
			t.Errorf("list output changed after a --check restore (not a dry run)")
		}
	})

	t.Run("flag_validation", func(t *testing.T) {
		tests := []struct {
			name string
			args []string
			want string
		}{
			{"both", []string{"--txid", "0000000000000001", "--timestamp", "2024-01-01T00:00:00Z"}, "cannot specify both --txid and --timestamp flags"},
			{"neither", nil, "must specify one of --txid and --timestamp flags"},
			{"bad_txid_zzz", []string{"--txid", "zzz"}, "invalid formatted transaction id length"},
			{"bad_txid_1", []string{"--txid", "1"}, "invalid formatted transaction id length"},
			{"bad_timestamp", []string{"--timestamp", "notatime"}, "cannot parse"},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				log := newRequestLog()
				srv, _ := newMockServer(t, log.wrap(failIfHit(t)))

				args := append([]string{"restore", "mydb"}, tc.args...)
				args = append(args, "-c", "testcluster", "-e", srv.URL)

				_, err := runCLI(t, args...)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("err = %v, want it to contain %q", err, tc.want)
				}
				if got := log.count(); got != 0 {
					t.Fatalf("expected 0 requests, got %d", got)
				}
			})
		}
	})

	t.Run("txid_not_available", func(t *testing.T) {
		ts, _, _ := restoreFixture(t)

		_, err := runCLI(t, "restore", "mydb", "--txid", "00000000000000ff", "-c", ts.Cluster, "-e", ts.URL)
		if err == nil || err.Error() != "tx not available [ENOTXID]" {
			t.Fatalf("err = %v, want %q", err, "tx not available [ENOTXID]")
		}
	})

	t.Run("timestamp_before_first_restore_point", func(t *testing.T) {
		ts, _, _ := restoreFixture(t)

		_, err := runCLI(t, "restore", "mydb", "--timestamp", "2000-01-01T00:00:00Z", "-c", ts.Cluster, "-e", ts.URL)
		if err == nil {
			t.Fatal("expected an error")
		}
		if !strings.Contains(err.Error(), "[ENOTIMESTAMP]") && !strings.Contains(err.Error(), "[ENOTXID]") {
			t.Errorf("err = %v, want it to contain [ENOTIMESTAMP] or [ENOTXID]", err)
		}
	})

	t.Run("alias_r", func(t *testing.T) {
		ts, v1, _ := restoreFixture(t)

		out, err := runCLI(t, "r", "mydb", "--txid", "0000000000000001", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(out, "db restored") {
			t.Errorf("output missing 'db restored':\n%s", out)
		}

		exported, err := runCLIRaw(t, "export", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !bytes.Equal(exported, v1) {
			t.Errorf("exported bytes do not match v1 after restore")
		}
	})

	t.Run("check_flag_does_not_leak_between_runs", func(t *testing.T) {
		ts, v1, _ := restoreFixture(t)

		if _, err := runCLI(t, "restore", "mydb", "--check", "--txid", "0000000000000001", "-c", ts.Cluster, "-e", ts.URL); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		before, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		out, err := runCLI(t, "restore", "mydb", "--txid", "0000000000000001", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !strings.Contains(out, "0000000000000003") {
			t.Errorf("output missing new pos, --check flag may have leaked:\n%s", out)
		}

		after, err := runCLI(t, "list", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if before == after {
			t.Fatalf("pos did not advance; --check flag leaked between runs")
		}

		exported, err := runCLIRaw(t, "export", "mydb", "-c", ts.Cluster, "-e", ts.URL)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !bytes.Equal(exported, v1) {
			t.Errorf("exported bytes do not match v1 after the real restore")
		}
	})
}

// --- Group O: output helpers (output.go) ---

func TestTableRendering(t *testing.T) {
	var buf bytes.Buffer
	if err := Table(&buf, "title", [][]string{{"a", "b", "c"}}, "col1", "col2", "col3"); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	out := buf.String()

	for _, want := range []string{"COL1", "COL2", "COL3", "a", "b", "c", "title"} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q:\n%q", want, out)
		}
	}
	if !strings.HasSuffix(out, "\n\n") {
		t.Errorf("expected a trailing blank line, got %q", out)
	}
}

func TestTableTitleNoANSIWhenNotTTY(t *testing.T) {
	testingutil.SkipUntilFixed(t, "B7: output.go's Table/VerticalTable wrap the title in aurora.Bold unconditionally, emitting ANSI escapes even when the writer is not a TTY")

	var buf bytes.Buffer
	if err := Table(&buf, "title", [][]string{{"a"}}, "col1"); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if strings.Contains(buf.String(), "\x1b[") {
		t.Errorf("output contains ANSI escape codes: %q", buf.String())
	}
}

func TestVerticalTableRendering(t *testing.T) {
	var buf bytes.Buffer
	if err := VerticalTable(&buf, "t", [][]string{{"mydb", "0000000000000001"}}, "database", "txid"); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	out := buf.String()

	dbIdx := strings.Index(out, "database")
	txidIdx := strings.Index(out, "txid")
	if dbIdx == -1 || txidIdx == -1 {
		t.Fatalf("output missing database/txid keys: %q", out)
	}
	if dbIdx > txidIdx {
		t.Errorf("expected 'database' key before 'txid' key: %q", out)
	}
	if !strings.Contains(out, "mydb") {
		t.Errorf("output missing value 'mydb': %q", out)
	}
	if !strings.Contains(out, "0000000000000001") {
		t.Errorf("output missing value '0000000000000001': %q", out)
	}
}
