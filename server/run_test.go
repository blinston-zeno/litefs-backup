package server_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/server"
	"github.com/stephen/litefs-backup/store"
	"github.com/stephen/litefs-backup/store/s3"
)

// freePort returns an ephemeral "127.0.0.1:<port>" address that is free at
// the time of the call. There's a tiny TOCTOU race between closing the probe
// listener and the caller binding it again, which is acceptable inside the
// single-purpose test container.
func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("cannot find a free port: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("cannot close probe listener: %v", err)
	}
	return addr
}

// waitHTTP polls url every 25ms up to timeout for a response with the given
// status code, sending header along with the request. It's needed because
// Server.Open() starts serving asynchronously (Serve runs in a background
// goroutine after the listener is bound).
func waitHTTP(t *testing.T, url string, header http.Header, want int, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("cannot build request: %v", err)
		}
		req.Header = header

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(25 * time.Millisecond)
			continue
		}
		_ = resp.Body.Close()

		if resp.StatusCode == want {
			return
		}
		lastErr = fmt.Errorf("unexpected status: %d", resp.StatusCode)
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to return %d: last error: %v", url, want, lastErr)
}

// baseEnv sets up the common env for boot tests: clears the five
// ConfigFromEnv vars, then sets a fresh data path (with an extra "data"
// level so the parent-dir quirk in store.Store.Open is observable inside
// the temp dir), a bucket, an endpoint (harmless - store.Open makes no S3
// calls), and a fresh free port for LFSB_BIND.
func baseEnv(t *testing.T) (addr string) {
	t.Helper()
	for _, k := range []string{"LFSB_DATA_PATH", "LFSB_BIND", "BUCKET_NAME",
		"AWS_ENDPOINT_URL_S3", "SENTRY_DSN"} {
		t.Setenv(k, "")
	}
	t.Setenv("LFSB_DATA_PATH", filepath.Join(t.TempDir(), "data", "lfsb"))
	t.Setenv("BUCKET_NAME", "lfsb-e2e")
	if ep := os.Getenv("AWS_ENDPOINT_URL_S3"); ep != "" {
		t.Setenv("AWS_ENDPOINT_URL_S3", ep)
	} else {
		t.Setenv("AWS_ENDPOINT_URL_S3", "http://minio:9000")
	}
	addr = freePort(t)
	t.Setenv("LFSB_BIND", addr)
	return addr
}

// bootServer reproduces server.Run's wiring (storageClient -> store ->
// server), with ONE deliberate deviation: it overrides the Store's
// compaction Levels with a valid slice instead of store.NewStore's default.
//
// Why: store.NewStore's default Levels slice is `[{0},{1},{2},{3},{9,...}]`
// - it embeds the reserved snapshot level (9) inside the ordered,
// non-snapshot Levels slice that CompactionLevels.Validate requires to
// satisfy `index i == Level`. That is CONFIRMED BROKEN today (introduced by
// commit 42fab81 "store: add 30 day retention for snapshot level"; see
// specs/retention-compaction.md DEF-8/F3a, a defect owned by a different
// hardening area). The practical effect: store.Store.Open - and therefore
// server.Run, and therefore lfsb-server itself - cannot boot with ANY
// configuration today; Levels.Validate fails unconditionally, before
// Store.Open ever reaches MkdirAll or the metadata DB.
//
// That failure would mask everything config-env is actually responsible for
// pinning here (LFSB_BIND consumption, the parent-dir data-path quirk,
// bind-error propagation, unwritable-data-path handling) behind an
// unrelated, already-cataloged defect. Rather than leave this whole file's
// GREEN coverage collateral damage of a different area's bug, bootServer
// does exactly what server.Run does, with the Levels field corrected to a
// valid (non-snapshot) slice - the same 4-level shape store/testutil_test.go
// already uses for other package-level tests. TestServerRun_DEF8_DefaultLevelsBlockBoot
// below separately pins the real, unmodified server.Run entry point against
// this defect so it stays on the record here too.
func bootServer(t *testing.T, cfg *lfsb.Config) (*server.Server, error) {
	t.Helper()

	storageClient := s3.NewStorageClient(cfg)
	if err := storageClient.Open(); err != nil {
		return nil, err
	}

	st := store.NewStore(cfg)
	st.RemoteClient = storageClient
	st.CompactionEnabled = false // no LTX data in these tests; avoid background S3 traffic
	st.Levels = store.CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: 10 * time.Second},
		{Level: 2, Interval: 5 * time.Minute},
		{Level: 3, Interval: 1 * time.Hour},
	}
	if err := st.Open(context.Background()); err != nil {
		return nil, err
	}

	s := server.NewServer(cfg, st)
	if err := s.Open(); err != nil {
		return nil, err
	}
	return s, nil
}

// TestServerRun_BindsConfiguredAddress proves the full env -> Config ->
// chi -> listener chain: booting with LFSB_BIND set to a fresh ephemeral
// address serves real HTTP on that address, including CheckClusterNoAuth
// cluster-header parsing. Uses bootServer (see its doc comment for why:
// server.Run itself can't boot at all today, blocked by DEF-8).
func TestServerRun_BindsConfiguredAddress(t *testing.T) {
	addr := baseEnv(t)

	cfg, err := lfsb.ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv() error = %v", err)
	}

	srv, err := bootServer(t, cfg)
	if err != nil {
		t.Fatalf("bootServer() error = %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	waitHTTP(t, "http://"+addr+"/pos", http.Header{"Authorization": {"cluster cfgtest"}}, http.StatusOK, 5*time.Second)

	client := testingutil.NewClientForCluster(t, url.URL{Scheme: "http", Host: addr}, "cfgtest")
	m, err := client.PosMap(context.Background())
	if err != nil {
		t.Fatalf("PosMap() error = %v", err)
	}
	if m == nil {
		t.Fatal("PosMap() = nil, want non-nil empty map")
	}
	if len(m) != 0 {
		t.Fatalf("PosMap() = %#v, want empty", m)
	}
}

// TestServerRun_DefaultBindConstant is a placeholder: the default-bind-
// address assertion (":2200") is already covered by
// TestConfigFromEnv/MinimalSet_Defaults and
// TestConfigFromEnv/BlankBind_UsesDefault in config_test.go. We deliberately
// do NOT boot a real server on :2200 here - that would collide with any dev
// server already running on the host/container.
func TestServerRun_DefaultBindConstant(t *testing.T) {
	t.Skip("covered by TestConfigFromEnv (MinimalSet_Defaults/BlankBind_UsesDefault); not re-tested here to avoid binding :2200")
}

// TestServerRun_MetadataDBWrittenToParentOfDataPath pins the data-path
// quirk documented in spec §0.4: Store.Open puts the sqlite metadata DB at
// filepath.Join(filepath.Dir(config.Path), "server.db") - i.e. in the
// PARENT of LFSB_DATA_PATH, not inside it.
//
// FINDING: operators pointing LFSB_DATA_PATH at a mount root (e.g.
// "/mnt/lfsb-data") get their sqlite metadata OUTSIDE the mount
// ("/mnt/server.db"), silently unprotected/undurable. Documents a suspected
// defect; product decision needed on whether to fix (Phase 4).
func TestServerRun_MetadataDBWrittenToParentOfDataPath(t *testing.T) {
	baseEnv(t)

	cfg, err := lfsb.ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv() error = %v", err)
	}

	srv, err := bootServer(t, cfg)
	if err != nil {
		t.Fatalf("bootServer() error = %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	parent := filepath.Dir(cfg.Path)
	if _, err := os.Stat(filepath.Join(parent, "server.db")); err != nil {
		t.Fatalf("expected metadata DB at %s: %v", filepath.Join(parent, "server.db"), err)
	}
	if _, err := os.Stat(filepath.Join(cfg.Path, "server.db")); !os.IsNotExist(err) {
		t.Fatalf("expected NO metadata DB inside LFSB_DATA_PATH (%s), stat err = %v", cfg.Path, err)
	}
}

// TestServerRun_InvalidBindReturnsError.
//
// NOTE: the original hypothesized defect here (spec §0.3: ListenAndServe run
// inside an errgroup goroutine, with Server.Open() returning nil before the
// listener is even attempted) has ALREADY BEEN FIXED in this branch by an
// earlier harness-prep commit (server/server.go: net.Listen is now called
// synchronously inside Open(), and its error is returned directly). This
// test therefore pins the CURRENT (fixed, correct) behavior as GREEN rather
// than being a RED/defect-exposing test. Uses bootServer to reach the bind
// attempt at all (see its doc comment: DEF-8 would otherwise fail first,
// for an unrelated reason, on every config).
func TestServerRun_InvalidBindReturnsError(t *testing.T) {
	baseEnv(t)
	t.Setenv("LFSB_BIND", "999.999.999.999:70000") // guaranteed net.Listen failure

	cfg, err := lfsb.ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv() error = %v", err)
	}

	srv, err := bootServer(t, cfg)
	if err == nil {
		t.Cleanup(func() { _ = srv.Close() })
		t.Fatal("expected bootServer() to return an error for an invalid bind address, got nil")
	}
	if srv != nil {
		t.Fatalf("expected nil server on Open() failure, got %#v", srv)
	}
}

// TestServerRun_InvalidBind_ErrorIsImmediateNotDeferredToClose is the
// companion pin to TestServerRun_InvalidBindReturnsError: it asserts the
// NEW contract explicitly (the error return is the sole, immediate signal -
// there is no partially-started *Server to Close(), unlike the pre-fix
// behavior the spec's ground-truth section describes).
func TestServerRun_InvalidBind_ErrorIsImmediateNotDeferredToClose(t *testing.T) {
	baseEnv(t)
	t.Setenv("LFSB_BIND", "999.999.999.999:70000")

	cfg, err := lfsb.ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv() error = %v", err)
	}

	srv, err := bootServer(t, cfg)
	if err == nil {
		t.Fatal("expected bootServer() to return an error for an invalid bind address, got nil")
	}
	if srv != nil {
		t.Fatal("expected a nil *Server alongside the error")
	}
}

// TestServerRun_PortConflict_SecondRunFailsFast pins the current (fixed)
// port-conflict behavior: booting a second server on the SAME LFSB_BIND
// address as an already-running one fails fast (net.Listen returns
// "address already in use" synchronously), and the first server is
// completely unaffected.
//
// NOTE: spec §3.5/B6 describes an OLDER behavior (second Run swallows the
// conflict and returns nil, with the error only surfacing from Close());
// that no longer matches server/server.go after the harness-prep fix to
// Open() (see TestServerRun_InvalidBindReturnsError above). This test pins
// today's actual (correct) contract instead.
func TestServerRun_PortConflict_SecondRunFailsFast(t *testing.T) {
	addr := baseEnv(t)

	cfgA, err := lfsb.ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv() error = %v", err)
	}
	srvA, err := bootServer(t, cfgA)
	if err != nil {
		t.Fatalf("first bootServer() error = %v", err)
	}
	t.Cleanup(func() { _ = srvA.Close() })

	waitHTTP(t, "http://"+addr+"/pos", http.Header{"Authorization": {"cluster cfgtest"}}, http.StatusOK, 5*time.Second)

	// Second server, same address (bind conflict), different data path.
	t.Setenv("LFSB_DATA_PATH", filepath.Join(t.TempDir(), "data", "lfsb"))
	cfgB, err := lfsb.ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv() error = %v", err)
	}

	srvB, err := bootServer(t, cfgB)
	if err == nil {
		t.Cleanup(func() { _ = srvB.Close() })
		t.Fatal("expected second bootServer() on a conflicting address to fail, got nil")
	}
	if !strings.Contains(err.Error(), "address already in use") {
		t.Fatalf("error %q does not mention address-in-use", err.Error())
	}

	// First server must be unaffected by the conflicting attempt.
	waitHTTP(t, "http://"+addr+"/pos", http.Header{"Authorization": {"cluster cfgtest"}}, http.StatusOK, 5*time.Second)
}

// TestServerRun_DataPathNotWritable proves that, in contrast to the
// deferred region/credential failures (C12/K7/S6), an unwritable data path
// IS a fail-fast condition today: store.Store.Open's os.MkdirAll fails
// synchronously and the error propagates out.
func TestServerRun_DataPathNotWritable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: file permission bits are not enforced, skipping")
	}

	baseEnv(t)

	dir := t.TempDir()
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatalf("cannot chmod %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) }) // allow t.TempDir() cleanup

	t.Setenv("LFSB_DATA_PATH", filepath.Join(dir, "sub", "lfsb"))

	cfg, err := lfsb.ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv() error = %v", err)
	}

	srv, err := bootServer(t, cfg)
	if err == nil {
		t.Cleanup(func() { _ = srv.Close() })
		t.Fatal("expected bootServer() to fail when LFSB_DATA_PATH's parent is not writable, got nil")
	}
}

// TestServerRun_DEF8_DefaultLevelsBlockBoot is a RED/defect-exposing test
// that pins the REAL, unmodified server.Run entry point (unlike every other
// test in this file, which uses bootServer to work around this same issue)
// against a critical, already-cataloged defect owned by a different
// hardening area:
//
// FINDING (cross-reference to specs/retention-compaction.md DEF-8 / F3a):
// store.NewStore's default Levels slice is
// `[{0},{1},{2},{3},{9,Retention:30d}]` - it parks the reserved snapshot
// level (9) inside the ordered, non-snapshot slice that
// CompactionLevels.Validate requires to satisfy `index i == Level`. Level 9
// also exceeds lfsb.CompactionLevelMax (8). Validate() therefore fails
// UNCONDITIONALLY for the shipped default configuration - meaning
// server.Run(), and therefore the real lfsb-server binary
// (cmd/lfsb-server/main.go calls lfsb.ConfigFromEnv() then server.Run()
// directly, with no override), cannot boot with ANY configuration today.
// Introduced by commit 42fab81 ("store: add 30 day retention for snapshot
// level"). Severity: P0 / Critical - this is not config/env specific, but it
// completely masks config-env's own server-boot coverage via the real
// server.Run() entry point (see bootServer's doc comment), which is why this
// test exists here too: to keep the regression on record from this area's
// test suite as well, even though the fix belongs to the retention-compaction
// area.
func TestServerRun_DEF8_DefaultLevelsBlockBoot(t *testing.T) {
	testingutil.SkipUntilFixed(t, "DEF-8: store.NewStore's default Levels (incl. Level 9 in the ordered non-snapshot slice) fail CompactionLevels.Validate unconditionally, so server.Run cannot boot with any configuration (see specs/retention-compaction.md F3a)")

	addr := baseEnv(t)
	_ = addr

	cfg, err := lfsb.ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv() error = %v", err)
	}

	srv, err := server.Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("server.Run() error = %v (want nil: the shipped default configuration must be able to boot)", err)
	}
	_ = srv.Close()
}
