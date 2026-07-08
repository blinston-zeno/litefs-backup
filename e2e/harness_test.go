//go:build e2e

// Package e2e implements the "API-level" end-to-end proof for litefs-backup
// described in specs/e2e-fuse.md: real lfsb-server + lfsb CLI/client binaries,
// driven over HTTP, against a real S3-compatible store (MinIO, see
// docker/docker-compose.test.yml). No FUSE and no litefs binary are needed
// here -- that's covered separately by scripts/e2e-fuse.sh + docker/docker-compose.e2e.yml
// (see README "E2E" section), which drives the real litefs primary.
//
// Run (from the worktree, inside the docker-compose.test.yml "runner"
// container so MinIO is reachable at $AWS_ENDPOINT_URL_S3):
//
//	LFSB_E2E=1 go test -tags e2e ./e2e/... -v -count=1 -timeout 20m
//
// Plain `go test ./...` (no -tags e2e) never compiles this package, so the
// default suite stays green without MinIO/FUSE/any of this infra.
package e2e

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	lfsbclient "github.com/stephen/litefs-backup/cmd/lfsb/cmd/client"
)

var (
	binOnce    sync.Once
	binDir     string
	lfsbServerBin string
	lfsbCLIBin string
	binErr     error
)

// TestMain gates the entire package on LFSB_E2E=1 so a plain `go test ./...`
// (no build tag, no env var) never even attempts to reach MinIO.
func TestMain(m *testing.M) {
	if os.Getenv("LFSB_E2E") != "1" {
		fmt.Println("e2e: skipping (set LFSB_E2E=1 to run against a live MinIO/lfsb-server stack)")
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// buildBinaries builds lfsb-server + lfsb once per test process (go build's
// own cache makes repeat `go test` runs fast).
func buildBinaries(t testing.TB) (serverBin, cliBin string) {
	t.Helper()
	binOnce.Do(func() {
		binDir, binErr = os.MkdirTemp("", "lfsb-e2e-bin-*")
		if binErr != nil {
			return
		}
		root := repoRoot(t)
		lfsbServerBin = filepath.Join(binDir, "lfsb-server")
		lfsbCLIBin = filepath.Join(binDir, "lfsb")
		for _, b := range []struct{ pkg, out string }{
			{"./cmd/lfsb-server", lfsbServerBin},
			{"./cmd/lfsb", lfsbCLIBin},
		} {
			cmd := exec.Command("go", "build", "-o", b.out, b.pkg)
			cmd.Dir = root
			cmd.Env = os.Environ()
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err := cmd.Run(); err != nil {
				binErr = fmt.Errorf("go build %s: %w\n%s", b.pkg, err, stderr.String())
				return
			}
		}
	})
	if binErr != nil {
		t.Fatalf("build binaries: %s", binErr)
	}
	return lfsbServerBin, lfsbCLIBin
}

// repoRoot finds the module root (directory containing go.mod) starting from
// the test's working directory (which go test sets to the package dir).
func repoRoot(t testing.TB) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not find go.mod above %s", dir)
		}
		dir = parent
	}
}

func freePort(t testing.TB) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

// clusterName derives a short, isWord-safe, per-test cluster name so cases
// (and repeat runs) never collide on the same bucket.
func clusterName(t testing.TB) string {
	t.Helper()
	s := strings.ToLower(t.Name())
	s = strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			return r
		default:
			return '-'
		}
	}, s)
	s = "e2e-" + s
	if len(s) > 32 {
		s = s[:32]
	}
	return strings.Trim(s, "-")
}

// lfsbProc is a running lfsb-server subprocess.
type lfsbProc struct {
	t       testing.TB
	cmd     *exec.Cmd
	addr    string
	dataDir string
	logs    *bytes.Buffer
}

// startLFSB spawns a real lfsb-server binary against the MinIO instance
// described by the ambient AWS_ENDPOINT_URL_S3 / credential env (inherited
// from the calling process -- see docker-compose.test.yml).
func startLFSB(t testing.TB) *lfsbProc {
	t.Helper()
	serverBin, _ := buildBinaries(t)

	dataDir := t.TempDir()
	port := freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)

	bucket := os.Getenv("LFSB_E2E_BUCKET")
	if bucket == "" {
		bucket = "lfsb-e2e"
	}

	cmd := exec.Command(serverBin)
	cmd.Env = append(os.Environ(),
		"LFSB_DATA_PATH="+dataDir,
		"LFSB_BIND="+addr,
		"BUCKET_NAME="+bucket,
	)
	logs := &bytes.Buffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Start(); err != nil {
		t.Fatalf("start lfsb-server: %s", err)
	}

	p := &lfsbProc{t: t, cmd: cmd, addr: addr, dataDir: dataDir, logs: logs}

	if !waitTCP(addr, 15*time.Second) {
		p.Kill()
		t.Fatalf("lfsb-server did not start listening on %s within 15s; logs:\n%s", addr, logs.String())
	}

	t.Cleanup(p.Kill)

	return p
}

func (p *lfsbProc) Kill() {
	if p.cmd.Process == nil {
		return
	}
	_ = p.cmd.Process.Kill()
	_ = p.cmd.Wait()
}

func waitTCP(addr string, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 250*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return true
		}
		time.Sleep(150 * time.Millisecond)
	}
	return false
}

// apiClient returns a cmd/lfsb/cmd/client.Client (the same client the lfsb
// CLI itself uses) authenticated for the given cluster.
func apiClient(lfsb *lfsbProc, cluster string) *lfsbclient.Client {
	return &lfsbclient.Client{
		URL:   "http://" + lfsb.addr,
		Token: "cluster " + cluster,
	}
}

// runCLI execs the real `lfsb` binary (covers cmd/lfsb/cmd/*.go directly,
// including flag parsing / table rendering, not just the client package).
func runCLI(t testing.TB, lfsb *lfsbProc, cluster string, args ...string) (string, error) {
	t.Helper()
	_, cliBin := buildBinaries(t)
	full := append([]string{"-e", "http://" + lfsb.addr, "-c", cluster}, args...)
	cmd := exec.Command(cliBin, full...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	return out.String(), err
}

// makeSQLiteDB builds a real on-disk SQLite database with a single table `t`
// containing the given (id, v) rows, at page_size 4096. Used to drive the
// server's real import/export/restore paths with inspectable, named content
// (rather than opaque random LTX page blobs).
func makeSQLiteDB(t testing.TB, path string, rows []rowSpec) {
	t.Helper()
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	for _, stmt := range []string{
		`PRAGMA page_size = 4096`,
		`VACUUM`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("exec %q: %s", stmt, err)
		}
	}
	for _, r := range rows {
		if _, err := db.Exec(`INSERT INTO t (id, v) VALUES (?, ?)`, r.ID, r.V); err != nil {
			t.Fatalf("insert row: %s", err)
		}
	}
}

type rowSpec struct {
	ID int
	V  string
}

// readSQLiteRows opens path read-only-ish and returns all (id, v) rows
// ordered by id, plus the PRAGMA integrity_check result.
func readSQLiteRows(t testing.TB, path string) (rows []rowSpec, integrityOK bool) {
	t.Helper()
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	rs, err := db.Query(`SELECT id, v FROM t ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rs.Close() }()
	for rs.Next() {
		var r rowSpec
		if err := rs.Scan(&r.ID, &r.V); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, r)
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}

	var result string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&result); err != nil {
		t.Fatal(err)
	}
	return rows, result == "ok"
}

// waitForRestorablePath polls GET /db/info (via Info) until a restorable
// (L2+) path covering minTXID appears, or the deadline passes. Returns the
// elapsed wait -- this is the measured PITR RPO/lag the task asks to record.
func waitForRestorablePath(t testing.TB, c *lfsbclient.Client, db string, minTXIDHex string, d time.Duration) (elapsed time.Duration, found bool) {
	t.Helper()
	start := time.Now()
	deadline := start.Add(d)
	for time.Now().Before(deadline) {
		info, err := c.Info(context.Background(), db, true)
		if err == nil {
			for _, p := range info.RestorablePaths {
				if p.MaxTXID >= minTXIDHex {
					return time.Since(start), true
				}
			}
		}
		time.Sleep(2 * time.Second)
	}
	return time.Since(start), false
}
