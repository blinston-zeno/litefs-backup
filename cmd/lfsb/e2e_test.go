package main_test

import (
	"bytes"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stephen/litefs-backup/internal/testingutil"
)

// binPath is the path to the freshly-built lfsb binary, set up once in
// TestMain. Only built when not running with -short, since Layer C is the
// only layer that pays the ~5-10s go-build subprocess cost.
var binPath string

func TestMain(m *testing.M) {
	flag.Parse()

	if testing.Short() {
		os.Exit(m.Run())
	}

	dir, err := os.MkdirTemp("", "lfsb-e2e-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	binPath = filepath.Join(dir, "lfsb")
	cmd := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := cmd.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build lfsb binary failed: %s\n%s\n", err, out)
		os.Exit(1)
	}

	os.Exit(m.Run())
}

// scrubbedEnv returns the current process environment with any
// LFSB_CLUSTER/LFSB_ENDPOINT stripped, plus the given extra "KEY=VALUE"
// pairs appended.
func scrubbedEnv(extra []string) []string {
	base := os.Environ()
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		if strings.HasPrefix(kv, "LFSB_CLUSTER=") || strings.HasPrefix(kv, "LFSB_ENDPOINT=") {
			continue
		}
		out = append(out, kv)
	}
	return append(out, extra...)
}

// runBin runs the built lfsb binary as a subprocess with the given
// environment (scrubbed of LFSB_CLUSTER/LFSB_ENDPOINT, plus env appended)
// and args, capturing stdout/stderr and the process exit code.
func runBin(t *testing.T, env []string, args ...string) (stdout, stderr string, exitCode int) {
	t.Helper()

	cmd := exec.Command(binPath, args...)
	cmd.Env = scrubbedEnv(env)

	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf

	err := cmd.Run()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			exitCode = ee.ExitCode()
		} else {
			t.Fatalf("failed to run lfsb binary: %s", err)
		}
	}

	return outBuf.String(), errBuf.String(), exitCode
}

func TestRootEnv(t *testing.T) {
	if testing.Short() {
		t.Skip("subprocess e2e test skipped in -short mode")
	}

	t.Run("endpoint_and_cluster_from_env", func(t *testing.T) {
		var gotAuth, gotPath string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			gotPath = r.URL.Path
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("{}"))
		}))
		defer srv.Close()

		stdout, stderr, code := runBin(t, []string{"LFSB_CLUSTER=envcluster", "LFSB_ENDPOINT=" + srv.URL}, "list")
		if code != 0 {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
		if gotAuth != "cluster envcluster" {
			t.Errorf("Authorization = %q, want %q", gotAuth, "cluster envcluster")
		}
		if gotPath != "/pos" {
			t.Errorf("path = %q, want /pos", gotPath)
		}
	})

	t.Run("flag_overrides_env", func(t *testing.T) {
		var aHits int
		srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits++
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("{}"))
		}))
		defer srvA.Close()

		var bHits int
		var gotAuthB string
		srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bHits++
			gotAuthB = r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("{}"))
		}))
		defer srvB.Close()

		stdout, stderr, code := runBin(t,
			[]string{"LFSB_ENDPOINT=" + srvA.URL, "LFSB_CLUSTER=envc"},
			"list", "-e", srvB.URL, "-c", "flagc")
		if code != 0 {
			t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
		if aHits != 0 {
			t.Errorf("server A (env endpoint) received %d requests, want 0", aHits)
		}
		if bHits == 0 {
			t.Errorf("server B (flag endpoint) received no requests")
		}
		if gotAuthB != "cluster flagc" {
			t.Errorf("Authorization to B = %q, want %q", gotAuthB, "cluster flagc")
		}
	})

	t.Run("missing_cluster_exit_code", func(t *testing.T) {
		_, stderr, code := runBin(t, nil, "list")
		if code != 1 {
			t.Errorf("exit = %d, want 1", code)
		}
		if !strings.Contains(stderr, "Error: cluster must be specified") {
			t.Errorf("stderr = %q, want it to contain %q", stderr, "Error: cluster must be specified")
		}
	})
}

func TestRootCompletionWorksWithoutCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("subprocess e2e test skipped in -short mode")
	}
	testingutil.SkipUntilFixed(t, "B5: rootCmd.PersistentPreRunE blocks completion/help subcommands without --cluster")

	stdout, stderr, code := runBin(t, nil, "completion", "bash")
	if code != 0 {
		t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if !strings.HasPrefix(stdout, "# bash completion") {
		t.Errorf("stdout does not start with '# bash completion': %q", stdout)
	}
}

func TestRootBareInvocationShowsHelp(t *testing.T) {
	if testing.Short() {
		t.Skip("subprocess e2e test skipped in -short mode")
	}

	stdout, stderr, code := runBin(t, nil)
	if code != 0 {
		t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "lfsb is a cli for administrating a lfsb-server instance.") {
		t.Errorf("stdout missing long description: %q", stdout)
	}
	if !strings.Contains(stdout, "Usage:") {
		t.Errorf("stdout missing 'Usage:': %q", stdout)
	}
}

func TestExitCodes(t *testing.T) {
	if testing.Short() {
		t.Skip("subprocess e2e test skipped in -short mode")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
	}))
	defer srv.Close()

	tests := []struct {
		name       string
		env        []string
		args       []string
		wantExit   int
		wantStderr string
	}{
		{"mock_env_list", []string{"LFSB_CLUSTER=envcluster", "LFSB_ENDPOINT=" + srv.URL}, []string{"list"}, 0, ""},
		{"no_cluster", nil, []string{"list"}, 1, "Error: cluster must be specified"},
		{"closed_port", nil, []string{"list", "-c", "x", "-e", "http://127.0.0.1:1"}, 1, "connection refused"},
		{"restore_missing_flags", nil, []string{"restore", "mydb", "-c", "x", "-e", srv.URL}, 1, "must specify one of"},
		{"help", nil, []string{"--help"}, 0, ""},
		{"unknown_command", nil, []string{"frobnicate"}, 1, "unknown command"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, stderr, code := runBin(t, tc.env, tc.args...)
			if code != tc.wantExit {
				t.Errorf("exit = %d, want %d (stderr=%q)", code, tc.wantExit, stderr)
			}
			if tc.wantStderr != "" && !strings.Contains(stderr, tc.wantStderr) {
				t.Errorf("stderr = %q, want it to contain %q", stderr, tc.wantStderr)
			}
		})
	}
}
