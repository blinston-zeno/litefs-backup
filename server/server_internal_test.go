package server

import (
	"context"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
)

// TestOpen_ServerTimeouts pins the Slowloris-hardening fix: the *http.Server
// built by Open() sets ReadHeaderTimeout (bounds how long a client may take
// to send request headers - the actual Slowloris defense) and IdleTimeout
// (bounds how long an idle keep-alive connection may be held open), but
// deliberately leaves ReadTimeout/WriteTimeout unset (zero == no limit) since
// both would bound the full request/response body lifecycle and this server
// streams multi-GB snapshot downloads and database uploads that can
// legitimately run long.
//
// This lives in an internal (package server, not server_test) test file
// specifically to reach the unexported Server.server field - it's the only
// way to assert on the *http.Server's configuration directly rather than via
// a slow, timing-based integration test.
func TestOpen_ServerTimeouts(t *testing.T) {
	config := &lfsb.Config{Path: t.TempDir(), Address: "127.0.0.1:0"}
	st := store.NewStore(config)
	st.CompactionEnabled = false
	st.RemoteClient = testingutil.NewFileStorageClient(t.TempDir())
	st.Levels = []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: 1 * time.Minute},
	}
	if err := st.Open(context.Background()); err != nil {
		t.Fatal(err)
	}

	s := NewServer(config, st)
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	if s.server == nil {
		t.Fatal("expected http.Server to be set after Open()")
	}
	if got, want := s.server.ReadHeaderTimeout, 10*time.Second; got != want {
		t.Fatalf("ReadHeaderTimeout=%s, want %s", got, want)
	}
	if got, want := s.server.IdleTimeout, 120*time.Second; got != want {
		t.Fatalf("IdleTimeout=%s, want %s", got, want)
	}
	// ReadTimeout/WriteTimeout must stay zero (unlimited) - a nonzero value
	// here would truncate a legitimate multi-GB upload/download partway
	// through.
	if got := s.server.ReadTimeout; got != 0 {
		t.Fatalf("ReadTimeout=%s, want 0 (unlimited, streaming large bodies)", got)
	}
	if got := s.server.WriteTimeout; got != 0 {
		t.Fatalf("WriteTimeout=%s, want 0 (unlimited, streaming large bodies)", got)
	}
}
