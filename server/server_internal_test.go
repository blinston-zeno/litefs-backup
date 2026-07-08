package server

import (
	"context"
	"errors"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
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

// TestHWMHeaderValue pins the G-16 fix: a successful POST /db/tx commit's
// Litefs-Hwm response header must never be dropped just because the
// second, purely informational post-commit lookup (done only to report the
// db's HWM) failed. Falling through to a 500 with no header would make
// LiteFS's WriteTx client treat an already-durable write as failed and
// re-send it, which then 409s as EPOSMISMATCH since the backup is already
// ahead of the resent tx.
func TestHWMHeaderValue(t *testing.T) {
	pos := ltx.Pos{TXID: 42}

	t.Run("LookupSucceeds_UsesDBHWM", func(t *testing.T) {
		db := &store.DB{HWM: 7}
		if got, want := hwmHeaderValue(pos, db, nil), ltx.TXID(7).String(); got != want {
			t.Fatalf("hwmHeaderValue=%q, want %q", got, want)
		}
	})

	t.Run("LookupFails_FallsBackToWritePosition", func(t *testing.T) {
		lookupErr := errors.New("boom")
		if got, want := hwmHeaderValue(pos, nil, lookupErr), ltx.TXID(42).String(); got != want {
			t.Fatalf("hwmHeaderValue=%q, want %q (falls back to the write's own position, not empty/panic on nil db)", got, want)
		}
	})
}
