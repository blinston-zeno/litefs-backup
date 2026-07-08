// These tests encode the *intended* contract. Failures are known defects
// D1–D3 in specs/restore-correctness.md — fix the production code, don't
// weaken the tests.
package store_test

import (
	"bytes"
	"context"
	"io"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/server"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// newDefectTestServer is a minimal inline duplicate of server_test's
// newTestServer harness (which is private to package server_test and
// therefore not importable here).
func newDefectTestServer(tb testing.TB, client store.StorageClient) (url.URL, *store.Store) {
	tb.Helper()

	cfg := &lfsb.Config{Path: filepath.Join(tb.TempDir(), "data"), Address: "127.0.0.1:0"}
	s := store.NewStore(cfg)
	s.CompactionEnabled = false
	s.RemoteClient = client
	s.Levels = []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: 1 * time.Minute},
		{Level: 2, Interval: 10 * time.Minute},
		{Level: 3, Interval: 20 * time.Minute},
	}
	if err := s.Open(context.Background()); err != nil {
		tb.Fatal(err)
	}

	srv := server.NewServer(cfg, s)
	if err := srv.Open(); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := srv.Close(); err != nil {
			tb.Errorf("close server: %v", err)
		}
	})

	return url.URL{Scheme: "http", Host: srv.Addr().String()}, s
}

// buildMidRangeTxidTopology reproduces the D1 topology: L1 files [1-4] and
// [5-8] with a real-SQLite history, txid 6 falling strictly between the two
// boundaries, and local L0 rows purged for the mid-range txid.
func buildMidRangeTxidTopology(t *testing.T, s *store.Store, seed int64) []testingutil.SQLiteVersion {
	t.Helper()
	ctx := context.Background()

	s.Levels[0].Retention = 1 * time.Millisecond

	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	versions := testingutil.MakeSQLiteHistory(t, 4096, 8, seed)
	pusher := newHistoryPusher(t, s, "cl", "db", 4096)

	for i := 0; i < 4; i++ {
		pusher.push(ctx, versions[i], ts0.Add(time.Duration(i)*10*time.Minute))
	}
	time.Sleep(2 * time.Millisecond)
	compactUpToLevel(t, s, "cl", "db", 1)

	for i := 4; i < 8; i++ {
		pusher.push(ctx, versions[i], ts0.Add(time.Duration(i)*10*time.Minute))
	}
	time.Sleep(2 * time.Millisecond)
	compactUpToLevel(t, s, "cl", "db", 1)

	// Preconditions.
	if err := s.WriteLocalSnapshotTo(ctx, "cl", "db", 6, io.Discard); lfsb.ErrorCode(err) != "ENOTXID" {
		t.Fatalf("precondition failed: expected ENOTXID for local snapshot at txid 6, got %v", err)
	}
	paths, err := store.FindStoragePaths(ctx, s.RemoteClient, "cl", "db", 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 2 ||
		paths[0].MinTXID != 1 || paths[0].MaxTXID != 4 ||
		paths[1].MinTXID != 5 || paths[1].MaxTXID != 8 {
		t.Fatalf("precondition failed: unexpected L1 topology: %#v", paths)
	}

	return versions
}

// 6.1 — D1: RestoreToTx silently restores an earlier state when the
// requested txid is not a file boundary at any remote level.
func TestRestoreDefect_MidRangeTxidSilentlyRestoresEarlierState(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D1: RestoreToTx(txid=6) silently restores state@4 and reports success, "+
		"when txid 6 falls strictly between remote L1 boundaries [1-4] and [5-8]")

	s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
	versions := buildMidRangeTxidTopology(t, s, 20)
	ctx := context.Background()

	newTX, err := s.RestoreToTx(ctx, "cl", "db", 6)
	if err == nil {
		var buf bytes.Buffer
		if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX, &buf); err != nil {
			t.Fatal(err)
		}
		// Intended contract: restoring "successfully" to txid 6 must produce
		// version 6's state, not an earlier one.
		testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[5].Rows)
	} else if lfsb.ErrorCode(err) != "ENOTXID" {
		t.Fatalf("unexpected error: %v", err)
	}
}

// 6.2 — D1/D3: GET /db/restore/check must not report success for a
// nonexistent restore point, nor lie about which txid it actually approved.
func TestRestoreDefect_RestoreCheckMidRangeTxid(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D1/D3: GET /db/restore/check?txid=6 200s with txID=6 in the mid-range-txid "+
		"topology, advertising a restore point that doesn't exist")

	dir := t.TempDir()
	remote := NewFileStorageClient(filepath.Join(dir, "remote"))
	baseURL, s := newDefectTestServer(t, remote)
	buildMidRangeTxidTopology(t, s, 21)

	client := testingutil.NewClientForCluster(t, baseURL, "cl")
	ctx := context.Background()

	txid, _, err := client.RestoreCheck(ctx, "db", url.Values{"txid": {"0000000000000006"}})
	if err != nil {
		if lfsb.ErrorCode(err) != "ENOTXID" {
			t.Fatalf("unexpected error: %v", err)
		}
		return // acceptable: rejects the non-existent restore point outright
	}
	if want, got := ltx.TXID(4), txid; want != got {
		t.Fatalf("restore/check approved txid=%s for a mid-range request; if it 200s it must at least "+
			"report the actually-restorable boundary (%s), not the requested one", txid, want)
	}
}

// 6.3 — D2: dry-run (GET /db/restore/check) and the real restore (POST
// /db/restore) must agree for a txid ahead of the current pos.
func TestRestoreDefect_RestoreCheckTxidAheadOfPos(t *testing.T) {
	testingutil.SkipUntilFixed(t, "D2: GET /db/restore/check approves (200) a txid ahead of pos.TXID, "+
		"while POST /db/restore correctly rejects the same txid with 404 ENOTXID")

	dir := t.TempDir()
	remote := NewFileStorageClient(filepath.Join(dir, "remote"))
	baseURL, s := newDefectTestServer(t, remote)
	ctx := context.Background()

	versions := testingutil.MakeSQLiteHistory(t, 4096, 3, 22)
	pusher := newHistoryPusher(t, s, "cl", "db", 4096)
	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	for i, v := range versions {
		pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
	}
	compactUpToLevel(t, s, "cl", "db", 1)

	client := testingutil.NewClientForCluster(t, baseURL, "cl")

	_, restoreErr := client.Restore(ctx, "db", url.Values{"txid": {"0000000000000064"}})
	if restoreErr == nil || lfsb.ErrorCode(restoreErr) != "ENOTXID" {
		t.Fatalf("expected restore to fail with ENOTXID, got %v", restoreErr)
	}

	_, _, checkErr := client.RestoreCheck(ctx, "db", url.Values{"txid": {"0000000000000064"}})
	if checkErr == nil || lfsb.ErrorCode(checkErr) != "ENOTXID" {
		t.Fatalf("expected restore/check to fail with ENOTXID to agree with the real restore, got %v", checkErr)
	}
}
