package s3_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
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

// newS3Store mirrors store/testutil_test.go's newStore/newOpenStore (which
// are private to package store_test) but wired to a real S3 StorageClient.
func newS3Store(tb testing.TB, client store.StorageClient) *store.Store {
	tb.Helper()

	s := store.NewStore(&lfsb.Config{Path: tb.TempDir()})
	s.CompactionEnabled = false
	s.RemoteClient = client
	// Non-zero retention on L1-L3 (matching production defaults) so that a
	// higher-level compaction (e.g. L2->L3) doesn't immediately delete the
	// lower-level boundary files these tests restore against. Only L0's
	// retention is overridden per-test to force the local-vs-remote fallback.
	s.Levels = []*store.CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: 1 * time.Minute, Retention: 1 * time.Hour},
		{Level: 2, Interval: 10 * time.Minute, Retention: 30 * 24 * time.Hour},
		{Level: 3, Interval: 20 * time.Minute, Retention: 30 * 24 * time.Hour},
	}
	if err := s.Open(context.Background()); err != nil {
		tb.Fatal(err)
	}
	return s
}

func compactUpToLevel(tb testing.TB, s *store.Store, cluster, database string, level int) {
	tb.Helper()
	for lvl := 1; lvl <= level; lvl++ {
		s.WithTestTx(tb, func(tx *sql.Tx) {
			if _, err := s.CompactDBToLevel(context.Background(), tx, cluster, database, lvl); err != nil && lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
				tb.Fatal(err)
			}
		})
	}
}

// historyPusher chains testingutil.SQLiteVersion states onto a store as
// contiguous LTX writes (mirrors store_test's helper of the same purpose,
// duplicated here since it's private to that package).
type historyPusher struct {
	tb                testing.TB
	s                 *store.Store
	cluster, database string
	pageSize          uint32

	pos  ltx.Pos
	prev []byte
}

func newHistoryPusher(tb testing.TB, s *store.Store, cluster, database string, pageSize uint32) *historyPusher {
	tb.Helper()
	return &historyPusher{tb: tb, s: s, cluster: cluster, database: database, pageSize: pageSize}
}

func (p *historyPusher) push(ctx context.Context, v testingutil.SQLiteVersion, ts time.Time) ltx.Pos {
	p.tb.Helper()

	r, wantPos := testingutil.PageDiffLTX(p.tb, p.prev, v.Bytes, p.pageSize, p.pos, ts)
	gotPos, err := p.s.WriteTx(ctx, p.cluster, p.database, r, nil)
	if err != nil {
		p.tb.Fatalf("push sqlite history version: %v", err)
	}
	if gotPos != wantPos {
		p.tb.Fatalf("push sqlite history version: pos mismatch, got %s, want %s", gotPos, wantPos)
	}

	p.pos = gotPos
	p.prev = v.Bytes
	return gotPos
}

// 4.1 — the actual production restore path (CalcSnapshotPlan +
// NewCompactorFromPaths reading from S3) produces a byte-correct,
// integrity-clean database.
func TestS3Restore_RemoteSnapshotPlan(t *testing.T) {
	client := newOpenStorageClient(t)
	s := newS3Store(t, client)
	s.Levels[0].Retention = 1 * time.Millisecond
	ctx := context.Background()

	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 40)
	pusher := newHistoryPusher(t, s, "cl", "db", 4096)

	var txidOfV2 ltx.TXID
	pusher.push(ctx, versions[0], ts0)
	txidOfV2 = pusher.push(ctx, versions[1], ts0.Add(10*time.Minute)).TXID
	compactUpToLevel(t, s, "cl", "db", 2)

	pusher.push(ctx, versions[2], ts0.Add(20*time.Minute))
	pusher.push(ctx, versions[3], ts0.Add(30*time.Minute))
	time.Sleep(2 * time.Millisecond)
	compactUpToLevel(t, s, "cl", "db", 3)
	s.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := s.CompactDBToLevel(ctx, tx, "cl", "db", lfsb.CompactionLevelSnapshot); err != nil {
			t.Fatal(err)
		}
	})

	// Precondition: v2 is no longer resolvable from local sqlite.
	if err := s.WriteLocalSnapshotTo(ctx, "cl", "db", txidOfV2, io.Discard); lfsb.ErrorCode(err) != "ENOTXID" {
		t.Fatalf("expected ENOTXID precondition, got %v", err)
	}

	newTX, err := s.RestoreToTx(ctx, "cl", "db", txidOfV2)
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX, &buf); err != nil {
		t.Fatal(err)
	}
	testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[1].Rows)
	if !bytes.Equal(buf.Bytes(), versions[1].Bytes) {
		t.Fatal("restored bytes do not match version 2")
	}

	// Metadata rode as S3 object metadata (x-amz-meta-*), not re-derived.
	paths, err := store.CalcSnapshotPlan(ctx, client, "cl", "db", txidOfV2)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatal("expected a non-empty snapshot plan")
	}
	for _, p := range paths {
		md, err := client.Metadata(ctx, p)
		if err != nil {
			t.Fatalf("metadata(%s): %v", p, err)
		}
		if md.PageSize == 0 || md.Timestamp.IsZero() || md.PostApplyChecksum == 0 {
			t.Fatalf("expected non-zero metadata for path %s, got %#v", p, md)
		}
	}
}

// 4.2 — timestamp lookup depends on Metadata() per path, verified against S3
// metadata encoding/decoding.
func TestS3Restore_ByTimestamp(t *testing.T) {
	client := newOpenStorageClient(t)
	s := newS3Store(t, client)
	s.Levels[0].Retention = 1 * time.Millisecond
	ctx := context.Background()

	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 41)
	pusher := newHistoryPusher(t, s, "cl", "db", 4096)

	pusher.push(ctx, versions[0], ts0)
	pusher.push(ctx, versions[1], ts0.Add(10*time.Minute))
	compactUpToLevel(t, s, "cl", "db", 2)

	pusher.push(ctx, versions[2], ts0.Add(20*time.Minute))
	pusher.push(ctx, versions[3], ts0.Add(30*time.Minute))
	time.Sleep(2 * time.Millisecond)
	compactUpToLevel(t, s, "cl", "db", 2)

	// Requested timestamp lands between v2 (10m) and v3 (20m) -> resolves to v2.
	txid, err := s.FindTXIDByTimestamp(ctx, "cl", "db", ts0.Add(15*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if want, got := ltx.TXID(2), txid; want != got {
		t.Fatalf("txid=%s, want %s", got, want)
	}

	newTX, err := s.RestoreToTx(ctx, "cl", "db", txid)
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX, &buf); err != nil {
		t.Fatal(err)
	}
	testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[1].Rows)
	if !bytes.Equal(buf.Bytes(), versions[1].Bytes) {
		t.Fatal("restored bytes do not match version 2")
	}
}

// 4.3 — full-stack: HTTP upload -> HTTP writes -> compaction -> HTTP restore
// -> HTTP snapshot(format=sqlite) -> integrity, all over MinIO.
func TestS3Restore_ServerEndToEnd(t *testing.T) {
	client := newOpenStorageClient(t)
	s := newS3Store(t, client)
	ctx := context.Background()

	cfg := &lfsb.Config{Path: filepath.Join(t.TempDir(), "server-data"), Address: "127.0.0.1:0"}
	srv := server.NewServer(cfg, s)
	if err := srv.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
	})
	baseURL := url.URL{Scheme: "http", Host: srv.Addr().String()}
	httpClient := testingutil.NewClientForCluster(t, baseURL, "e2e")

	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	versions := testingutil.MakeSQLiteHistory(t, 4096, 3, 42)

	// v1 via HTTP upload.
	if _, err := httpClient.Upload(ctx, "db", bytes.NewReader(versions[0].Bytes)); err != nil {
		t.Fatal(err)
	}

	// v2, v3 via HTTP diffs, chained from the actual post-upload store pos.
	// Compact per-version (to L2) so each txid gets its own remote boundary
	// file, rather than merging v1-v3 into a single compacted range.
	db, err := s.FindDBByName(ctx, "e2e", "db")
	if err != nil {
		t.Fatal(err)
	}
	pos := db.Pos()
	compactUpToLevel(t, s, "e2e", "db", 2)

	r2, pos2 := testingutil.PageDiffLTX(t, versions[0].Bytes, versions[1].Bytes, 4096, pos, ts0.Add(10*time.Minute))
	if err := httpClient.WriteTx(ctx, "db", r2); err != nil {
		t.Fatal(err)
	}
	compactUpToLevel(t, s, "e2e", "db", 2)

	// Force remote for v2: purge local L0 rows once v3 lands.
	s.Levels[0].Retention = 1 * time.Millisecond
	r3, _ := testingutil.PageDiffLTX(t, versions[1].Bytes, versions[2].Bytes, 4096, pos2, ts0.Add(20*time.Minute))
	if err := httpClient.WriteTx(ctx, "db", r3); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	compactUpToLevel(t, s, "e2e", "db", 2)

	txidOfV2 := pos2.TXID

	checkTXID, _, err := httpClient.RestoreCheck(ctx, "db", url.Values{"txid": {txidOfV2.String()}})
	if err != nil {
		t.Fatal(err)
	}
	if checkTXID != txidOfV2 {
		t.Fatalf("restore/check txid=%s, want %s", checkTXID, txidOfV2)
	}

	posBefore, err := httpClient.PosMap(ctx)
	if err != nil {
		t.Fatal(err)
	}

	newTX, err := httpClient.Restore(ctx, "db", url.Values{"txid": {txidOfV2.String()}})
	if err != nil {
		t.Fatal(err)
	}
	if want, got := posBefore["db"].TXID+1, newTX; want != got {
		t.Fatalf("restore txid=%s, want %s", got, want)
	}

	resp, err := httpClient.Snapshot(ctx, "db", "sqlite")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	snapBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	testingutil.RequireSQLiteEqual(t, snapBytes, versions[1].Rows)

	posAfter, err := httpClient.PosMap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want, got := newTX, posAfter["db"].TXID; want != got {
		t.Fatalf("pos txid=%s, want %s", got, want)
	}

	infoResp, err := httpClient.Info(ctx, "db", true)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = infoResp.Body.Close() }()
	var info struct {
		RestorablePaths []struct {
			PostApplyChecksum string `json:"postApplyChecksum"`
		} `json:"restorablePaths"`
	}
	if err := json.NewDecoder(infoResp.Body).Decode(&info); err != nil {
		t.Fatal(err)
	}
	wantChecksum := pos2.PostApplyChecksum.String()
	var found bool
	for _, p := range info.RestorablePaths {
		if p.PostApplyChecksum == wantChecksum {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected a restorable path with checksum %s, got %#v", wantChecksum, info.RestorablePaths)
	}
}
