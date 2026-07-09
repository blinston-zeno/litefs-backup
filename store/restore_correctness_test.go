package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// historyPusher pushes a series of testingutil.SQLiteVersion states onto a
// store as a chain of contiguous LTX writes (a snapshot for the first
// version, page diffs thereafter), tracking the running ltx.Pos so each
// subsequent diff is built against the correct PreApplyChecksum/MinTXID.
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

// push writes the next version in the chain and returns the resulting pos.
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

// assertSnapshotCommit writes a snapshot at txID and asserts the decoded LTX
// header's Commit field equals wantCommit (pages).
func assertSnapshotCommit(tb testing.TB, ctx context.Context, s *store.Store, cluster, database string, txID ltx.TXID, wantCommit uint32) {
	tb.Helper()

	var buf bytes.Buffer
	if err := s.WriteSnapshotTo(ctx, cluster, database, txID, &buf); err != nil {
		tb.Fatalf("write snapshot: %v", err)
	}

	dec := ltx.NewDecoder(bytes.NewReader(buf.Bytes()))
	if err := dec.DecodeHeader(); err != nil {
		tb.Fatalf("decode header: %v", err)
	}
	if got := dec.Header().Commit; got != wantCommit {
		tb.Fatalf("commit=%d, want %d", got, wantCommit)
	}
}

// ---------------------------------------------------------------------------
// G1 — Store-level PITR fidelity with real SQLite (FileStorageClient)
// ---------------------------------------------------------------------------

func TestRestoreCorrectness_RealSQLite(t *testing.T) {
	t.Run("RestoreToEachVersion_Local", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"), func(s *store.Store) {
			s.Now = func() time.Time { return ts0 }
		})
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 6, 1)
		positions := make([]ltx.Pos, len(versions))
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		for i, v := range versions {
			positions[i] = pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
		}

		for target := 1; target <= 5; target++ {
			target := target
			t.Run(fmt.Sprintf("target=%d", target), func(t *testing.T) {
				before, err := s.FindDBByName(ctx, "cl", "db")
				if err != nil {
					t.Fatal(err)
				}

				newTX, err := s.RestoreToTx(ctx, "cl", "db", ltx.TXID(target))
				if err != nil {
					t.Fatal(err)
				}
				if want, got := before.Pos().TXID+1, newTX; want != got {
					t.Fatalf("newTX=%s, want %s", got, want)
				}

				var buf bytes.Buffer
				if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX, &buf); err != nil {
					t.Fatal(err)
				}

				testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[target-1].Rows)
				if !bytes.Equal(buf.Bytes(), versions[target-1].Bytes) {
					t.Fatalf("restored bytes do not match version %d", target)
				}

				db, err := s.FindDBByName(ctx, "cl", "db")
				if err != nil {
					t.Fatal(err)
				}
				if want, got := positions[target-1].PostApplyChecksum, db.Pos().PostApplyChecksum; want != got {
					t.Fatalf("checksum=%s, want %s", got, want)
				}
			})
		}
	})

	t.Run("RestoreFromRemotePlan", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		s.Levels[0].Retention = 1 * time.Millisecond
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 6, 2)
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)

		var txidOfV3 ltx.TXID
		for i := 0; i < 3; i++ {
			pos := pusher.push(ctx, versions[i], ts0.Add(time.Duration(i)*10*time.Minute))
			if i == 2 {
				txidOfV3 = pos.TXID
			}
		}
		compactUpToLevel(t, s, "cl", "db", 2)

		for i := 3; i < 6; i++ {
			pusher.push(ctx, versions[i], ts0.Add(time.Duration(i)*10*time.Minute))
		}
		time.Sleep(2 * time.Millisecond)
		compactUpToLevel(t, s, "cl", "db", 2)

		// Precondition: local sqlite no longer has v3's txn (purged by retention).
		if err := s.WriteLocalSnapshotTo(ctx, "cl", "db", txidOfV3, io.Discard); lfsb.ErrorCode(err) != "ENOTXID" {
			t.Fatalf("expected ENOTXID precondition, got %v", err)
		}

		newTX, err := s.RestoreToTx(ctx, "cl", "db", txidOfV3)
		if err != nil {
			t.Fatal(err)
		}

		var buf bytes.Buffer
		if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX, &buf); err != nil {
			t.Fatal(err)
		}

		testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[2].Rows)
		if !bytes.Equal(buf.Bytes(), versions[2].Bytes) {
			t.Fatal("restored bytes do not match version 3")
		}
	})

	t.Run("RestoreFromSnapshotPlusLevels", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 5, 3)
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)

		pusher.push(ctx, versions[0], ts0)
		pusher.push(ctx, versions[1], ts0.Add(10*time.Minute))
		compactUpToLevel(t, s, "cl", "db", 3)
		s.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := s.CompactDBToLevel(ctx, tx, "cl", "db", lfsb.CompactionLevelSnapshot); err != nil {
				t.Fatal(err)
			}
		})

		// Set retention only now: earlier L1-L3 files for [1-2] are allowed to
		// linger (no retention was configured while they were created).
		s.Levels[0].Retention = 1 * time.Millisecond

		pusher.push(ctx, versions[2], ts0.Add(20*time.Minute))
		txidOfV4 := pusher.push(ctx, versions[3], ts0.Add(30*time.Minute)).TXID
		time.Sleep(2 * time.Millisecond)
		compactUpToLevel(t, s, "cl", "db", 2)

		pusher.push(ctx, versions[4], ts0.Add(40*time.Minute))
		time.Sleep(2 * time.Millisecond)
		compactUpToLevel(t, s, "cl", "db", 2)

		// Precondition: v4 no longer resolvable locally.
		if err := s.WriteLocalSnapshotTo(ctx, "cl", "db", txidOfV4, io.Discard); lfsb.ErrorCode(err) != "ENOTXID" {
			t.Fatalf("expected ENOTXID precondition, got %v", err)
		}

		paths, err := store.CalcSnapshotPlan(ctx, s.RemoteClient, "cl", "db", txidOfV4)
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) == 0 || paths[0].Level != 9 {
			t.Fatalf("expected plan to start with an L9 snapshot base, got %#v", paths)
		}
		if got := paths[len(paths)-1].MaxTXID; got != txidOfV4 {
			t.Fatalf("plan does not end at target txid: got %s, want %s", got, txidOfV4)
		}
		for i := 1; i < len(paths); i++ {
			if paths[i-1].MaxTXID+1 != paths[i].MinTXID {
				t.Fatalf("plan is not contiguous: %#v", paths)
			}
		}

		newTX, err := s.RestoreToTx(ctx, "cl", "db", txidOfV4)
		if err != nil {
			t.Fatal(err)
		}

		var buf bytes.Buffer
		if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX, &buf); err != nil {
			t.Fatal(err)
		}

		testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[3].Rows)
		if !bytes.Equal(buf.Bytes(), versions[3].Bytes) {
			t.Fatal("restored bytes do not match version 4")
		}
	})

	t.Run("UploadedDatabaseRoundTrip", func(t *testing.T) {
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 3, 4)

		var firstPos ltx.Pos
		for i, v := range versions {
			pos, err := s.StoreDatabase(ctx, "cl", "db", bytes.NewReader(v.Bytes))
			if err != nil {
				t.Fatal(err)
			}
			if want, got := ltx.TXID(i+1), pos.TXID; want != got {
				t.Fatalf("txid=%s, want %s", got, want)
			}
			if i == 0 {
				firstPos = pos
			}
		}

		newTX, err := s.RestoreToTx(ctx, "cl", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(4), newTX; want != got {
			t.Fatalf("newTX=%s, want %s", got, want)
		}

		var buf bytes.Buffer
		if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX, &buf); err != nil {
			t.Fatal(err)
		}
		testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[0].Rows)
		if !bytes.Equal(buf.Bytes(), versions[0].Bytes) {
			t.Fatal("restored bytes do not match version 1")
		}

		db, err := s.FindDBByName(ctx, "cl", "db")
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(4), db.Pos().TXID; want != got {
			t.Fatalf("pos txid=%s, want %s", got, want)
		}
		if want, got := firstPos.PostApplyChecksum, db.Pos().PostApplyChecksum; want != got {
			t.Fatalf("checksum=%s, want %s", got, want)
		}
	})

	t.Run("ShrinkingCommit", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"), func(s *store.Store) {
			s.Now = func() time.Time { return ts0 }
		})
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistoryWith(t, 4096, 3, 5, map[int]func(testing.TB, *sql.DB){
			1: func(tb testing.TB, db *sql.DB) {
				// Grow well beyond a couple of pages so the subsequent
				// shrink (v3) is unambiguously smaller.
				for i := 0; i < 300; i++ {
					if _, err := db.Exec(`INSERT INTO t (v) VALUES (?)`, fmt.Sprintf("bulk-%d", i)); err != nil {
						tb.Fatal(err)
					}
				}
			},
			2: func(tb testing.TB, db *sql.DB) {
				if _, err := db.Exec(`DELETE FROM t`); err != nil {
					tb.Fatal(err)
				}
				if _, err := db.Exec(`VACUUM`); err != nil {
					tb.Fatal(err)
				}
			},
		})
		if len(versions[2].Bytes) >= len(versions[1].Bytes) {
			t.Fatalf("expected version 3 (%d bytes) to be smaller than version 2 (%d bytes)", len(versions[2].Bytes), len(versions[1].Bytes))
		}

		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		for i, v := range versions {
			pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
		}

		// Restore to v2 (the bigger commit) from the post-v3 (smaller) state.
		newTX2, err := s.RestoreToTx(ctx, "cl", "db", 2)
		if err != nil {
			t.Fatal(err)
		}
		var buf2 bytes.Buffer
		if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX2, &buf2); err != nil {
			t.Fatal(err)
		}
		testingutil.RequireSQLiteEqual(t, buf2.Bytes(), versions[1].Rows)
		if !bytes.Equal(buf2.Bytes(), versions[1].Bytes) {
			t.Fatal("restore to v2 (shrink->grow direction) mismatch")
		}
		assertSnapshotCommit(t, ctx, s, "cl", "db", newTX2, uint32(len(versions[1].Bytes))/4096)

		// Restore to v3 (the smaller commit) from the now-bigger state.
		newTX3, err := s.RestoreToTx(ctx, "cl", "db", 3)
		if err != nil {
			t.Fatal(err)
		}
		var buf3 bytes.Buffer
		if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX3, &buf3); err != nil {
			t.Fatal(err)
		}
		testingutil.RequireSQLiteEqual(t, buf3.Bytes(), versions[2].Rows)
		if !bytes.Equal(buf3.Bytes(), versions[2].Bytes) {
			t.Fatal("restore to v3 (grow->shrink direction) mismatch")
		}
		assertSnapshotCommit(t, ctx, s, "cl", "db", newTX3, uint32(len(versions[2].Bytes))/4096)
	})

	t.Run("EmptyDatabaseZeroCommit", func(t *testing.T) {
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		ctx := context.Background()

		page1 := bytes.Repeat([]byte("1"), 512)
		chk1 := ltx.ChecksumPage(1, page1)

		// txn1: initial 1-page database.
		if _, err := s.WriteTx(ctx, "cl", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: page1}},
			Trailer: ltx.Trailer{PostApplyChecksum: chk1},
		}), nil); err != nil {
			t.Fatal(err)
		}

		// txn2: delete everything -> zero-commit database.
		if _, err := s.WriteTx(ctx, "cl", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 0, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: chk1},
			Trailer: ltx.Trailer{PostApplyChecksum: ltx.ChecksumFlag},
		}), nil); err != nil {
			t.Fatal(err)
		}

		// txn3: re-add a page on top of the zero-commit state (proves the
		// ChecksumFlag base is a valid PreApplyChecksum going forward).
		page3 := bytes.Repeat([]byte("3"), 512)
		chk3 := ltx.ChecksumFlag | (ltx.ChecksumFlag ^ ltx.ChecksumPage(1, page3))
		if _, err := s.WriteTx(ctx, "cl", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 3, MaxTXID: 3, PreApplyChecksum: ltx.ChecksumFlag},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: page3}},
			Trailer: ltx.Trailer{PostApplyChecksum: chk3},
		}), nil); err != nil {
			t.Fatal(err)
		}

		newTX, err := s.RestoreToTx(ctx, "cl", "db", 2)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(4), newTX; want != got {
			t.Fatalf("newTX=%s, want %s", got, want)
		}

		var buf bytes.Buffer
		if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX, &buf); err != nil {
			t.Fatal(err)
		}
		if buf.Len() != 0 {
			t.Fatalf("expected empty database, got %d bytes", buf.Len())
		}

		db, err := s.FindDBByName(ctx, "cl", "db")
		if err != nil {
			t.Fatal(err)
		}
		if want, got := (ltx.Pos{TXID: 4, PostApplyChecksum: ltx.ChecksumFlag}), db.Pos(); want != got {
			t.Fatalf("pos=%s, want %s", got, want)
		}

		// A follow-up write contiguous with the restored (empty) pos succeeds.
		page5 := bytes.Repeat([]byte("5"), 512)
		chk5 := ltx.ChecksumFlag | (ltx.ChecksumFlag ^ ltx.ChecksumPage(1, page5))
		if _, err := s.WriteTx(ctx, "cl", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 5, MaxTXID: 5, PreApplyChecksum: ltx.ChecksumFlag},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: page5}},
			Trailer: ltx.Trailer{PostApplyChecksum: chk5},
		}), nil); err != nil {
			t.Fatal(err)
		}
	})
}

// ---------------------------------------------------------------------------
// G2 — Restore by timestamp
// ---------------------------------------------------------------------------

func TestRestoreByTimestamp(t *testing.T) {
	t.Run("ExactAndBetweenBoundaries", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"), func(s *store.Store) {
			s.Now = func() time.Time { return ts0 }
		})
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 6)
		tss := []time.Time{ts0, ts0.Add(5 * time.Minute), ts0.Add(10 * time.Minute), ts0.Add(15 * time.Minute)}
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		for i, v := range versions {
			pusher.push(ctx, v, tss[i])
			compactUpToLevel(t, s, "cl", "db", 2)
		}

		tests := []struct {
			name     string
			req      time.Time
			wantTXID ltx.TXID
		}{
			{"exact-first", ts0, 1},
			{"between-2-and-3", ts0.Add(7 * time.Minute), 2},
			{"exact-last", ts0.Add(15 * time.Minute), 4},
			{"after-all", ts0.Add(2 * time.Hour), 4},
		}
		for _, tt := range tests {
			tt := tt
			t.Run(tt.name, func(t *testing.T) {
				txid, err := s.FindTXIDByTimestamp(ctx, "cl", "db", tt.req)
				if err != nil {
					t.Fatal(err)
				}
				if want, got := tt.wantTXID, txid; want != got {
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
				testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[txid-1].Rows)
			})
		}
	})

	t.Run("BeforeAllData", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 7)
		tss := []time.Time{ts0, ts0.Add(5 * time.Minute), ts0.Add(10 * time.Minute), ts0.Add(15 * time.Minute)}
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		for i, v := range versions {
			pusher.push(ctx, v, tss[i])
			compactUpToLevel(t, s, "cl", "db", 2)
		}

		_, err := s.FindTXIDByTimestamp(ctx, "cl", "db", ts0.Add(-time.Hour))
		if lfsb.ErrorCode(err) != "ENOTIMESTAMP" {
			t.Fatalf("expected ENOTIMESTAMP, got %v", err)
		}
	})

	t.Run("GranularityLossIsBoundedByL2Interval", func(t *testing.T) {
		// By design (see store.go CompactionLevelRestoreTarget doc), writes
		// newer than the last L2 boundary are invisible to timestamp restore
		// until they are compacted to L2. This is the documented PITR
		// granularity, not a defect.
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 5, 8)
		tss := []time.Time{ts0, ts0.Add(5 * time.Minute), ts0.Add(10 * time.Minute), ts0.Add(15 * time.Minute), ts0.Add(17 * time.Minute)}
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		for i := 0; i < 4; i++ {
			pusher.push(ctx, versions[i], tss[i])
			compactUpToLevel(t, s, "cl", "db", 2)
		}
		pusher.push(ctx, versions[4], tss[4]) // not compacted to L2.

		txid, err := s.FindTXIDByTimestamp(ctx, "cl", "db", ts0.Add(17*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(4), txid; want != got {
			t.Fatalf("txid=%s, want %s (should be bounded by the last L2 boundary, not the uncompacted write)", got, want)
		}
	})

	t.Run("FallsBackToHigherLevel", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 9)
		tss := []time.Time{ts0, ts0.Add(5 * time.Minute), ts0.Add(10 * time.Minute), ts0.Add(15 * time.Minute)}
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		for i, v := range versions {
			pusher.push(ctx, v, tss[i])
			compactUpToLevel(t, s, "cl", "db", 3)
		}

		l2Paths, err := store.FindStoragePaths(ctx, s.RemoteClient, "cl", "db", 2, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(l2Paths) == 0 {
			t.Fatal("expected L2 files to exist before deleting them")
		}
		if err := s.RemoteClient.DeleteFiles(ctx, l2Paths); err != nil {
			t.Fatal(err)
		}

		txid, err := s.FindTXIDByTimestamp(ctx, "cl", "db", ts0.Add(7*time.Minute))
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
		testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[txid-1].Rows)
	})

	t.Run("AfterRestoreOldTimestampStillResolves", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"), func(s *store.Store) {
			s.Now = func() time.Time { return ts0 }
		})
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 10)
		tss := []time.Time{ts0, ts0.Add(5 * time.Minute), ts0.Add(10 * time.Minute), ts0.Add(15 * time.Minute)}
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		for i, v := range versions {
			pusher.push(ctx, v, tss[i])
			compactUpToLevel(t, s, "cl", "db", 2)
		}

		s.Now = func() time.Time { return ts0.Add(30 * time.Minute) }
		newTX, err := s.RestoreToTx(ctx, "cl", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(5), newTX; want != got {
			t.Fatalf("newTX=%s, want %s", got, want)
		}
		compactUpToLevel(t, s, "cl", "db", 2)

		if txid, err := s.FindTXIDByTimestamp(ctx, "cl", "db", ts0.Add(7*time.Minute)); err != nil {
			t.Fatal(err)
		} else if want, got := ltx.TXID(2), txid; want != got {
			t.Fatalf("txid=%s, want %s (historical lookup should be unaffected by later restore)", got, want)
		}

		txid2, err := s.FindTXIDByTimestamp(ctx, "cl", "db", ts0.Add(30*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(5), txid2; want != got {
			t.Fatalf("txid=%s, want %s (timestamp after restore should resolve to the restored state)", got, want)
		}

		newTX2, err := s.RestoreToTx(ctx, "cl", "db", txid2)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX2, &buf); err != nil {
			t.Fatal(err)
		}
		testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[0].Rows)
	})
}

// ---------------------------------------------------------------------------
// G3 — Forward-only append semantics
// ---------------------------------------------------------------------------

func TestRestoreForwardOnly(t *testing.T) {
	t.Run("AppendNotRewind", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"), func(s *store.Store) {
			s.Now = func() time.Time { return ts0 }
		})
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 11)
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		var v2Pos, v4Pos ltx.Pos
		for i, v := range versions {
			pos := pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
			if i == 1 {
				v2Pos = pos
			}
			if i == 3 {
				v4Pos = pos
			}
		}

		newTX, err := s.RestoreToTx(ctx, "cl", "db", 2)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(5), newTX; want != got {
			t.Fatalf("newTX=%s, want %s", got, want)
		}

		db, err := s.FindDBByName(ctx, "cl", "db")
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(5), db.Pos().TXID; want != got {
			t.Fatalf("pos txid=%s, want %s", got, want)
		}
		if want, got := v2Pos.PostApplyChecksum, db.Pos().PostApplyChecksum; want != got {
			t.Fatalf("checksum=%s, want %s", got, want)
		}

		// History is intact: v4 is still fully restorable byte-for-byte.
		var buf bytes.Buffer
		if err := s.WriteSnapshotTo(ctx, "cl", "db", 4, &buf); err != nil {
			t.Fatal(err)
		}
		var decoded bytes.Buffer
		if err := ltx.NewDecoder(bytes.NewReader(buf.Bytes())).DecodeDatabaseTo(&decoded); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(decoded.Bytes(), versions[3].Bytes) {
			t.Fatal("v4 history was overwritten/corrupted by restore")
		}

		// Best-effort: if the restore txn was persisted as an L0 file, its
		// header should be contiguous with the pre-restore chain.
		paths, err := store.FindStoragePaths(ctx, s.RemoteClient, "cl", "db", 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range paths {
			if p.MaxTXID != 5 {
				continue
			}
			f, err := s.RemoteClient.OpenFile(ctx, p)
			if err != nil {
				t.Fatal(err)
			}
			dec := ltx.NewDecoder(f)
			if err := dec.DecodeHeader(); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			hdr := dec.Header()
			_ = f.Close()

			if hdr.MinTXID != 5 || hdr.MaxTXID != 5 {
				t.Fatalf("unexpected L0 header txid range: %s-%s", hdr.MinTXID, hdr.MaxTXID)
			}
			if hdr.PreApplyChecksum != v4Pos.PostApplyChecksum {
				t.Fatalf("PreApplyChecksum=%s, want %s", hdr.PreApplyChecksum, v4Pos.PostApplyChecksum)
			}
		}
	})

	t.Run("RestoreToCurrentPosIsNoop", func(t *testing.T) {
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 2, 12)
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		for i, v := range versions {
			pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
		}

		newTX, err := s.RestoreToTx(ctx, "cl", "db", 2)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(2), newTX; want != got {
			t.Fatalf("newTX=%s, want %s (restore to current pos must be a no-op)", got, want)
		}

		db, err := s.FindDBByName(ctx, "cl", "db")
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(2), db.Pos().TXID; want != got {
			t.Fatalf("pos txid=%s, want %s (no txn should have been appended)", got, want)
		}

		// A subsequent write remains valid (no-op restore didn't disturb the chain).
		r, _ := testingutil.PageDiffLTX(t, versions[1].Bytes, versions[1].Bytes, 4096, db.Pos(), ts0.Add(time.Hour))
		if _, err := s.WriteTx(ctx, "cl", "db", r, nil); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("RepeatedRestoreMonotonic", func(t *testing.T) {
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 3, 13)
		positions := make([]ltx.Pos, len(versions))
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		for i, v := range versions {
			positions[i] = pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
		}

		newTX1, err := s.RestoreToTx(ctx, "cl", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(4), newTX1; want != got {
			t.Fatalf("newTX1=%s, want %s", got, want)
		}

		newTX2, err := s.RestoreToTx(ctx, "cl", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(5), newTX2; want != got {
			t.Fatalf("newTX2=%s, want %s (restoring twice must append twice)", got, want)
		}

		var buf bytes.Buffer
		if err := s.WriteDatabaseTo(ctx, "cl", "db", newTX2, &buf); err != nil {
			t.Fatal(err)
		}
		testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[0].Rows)
		if !bytes.Equal(buf.Bytes(), versions[0].Bytes) {
			t.Fatal("repeated restore produced incorrect state")
		}

		db, err := s.FindDBByName(ctx, "cl", "db")
		if err != nil {
			t.Fatal(err)
		}
		if want, got := positions[0].PostApplyChecksum, db.Pos().PostApplyChecksum; want != got {
			t.Fatalf("checksum=%s, want %s", got, want)
		}
	})

	t.Run("StaleWriterGetsPosMismatchWithNewPos", func(t *testing.T) {
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 3, 14)
		positions := make([]ltx.Pos, len(versions))
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		for i, v := range versions {
			positions[i] = pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
		}

		newTX, err := s.RestoreToTx(ctx, "cl", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(4), newTX; want != got {
			t.Fatalf("newTX=%s, want %s", got, want)
		}

		// A stale writer, still believing pos is at v3 (txid 3), sends its next tx.
		staleReader, _ := testingutil.PageDiffLTX(t, versions[2].Bytes, versions[2].Bytes, 4096, positions[2], time.Now())
		_, err = s.WriteTx(ctx, "cl", "db", staleReader, nil)

		var pmErr *ltx.PosMismatchError
		if !errors.As(err, &pmErr) {
			t.Fatalf("expected PosMismatchError, got %v", err)
		}
		wantPos := ltx.Pos{TXID: 4, PostApplyChecksum: positions[0].PostApplyChecksum}
		if pmErr.Pos != wantPos {
			t.Fatalf("mismatch pos=%s, want %s", pmErr.Pos, wantPos)
		}

		// A corrected write, contiguous with the new (restored) pos, succeeds.
		correctedReader, _ := testingutil.PageDiffLTX(t, versions[0].Bytes, versions[2].Bytes, 4096, wantPos, time.Now())
		if _, err := s.WriteTx(ctx, "cl", "db", correctedReader, nil); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("RestoreTxnSurvivesCompaction", func(t *testing.T) {
		ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
		s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
		s.Levels[0].Retention = 1 * time.Millisecond
		ctx := context.Background()

		versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 15)
		positions := make([]ltx.Pos, 3)
		pusher := newHistoryPusher(t, s, "cl", "db", 4096)
		for i := 0; i < 3; i++ {
			positions[i] = pusher.push(ctx, versions[i], ts0.Add(time.Duration(i)*10*time.Minute))
			compactUpToLevel(t, s, "cl", "db", 2)
		}

		newTX, err := s.RestoreToTx(ctx, "cl", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := ltx.TXID(4), newTX; want != got {
			t.Fatalf("newTX=%s, want %s", got, want)
		}

		// Push v4-as-diff-on-v1, chained from the restore's checksum.
		restoredPos := ltx.Pos{TXID: 4, PostApplyChecksum: positions[0].PostApplyChecksum}
		r, newPos := testingutil.PageDiffLTX(t, versions[0].Bytes, versions[3].Bytes, 4096, restoredPos, ts0.Add(40*time.Minute))
		gotPos, err := s.WriteTx(ctx, "cl", "db", r, nil)
		if err != nil {
			t.Fatal(err)
		}
		if gotPos != newPos {
			t.Fatalf("pos mismatch: got %s, want %s", gotPos, newPos)
		}
		if want, got := ltx.TXID(5), gotPos.TXID; want != got {
			t.Fatalf("txid=%s, want %s", got, want)
		}

		time.Sleep(2 * time.Millisecond)
		compactUpToLevel(t, s, "cl", "db", 3)
		s.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := s.CompactDBToLevel(ctx, tx, "cl", "db", lfsb.CompactionLevelSnapshot); err != nil {
				t.Fatal(err)
			}
		})

		var buf bytes.Buffer
		if err := s.WriteSnapshotTo(ctx, "cl", "db", 5, &buf); err != nil {
			t.Fatal(err)
		}
		if err := ltx.NewDecoder(bytes.NewReader(buf.Bytes())).Verify(); err != nil {
			t.Fatalf("verify failed: %v", err)
		}

		var decoded bytes.Buffer
		if err := ltx.NewDecoder(bytes.NewReader(buf.Bytes())).DecodeDatabaseTo(&decoded); err != nil {
			t.Fatal(err)
		}
		testingutil.RequireSQLiteEqual(t, decoded.Bytes(), versions[3].Rows)
		if !bytes.Equal(decoded.Bytes(), versions[3].Bytes) {
			t.Fatal("post-restore, post-compaction snapshot does not match v4")
		}
	})
}

// ---------------------------------------------------------------------------
// G7 — Concurrency hazards
// ---------------------------------------------------------------------------

// blockingClient wraps an inner StorageClient and blocks inside OpenFile
// (for level>0 paths only) until released. Used to force a WriteTx to land
// in the middle of a RestoreToTx's snapshot materialization.
type blockingClient struct {
	store.StorageClient
	opened  chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingClient) OpenFile(ctx context.Context, path store.StoragePath) (io.ReadCloser, error) {
	if path.Level > 0 {
		c.once.Do(func() { close(c.opened) })
		<-c.release
	}
	return c.StorageClient.OpenFile(ctx, path)
}

func TestRestoreConcurrency_WriteTxDuringRestore(t *testing.T) {
	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 16)
	positions := make([]ltx.Pos, len(versions))
	pusher := newHistoryPusher(t, s, "cl", "db", 4096)
	for i := 0; i < 3; i++ {
		positions[i] = pusher.push(ctx, versions[i], ts0.Add(time.Duration(i)*10*time.Minute))
		compactUpToLevel(t, s, "cl", "db", 2)
	}

	s.Levels[0].Retention = 1 * time.Millisecond
	positions[3] = pusher.push(ctx, versions[3], ts0.Add(30*time.Minute))
	time.Sleep(2 * time.Millisecond)
	compactUpToLevel(t, s, "cl", "db", 2)

	// Precondition: v2 is no longer resolvable locally, forcing the remote plan.
	if err := s.WriteLocalSnapshotTo(ctx, "cl", "db", 2, io.Discard); lfsb.ErrorCode(err) != "ENOTXID" {
		t.Fatalf("expected ENOTXID precondition, got %v", err)
	}

	bc := &blockingClient{StorageClient: s.RemoteClient, opened: make(chan struct{}), release: make(chan struct{})}
	s.RemoteClient = bc

	var newTX ltx.TXID
	var restoreErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		newTX, restoreErr = s.RestoreToTx(ctx, "cl", "db", 2)
	}()

	select {
	case <-bc.opened:
	case <-ctx.Done():
		t.Fatal("timed out waiting for restore to open remote file")
	}

	// Concurrent write (v5-as-diff-on-v4) lands while the restore snapshot is
	// mid-materialization. It must succeed (see the conflict check below for
	// what then happens to the already-in-flight restore).
	r, _ := testingutil.PageDiffLTX(t, versions[3].Bytes, versions[3].Bytes, 4096, positions[3], ts0.Add(40*time.Minute))
	if _, err := s.WriteTx(ctx, "cl", "db", r, nil); err != nil {
		t.Fatalf("concurrent write failed: %v", err)
	}

	close(bc.release)

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("timed out waiting for restore to complete")
	}

	// ...and, per the corrected restore-toctou contract (D1), it must NOT be
	// silently discarded by the restore that was already in flight: the
	// restore observed pos=4 before its snapshot was materialized, so its
	// append is anchored to pos=4 and now conflicts with the pos=5 the
	// concurrent write actually landed at, surfacing a normal
	// ltx.PosMismatchError/EPOSMISMATCH instead of quietly re-anchoring past
	// tx 5 and discarding it.
	var pmErr *ltx.PosMismatchError
	if !errors.As(restoreErr, &pmErr) {
		t.Fatalf("restoreErr = %v, want a *ltx.PosMismatchError (the write that landed mid-restore must be a conflict, not silently discarded)", restoreErr)
	}

	db, err := s.FindDBByName(ctx, "cl", "db")
	if err != nil {
		t.Fatal(err)
	}
	if want, got := ltx.TXID(5), db.Pos().TXID; want != got {
		t.Fatalf("pos txid=%s, want %s (the concurrent write must remain the current head; the failed restore must not have applied anything)", got, want)
	}

	var buf5 bytes.Buffer
	if err := s.WriteDatabaseTo(ctx, "cl", "db", 5, &buf5); err != nil {
		t.Fatal(err)
	}
	testingutil.RequireSQLiteEqual(t, buf5.Bytes(), versions[3].Rows)

	// The caller retries the restore against a fresh position (exactly as it
	// would for any other optimistic-concurrency write conflict); with no
	// more concurrent activity, it now succeeds and lands right after tx 5.
	newTX, restoreErr = s.RestoreToTx(ctx, "cl", "db", 2)
	if restoreErr != nil {
		t.Fatalf("retried restore failed: %v", restoreErr)
	}
	if want, got := ltx.TXID(6), newTX; want != got {
		t.Fatalf("newTX=%s, want %s", got, want)
	}

	var buf6 bytes.Buffer
	if err := s.WriteDatabaseTo(ctx, "cl", "db", 6, &buf6); err != nil {
		t.Fatal(err)
	}
	testingutil.RequireSQLiteEqual(t, buf6.Bytes(), versions[1].Rows)
}

func TestRestoreConcurrency_TwoRestoresSerialize(t *testing.T) {
	s := newOpenStore(t, filepath.Join(t.TempDir(), "00"))
	ctx := context.Background()

	versions := testingutil.MakeSQLiteHistory(t, 4096, 4, 17)
	positions := make([]ltx.Pos, len(versions))
	pusher := newHistoryPusher(t, s, "cl", "db", 4096)
	ts0 := time.Date(2025, time.January, 1, 12, 0, 0, 0, time.UTC)
	for i, v := range versions {
		positions[i] = pusher.push(ctx, v, ts0.Add(time.Duration(i)*10*time.Minute))
	}

	// Two concurrent restores race exactly like a restore racing a plain
	// write (D1): whichever commits second finds the position it observed is
	// stale and gets a *ltx.PosMismatchError instead of silently re-anchoring
	// past the winner. restoreToTxWithRetry retries on that conflict -- what
	// a real caller is expected to do -- so both still land, serialized, at
	// distinct forward txids.
	var wg sync.WaitGroup
	var err1, err2 error
	var tx1, tx2 ltx.TXID
	wg.Add(2)
	go func() {
		defer wg.Done()
		tx1, err1 = restoreToTxWithRetry(ctx, s, "cl", "db", 1)
	}()
	go func() {
		defer wg.Done()
		tx2, err2 = restoreToTxWithRetry(ctx, s, "cl", "db", 2)
	}()
	wg.Wait()

	if err1 != nil {
		t.Fatalf("restore to v1 failed: %v", err1)
	}
	if err2 != nil {
		t.Fatalf("restore to v2 failed: %v", err2)
	}

	got := map[ltx.TXID]bool{tx1: true, tx2: true}
	if tx1 == tx2 || !got[5] || !got[6] {
		t.Fatalf("expected distinct sequential txids {5,6}, got {%s,%s}", tx1, tx2)
	}

	db, err := s.FindDBByName(ctx, "cl", "db")
	if err != nil {
		t.Fatal(err)
	}
	if want, got := ltx.TXID(6), db.Pos().TXID; want != got {
		t.Fatalf("pos txid=%s, want %s", got, want)
	}

	var buf bytes.Buffer
	if err := s.WriteDatabaseTo(ctx, "cl", "db", 6, &buf); err != nil {
		t.Fatal(err)
	}

	switch {
	case bytes.Equal(buf.Bytes(), versions[0].Bytes):
		testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[0].Rows)
		if want, got := positions[0].PostApplyChecksum, db.Pos().PostApplyChecksum; want != got {
			t.Fatalf("checksum=%s, want %s", got, want)
		}
	case bytes.Equal(buf.Bytes(), versions[1].Bytes):
		testingutil.RequireSQLiteEqual(t, buf.Bytes(), versions[1].Rows)
		if want, got := positions[1].PostApplyChecksum, db.Pos().PostApplyChecksum; want != got {
			t.Fatalf("checksum=%s, want %s", got, want)
		}
	default:
		t.Fatal("final state matches neither v1 nor v2 (checksum chain corrupted)")
	}
}

// ---------------------------------------------------------------------------
// G8 — Large DB / gated
// ---------------------------------------------------------------------------

// TestRestoreLarge_IntegrityAfterRestore extends the existing
// TestStore_RestoreToTx/Large/Shrink setup with an actual correctness oracle
// (that test only checks the returned txid) -- covers the >1GB lock-page path
// end-to-end through restore.
func TestRestoreLarge_IntegrityAfterRestore(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}

	tx1Path := filepath.Join("testdata", "1500mb.sqlite3")
	testingutil.GenerateDBIfNotExists(t, tx1Path, 1500<<20)
	tx2Path := filepath.Join("testdata", "500mb.sqlite3")
	testingutil.GenerateDBIfNotExists(t, tx2Path, 500<<20)

	ts := time.Date(2023, time.June, 15, 14, 0, 0, 0, time.UTC)
	s := newOpenStore(t, t.TempDir(), func(s *store.Store) {
		s.Now = func() time.Time { return ts }
	})
	ctx := context.Background()

	tx1Rdr, err := os.Open(tx1Path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx1Rdr.Close() }()
	t.Log("storing first tx")
	if _, err := s.StoreDatabase(ctx, "bkt", "db", tx1Rdr); err != nil {
		t.Fatal(err)
	}

	tx2Rdr, err := os.Open(tx2Path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx2Rdr.Close() }()
	t.Log("storing second tx")
	if _, err := s.StoreDatabase(ctx, "bkt", "db", tx2Rdr); err != nil {
		t.Fatal(err)
	}

	t.Log("restoring to first tx")
	txid, err := s.RestoreToTx(ctx, "bkt", "db", 1)
	if err != nil {
		t.Fatal(err)
	}
	if want, got := ltx.TXID(3), txid; want != got {
		t.Fatalf("unexpected txid, want = %v, got = %v", want, got)
	}

	outPath := filepath.Join(t.TempDir(), "restored.sqlite3")
	outFile, err := os.Create(outPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Log("streaming restored database to file")
	if err := s.WriteDatabaseTo(ctx, "bkt", "db", txid, outFile); err != nil {
		_ = outFile.Close()
		t.Fatal(err)
	}
	if err := outFile.Close(); err != nil {
		t.Fatal(err)
	}

	srcFI, err := os.Stat(tx1Path)
	if err != nil {
		t.Fatal(err)
	}
	outFI, err := os.Stat(outPath)
	if err != nil {
		t.Fatal(err)
	}
	if outFI.Size() != srcFI.Size() {
		t.Fatalf("restored file size=%d, want %d (source db size)", outFI.Size(), srcFI.Size())
	}

	db, err := sql.Open("sqlite3", outPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	var integrity string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatal(err)
	} else if integrity != "ok" {
		t.Fatalf("integrity_check failed: %s", integrity)
	}

	var restoredCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&restoredCount); err != nil {
		t.Fatal(err)
	}

	srcDB, err := sql.Open("sqlite3", tx1Path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srcDB.Close() }()

	var srcCount int64
	if err := srcDB.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&srcCount); err != nil {
		t.Fatal(err)
	}

	if restoredCount != srcCount {
		t.Fatalf("row count=%d, want %d", restoredCount, srcCount)
	}
}
