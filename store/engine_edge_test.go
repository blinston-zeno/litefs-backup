package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/db/sqliteutil"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
	"golang.org/x/sync/errgroup"
)

// p512 returns a 512-byte page filled with b, repeated.
func p512(b byte) []byte { return bytes.Repeat([]byte{b}, 512) }

// ============================================================================
// A. WriteTx -- contiguity, rollback, checksum
// ============================================================================

func TestStoreEngine_WriteTx_Contiguity(t *testing.T) {
	data1 := p512('1')

	// setup writes tx1 = {PageSize:512, Commit:1, MinTXID:1, MaxTXID:1} with
	// page1=data1 and returns the store + resulting pos.
	setup := func(t *testing.T) (*store.Store, ltx.Pos) {
		s := newOpenStore(t, t.TempDir())
		pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
		})
		return s, pos1
	}

	assertPosMismatch := func(t *testing.T, err error, wantPos ltx.Pos) {
		t.Helper()
		var pmErr *ltx.PosMismatchError
		if !errors.As(err, &pmErr) {
			t.Fatalf("err = %v, want *ltx.PosMismatchError", err)
		}
		if pmErr.Pos != wantPos {
			t.Fatalf("pmErr.Pos = %s, want %s", pmErr.Pos, wantPos)
		}
	}

	t.Run("ReplaySameTXID", func(t *testing.T) {
		s, pos1 := setup(t)

		_, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
		}), nil)
		assertPosMismatch(t, err, pos1)

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.Pos() != pos1 {
			t.Fatalf("pos = %s, want unchanged %s", db.Pos(), pos1)
		}
	})

	t.Run("TXIDGap", func(t *testing.T) {
		s, pos1 := setup(t)

		_, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 3, MaxTXID: 3, PreApplyChecksum: pos1.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: p512('9')}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, p512('9')}})},
		}), nil)
		assertPosMismatch(t, err, pos1)

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.Pos() != pos1 {
			t.Fatalf("pos = %s, want unchanged %s", db.Pos(), pos1)
		}
	})

	t.Run("RightTXIDWrongPreApply", func(t *testing.T) {
		s, pos1 := setup(t)

		_, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum ^ 0xff},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: p512('9')}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, p512('9')}})},
		}), nil)
		assertPosMismatch(t, err, pos1)

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.Pos() != pos1 {
			t.Fatalf("pos = %s, want unchanged %s", db.Pos(), pos1)
		}
	})

	t.Run("MultiTXIDRangeAppend", func(t *testing.T) {
		s, pos1 := setup(t)

		data2 := p512('2')
		wantChk := xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})
		pos, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 7, PreApplyChecksum: pos1.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
			Trailer: ltx.Trailer{PostApplyChecksum: wantChk},
		}), nil)
		if err != nil {
			t.Fatal(err)
		}
		if want := (ltx.Pos{TXID: 7, PostApplyChecksum: wantChk}); pos != want {
			t.Fatalf("pos = %s, want %s", pos, want)
		}

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.Pos() != pos {
			t.Fatalf("db.Pos() = %s, want %s", db.Pos(), pos)
		}

		snapshotSpec(t, s, "bkt", "db", 7) // verifies
	})

	t.Run("FreshDBMinTXIDGt1", func(t *testing.T) {
		s, _ := setup(t)

		_, err := s.WriteTx(context.Background(), "bkt", "freshdb", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 4, MaxTXID: 4, PreApplyChecksum: ltx.ChecksumFlag | 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: p512('x')}},
			Trailer: ltx.Trailer{PostApplyChecksum: ltx.ChecksumFlag | 2},
		}), nil)
		assertPosMismatch(t, err, ltx.Pos{})

		if _, err := s.FindDBByName(context.Background(), "bkt", "freshdb"); err != lfsb.ErrDatabaseNotFound {
			t.Fatalf("err = %v, want ErrDatabaseNotFound (no phantom db row; createDBIfNotExist's insert must roll back with the rest of the tx)", err)
		}
	})

	t.Run("MinTXIDZero", func(t *testing.T) {
		s, _ := setup(t)

		raw := writeRawLTX(t,
			ltx.Header{PageSize: 512, Commit: 0, MinTXID: 0, MaxTXID: 0},
			nil,
			ltx.ChecksumFlag,
		)

		_, err := s.WriteTx(context.Background(), "bkt", "minzero", bytes.NewReader(raw), nil)
		if err == nil || !strings.Contains(err.Error(), "minimum transaction id required") {
			t.Fatalf("err = %v, want containing %q", err, "minimum transaction id required")
		}

		if _, err := s.FindDBByName(context.Background(), "bkt", "minzero"); err != lfsb.ErrDatabaseNotFound {
			t.Fatalf("err = %v, want ErrDatabaseNotFound (header decode fails before any db row is created)", err)
		}
	})
}

func TestStoreEngine_WriteTx_PageSizeMismatchDirect(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	data1 := p512('1')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
	})

	bigPage := bytes.Repeat([]byte{'2'}, 1024)
	_, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 1024, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: bigPage}},
		Trailer: ltx.Trailer{PostApplyChecksum: ltx.ChecksumFlag | 1},
	}), nil)
	if !errors.Is(err, lfsb.ErrPageSizeMismatch) {
		t.Fatalf("err = %v, want ErrPageSizeMismatch", err)
	}

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if db.Pos() != pos1 {
		t.Fatalf("pos = %s, want unchanged %s", db.Pos(), pos1)
	}
}

func TestStoreEngine_WriteTx_RollbackOnBadChecksum(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	data1, data2 := p512('1'), p512('2')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header: ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 1, MaxTXID: 1},
		Pages: []ltx.PageSpec{
			{Header: ltx.PageHeader{Pgno: 1}, Data: data1},
			{Header: ltx.PageHeader{Pgno: 2}, Data: data2},
		},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}, {2, data2}})},
	})

	newData2 := p512('9')
	correctChk := xorChk(pos1.PostApplyChecksum, []pageChk{{2, data2}}, []pageChk{{2, newData2}})
	badTx2 := &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 2}, Data: newData2}},
		Trailer: ltx.Trailer{PostApplyChecksum: correctChk ^ 0x1},
	}

	_, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, badTx2), nil)
	if lfsb.ErrorCode(err) != "EBADCHECKSUM" {
		t.Fatalf("ErrorCode = %q, want EBADCHECKSUM (err=%v)", lfsb.ErrorCode(err), err)
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		var txnN, pageN int
		if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM txns`).Scan(&txnN); err != nil {
			t.Fatal(err)
		}
		if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM pages`).Scan(&pageN); err != nil {
			t.Fatal(err)
		}
		if txnN != 1 {
			t.Fatalf("txns count = %d, want 1 (full rollback)", txnN)
		}
		if pageN != 2 {
			t.Fatalf("pages count = %d, want 2 (full rollback, no orphan rows)", pageN)
		}
	})

	// Re-submitting with the correct trailer succeeds -- no residual
	// createTxn overlap poisoning from the rolled-back attempt.
	goodTx2 := &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 2}, Data: newData2}},
		Trailer: ltx.Trailer{PostApplyChecksum: correctChk},
	}
	pos2 := mustWriteTx(t, s, "bkt", "db", goodTx2)
	if pos2.TXID != 2 {
		t.Fatalf("TXID = %s, want 2", pos2.TXID)
	}
}

func TestStoreEngine_WriteTx_RollbackOnMissingPages(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	data1 := p512('1')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
	})

	data3 := p512('3')
	honestChk := xorChk(pos1.PostApplyChecksum, nil, []pageChk{{3, data3}})

	// Only page 3 present; pgno 2 omitted even though Commit grows to 3.
	badTx2 := &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 3}, Data: data3}},
		Trailer: ltx.Trailer{PostApplyChecksum: honestChk},
	}
	_, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, badTx2), nil)
	if lfsb.ErrorCode(err) != "EMISSINGPAGES" {
		t.Fatalf("ErrorCode = %q, want EMISSINGPAGES (err=%v)", lfsb.ErrorCode(err), err)
	}
	if !strings.Contains(err.Error(), "expected 2 new pages, found 1") {
		t.Fatalf("err = %v, want containing %q", err, "expected 2 new pages, found 1")
	}

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if db.Pos() != pos1 {
		t.Fatalf("pos = %s, want unchanged %s", db.Pos(), pos1)
	}
	s.WithTestTx(t, func(tx *sql.Tx) {
		var pageN int
		if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM pages`).Scan(&pageN); err != nil {
			t.Fatal(err)
		}
		if pageN != 1 {
			t.Fatalf("pages count = %d, want 1 (rollback)", pageN)
		}
	})

	// A subsequent, valid tx2 with both pages 2 and 3 present succeeds.
	data2 := p512('2')
	goodChk := xorChk(pos1.PostApplyChecksum, nil, []pageChk{{2, data2}, {3, data3}})
	goodTx2 := &ltx.FileSpec{
		Header: ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages: []ltx.PageSpec{
			{Header: ltx.PageHeader{Pgno: 2}, Data: data2},
			{Header: ltx.PageHeader{Pgno: 3}, Data: data3},
		},
		Trailer: ltx.Trailer{PostApplyChecksum: goodChk},
	}
	pos2 := mustWriteTx(t, s, "bkt", "db", goodTx2)
	if pos2.TXID != 2 {
		t.Fatalf("TXID = %s, want 2", pos2.TXID)
	}
}

func TestStoreEngine_WriteTx_ENOPREVPAGE(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	data1, data2 := p512('1'), p512('2')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header: ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 1, MaxTXID: 1},
		Pages: []ltx.PageSpec{
			{Header: ltx.PageHeader{Pgno: 1}, Data: data1},
			{Header: ltx.PageHeader{Pgno: 2}, Data: data2},
		},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}, {2, data2}})},
	})

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	s.WithTestTx(t, func(tx *sql.Tx) {
		if _, err := tx.ExecContext(context.Background(), `DELETE FROM pages WHERE db_id = ? AND pgno = 2`, db.ID); err != nil {
			t.Fatal(err)
		}
	})

	newData2 := p512('9')
	honestChk := xorChk(pos1.PostApplyChecksum, []pageChk{{2, data2}}, []pageChk{{2, newData2}})
	_, err = s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 2}, Data: newData2}},
		Trailer: ltx.Trailer{PostApplyChecksum: honestChk},
	}), nil)
	if lfsb.ErrorCode(err) != "ENOPREVPAGE" {
		t.Fatalf("ErrorCode = %q, want ENOPREVPAGE (err=%v)", lfsb.ErrorCode(err), err)
	}

	got, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if got.Pos() != pos1 {
		t.Fatalf("pos = %s, want unchanged %s", got.Pos(), pos1)
	}
}

// TestStoreEngine_WriteTx_EmptyDatabaseCreate is a defect-exposing test.
//
// EXPECTED-FAIL(hardening): SE-A6
//
// Creating an empty database (first-ever tx, Commit==0) via WriteTx is
// impossible: insertPages seeds postApplyChecksum from txn.PreApplyChecksum
// (0 for a first tx) and never ORs in ltx.ChecksumFlag when neither the
// page loop nor the truncation loop executes (page.go L286/291/319 are the
// only places the flag gets ORed in). WriteTx therefore rejects the file
// with EBADCHECKSUM ("incorrect post-apply checksum of 8000000000000000,
// expected 0000000000000000"). The same LTX shape at TXID>=2 (see the
// existing store_test.go "Delete" case) works fine because the truncation
// loop runs and restores the flag. Low real-world severity since LiteFS's
// first tx always has >=1 page, but it is a genuine inconsistency in the
// XOR seeding.
func TestStoreEngine_WriteTx_EmptyDatabaseCreate(t *testing.T) {
	testingutil.SkipUntilFixed(t, "SE-A6: WriteTx rejects a legitimate empty-database-create LTX (Commit=0, MinTXID=1) with EBADCHECKSUM because insertPages never ORs ltx.ChecksumFlag when no page/truncation loop runs")

	s := newOpenStore(t, t.TempDir())

	pos, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 0, MinTXID: 1, MaxTXID: 1},
		Trailer: ltx.Trailer{PostApplyChecksum: ltx.ChecksumFlag},
	}), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := (ltx.Pos{TXID: 1, PostApplyChecksum: ltx.ChecksumFlag}); pos != want {
		t.Fatalf("pos = %s, want %s", pos, want)
	}
}

func TestStoreEngine_WriteTx_NoopPageDedup(t *testing.T) {
	s := newOpenStore(t, t.TempDir(), func(s *store.Store) {
		s.Levels[0].Retention = 1 * time.Millisecond
	})

	dataA := p512('A')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: dataA}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, dataA}})},
	})

	// First L1 file [1-1].
	compactUpToLevel(t, s, "bkt", "db", 1)

	// tx2: identical page1 data -- XOR cancels, checksum stays == pos1's.
	pos2, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: dataA}},
		Trailer: ltx.Trailer{PostApplyChecksum: pos1.PostApplyChecksum},
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := (ltx.Pos{TXID: 2, PostApplyChecksum: pos1.PostApplyChecksum}); pos2 != want {
		t.Fatalf("pos2 = %s, want %s", pos2, want)
	}

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	s.WithTestTx(t, func(tx *sql.Tx) {
		var n int
		if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM pages WHERE db_id = ? AND min_txid = 2`, db.ID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("pages with min_txid=2 = %d, want 0 (dedup skip)", n)
		}
	})

	spec := snapshotSpec(t, s, "bkt", "db", 2)
	assertSnapshotPageModel(t, spec, map[uint32][]byte{1: dataA})

	// Second L1 file [2-2] with zero pages, since tx2 deduped entirely.
	var path store.StoragePath
	s.WithTestTx(t, func(tx *sql.Tx) {
		var err error
		path, err = s.CompactDBToLevel(context.Background(), tx, "bkt", "db", 1)
		if err != nil {
			t.Fatalf("compact to L1: %v", err)
		}
	})
	if want := (store.StoragePath{Cluster: "bkt", Database: "db", Level: 1, MinTXID: 2, MaxTXID: 2}); !path.Equal(want) {
		t.Fatalf("path = %s, want %s", path, want)
	}

	f, err := s.RemoteClient.OpenFile(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var fspec ltx.FileSpec
	if _, err := fspec.ReadFrom(f); err != nil {
		t.Fatalf("read zero-page L1 file: %v", err)
	}
	if fspec.Pages != nil {
		t.Fatalf("Pages = %#v, want nil", fspec.Pages)
	}
	if fspec.Header.Commit != 1 {
		t.Fatalf("Header.Commit = %d, want 1", fspec.Header.Commit)
	}
	if fspec.Trailer.PostApplyChecksum != pos1.PostApplyChecksum {
		t.Fatalf("Trailer.PostApplyChecksum = %s, want %s", fspec.Trailer.PostApplyChecksum, pos1.PostApplyChecksum)
	}
	if err := ltx.NewDecoder(bytes.NewReader(ltxSpecBytes(t, &fspec))).Verify(); err != nil {
		t.Fatalf("verify zero-page L1 file: %v", err)
	}

	// Trigger EnforceL0Retention via another L1 compaction pass, then
	// confirm the remote snapshot plan stitches [1-1] + zero-page [2-2]
	// into the correct 1-page snapshot.
	time.Sleep(5 * time.Millisecond)
	compactUpToLevel(t, s, "bkt", "db", 1)

	var buf bytes.Buffer
	if err := s.WriteRemoteSnapshotTo(context.Background(), "bkt", "db", 2, &buf); err != nil {
		t.Fatalf("WriteRemoteSnapshotTo across zero-page L1 file: %v (if this is a compactor limitation on empty LTX input, it's a finding -- do not silence it)", err)
	}
	var remoteSpec ltx.FileSpec
	if _, err := remoteSpec.ReadFrom(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("decode remote snapshot: %v", err)
	}
	assertSnapshotPageModel(t, &remoteSpec, map[uint32][]byte{1: dataA})
}

// TestStoreEngine_WriteTx_PageBeyondCommitRejected is a defect-exposing test.
//
// EXPECTED-FAIL(hardening): SE-A8
//
// ltx.Decoder (used by WriteTx) does not validate pgno <= hdr.Commit for
// non-snapshot files, and insertPages only checks extension counts when
// txn.Commit > db.Commit. A checksum-consistent LTX file carrying a page
// beyond Commit is therefore accepted and permanently poisons the checksum
// chain: subsequent snapshot/restore calls recompute the checksum from only
// the live (<=Commit) pages and get a mismatch forever after.
func TestStoreEngine_WriteTx_PageBeyondCommitRejected(t *testing.T) {
	s := newOpenStore(t, t.TempDir())

	dataA := p512('A')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: dataA}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, dataA}})},
	})

	dataB, dataC := p512('B'), p512('C')
	hdr := ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum}
	pages := []ltx.PageSpec{
		{Header: ltx.PageHeader{Pgno: 1}, Data: dataB},
		{Header: ltx.PageHeader{Pgno: 2}, Data: dataC}, // pgno 2 > Commit 1
	}
	postApply := xorChk(pos1.PostApplyChecksum, []pageChk{{1, dataA}}, []pageChk{{1, dataB}, {2, dataC}})
	raw := writeRawLTX(t, hdr, pages, postApply)

	testingutil.SkipUntilFixed(t, "SE-A8: WriteTx accepts a checksum-consistent LTX carrying a page beyond hdr.Commit (ltx.Decoder doesn't validate pgno<=Commit for non-snapshot files; insertPages only checks extension counts when Commit grows), permanently poisoning the checksum chain")

	_, err := s.WriteTx(context.Background(), "bkt", "db", bytes.NewReader(raw), nil)
	if err == nil {
		t.Fatalf("desired: WriteTx rejects a page beyond hdr.Commit; got err=nil and pos advanced")
	}

	db, err2 := s.FindDBByName(context.Background(), "bkt", "db")
	if err2 != nil {
		t.Fatal(err2)
	}
	if db.Pos() != pos1 {
		t.Fatalf("pos = %s, want unchanged %s", db.Pos(), pos1)
	}

	// Demonstrates the poisoning (kept for when this finding is being
	// investigated -- current code reaches here with err == nil above):
	// if err == nil {
	// 	if err := s.WriteSnapshotTo(context.Background(), "bkt", "db", 2, io.Discard); err == nil {
	// 		t.Fatalf("expected snapshot to be poisoned by the out-of-bounds page write, but it succeeded")
	// 	}
	// }
}

func TestStoreEngine_WriteTx_DuplicatePgnoInLTX(t *testing.T) {
	s := newOpenStore(t, t.TempDir())

	data1, data2 := p512('1'), p512('2')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header: ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 1, MaxTXID: 1},
		Pages: []ltx.PageSpec{
			{Header: ltx.PageHeader{Pgno: 1}, Data: data1},
			{Header: ltx.PageHeader{Pgno: 2}, Data: data2},
		},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}, {2, data2}})},
	})

	dataX, dataY := p512('X'), p512('Y')
	hdr := ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum}
	pages := []ltx.PageSpec{
		{Header: ltx.PageHeader{Pgno: 2}, Data: dataX},
		{Header: ltx.PageHeader{Pgno: 2}, Data: dataY}, // duplicate pgno
	}
	// Trailer content doesn't matter for the oracle (err != nil either way);
	// use a plausible value.
	postApply := xorChk(pos1.PostApplyChecksum, []pageChk{{2, data2}}, []pageChk{{2, dataX}, {2, dataY}})
	raw := writeRawLTX(t, hdr, pages, postApply)

	_, err := s.WriteTx(context.Background(), "bkt", "db", bytes.NewReader(raw), nil)
	if err == nil {
		t.Fatal("expected error for duplicate pgno in a single LTX file, got nil")
	}

	db, err2 := s.FindDBByName(context.Background(), "bkt", "db")
	if err2 != nil {
		t.Fatal(err2)
	}
	if db.Pos() != pos1 {
		t.Fatalf("pos = %s, want unchanged %s", db.Pos(), pos1)
	}
	s.WithTestTx(t, func(tx *sql.Tx) {
		var txnN, pageN int
		if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM txns`).Scan(&txnN); err != nil {
			t.Fatal(err)
		}
		if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM pages`).Scan(&pageN); err != nil {
			t.Fatal(err)
		}
		if txnN != 1 || pageN != 2 {
			t.Fatalf("txns=%d pages=%d, want 1,2 (rollback)", txnN, pageN)
		}
	})

	// A subsequent, honest tx2 succeeds.
	goodChk := xorChk(pos1.PostApplyChecksum, []pageChk{{2, data2}}, []pageChk{{2, dataX}})
	pos2 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 2}, Data: dataX}},
		Trailer: ltx.Trailer{PostApplyChecksum: goodChk},
	})
	if pos2.TXID != 2 {
		t.Fatalf("TXID = %s, want 2", pos2.TXID)
	}
}

func TestStoreEngine_WriteTx_OutOfOrderPgnosTolerated(t *testing.T) {
	s := newOpenStore(t, t.TempDir())

	dataX, dataY := p512('X'), p512('Y')
	hdr := ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 1, MaxTXID: 1}
	pages := []ltx.PageSpec{
		{Header: ltx.PageHeader{Pgno: 2}, Data: dataX}, // descending order
		{Header: ltx.PageHeader{Pgno: 1}, Data: dataY},
	}
	postApply := xorChk(0, nil, []pageChk{{2, dataX}, {1, dataY}})
	raw := writeRawLTX(t, hdr, pages, postApply)

	pos, err := s.WriteTx(context.Background(), "bkt", "db", bytes.NewReader(raw), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pos.TXID != 1 {
		t.Fatalf("TXID = %s, want 1", pos.TXID)
	}

	spec := snapshotSpec(t, s, "bkt", "db", pos.TXID)
	assertSnapshotPageModel(t, spec, map[uint32][]byte{1: dataY, 2: dataX})
}

func TestStoreEngine_WriteTx_AppendSnapshot(t *testing.T) {
	t.Run("RequiresSnapshot", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())

		_, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: ltx.ChecksumFlag | 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: p512('1')}},
			Trailer: ltx.Trailer{PostApplyChecksum: ltx.ChecksumFlag | 2},
		}), &store.WriteTxOptions{AppendSnapshot: true})
		if err == nil || !strings.Contains(err.Error(), "ltx file must be a snapshot to append") {
			t.Fatalf("err = %v, want containing %q", err, "ltx file must be a snapshot to append")
		}

		if _, err := s.FindDBByName(context.Background(), "bkt", "db"); err != lfsb.ErrDatabaseNotFound {
			t.Fatalf("err = %v, want ErrDatabaseNotFound (no state change)", err)
		}
	})

	t.Run("RebasesTXIDs", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())

		// Get db to pos {TXID:5} via a [1-5] range write.
		data1 := p512('1')
		pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 5},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
		})
		if pos1.TXID != 5 {
			t.Fatalf("TXID = %s, want 5", pos1.TXID)
		}

		fixedTS := time.Date(2023, time.June, 15, 14, 0, 0, 0, time.UTC)
		dataZ := p512('Z')
		snapChk := xorChk(0, nil, []pageChk{{1, dataZ}})
		pos, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: dataZ}},
			Trailer: ltx.Trailer{PostApplyChecksum: snapChk},
		}), &store.WriteTxOptions{AppendSnapshot: true, Timestamp: fixedTS})
		if err != nil {
			t.Fatal(err)
		}
		if want := (ltx.Pos{TXID: 6, PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, dataZ}})}); pos != want {
			t.Fatalf("pos = %s, want %s", pos, want)
		}

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		s.WithTestTx(t, func(tx *sql.Tx) {
			var preApply sqliteutil.Checksum
			var ts sqliteutil.Time
			if err := tx.QueryRowContext(context.Background(), `
				SELECT pre_apply_checksum, timestamp FROM txns
				WHERE db_id = ? AND min_txid = 6 AND max_txid = 6
			`, db.ID).Scan(&preApply, &ts); err != nil {
				t.Fatal(err)
			}
			if ltx.Checksum(preApply) != pos1.PostApplyChecksum {
				t.Fatalf("pre_apply_checksum = %s, want %s", ltx.Checksum(preApply), pos1.PostApplyChecksum)
			}
			if got, want := ltx.FormatTimestamp(time.Time(ts)), ltx.FormatTimestamp(fixedTS); got != want {
				t.Fatalf("timestamp = %s, want %s", got, want)
			}
		})

		spec := snapshotSpec(t, s, "bkt", "db", 6)
		assertSnapshotPageModel(t, spec, map[uint32][]byte{1: dataZ})
	})

	t.Run("ShrinkViaAppendSnapshot", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())

		data1, data2, data3 := p512('1'), p512('2'), p512('3')
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header: ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 1, MaxTXID: 1},
			Pages: []ltx.PageSpec{
				{Header: ltx.PageHeader{Pgno: 1}, Data: data1},
				{Header: ltx.PageHeader{Pgno: 2}, Data: data2},
				{Header: ltx.PageHeader{Pgno: 3}, Data: data3},
			},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}, {2, data2}, {3, data3}})},
		})

		snapChk := xorChk(0, nil, []pageChk{{1, data1}})
		pos, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: snapChk},
		}), &store.WriteTxOptions{AppendSnapshot: true})
		if err != nil {
			t.Fatal(err)
		}
		if pos.TXID != 2 {
			t.Fatalf("TXID = %s, want 2", pos.TXID)
		}

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.Commit != 1 {
			t.Fatalf("db.Commit = %d, want 1", db.Commit)
		}

		spec := snapshotSpec(t, s, "bkt", "db", pos.TXID)
		assertSnapshotPageModel(t, spec, map[uint32][]byte{1: data1})
	})
}

func TestStoreEngine_WriteTx_TimestampHandling(t *testing.T) {
	t1 := time.Date(2024, time.May, 1, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)

	tests := []struct {
		name      string
		headerTS  time.Time
		optTS     time.Time
		wantStore time.Time
	}{
		{name: "HeaderUsed", headerTS: t1, wantStore: t1.UTC()},
		{name: "OverrideWins", headerTS: t1, optTS: t2, wantStore: t2.UTC()},
		{name: "ZeroHeader", wantStore: time.Unix(0, 0).UTC()},
		{name: "NonUTCOverride", optTS: t2.In(time.FixedZone("X", 3600)), wantStore: t2.UTC()},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newOpenStore(t, t.TempDir())

			var hdrTS int64
			if !tc.headerTS.IsZero() {
				hdrTS = tc.headerTS.UnixMilli()
			}

			var opt *store.WriteTxOptions
			if !tc.optTS.IsZero() {
				opt = &store.WriteTxOptions{Timestamp: tc.optTS}
			}

			data1 := p512('1')
			_, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
				Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1, Timestamp: hdrTS},
				Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
				Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
			}), opt)
			if err != nil {
				t.Fatal(err)
			}

			db, err := s.FindDBByName(context.Background(), "bkt", "db")
			if err != nil {
				t.Fatal(err)
			}
			if !db.Timestamp.Equal(tc.wantStore) {
				t.Fatalf("FindDBByName timestamp = %s, want %s", db.Timestamp, tc.wantStore)
			}

			s.WithTestTx(t, func(tx *sql.Tx) {
				var ts sqliteutil.Time
				if err := tx.QueryRowContext(context.Background(), `SELECT timestamp FROM txns WHERE db_id = ?`, db.ID).Scan(&ts); err != nil {
					t.Fatal(err)
				}
				if got := time.Time(ts); !got.Equal(tc.wantStore) {
					t.Fatalf("txns row timestamp = %s, want %s", got, tc.wantStore)
				}
			})
		})
	}
}

func TestStoreEngine_WriteTx_ConcurrentDistinctDBs(t *testing.T) {
	s := newOpenStore(t, t.TempDir())

	const dbN = 4
	const txN = 5
	const growBytes = 64 << 10

	g, ctx := errgroup.WithContext(context.Background())
	blobs := make([]*testingutil.StatefulBlob, dbN)
	for i := 0; i < dbN; i++ {
		i := i
		blobs[i] = testingutil.NewStatefulBlob(int64(i), 4096)
		dbName := "db" + string(rune('0'+i))
		g.Go(func() error {
			size := int64(0)
			for j := 0; j < txN; j++ {
				size += growBytes
				r := blobs[i].Extend(t, size)
				if _, err := s.WriteTx(ctx, "bkt", dbName, r, nil); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < dbN; i++ {
		dbName := "db" + string(rune('0'+i))
		db, err := s.FindDBByName(context.Background(), "bkt", dbName)
		if err != nil {
			t.Fatal(err)
		}
		if db.Pos() != blobs[i].Pos() {
			t.Fatalf("%s: pos = %s, want %s", dbName, db.Pos(), blobs[i].Pos())
		}
		if err := ltx.NewDecoder(bytes.NewReader(ltxSpecBytes(t, snapshotSpec(t, s, "bkt", dbName, db.Pos().TXID)))).Verify(); err != nil {
			t.Fatalf("%s: snapshot verify: %v", dbName, err)
		}
	}
}

func TestStoreEngine_WriteTx_TruncatedInput(t *testing.T) {
	buildFullLTX := func(t *testing.T) []byte {
		t.Helper()
		blob := testingutil.NewStatefulBlob(0, 4096)
		r := blob.Extend(t, 1<<20) // 1MB
		data, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	data := buildFullLTX(t)

	tests := []struct {
		name      string
		cut       int
		errSubstr string
	}{
		// Truncating right after the header leaves zero bytes for the page
		// block. ltx.Decoder.DecodePage's very first read (the 4-byte page
		// header) then hits a bare io.EOF (io.ReadFull: "error is EOF only
		// if no bytes were read"), which insertPages's streaming loop treats
		// as a normal end-of-pages signal (`err == io.EOF { break }`) rather
		// than a truncation error. Because pages are now streamed and inserted
		// directly (F1/F2), the header's Commit still claims a 256-page extend
		// while zero pages were supplied, so the "extend without all pages"
		// invariant (EMISSINGPAGES) fires and rejects the write before the
		// trailing dec.Close() is ever reached. The truncation is still caught
		// (no page is applied, no zombie db) -- just via a more precise,
		// semantic check than the old decoder state-mismatch.
		{name: "HeaderOnly", cut: ltx.HeaderSize, errSubstr: "database extend without all pages"},
		{name: "MidPageData", cut: ltx.HeaderSize + ltx.PageHeaderSize + 100, errSubstr: "decode page"},
		{name: "MissingTrailer", cut: len(data) - ltx.TrailerSize, errSubstr: "close ltx decoder"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newOpenStore(t, t.TempDir())

			truncated := make([]byte, tc.cut)
			copy(truncated, data[:tc.cut])

			_, err := s.WriteTx(context.Background(), "bkt", "db", bytes.NewReader(truncated), nil)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.errSubstr) {
				t.Fatalf("err = %v, want containing %q", err, tc.errSubstr)
			}

			if _, err := s.FindDBByName(context.Background(), "bkt", "db"); err != lfsb.ErrDatabaseNotFound {
				t.Fatalf("err = %v, want ErrDatabaseNotFound (no zombie db)", err)
			}
		})
	}

	t.Run("CorruptFileChecksum", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())

		corrupted := make([]byte, len(data))
		copy(corrupted, data)
		corrupted[len(corrupted)-1] ^= 0xff

		_, err := s.WriteTx(context.Background(), "bkt", "db", bytes.NewReader(corrupted), nil)
		if err == nil || !strings.Contains(err.Error(), "close ltx decoder") {
			t.Fatalf("err = %v, want containing %q", err, "close ltx decoder")
		}

		if _, err := s.FindDBByName(context.Background(), "bkt", "db"); err != lfsb.ErrDatabaseNotFound {
			t.Fatalf("err = %v, want ErrDatabaseNotFound (no zombie db)", err)
		}
	})
}

// ============================================================================
// B. Checksum evolution (insertPages XOR, multi-step)
// ============================================================================

func TestStoreEngine_ChecksumEvolution(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	model := make(map[uint32][]byte)

	// tx1: base -- pages 1,2,3.
	data1, data2, data3 := p512('1'), p512('2'), p512('3')
	model[1], model[2], model[3] = data1, data2, data3
	pos := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header: ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 1, MaxTXID: 1},
		Pages: []ltx.PageSpec{
			{Header: ltx.PageHeader{Pgno: 1}, Data: data1},
			{Header: ltx.PageHeader{Pgno: 2}, Data: data2},
			{Header: ltx.PageHeader{Pgno: 3}, Data: data3},
		},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}, {2, data2}, {3, data3}})},
	})
	wantChk := xorChk(0, nil, []pageChk{{1, data1}, {2, data2}, {3, data3}})
	checkStep := func(t *testing.T, txID ltx.TXID) {
		t.Helper()
		if want := (ltx.Pos{TXID: txID, PostApplyChecksum: wantChk}); pos != want {
			t.Fatalf("pos = %s, want %s", pos, want)
		}
		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.Pos() != pos {
			t.Fatalf("db.Pos() = %s, want %s", db.Pos(), pos)
		}
		spec := snapshotSpec(t, s, "bkt", "db", txID)
		assertSnapshotPageModel(t, spec, model)
	}
	checkStep(t, 1)

	// tx2: modify page 2.
	newData2 := p512('4')
	wantChk = xorChk(wantChk, []pageChk{{2, model[2]}}, []pageChk{{2, newData2}})
	model[2] = newData2
	pos, err := s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 2}, Data: newData2}},
		Trailer: ltx.Trailer{PostApplyChecksum: wantChk},
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	checkStep(t, 2)

	// tx3: modify pages 1 and 3 in one tx.
	newData1, newData3 := p512('5'), p512('6')
	wantChk = xorChk(wantChk, []pageChk{{1, model[1]}, {3, model[3]}}, []pageChk{{1, newData1}, {3, newData3}})
	model[1], model[3] = newData1, newData3
	pos, err = s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
		Header: ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 3, MaxTXID: 3, PreApplyChecksum: pos.PostApplyChecksum},
		Pages: []ltx.PageSpec{
			{Header: ltx.PageHeader{Pgno: 1}, Data: newData1},
			{Header: ltx.PageHeader{Pgno: 3}, Data: newData3},
		},
		Trailer: ltx.Trailer{PostApplyChecksum: wantChk},
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	checkStep(t, 3)

	// tx4: shrink Commit 3->1 while also rewriting page 1 (combined
	// truncation-removal + page-swap path).
	newData1b := p512('7')
	wantChk = xorChk(wantChk,
		[]pageChk{{1, model[1]}, {2, model[2]}, {3, model[3]}},
		[]pageChk{{1, newData1b}},
	)
	delete(model, 2)
	delete(model, 3)
	model[1] = newData1b
	pos, err = s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 4, MaxTXID: 4, PreApplyChecksum: pos.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: newData1b}},
		Trailer: ltx.Trailer{PostApplyChecksum: wantChk},
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	checkStep(t, 4)

	// tx5: regrow Commit 1->3 with fresh pages 2,3 (extension path).
	freshData2, freshData3 := p512('8'), p512('9')
	wantChk = xorChk(wantChk, nil, []pageChk{{2, freshData2}, {3, freshData3}})
	model[2], model[3] = freshData2, freshData3
	pos, err = s.WriteTx(context.Background(), "bkt", "db", ltxSpecReader(t, &ltx.FileSpec{
		Header: ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 5, MaxTXID: 5, PreApplyChecksum: pos.PostApplyChecksum},
		Pages: []ltx.PageSpec{
			{Header: ltx.PageHeader{Pgno: 2}, Data: freshData2},
			{Header: ltx.PageHeader{Pgno: 3}, Data: freshData3},
		},
		Trailer: ltx.Trailer{PostApplyChecksum: wantChk},
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	checkStep(t, 5)
}

// ============================================================================
// C. Pos tracking across retention
// ============================================================================

func TestStoreEngine_Pos_SurvivesL0Retention(t *testing.T) {
	s := newOpenStore(t, t.TempDir(), func(s *store.Store) {
		s.Levels[0].Retention = 1 * time.Millisecond
	})

	data1, data2, data3 := p512('1'), p512('2'), p512('3')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
	})
	pos2 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 2}, Data: data2}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, nil, []pageChk{{2, data2}})},
	})
	pos3 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 3, MaxTXID: 3, PreApplyChecksum: pos2.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 3}, Data: data3}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos2.PostApplyChecksum, nil, []pageChk{{3, data3}})},
	})

	time.Sleep(10 * time.Millisecond)
	compactUpToLevel(t, s, "bkt", "db", 1) // runs EnforceL0Retention internally

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if db.Pos() != pos3 {
		t.Fatalf("pos = %s, want unchanged %s", db.Pos(), pos3)
	}

	s.WithTestTx(t, func(tx *sql.Tx) {
		var n int
		if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM txns WHERE db_id = ?`, db.ID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n < 1 || n >= 3 {
			t.Fatalf("txns count = %d, want in [1,3)", n)
		}
	})

	// tx4 with PreApplyChecksum = pos3.chk still succeeds: insertPages' prev
	// page lookup still finds the latest retained version of every page.
	data1b := p512('4')
	pos4 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 4, MaxTXID: 4, PreApplyChecksum: pos3.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1b}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos3.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data1b}})},
	})
	snapshotSpec(t, s, "bkt", "db", pos4.TXID)
}

func TestStoreEngine_EnforceL0Retention_TimestampSkew(t *testing.T) {
	s := newOpenStore(t, t.TempDir())

	now := time.Date(2024, time.March, 1, 12, 0, 0, 0, time.UTC)
	data1 := p512('1')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1, Timestamp: now.UnixMilli()},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
	})

	// tx2's header timestamp is 2 hours *behind* tx1's (simulates the
	// LiteFS primary's clock jumping backwards).
	data2 := p512('2')
	pos2 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, Timestamp: now.Add(-2 * time.Hour).UnixMilli(), PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
	})

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}

	// Safe only because L1 already holds the data by the time retention
	// runs (post-upload) -- documented hazard, not a fixable-here defect:
	// findMaxTxnBeforeTimestamp's ORDER BY max_txid DESC means tx1 (newer
	// wall-clock ts) gets pruned purely because tx2 has a higher max_txid,
	// despite tx2's timestamp being the skewed-old one.
	s.WithTestTx(t, func(tx *sql.Tx) {
		if err := s.EnforceL0Retention(context.Background(), tx, db, 2, now.Add(-1*time.Hour)); err != nil {
			t.Fatal(err)
		}
	})

	s.WithTestTx(t, func(tx *sql.Tx) {
		var n int
		var maxTXID ltx.TXID
		if err := tx.QueryRowContext(context.Background(), `SELECT COUNT(*), MAX(max_txid) FROM txns WHERE db_id = ?`, db.ID).Scan(&n, &maxTXID); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("txns count = %d, want 1", n)
		}
		if maxTXID != 2 {
			t.Fatalf("surviving max_txid = %s, want 2", maxTXID)
		}
	})

	got, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if got.Pos() != pos2 {
		t.Fatalf("pos = %s, want unchanged %s", got.Pos(), pos2)
	}
}

// ============================================================================
// D. Timestamp -> TXID resolution
// ============================================================================

func TestStoreEngine_FindTXIDByTimestamp_Boundaries(t *testing.T) {
	ts0 := time.Date(2023, time.June, 15, 14, 0, 0, 0, time.UTC)

	setup := func(t *testing.T) *store.Store {
		s := newOpenStore(t, t.TempDir())
		data1 := p512('1')
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1, Timestamp: ts0.UnixMilli()},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
		})
		compactUpToLevel(t, s, "bkt", "db", store.CompactionLevelRestoreTarget)

		data2 := p512('2')
		pos1 := ltx.Pos{TXID: 1, PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})}
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, Timestamp: ts0.Add(5 * time.Minute).UnixMilli(), PreApplyChecksum: pos1.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
		})
		compactUpToLevel(t, s, "bkt", "db", store.CompactionLevelRestoreTarget)
		return s
	}

	tests := []struct {
		name    string
		ts      time.Time
		want    ltx.TXID
		wantErr error
	}{
		{name: "ExactMatchInclusive", ts: ts0, want: 1},
		{name: "JustBefore", ts: ts0.Add(-1 * time.Millisecond), wantErr: lfsb.ErrTimestampNotAvailable},
		{name: "Between", ts: ts0.Add(2 * time.Minute), want: 1},
		{name: "AtSecondFile", ts: ts0.Add(5 * time.Minute), want: 2},
		{name: "FarFuture", ts: ts0.Add(24 * time.Hour), want: 2},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := setup(t)
			txid, err := s.FindTXIDByTimestamp(context.Background(), "bkt", "db", tc.ts)
			if tc.wantErr != nil {
				if err != tc.wantErr {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if txid != tc.want {
				t.Fatalf("txid = %s, want %s", txid, tc.want)
			}
		})
	}

	t.Run("L3OnlyAfterL2Purged", func(t *testing.T) {
		// Built independently of setup(): L3 must hold two SEPARATE
		// per-tx files (not one merged [1-2] file) so it retains the same
		// timestamp granularity as L2 -- otherwise the merged file's
		// single Timestamp (the newest tx in it) would make an earlier
		// point in time unresolvable once L2 is gone. That means
		// compacting all the way to L3 after EACH write, not once at the
		// end.
		s := newOpenStore(t, t.TempDir())
		data1 := p512('1')
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1, Timestamp: ts0.UnixMilli()},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
		})
		compactUpToLevel(t, s, "bkt", "db", store.CompactionLevelRestoreTarget+1)

		pos1 := ltx.Pos{TXID: 1, PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})}
		data2 := p512('2')
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, Timestamp: ts0.Add(5 * time.Minute).UnixMilli(), PreApplyChecksum: pos1.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
		})
		compactUpToLevel(t, s, "bkt", "db", store.CompactionLevelRestoreTarget+1)

		paths, err := store.FindStoragePaths(context.Background(), s.RemoteClient, "bkt", "db", store.CompactionLevelRestoreTarget, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) == 0 {
			t.Fatal("expected L2 paths to exist before purge")
		}
		if err := s.RemoteClient.DeleteFiles(context.Background(), paths); err != nil {
			t.Fatal(err)
		}

		txid, err := s.FindTXIDByTimestamp(context.Background(), "bkt", "db", ts0.Add(2*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if txid != 1 {
			t.Fatalf("txid = %s, want 1 (resolved via L3 level-walk)", txid)
		}
	})
}

func TestStoreEngine_RestorePITREndToEnd(t *testing.T) {
	ts0 := time.Date(2023, time.June, 15, 14, 0, 0, 0, time.UTC)
	s := newOpenStore(t, t.TempDir())

	data1 := p512('1')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1, Timestamp: ts0.UnixMilli()},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
	})
	compactUpToLevel(t, s, "bkt", "db", store.CompactionLevelRestoreTarget)

	data2 := p512('2')
	pos2 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, Timestamp: ts0.Add(5 * time.Minute).UnixMilli(), PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
	})
	compactUpToLevel(t, s, "bkt", "db", store.CompactionLevelRestoreTarget)

	// tx3, left uncompacted in L0.
	data3 := p512('3')
	mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 3, MaxTXID: 3, PreApplyChecksum: pos2.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data3}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos2.PostApplyChecksum, []pageChk{{1, data2}}, []pageChk{{1, data3}})},
	})

	txid, err := s.FindTXIDByTimestamp(context.Background(), "bkt", "db", ts0.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if txid != 1 {
		t.Fatalf("txid = %s, want 1", txid)
	}

	restoredTXID, err := s.RestoreToTx(context.Background(), "bkt", "db", txid)
	if err != nil {
		t.Fatal(err)
	}
	if restoredTXID != 4 {
		t.Fatalf("restoredTXID = %s, want 4", restoredTXID)
	}

	var buf bytes.Buffer
	if err := s.WriteDatabaseTo(context.Background(), "bkt", "db", restoredTXID, &buf); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), data1) {
		t.Fatalf("restored database contents mismatch tx1's page 1")
	}

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if db.Pos().TXID != 4 {
		t.Fatalf("db.Pos().TXID = %s, want 4", db.Pos().TXID)
	}

	// The chain stays appendable after restore.
	data4 := p512('9')
	pos5 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 5, MaxTXID: 5, PreApplyChecksum: db.Pos().PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data4}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(db.Pos().PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data4}})},
	})
	if pos5.TXID != 5 {
		t.Fatalf("TXID = %s, want 5", pos5.TXID)
	}
}

// ============================================================================
// E. Snapshot -- local + remote
// ============================================================================

func TestStoreEngine_Snapshot_CorruptionDetection(t *testing.T) {
	setup := func(t *testing.T) (*store.Store, int) {
		s := newOpenStore(t, t.TempDir())
		data1, data2 := p512('1'), p512('2')
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header: ltx.Header{Version: 1, PageSize: 512, Commit: 2, MinTXID: 1, MaxTXID: 1},
			Pages: []ltx.PageSpec{
				{Header: ltx.PageHeader{Pgno: 1}, Data: data1},
				{Header: ltx.PageHeader{Pgno: 2}, Data: data2},
			},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}, {2, data2}})},
		})
		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		return s, db.ID
	}

	t.Run("PageDataCorrupted", func(t *testing.T) {
		s, dbID := setup(t)
		s.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := tx.ExecContext(context.Background(), `UPDATE pages SET data = ? WHERE db_id = ? AND pgno = 2`, make([]byte, 512), dbID); err != nil {
				t.Fatal(err)
			}
		})

		err := s.WriteLocalSnapshotTo(context.Background(), "bkt", "db", 1, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "stored page checksum does not match calculated") {
			t.Fatalf("err = %v, want containing %q", err, "stored page checksum does not match calculated")
		}

		if err := s.WriteSnapshotTo(context.Background(), "bkt", "db", 1, io.Discard); err == nil {
			t.Fatal("WriteSnapshotTo should also fail (not fall back to remote for a non-ENOTXID error)")
		}
	})

	t.Run("TxnChecksumCorrupted", func(t *testing.T) {
		s, dbID := setup(t)
		s.WithTestTx(t, func(tx *sql.Tx) {
			var cur sqliteutil.Checksum
			if err := tx.QueryRowContext(context.Background(), `SELECT post_apply_checksum FROM txns WHERE db_id = ?`, dbID).Scan(&cur); err != nil {
				t.Fatal(err)
			}
			flipped := ltx.Checksum(cur) ^ 0xffffffffffffffff
			if _, err := tx.ExecContext(context.Background(), `UPDATE txns SET post_apply_checksum = ? WHERE db_id = ?`, sqliteutil.Checksum(flipped), dbID); err != nil {
				t.Fatal(err)
			}
		})

		err := s.WriteLocalSnapshotTo(context.Background(), "bkt", "db", 1, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "post-apply checksum mismatch") {
			t.Fatalf("err = %v, want containing %q", err, "post-apply checksum mismatch")
		}

		if err := s.WriteSnapshotTo(context.Background(), "bkt", "db", 1, io.Discard); err == nil {
			t.Fatal("WriteSnapshotTo should also fail (not fall back to remote for a non-ENOTXID error)")
		}
	})
}

// TestStoreEngine_Snapshot_RemoteFallbackAfterLocalLoss is a defect-exposing
// test.
//
// EXPECTED-FAIL(hardening): SE-E2
//
// Simulates losing the local server.db (host rebuild) while S3 survives --
// the core disaster-recovery story. WriteSnapshotTo only falls back to
// remote on error code ENOTXID; after local metadata loss, WriteLocalSnapshotTo
// fails with ENODB (unknown database) instead, so the remote fallback never
// triggers even though the data demonstrably exists in remote storage.
func TestStoreEngine_Snapshot_RemoteFallbackAfterLocalLoss(t *testing.T) {
	ctx := context.Background()
	remote := NewFileStorageClient(t.TempDir())
	newLevels := func() []*store.CompactionLevel {
		return []*store.CompactionLevel{
			{Level: 0},
			{Level: 1, Interval: time.Minute},
			{Level: 2, Interval: 10 * time.Minute},
			{Level: 3, Interval: 20 * time.Minute},
		}
	}

	// NOTE: Store.Open() derives the local sqlite path from
	// filepath.Dir(config.Path), not config.Path itself -- so each store
	// needs config.Path nested under its OWN unique parent directory, or
	// two stores sharing a t.TempDir() ancestor would collide on the same
	// underlying server.db (defeating the "separate local metadata" setup
	// this test depends on).
	sA := store.NewStore(&lfsb.Config{Path: filepath.Join(t.TempDir(), "data")})
	sA.CompactionEnabled = false
	sA.RemoteClient = remote
	sA.Levels = newLevels()
	if err := sA.Open(ctx); err != nil {
		t.Fatal(err)
	}

	data1 := p512('1')
	pos1 := mustWriteTx(t, sA, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
	})
	data2 := p512('2')
	mustWriteTx(t, sA, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
	})
	compactUpToLevel(t, sA, "bkt", "db", 2)

	sB := store.NewStore(&lfsb.Config{Path: filepath.Join(t.TempDir(), "data")})
	sB.CompactionEnabled = false
	sB.RemoteClient = remote
	sB.Levels = newLevels()
	if err := sB.Open(ctx); err != nil {
		t.Fatal(err)
	}

	// Anchor: remote data demonstrably exists and is reachable by B.
	var anchorBuf bytes.Buffer
	if err := sB.WriteRemoteSnapshotTo(ctx, "bkt", "db", 2, &anchorBuf); err != nil {
		t.Fatalf("anchor WriteRemoteSnapshotTo failed (remote data should exist and be reachable): %v", err)
	}

	testingutil.SkipUntilFixed(t, "SE-E2: WriteSnapshotTo only falls back to remote storage on error code ENOTXID; after local metadata loss (fresh server.db) it returns ENODB and never attempts the remote path, blocking rebuild-from-S3")

	var buf bytes.Buffer
	if err := sB.WriteSnapshotTo(ctx, "bkt", "db", 2, &buf); err != nil {
		t.Fatalf("desired: WriteSnapshotTo streams from remote after local metadata loss, got: %v", err)
	}
}

func TestStoreEngine_WriteRemoteSnapshotTo_Direct(t *testing.T) {
	t.Run("SnapshotPlusIncrementals", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())

		data1 := p512('1')
		pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
		})
		// compactDBToSnapshot pulls from the highest configured non-snapshot
		// level (L3 for this 4-level test store fixture), so tx1 must be
		// cascaded all the way up before a snapshot-level compaction has
		// anything to work with.
		compactUpToLevel(t, s, "bkt", "db", 3)
		s.WithTestTx(t, func(tx *sql.Tx) {
			if _, err := s.CompactDBToLevel(context.Background(), tx, "bkt", "db", lfsb.CompactionLevelSnapshot); err != nil {
				t.Fatalf("compact to snapshot level: %v", err)
			}
		})

		data2 := p512('2')
		pos2 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
		})
		data3 := p512('3')
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 3, MaxTXID: 3, PreApplyChecksum: pos2.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data3}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos2.PostApplyChecksum, []pageChk{{1, data2}}, []pageChk{{1, data3}})},
		})
		compactUpToLevel(t, s, "bkt", "db", 1)

		var buf bytes.Buffer
		if err := s.WriteRemoteSnapshotTo(context.Background(), "bkt", "db", 3, &buf); err != nil {
			t.Fatal(err)
		}
		if err := ltx.NewDecoder(bytes.NewReader(buf.Bytes())).Verify(); err != nil {
			t.Fatalf("verify: %v", err)
		}
		var spec ltx.FileSpec
		if _, err := spec.ReadFrom(bytes.NewReader(buf.Bytes())); err != nil {
			t.Fatal(err)
		}
		if spec.Header.MaxTXID != 3 {
			t.Fatalf("MaxTXID = %s, want 3", spec.Header.MaxTXID)
		}
		assertSnapshotPageModel(t, &spec, map[uint32][]byte{1: data3})
	})

	t.Run("TxInsideRemoteRange", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())

		data1 := p512('1')
		pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
		})
		compactUpToLevel(t, s, "bkt", "db", 1) // L1 = [1-1]

		data2 := p512('2')
		pos2 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
		})
		data3 := p512('3')
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 3, MaxTXID: 3, PreApplyChecksum: pos2.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data3}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos2.PostApplyChecksum, []pageChk{{1, data2}}, []pageChk{{1, data3}})},
		})
		compactUpToLevel(t, s, "bkt", "db", 1) // L1 = [1-1], [2-3]

		// Prune the [1-1] L1 file so only [2-3] remains -- retention on
		// this test store's levels is 0 (always-delete) so this takes
		// effect immediately.
		if err := s.EnforceRemoteRetention(context.Background(), "bkt", "db", 1, 2); err != nil {
			t.Fatal(err)
		}

		var buf bytes.Buffer
		err := s.WriteRemoteSnapshotTo(context.Background(), "bkt", "db", 2, &buf)
		if err != lfsb.ErrTxNotAvailable {
			t.Fatalf("err = %v, want ErrTxNotAvailable", err)
		}
	})

	t.Run("UnknownDB", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())

		if err := s.WriteRemoteSnapshotTo(context.Background(), "bkt", "nope", 1, io.Discard); err != lfsb.ErrTxNotAvailable {
			t.Fatalf("WriteRemoteSnapshotTo err = %v, want ErrTxNotAvailable", err)
		}
		if err := s.WriteSnapshotTo(context.Background(), "bkt", "nope", 1, io.Discard); err != lfsb.ErrDatabaseNotFound {
			t.Fatalf("WriteSnapshotTo err = %v, want ErrDatabaseNotFound", err)
		}
		if err := s.WriteDatabaseTo(context.Background(), "bkt", "nope", 1, io.Discard); err != lfsb.ErrDatabaseNotFound {
			t.Fatalf("WriteDatabaseTo err = %v, want ErrDatabaseNotFound", err)
		}
	})
}

func TestStoreEngine_WriteDatabaseTo_TempFileCleanup(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	data1 := p512('1')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
	})

	assertNoTempFilesWithPrefix := func(t *testing.T, prefix string) {
		t.Helper()
		ents, err := os.ReadDir(s.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range ents {
			if strings.HasPrefix(e.Name(), prefix) {
				t.Fatalf("leaked temp file: %s", e.Name())
			}
		}
	}

	for i := 0; i < 2; i++ {
		var buf bytes.Buffer
		if err := s.WriteDatabaseTo(context.Background(), "bkt", "db", pos1.TXID, &buf); err != nil {
			t.Fatal(err)
		}
		assertNoTempFilesWithPrefix(t, "lfsc-write-database-to-")
	}

	// A second tx so RestoreToTx(...,1) actually takes the temp-file
	// ("restore-*.ltx") path instead of the current-pos no-op shortcut.
	data2 := p512('2')
	mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
	})
	if _, err := s.RestoreToTx(context.Background(), "bkt", "db", pos1.TXID); err != nil {
		t.Fatal(err)
	}
	assertNoTempFilesWithPrefix(t, "restore-")

	data := testingutil.MakeSQLiteDB(t, 512, 5)
	if _, err := s.StoreDatabase(context.Background(), "bkt", "db", bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	assertNoTempFilesWithPrefix(t, "store-")
}

// ============================================================================
// F. WriteLTXPageRangeFrom (compaction source read)
// ============================================================================

func TestStoreEngine_WriteLTXPageRangeFrom(t *testing.T) {
	ts0 := time.Date(2023, time.June, 15, 14, 0, 0, 0, time.UTC)

	setup := func(t *testing.T) (*store.Store, ltx.Pos, ltx.Pos, ltx.Pos, []byte, []byte, []byte, []byte) {
		s := newOpenStore(t, t.TempDir())
		data1, data2, data3 := p512('1'), p512('2'), p512('3')
		pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header: ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 1, MaxTXID: 1, Timestamp: ts0.UnixMilli()},
			Pages: []ltx.PageSpec{
				{Header: ltx.PageHeader{Pgno: 1}, Data: data1},
				{Header: ltx.PageHeader{Pgno: 2}, Data: data2},
				{Header: ltx.PageHeader{Pgno: 3}, Data: data3},
			},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}, {2, data2}, {3, data3}})},
		})

		data2b := p512('4')
		pos2 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 2, MaxTXID: 2, Timestamp: ts0.Add(time.Minute).UnixMilli(), PreApplyChecksum: pos1.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 2}, Data: data2b}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{2, data2}}, []pageChk{{2, data2b}})},
		})

		data1b := p512('5')
		pos3 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 3, MaxTXID: 3, Timestamp: ts0.Add(2 * time.Minute).UnixMilli(), PreApplyChecksum: pos2.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1b}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos2.PostApplyChecksum, []pageChk{{1, data1}, {2, data2b}, {3, data3}}, []pageChk{{1, data1b}})},
		})

		return s, pos1, pos2, pos3, data1, data2, data3, data1b
	}

	t.Run("FullRange", func(t *testing.T) {
		s, _, _, pos3, _, _, _, data1b := setup(t)

		var buf bytes.Buffer
		hdr, trailer, err := s.WriteLTXPageRangeFrom(context.Background(), "bkt", "db", 1, &buf)
		if err != nil {
			t.Fatal(err)
		}
		if want := (ltx.Header{MinTXID: 1, MaxTXID: 3, Commit: 1, PreApplyChecksum: 0}); hdr.MinTXID != want.MinTXID || hdr.MaxTXID != want.MaxTXID || hdr.Commit != want.Commit || hdr.PreApplyChecksum != want.PreApplyChecksum {
			t.Fatalf("header = %+v, want %+v", hdr, want)
		}
		if trailer.PostApplyChecksum != pos3.PostApplyChecksum {
			t.Fatalf("trailer.PostApplyChecksum = %s, want %s", trailer.PostApplyChecksum, pos3.PostApplyChecksum)
		}
		if hdr.Timestamp != ts0.Add(2*time.Minute).UnixMilli() {
			t.Fatalf("Timestamp = %d, want %d", hdr.Timestamp, ts0.Add(2*time.Minute).UnixMilli())
		}

		// MinTXID==1 -> decoder treats this as a snapshot and independently
		// recomputes+confirms the checksum.
		if err := ltx.NewDecoder(bytes.NewReader(buf.Bytes())).Verify(); err != nil {
			t.Fatalf("verify: %v", err)
		}
		var spec ltx.FileSpec
		if _, err := spec.ReadFrom(bytes.NewReader(buf.Bytes())); err != nil {
			t.Fatal(err)
		}
		assertSnapshotPageModel(t, &spec, map[uint32][]byte{1: data1b})
	})

	t.Run("MidRange", func(t *testing.T) {
		s, pos1, _, _, _, _, _, data1b := setup(t)

		var buf bytes.Buffer
		hdr, _, err := s.WriteLTXPageRangeFrom(context.Background(), "bkt", "db", 2, &buf)
		if err != nil {
			t.Fatal(err)
		}
		if hdr.MinTXID != 2 || hdr.MaxTXID != 3 {
			t.Fatalf("header MinTXID/MaxTXID = %s/%s, want 2/3", hdr.MinTXID, hdr.MaxTXID)
		}
		// PreApplyChecksum == tx2's own PreApplyChecksum, i.e. pos1's chk.
		if hdr.PreApplyChecksum != pos1.PostApplyChecksum {
			t.Fatalf("header.PreApplyChecksum = %s, want %s", hdr.PreApplyChecksum, pos1.PostApplyChecksum)
		}

		var spec ltx.FileSpec
		if _, err := spec.ReadFrom(bytes.NewReader(buf.Bytes())); err != nil {
			t.Fatal(err)
		}
		// pgno 2 must be EXCLUDED: it's beyond maxTxn.Commit (1).
		assertSnapshotPageModel(t, &spec, map[uint32][]byte{1: data1b})
	})

	t.Run("NoNewData", func(t *testing.T) {
		s, _, _, pos3, _, _, _, _ := setup(t)

		_, _, err := s.WriteLTXPageRangeFrom(context.Background(), "bkt", "db", pos3.TXID+1, io.Discard)
		if lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatalf("ErrorCode = %q, want %q", lfsb.ErrorCode(err), lfsb.ENOCOMPACTION)
		}
	})

	t.Run("UnknownDB", func(t *testing.T) {
		s, _, _, _, _, _, _, _ := setup(t)

		_, _, err := s.WriteLTXPageRangeFrom(context.Background(), "bkt", "nope", 1, io.Discard)
		if err != lfsb.ErrDatabaseNotFound {
			t.Fatalf("err = %v, want ErrDatabaseNotFound", err)
		}
	})

	t.Run("UnalignedMinTXID", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())

		data1, data2, data3 := p512('1'), p512('2'), p512('3')
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header: ltx.Header{Version: 1, PageSize: 512, Commit: 3, MinTXID: 1, MaxTXID: 5},
			Pages: []ltx.PageSpec{
				{Header: ltx.PageHeader{Pgno: 1}, Data: data1},
				{Header: ltx.PageHeader{Pgno: 2}, Data: data2},
				{Header: ltx.PageHeader{Pgno: 3}, Data: data3},
			},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}, {2, data2}, {3, data3}})},
		})

		_, _, err := s.WriteLTXPageRangeFrom(context.Background(), "bkt", "db", 3, io.Discard)
		if lfsb.ErrorCode(err) != lfsb.ENOCOMPACTION {
			t.Fatalf("ErrorCode = %q, want %q (partial ranges are never split)", lfsb.ErrorCode(err), lfsb.ENOCOMPACTION)
		}
	})
}

// ============================================================================
// G. StoreDatabase edge cases
// ============================================================================

func TestStoreEngine_StoreDatabase_Errors(t *testing.T) {
	t.Run("TruncatedHeader", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		body := append([]byte("SQLite format 3\x00"), bytes.Repeat([]byte{0}, 50-len("SQLite format 3\x00"))...)

		_, err := s.StoreDatabase(context.Background(), "bkt", "db", bytes.NewReader(body))
		if lfsb.ErrorCode(err) != "EBADHEADER" {
			t.Fatalf("ErrorCode = %q, want EBADHEADER (err=%v)", lfsb.ErrorCode(err), err)
		}
	})

	t.Run("BadMagic", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		body := bytes.Repeat([]byte{'z'}, 100)

		_, err := s.StoreDatabase(context.Background(), "bkt", "db", bytes.NewReader(body))
		if lfsb.ErrorCode(err) != "EBADHEADER" {
			t.Fatalf("ErrorCode = %q, want EBADHEADER (err=%v)", lfsb.ErrorCode(err), err)
		}
	})

	t.Run("TruncatedBody", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		full := testingutil.MakeSQLiteDB(t, 512, 10)
		truncated := full[:len(full)*6/10]

		_, err := s.StoreDatabase(context.Background(), "bkt", "db", bytes.NewReader(truncated))
		if err == nil || !strings.Contains(err.Error(), "read page") {
			t.Fatalf("err = %v, want containing %q", err, "read page")
		}

		if _, err := s.FindDBByName(context.Background(), "bkt", "db"); err != lfsb.ErrDatabaseNotFound {
			t.Fatalf("err = %v, want ErrDatabaseNotFound (nothing committed)", err)
		}
	})

	// TestStoreEngine_StoreDatabase_Errors/EmptyReader is a defect-exposing
	// subtest.
	//
	// EXPECTED-FAIL(hardening): SE-G1
	//
	// readSQLiteDatabaseHeader only special-cases io.ErrUnexpectedEOF (a
	// short-but-nonzero read); io.ReadFull on a *fully* empty reader
	// returns plain io.EOF (stdlib: "the error is EOF only if no bytes were
	// read"), which falls through to `return ord, hdr, err`, propagating
	// unwrapped io.EOF instead of an EBADHEADER lfsb.Error. Confirmed via a
	// standalone io.ReadFull(strings.NewReader(""), ...) check. Downstream,
	// lfsb.ErrorCode() maps this to "EINTERNAL" -- an HTTP layer keyed off
	// ErrorCode could surface a 500 instead of a 4xx for what is really a
	// client input-validation problem.
	t.Run("EmptyReader", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "SE-G1: StoreDatabase on a fully empty reader returns unwrapped io.EOF (ErrorCode=EINTERNAL) instead of EBADHEADER, because readSQLiteDatabaseHeader only special-cases io.ErrUnexpectedEOF, not the plain io.EOF io.ReadFull returns when zero bytes are read")

		s := newOpenStore(t, t.TempDir())
		_, err := s.StoreDatabase(context.Background(), "bkt", "db", strings.NewReader(""))
		if lfsb.ErrorCode(err) != "EBADHEADER" {
			t.Fatalf("ErrorCode = %q, want EBADHEADER (err=%v)", lfsb.ErrorCode(err), err)
		}
	})
}

func TestStoreEngine_StoreDatabase_PageSize64K(t *testing.T) {
	s := newOpenStore(t, t.TempDir())
	data := testingutil.MakeSQLiteDB(t, 65536, 10)

	pos, err := s.StoreDatabase(context.Background(), "bkt", "db", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if db.PageSize != 65536 {
		t.Fatalf("PageSize = %d, want 65536", db.PageSize)
	}

	var buf bytes.Buffer
	if err := s.WriteDatabaseTo(context.Background(), "bkt", "db", pos.TXID, &buf); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatal("round-tripped database bytes do not match original")
	}
}

func TestStoreEngine_StoreDatabase_ShrinkReplace(t *testing.T) {
	s := newOpenStore(t, t.TempDir())

	big := testingutil.MakeSQLiteDB(t, 4096, 200)
	if _, err := s.StoreDatabase(context.Background(), "bkt", "db", bytes.NewReader(big)); err != nil {
		t.Fatal(err)
	}

	small := testingutil.MakeSQLiteDB(t, 4096, 3)
	pos, err := s.StoreDatabase(context.Background(), "bkt", "db", bytes.NewReader(small))
	if err != nil {
		t.Fatal(err)
	}
	if pos.TXID != 2 {
		t.Fatalf("TXID = %s, want 2", pos.TXID)
	}

	var buf bytes.Buffer
	if err := s.WriteDatabaseTo(context.Background(), "bkt", "db", pos.TXID, &buf); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), small) {
		t.Fatal("round-tripped database bytes do not match small db")
	}

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	if db.Commit*db.PageSize >= uint32(len(big)) {
		t.Fatalf("db.Commit (%d pages) did not shrink relative to original", db.Commit)
	}

	snapshotSpec(t, s, "bkt", "db", pos.TXID)
}

// ============================================================================
// H. RestoreToTx extras
// ============================================================================

func TestStoreEngine_RestoreToTx_ChainOfRestores(t *testing.T) {
	s := newOpenStore(t, t.TempDir())

	data1 := p512('1')
	pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
	})
	data2 := p512('2')
	mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
	})

	lastTXID := ltx.TXID(2)
	assertIncreased := func(t *testing.T) ltx.TXID {
		t.Helper()
		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.Pos().TXID <= lastTXID {
			t.Fatalf("db.Pos().TXID = %s did not strictly increase past %s", db.Pos().TXID, lastTXID)
		}
		lastTXID = db.Pos().TXID
		return lastTXID
	}

	restored1, err := s.RestoreToTx(context.Background(), "bkt", "db", 1)
	if err != nil {
		t.Fatal(err)
	}
	if restored1 != 3 {
		t.Fatalf("restored1 = %s, want 3", restored1)
	}
	assertIncreased(t)

	db, err := s.FindDBByName(context.Background(), "bkt", "db")
	if err != nil {
		t.Fatal(err)
	}
	data4 := p512('4')
	mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
		Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 4, MaxTXID: 4, PreApplyChecksum: db.Pos().PostApplyChecksum},
		Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data4}},
		Trailer: ltx.Trailer{PostApplyChecksum: xorChk(db.Pos().PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data4}})},
	})
	assertIncreased(t)

	restored2, err := s.RestoreToTx(context.Background(), "bkt", "db", 3)
	if err != nil {
		t.Fatal(err)
	}
	if restored2 != 5 {
		t.Fatalf("restored2 = %s, want 5", restored2)
	}
	assertIncreased(t)

	var buf bytes.Buffer
	if err := s.WriteDatabaseTo(context.Background(), "bkt", "db", 5, &buf); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), data1) {
		t.Fatal("final restored state does not match state@1")
	}
}

func TestStoreEngine_RestoreToTx_Boundaries(t *testing.T) {
	t.Run("UnknownDB", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		if _, err := s.RestoreToTx(context.Background(), "bkt", "nope", 1); err != lfsb.ErrDatabaseNotFound {
			t.Fatalf("err = %v, want ErrDatabaseNotFound", err)
		}
	})

	t.Run("ZeroTXID", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		data1 := p512('1')
		pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
		})
		data2 := p512('2')
		pos2 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data2}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, []pageChk{{1, data2}})},
		})

		_, err := s.RestoreToTx(context.Background(), "bkt", "db", 0)
		if lfsb.ErrorCode(err) != "ENOTXID" {
			t.Fatalf("ErrorCode = %q, want ENOTXID (err=%v)", lfsb.ErrorCode(err), err)
		}

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.Pos() != pos2 {
			t.Fatalf("pos = %s, want unchanged %s", db.Pos(), pos2)
		}
	})

	t.Run("ToZeroCommitState", func(t *testing.T) {
		s := newOpenStore(t, t.TempDir())
		data1 := p512('1')
		pos1 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(0, nil, []pageChk{{1, data1}})},
		})
		pos2 := mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 0, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: pos1.PostApplyChecksum},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos1.PostApplyChecksum, []pageChk{{1, data1}}, nil)},
		})
		if pos2.PostApplyChecksum != ltx.ChecksumFlag {
			t.Fatalf("pos2.PostApplyChecksum = %s, want ChecksumFlag", pos2.PostApplyChecksum)
		}
		data3 := p512('3')
		mustWriteTx(t, s, "bkt", "db", &ltx.FileSpec{
			Header:  ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 3, MaxTXID: 3, PreApplyChecksum: pos2.PostApplyChecksum},
			Pages:   []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data3}},
			Trailer: ltx.Trailer{PostApplyChecksum: xorChk(pos2.PostApplyChecksum, nil, []pageChk{{1, data3}})},
		})

		restoredTXID, err := s.RestoreToTx(context.Background(), "bkt", "db", 2)
		if err != nil {
			t.Fatal(err)
		}
		if restoredTXID != 4 {
			t.Fatalf("restoredTXID = %s, want 4", restoredTXID)
		}

		var buf bytes.Buffer
		if err := s.WriteDatabaseTo(context.Background(), "bkt", "db", 4, &buf); err != nil {
			t.Fatal(err)
		}
		if buf.Len() != 0 {
			t.Fatalf("restored database length = %d, want 0", buf.Len())
		}

		db, err := s.FindDBByName(context.Background(), "bkt", "db")
		if err != nil {
			t.Fatal(err)
		}
		if db.Pos().PostApplyChecksum != ltx.ChecksumFlag {
			t.Fatalf("PostApplyChecksum = %s, want ChecksumFlag", db.Pos().PostApplyChecksum)
		}
	})
}

// ============================================================================
// I. Large / lock-page (gated)
// ============================================================================

func TestStoreEngine_WriteTx_AcrossLockPage(t *testing.T) {
	if testing.Short() {
		t.Skip("long running test, skipping in short mode")
	}

	s := newOpenStore(t, t.TempDir())
	blob := testingutil.NewStatefulBlob(0, 4096)
	lockPgno := ltx.LockPgno(4096)
	if lockPgno != 262145 {
		t.Fatalf("LockPgno(4096) = %d, want 262145", lockPgno)
	}

	// Extend exactly to the lock page boundary (commit 262144).
	r := blob.Extend(t, 1<<30)
	pos, err := s.WriteTx(context.Background(), "bkt", "db", r, nil)
	if err != nil {
		t.Fatal(err)
	}
	if pos != blob.Pos() {
		t.Fatalf("pos = %s, want %s", pos, blob.Pos())
	}

	// Extend across the lock page.
	r = blob.Extend(t, (1<<30)+(8<<20))
	pos, err = s.WriteTx(context.Background(), "bkt", "db", r, nil)
	if err != nil {
		t.Fatal(err)
	}
	if pos != blob.Pos() {
		t.Fatalf("pos = %s, want %s", pos, blob.Pos())
	}

	f, err := os.CreateTemp(t.TempDir(), "lockpage-snapshot-*.ltx")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if err := s.WriteSnapshotTo(context.Background(), "bkt", "db", pos.TXID, f); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}

	dec := ltx.NewDecoder(f)
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	if dec.Header().Commit <= lockPgno {
		t.Fatalf("Header.Commit = %d, want > %d", dec.Header().Commit, lockPgno)
	}

	var hdr ltx.PageHeader
	data := make([]byte, 4096)
	for {
		if err := dec.DecodePage(&hdr, data); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if hdr.Pgno == lockPgno {
			t.Fatalf("decoded page stream yielded the lock page pgno=%d", lockPgno)
		}
	}
	if err := dec.Close(); err != nil {
		t.Fatal(err)
	}
}
