package testingutil

import (
	"bytes"
	"database/sql"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/superfly/ltx"
)

// SQLiteVersion is one committed state of an evolving real SQLite database.
type SQLiteVersion struct {
	Bytes []byte           // full DB file image after this commit (journal_mode=DELETE, fully checkpointed)
	Rows  map[int64]string // SELECT id, v FROM t — the row-level oracle
}

// MakeSQLiteHistory builds nVersions successive states of one real SQLite DB.
// pageSize is set via PRAGMA page_size before table creation; journal_mode=DELETE.
// Version i mutates: INSERT 20 rows, UPDATE 5 existing (if any), DELETE 2 existing
// (if any), driven by rand.New(rand.NewSource(seed)) for determinism, then closes
// the handle and snapshots the file bytes + rows.
func MakeSQLiteHistory(tb testing.TB, pageSize, nVersions int, seed int64) []SQLiteVersion {
	tb.Helper()
	return MakeSQLiteHistoryWith(tb, pageSize, nVersions, seed, nil)
}

// MakeSQLiteHistoryWith is a variant of MakeSQLiteHistory that additionally
// invokes mutators[i] (if present) against the open handle after the standard
// per-version mutation for version i (0-indexed), before that version's state
// is snapshotted. Used to inject shrink-producing mutations (e.g. DELETE FROM
// t; VACUUM;) at a specific version.
func MakeSQLiteHistoryWith(tb testing.TB, pageSize, nVersions int, seed int64, mutators map[int]func(testing.TB, *sql.DB)) []SQLiteVersion {
	tb.Helper()

	dir := tb.TempDir()
	path := filepath.Join(dir, "history.sqlite3")

	rng := rand.New(rand.NewSource(seed))
	versions := make([]SQLiteVersion, 0, nVersions)

	var nextID int64 = 1

	for i := 0; i < nVersions; i++ {
		db, err := sql.Open("sqlite3", path)
		if err != nil {
			tb.Fatalf("open history db (version %d): %v", i, err)
		}

		if i == 0 {
			if _, err := db.Exec(fmt.Sprintf(`PRAGMA page_size = %d`, pageSize)); err != nil {
				tb.Fatalf("set page_size: %v", err)
			}
			if _, err := db.Exec(`PRAGMA journal_mode = DELETE`); err != nil {
				tb.Fatalf("set journal_mode: %v", err)
			}
			if _, err := db.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
				tb.Fatalf("create table: %v", err)
			}
		}

		existing, err := queryExistingIDs(db)
		if err != nil {
			tb.Fatalf("query existing ids (version %d): %v", i, err)
		}
		rng.Shuffle(len(existing), func(a, b int) { existing[a], existing[b] = existing[b], existing[a] })

		var updateIDs, deleteIDs []int64
		if n := len(existing); n > 0 {
			un := 5
			if un > n {
				un = n
			}
			updateIDs = existing[:un]

			rest := existing[un:]
			dn := 2
			if dn > len(rest) {
				dn = len(rest)
			}
			deleteIDs = rest[:dn]
		}

		for _, id := range updateIDs {
			v := fmt.Sprintf("u%d-%d-%d", i, id, rng.Intn(1_000_000))
			if _, err := db.Exec(`UPDATE t SET v = ? WHERE id = ?`, v, id); err != nil {
				tb.Fatalf("update row %d (version %d): %v", id, i, err)
			}
		}
		for _, id := range deleteIDs {
			if _, err := db.Exec(`DELETE FROM t WHERE id = ?`, id); err != nil {
				tb.Fatalf("delete row %d (version %d): %v", id, i, err)
			}
		}
		for j := 0; j < 20; j++ {
			v := fmt.Sprintf("v%d-%d-%d", i, j, rng.Intn(1_000_000))
			if _, err := db.Exec(`INSERT INTO t (id, v) VALUES (?, ?)`, nextID, v); err != nil {
				tb.Fatalf("insert row (version %d): %v", i, err)
			}
			nextID++
		}

		if fn, ok := mutators[i]; ok {
			fn(tb, db)

			// Resync the id counter in case the mutator inserted its own
			// rows (e.g. via auto-assigned rowids) so subsequent standard
			// mutations don't collide with them.
			var maxID int64
			if err := db.QueryRow(`SELECT COALESCE(MAX(id), 0) FROM t`).Scan(&maxID); err != nil {
				tb.Fatalf("resync id counter (version %d): %v", i, err)
			}
			if maxID+1 > nextID {
				nextID = maxID + 1
			}
		}

		rows, err := queryAllRows(db)
		if err != nil {
			tb.Fatalf("query rows (version %d): %v", i, err)
		}

		if err := db.Close(); err != nil {
			tb.Fatalf("close history db (version %d): %v", i, err)
		}

		data, err := os.ReadFile(path)
		if err != nil {
			tb.Fatalf("read history db bytes (version %d): %v", i, err)
		}

		versions = append(versions, SQLiteVersion{
			Bytes: append([]byte(nil), data...),
			Rows:  rows,
		})
	}

	return versions
}

func queryExistingIDs(db *sql.DB) ([]int64, error) {
	rows, err := db.Query(`SELECT id FROM t ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func queryAllRows(db *sql.DB) (map[int64]string, error) {
	rows, err := db.Query(`SELECT id, v FROM t`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	m := make(map[int64]string)
	for rows.Next() {
		var id int64
		var v string
		if err := rows.Scan(&id, &v); err != nil {
			return nil, err
		}
		m[id] = v
	}
	return m, rows.Err()
}

// PageDiffLTX encodes an LTX file containing exactly the pages that differ
// between prev and curr (plus pages beyond len(prev) when the DB grew), with:
//
//	MinTXID = MaxTXID = pos.TXID+1, PreApplyChecksum = pos.PostApplyChecksum,
//	Commit = len(curr)/pageSize, Timestamp = ts.UnixMilli().
//
// PostApplyChecksum is computed over ALL pages of curr (skipping
// ltx.LockPgno(pageSize)), i.e. ltx.ChecksumFlag | XOR(ltx.ChecksumPage(pgno, page)).
//
// prev == nil means snapshot (all pages, MinTXID=1).
//
// Returns the reader plus the new pos for chaining.
func PageDiffLTX(tb testing.TB, prev, curr []byte, pageSize uint32, pos ltx.Pos, ts time.Time) (io.Reader, ltx.Pos) {
	tb.Helper()

	lockPgno := ltx.LockPgno(pageSize)
	nCurrPages := uint32(len(curr)) / pageSize
	nPrevPages := uint32(len(prev)) / pageSize

	isSnapshot := prev == nil

	minTXID := pos.TXID + 1
	maxTXID := minTXID
	preApplyChecksum := pos.PostApplyChecksum
	if isSnapshot {
		minTXID = 1
		maxTXID = 1
		preApplyChecksum = 0
		nPrevPages = 0
	}

	var buf bytes.Buffer
	enc := ltx.NewEncoder(&buf)
	if err := enc.EncodeHeader(ltx.Header{
		Version:          ltx.Version,
		PageSize:         pageSize,
		Commit:           nCurrPages,
		MinTXID:          minTXID,
		MaxTXID:          maxTXID,
		Timestamp:        ts.UnixMilli(),
		PreApplyChecksum: preApplyChecksum,
	}); err != nil {
		tb.Fatalf("encode ltx header: %v", err)
	}

	var postApplyChecksum ltx.Checksum
	for pgno := uint32(1); pgno <= nCurrPages; pgno++ {
		page := curr[(pgno-1)*pageSize : pgno*pageSize]

		if pgno != lockPgno {
			postApplyChecksum = ltx.ChecksumFlag | (postApplyChecksum ^ ltx.ChecksumPage(pgno, page))
		} else {
			continue // lock page is never encoded & never contributes to the checksum
		}

		changed := isSnapshot
		if !changed {
			if pgno > nPrevPages {
				changed = true
			} else {
				prevPage := prev[(pgno-1)*pageSize : pgno*pageSize]
				changed = !bytes.Equal(prevPage, page)
			}
		}

		if changed {
			if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, page); err != nil {
				tb.Fatalf("encode page %d: %v", pgno, err)
			}
		}
	}

	if nCurrPages == 0 {
		postApplyChecksum = ltx.ChecksumFlag
	}

	enc.SetPostApplyChecksum(postApplyChecksum)
	if err := enc.Close(); err != nil {
		tb.Fatalf("close ltx encoder: %v", err)
	}

	newPos := ltx.Pos{TXID: maxTXID, PostApplyChecksum: postApplyChecksum}
	return bytes.NewReader(buf.Bytes()), newPos
}

// RequireSQLiteEqual writes dbBytes to a temp file, opens it with the
// "sqlite3" driver, asserts PRAGMA integrity_check == "ok", asserts
// SELECT id, v FROM t equals wantRows exactly, and closes. Zero-length
// dbBytes with an empty/nil wantRows is accepted (empty database).
func RequireSQLiteEqual(tb testing.TB, dbBytes []byte, wantRows map[int64]string) {
	tb.Helper()

	if len(dbBytes) == 0 {
		if len(wantRows) != 0 {
			tb.Fatalf("empty database bytes but non-empty want rows: %v", wantRows)
		}
		return
	}

	f, err := os.CreateTemp(tb.TempDir(), "require-sqlite-equal-*.sqlite3")
	if err != nil {
		tb.Fatalf("create temp file: %v", err)
	}
	if _, err := f.Write(dbBytes); err != nil {
		tb.Fatalf("write temp file: %v", err)
	}
	if err := f.Close(); err != nil {
		tb.Fatalf("close temp file: %v", err)
	}

	db, err := sql.Open("sqlite3", f.Name())
	if err != nil {
		tb.Fatalf("open sqlite db: %v", err)
	}
	defer func() { _ = db.Close() }()

	var integrity string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
		tb.Fatalf("integrity_check: %v", err)
	} else if integrity != "ok" {
		tb.Fatalf("integrity_check failed: %s", integrity)
	}

	got, err := queryAllRows(db)
	if err != nil {
		tb.Fatalf("select rows: %v", err)
	}

	if len(got) != len(wantRows) {
		tb.Fatalf("row count mismatch: got %d rows %v, want %d rows %v", len(got), got, len(wantRows), wantRows)
	}
	for id, wantV := range wantRows {
		gotV, ok := got[id]
		if !ok {
			tb.Fatalf("missing row id=%d, want v=%q", id, wantV)
		} else if gotV != wantV {
			tb.Fatalf("row id=%d value mismatch: got %q, want %q", id, gotV, wantV)
		}
	}
}
