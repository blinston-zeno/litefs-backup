package testingutil

import (
	"database/sql"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	// The driver is not registered by the package itself (only by the
	// unexported test helpers in sqlite.go); blank-import it here explicitly
	// so this test file doesn't rely on that incidental registration.
	_ "github.com/mattn/go-sqlite3"
)

func TestGenerateDBIfNotExists(t *testing.T) {
	t.Run("CreatesValidSQLite", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "10mb.sqlite3")
		GenerateDBIfNotExists(t, path, 10<<20)

		fi, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Size() <= 10<<20 {
			t.Fatalf("size = %d, want > %d", fi.Size(), 10<<20)
		}

		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}

		if got, want := string(b[:16]), "SQLite format 3\x00"; got != want {
			t.Fatalf("header magic = %q, want %q", got, want)
		}

		pageSize := uint32(binary.BigEndian.Uint16(b[16:]))
		if pageSize == 1 {
			pageSize = 65536
		}
		pageN := binary.BigEndian.Uint32(b[28:])
		if got, want := int64(pageN)*int64(pageSize), fi.Size(); got != want {
			t.Fatalf("header page-count * page-size = %d, want file size %d", got, want)
		}

		db, err := sql.Open("sqlite3", path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()

		var integrity string
		if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
			t.Fatal(err)
		} else if integrity != "ok" {
			t.Fatalf("integrity_check = %q, want ok", integrity)
		}

		var rowCount int
		if err := db.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&rowCount); err != nil {
			t.Fatal(err)
		}
		const rowsPerTx = 10000
		if rowCount%rowsPerTx != 0 {
			t.Fatalf("row count %d is not a multiple of %d", rowCount, rowsPerTx)
		}
	})

	t.Run("SkipsExisting", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "10mb.sqlite3")
		GenerateDBIfNotExists(t, path, 10<<20)

		fi1, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}

		time.Sleep(10 * time.Millisecond)

		// Call again with a different size; should be a no-op since the file
		// already exists (this is a documented footgun: the size argument is
		// ignored for cached fixtures).
		GenerateDBIfNotExists(t, path, 20<<20)

		fi2, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}

		if fi1.ModTime() != fi2.ModTime() {
			t.Fatalf("mtime changed: %v -> %v", fi1.ModTime(), fi2.ModTime())
		}
		if fi1.Size() != fi2.Size() {
			t.Fatalf("size changed: %d -> %d", fi1.Size(), fi2.Size())
		}
	})

	t.Run("DeterministicWithinRun", func(t *testing.T) {
		dir := t.TempDir()
		aPath := filepath.Join(dir, "a.sqlite3")
		bPath := filepath.Join(dir, "b.sqlite3")

		GenerateDBIfNotExists(t, aPath, 1<<20)
		GenerateDBIfNotExists(t, bPath, 1<<20)

		aData, err := os.ReadFile(aPath)
		if err != nil {
			t.Fatal(err)
		}
		bData, err := os.ReadFile(bPath)
		if err != nil {
			t.Fatal(err)
		}

		if len(aData) != len(bData) {
			t.Fatalf("size mismatch: a=%d b=%d", len(aData), len(bData))
		}
		for i := range aData {
			if aData[i] != bData[i] {
				t.Fatalf("byte mismatch at offset %d: a=%02x b=%02x (fixture generation is not byte-deterministic; this "+
					"would invalidate cross-run golden checksums like TestStore_StoreDatabase/Multibatch)", i, aData[i], bData[i])
			}
		}
	})

	t.Run("NoTmpLeftover", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "10mb.sqlite3")
		GenerateDBIfNotExists(t, path, 10<<20)

		if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
			t.Fatalf("expected %s.tmp to not exist, stat err = %v", path, err)
		}
	})
}

func TestGenerateDBIfNotExistsBytes_MatchesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "1mb.sqlite3")

	data := GenerateDBIfNotExistsBytes(t, path, 1<<20)

	fileData, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != len(fileData) {
		t.Fatalf("size mismatch: bytes=%d file=%d", len(data), len(fileData))
	}
	for i := range data {
		if data[i] != fileData[i] {
			t.Fatalf("byte mismatch at offset %d", i)
		}
	}

	rd := GenerateDBIfNotExistsReader(t, path, 1<<20)
	rdData, err := io.ReadAll(rd)
	if err != nil {
		t.Fatal(err)
	}
	if len(rdData) != len(fileData) {
		t.Fatalf("size mismatch: reader=%d file=%d", len(rdData), len(fileData))
	}
	for i := range rdData {
		if rdData[i] != fileData[i] {
			t.Fatalf("byte mismatch at offset %d", i)
		}
	}
}
