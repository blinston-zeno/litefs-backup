package testingutil

import (
	"database/sql"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

// MakeSQLiteDB returns the raw bytes of a real SQLite database file with the
// given page size and a "test" table populated with the given number of rows.
func MakeSQLiteDB(tb testing.TB, pageSize, rows int) []byte {
	tb.Helper()

	f, err := os.CreateTemp(tb.TempDir(), "db")
	if err != nil {
		tb.Fatal(err)
	}

	db, err := sql.Open("sqlite3", f.Name())
	if err != nil {
		tb.Fatal(err)
	}

	if _, err := db.Exec(fmt.Sprintf(`PRAGMA page_size = %d`, pageSize)); err != nil {
		tb.Fatal(err)
	}
	if _, err := db.Exec(`VACUUM`); err != nil {
		tb.Fatal(err)
	}

	if _, err := db.Exec(`CREATE TABLE test (id INTEGER PRIMARY KEY AUTOINCREMENT, data TEXT)`); err != nil {
		tb.Fatal(err)
	}

	for i := 0; i < rows; i++ {
		if _, err := db.Exec(`INSERT INTO test (data) VALUES (?)`, strings.Repeat(strconv.Itoa(i), 512)); err != nil {
			tb.Fatal(err)
		}
	}

	if err := db.Close(); err != nil {
		tb.Fatal(err)
	}

	data, err := io.ReadAll(f)
	if err != nil {
		tb.Fatal(err)
	}

	if err := f.Close(); err != nil {
		tb.Fatal(err)
	}

	return data
}
