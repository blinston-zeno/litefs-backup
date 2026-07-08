package sqliteutil

import (
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/mattn/go-sqlite3"
	"github.com/superfly/ltx"
)

// beginImmediateMaxAttempts bounds the retry loop in BeginImmediate (see
// below). At the backoff schedule used here this allows for several seconds
// of retrying, comfortably longer than the busy_timeout PRAGMA (driver.go)
// covers on its own, without ever blocking forever.
const beginImmediateMaxAttempts = 100

// BeginImmediate returns a transaction that has already acquired the write lock.
//
// F-19: db.Begin() first opens an ordinary deferred transaction (no locks
// taken yet); the "ROLLBACK; BEGIN IMMEDIATE" hack below then upgrades it to
// hold the write lock. Under concurrent writers this upgrade can be rejected
// with SQLITE_BUSY (including the BUSY_SNAPSHOT sub-case, which arises
// specifically from this deferred-then-upgraded pattern) even though the
// `busy_timeout` PRAGMA (driver.go) is set: busy_timeout drives sqlite's
// built-in busy handler for ordinary lock waits, but does not, by itself,
// guarantee this begin/upgrade dance always succeeds before it gives up,
// and go-sqlite3 surfaces both as the same "database is locked" error. That
// let concurrent writes to different databases intermittently fail instead
// of just waiting their turn. Retry (with jittered backoff, starting a fresh
// transaction each attempt) on that specific, transient class of error so
// callers only ever see it after genuinely exhausting the retry budget.
func BeginImmediate(db *sql.DB) (*sql.Tx, error) {
	var lastErr error
	for attempt := 0; attempt < beginImmediateMaxAttempts; attempt++ {
		if attempt > 0 {
			time.Sleep(beginImmediateBackoff(attempt))
		}

		tx, err := db.Begin()
		if err != nil {
			// db.Begin() itself issues a (deferred) BEGIN, which under
			// concurrent writers can also come back SQLITE_BUSY -- e.g. when
			// a peer's checkpoint/WAL activity transiently holds a lock. The
			// upgrade-retry below only ever saw errors from the "ROLLBACK;
			// BEGIN IMMEDIATE" Exec, so this busy escaped bare and callers
			// (WriteTx -> POST /db/tx) saw a raw "database is locked" mapped
			// to a 500 instead of just waiting their turn. Retry it on the
			// same transient class rather than surfacing it.
			if isBusyError(err) {
				lastErr = err
				continue
			}
			return nil, err
		}

		// HACK: This resets the transaction so that it starts with a write lock.
		// See: https://github.com/mattn/go-sqlite3/issues/400#issuecomment-598953685
		if _, err = tx.Exec("ROLLBACK; BEGIN IMMEDIATE"); err != nil {
			_ = tx.Rollback()

			if isBusyError(err) {
				lastErr = err
				continue
			}
			return nil, err
		}

		return tx, nil
	}
	return nil, fmt.Errorf("begin immediate: exceeded %d attempts, still busy: %w", beginImmediateMaxAttempts, lastErr)
}

// isBusyError reports whether err is a transient SQLITE_BUSY (or a
// sub-code of it, e.g. SQLITE_BUSY_SNAPSHOT) that is safe to retry with a
// fresh transaction.
func isBusyError(err error) bool {
	var sqliteErr sqlite3.Error
	if errors.As(err, &sqliteErr) {
		return sqliteErr.Code == sqlite3.ErrBusy
	}
	return false
}

// beginImmediateBackoff returns a small, jittered, capped backoff for retry
// attempt n (1-indexed by caller).
func beginImmediateBackoff(attempt int) time.Duration {
	base := time.Duration(attempt) * 2 * time.Millisecond
	if base > 50*time.Millisecond {
		base = 50 * time.Millisecond
	}
	return base + time.Duration(rand.Intn(5))*time.Millisecond
}

// Time represents a SQLite-specific implementation of non-nullable time.Time.
type Time time.Time

// Scan reads an LTX timestamp into t.
func (t *Time) Scan(src any) error {
	if src == nil {
		*(*time.Time)(t) = time.Time{}
		return nil
	}

	switch src := src.(type) {
	case string:
		v, err := ltx.ParseTimestamp(src)
		if err != nil {
			return err
		}
		*(*time.Time)(t) = v.UTC()
		return nil
	default:
		return fmt.Errorf("invalid time format: %T", src)
	}
}

// Value returns the time in LTX timestamp format.
func (t Time) Value() (driver.Value, error) {
	return ltx.FormatTimestamp((time.Time)(t)), nil
}

// NullTime represents a SQLite-specific implementation of nullable *time.Time.
type NullTime struct {
	Time  time.Time
	Valid bool // Valid is true if Time is not NULL
}

func NewNullTime(t *time.Time) *NullTime {
	if t == nil {
		return &NullTime{Valid: false}
	}
	return &NullTime{Time: *t, Valid: true}
}

// Scan reads an LTX timestamp into t.
func (n *NullTime) Scan(src any) error {
	if src == nil {
		*n = NullTime{Time: time.Time{}, Valid: false}
		return nil
	}

	switch src := src.(type) {
	case string:
		v, err := ltx.ParseTimestamp(src)
		if err != nil {
			return err
		}
		*n = NullTime{Time: v.UTC(), Valid: true}
		return nil
	default:
		return fmt.Errorf("invalid time format: %T", src)
	}
}

// Value returns the time in LTX timestamp format.
func (n NullTime) Value() (driver.Value, error) {
	if !n.Valid {
		return nil, nil
	}
	return ltx.FormatTimestamp(n.Time.UTC()), nil
}

// T returns the value as a *time.Time
func (n NullTime) T() *time.Time {
	if !n.Valid {
		return nil
	}
	t := n.Time // make a shallow copy & return that pointer
	return &t
}

// Checksum represents an LTX checksum that is stored as a BLOB in SQLite.
type Checksum uint64

// Scan an 8-byte BLOB as a checksum. Zero value is encoded as a NULL.
func (v *Checksum) Scan(src any) error {
	if src == nil {
		*v = 0
		return nil
	}

	switch src := src.(type) {
	case []byte:
		if len(src) != 8 {
			return fmt.Errorf("invalid ltx checksum length: %d", len(src))
		}
		*v = Checksum(binary.BigEndian.Uint64(src))
		return nil
	default:
		return fmt.Errorf("invalid checksum format: %T", src)
	}
}

// Value returns the time in RFC 3339 format.
func (v Checksum) Value() (driver.Value, error) {
	if v == 0 {
		return nil, nil
	}

	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	return b, nil
}
