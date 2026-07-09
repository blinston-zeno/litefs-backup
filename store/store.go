package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/amacneil/dbmate/v2/pkg/dbmate"
	_ "github.com/amacneil/dbmate/v2/pkg/driver/sqlite"
	"github.com/getsentry/sentry-go"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/db/migrations"
	"github.com/stephen/litefs-backup/db/sqliteutil"
	"github.com/superfly/ltx"
)

const (
	// CompactionLevelRestoreTarget is the default compaction level used to find an LTX file
	// suitable for restore to specific timestamp.
	//
	// This value corresponds with the granularity that restore requests can see.
	// Levels below CompactionLevelRestoreTarget effectively
	// become used for better write durability (writes after the L1
	// 10s window will be in durable storage) instead of for restorability.
	//
	// We choose a restore target higher than L1 to improve restore speed and usability,
	// since pulling many small L1 (default 10s granularity) files may take a while.
	CompactionLevelRestoreTarget = 2
)

type WriteTxOptions struct {
	AppendSnapshot bool
	Timestamp      time.Time

	// ExpectedPriorPos, when set, fixes the position that an AppendSnapshot
	// write is anchored to (its resulting min/max txid and pre-apply
	// checksum are derived from *ExpectedPriorPos, not from a fresh read of
	// the database's current position taken under the write lock here).
	//
	// RestoreToTx sets this to the position it observed before building the
	// (potentially slow, e.g. remote-fetched) restore snapshot: without it, a
	// write that commits in between would be silently spliced over -- the
	// restore would re-anchor to whatever the current position happens to be
	// at commit time and discard the intervening write with no conflict
	// signal (D1). With it, the contiguity check below compares the fresh
	// current position against this fixed expectation and surfaces a normal
	// ltx.PosMismatchError/EPOSMISMATCH conflict if they differ.
	//
	// Left nil (e.g. by StoreDatabase, which has no "as of" position and
	// always intends to append on top of whatever is current), the append
	// keeps the prior dynamic-re-anchor behavior.
	ExpectedPriorPos *ltx.Pos
}

func NewStore(config *lfsb.Config) *Store {
	return &Store{
		config:            config,
		path:              config.Path,
		CompactionEnabled: true,
		SnapshotInterval:  24 * time.Hour,
		// CompactionLevels holds ONLY the non-snapshot levels (index must == Level;
		// see CompactionLevels.Validate). The snapshot level (CompactionLevelSnapshot=9)
		// is handled specially and must NOT appear here — including it made the default
		// config fail Validate ("level out of order: 9, expected 4"), so lfsb-server
		// could not start (F-01/DEF-8, introduced by 42fab81), and also broke MaxLevel()
		// and the L3->snapshot chain. Snapshot retention (30d) is enforced separately
		// via SnapshotRetention (see EnforceRemoteRetention wiring, F-05).
		Levels: []*CompactionLevel{
			{Level: 0, Retention: 1 * time.Hour},
			{Level: 1, Interval: 10 * time.Second, Retention: 1 * time.Hour},
			{Level: 2, Interval: 5 * time.Minute, Retention: 30 * 24 * time.Hour},
			{Level: 3, Interval: 1 * time.Hour, Retention: 30 * 24 * time.Hour},
		},
		SnapshotRetention: 30 * 24 * time.Hour,
		Now: func() time.Time {
			return time.Now()
		},
	}
}

// WithTestTx opens a tx against the store. This is an escape hatch for testing.
func (s *Store) WithTestTx(t testing.TB, fn func(*sql.Tx)) {
	t.Helper()

	tx, err := sqliteutil.BeginImmediate(s.db)
	if err != nil {
		t.Fatalf("failed to open immediate tx: %v", err)
	}
	defer tx.Rollback()

	fn(tx)

	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit tx: %v", err)
	}
}

type Store struct {
	config        *lfsb.Config
	db            *sql.DB
	compactionMus [lfsb.CompactionLevelSnapshot + 1]sync.Mutex

	// lockFile holds an exclusive, advisory flock on lockFilePath (acquired
	// in Open, released in Close) that enforces the single-writer-per-data-path
	// invariant lfsb requires (see F-04/D8).
	lockFile *os.File

	// path is the directory where we store our data.
	path string

	// --- bucket-scoped singleton lease (see lease.go; D4, D6) ---
	//
	// leaseOwnerID/leaseHostname identify this Store instance for the
	// lifetime of one Open/Close cycle. leaseHeld caches the outcome of the
	// most recent live check (checkLease, or the heartbeat) purely for
	// introspection/Close's release decision -- it is never itself used to
	// gate a write; checkLease always re-verifies live. leaseCancel/leaseWG
	// govern the heartbeat goroutine started by startBucketLease.
	leaseOwnerID  string
	leaseHostname string
	leaseHeld     atomic.Bool
	leaseCancel   context.CancelFunc
	leaseWG       sync.WaitGroup

	// compactionCancel/compactionWG (G-11) track the per-level and snapshot
	// monitorCompactionLevel goroutines started by Open. Close cancels
	// compactionCancel and Wait()s on compactionWG BEFORE releasing the
	// bucket lease (stopBucketLease) and closing the sqlite handle, so an
	// in-flight ProcessCompaction can never call checkLease after the
	// lease's heartbeat has already stopped, nor run against a closed
	// *sql.DB.
	compactionCancel context.CancelFunc
	compactionWG     sync.WaitGroup

	RemoteClient StorageClient

	Levels CompactionLevels

	// SnapshotRetention is the retention for the special snapshot level
	// (CompactionLevelSnapshot), which is not part of the Levels slice.
	SnapshotRetention time.Duration

	Now func() time.Time

	// If true, compactions are run in background goroutines.
	// This is typically disabled for testing purposes.
	CompactionEnabled bool

	// Time between snapshots
	SnapshotInterval time.Duration
}

// Path returns the root data directory.
func (s *Store) Path() string { return s.path }

func (s *Store) dbLogger(cluster, database string) *slog.Logger {
	return slog.With(
		slog.String("cluster", cluster),
		slog.String("database", database),
	)
}

func (s *Store) Open(ctx context.Context) error {
	if s.RemoteClient == nil {
		return fmt.Errorf("remote storage client required")
	}
	if s.SnapshotInterval <= 0 {
		return fmt.Errorf("snapshot interval required")
	}
	if err := s.Levels.Validate(); err != nil {
		return err
	}

	// Create the configured data directory itself (F-11: the sqlite
	// metadata DB now lives INSIDE this directory, not its parent), so it
	// lands on the durable mount the operator pointed LFSB_DATA_PATH at.
	if err := os.MkdirAll(s.path, 0o755); err != nil {
		return err
	}

	// Acquire an exclusive, non-blocking lock on this data path before
	// touching anything else in it. lfsb must run as a singleton per data
	// path/bucket (see README); without this, a second instance pointed at
	// the same path would previously sail through the os.RemoveAll(TempDir())
	// below and destroy the first instance's in-flight temp files, and could
	// otherwise interleave writes against the same remote lineage (F-04/D8).
	if err := s.acquireSingletonLock(); err != nil {
		return err
	}

	// D4/D6: the flock above only protects THIS data path -- it doesn't stop
	// a different data path sharing the SAME remote bucket from interleaving
	// or clobbering writes. startBucketLease assigns this Store's lease
	// identity (and, if background compactions are enabled, starts the
	// renewal heartbeat); checkLease does the actual acquire-or-refuse check
	// live, immediately before every remote compaction/retention write. See
	// store/lease.go.
	s.startBucketLease(ctx)

	// Drop & recreate our "tmp" directory on the mount.
	// We use space on the mount so we don't get our IO throttled.
	if err := os.RemoveAll(s.TempDir()); err != nil {
		return err
	} else if err := os.MkdirAll(s.TempDir(), 0o777); err != nil {
		return err
	}

	path := filepath.Join(s.path, "server.db")

	// F-11 migration: pre-fix deployments had their sqlite metadata DB at
	// filepath.Dir(Path)/server.db - OUTSIDE the durable LFSB_DATA_PATH
	// mount. If we find one there (and nothing at the new location yet),
	// move it in so upgrading an existing deployment doesn't strand its
	// metadata outside the mount or silently start a fresh empty db.
	if err := migrateLegacyServerDB(filepath.Join(filepath.Dir(s.path), "server.db"), path); err != nil {
		return err
	}

	db, err := sql.Open("lfsb-sqlite", path)
	if err != nil {
		return err
	}
	s.db = db
	u, _ := url.Parse(fmt.Sprintf("sqlite:%s", path))
	dbm := dbmate.New(u)
	dbm.FS = migrations.FS
	dbm.AutoDumpSchema = false
	dbm.MigrationsDir = []string{"."}
	dbm.Log = io.Discard

	if err := dbm.CreateAndMigrate(); err != nil {
		return err
	}

	if s.CompactionEnabled {
		// G-11: derive a Store-owned cancelable context for the compaction
		// monitors so Close can stop them independently of whatever context
		// the caller passed to Open (which it may never cancel itself).
		compactionCtx, cancel := context.WithCancel(ctx)
		s.compactionCancel = cancel

		// Begin monitoring at each compaction level.
		for _, lvl := range s.Levels {
			lvl := lvl
			if lvl.Interval == 0 {
				continue
			}

			s.compactionWG.Add(1)
			go (func() error {
				defer sentry.Recover()
				defer s.compactionWG.Done()
				slog.InfoContext(ctx, "monitoring compaction", slog.Int("level", lvl.Level), slog.Duration("interval", lvl.Interval), slog.Duration("retention", lvl.Retention))
				s.monitorCompactionLevel(compactionCtx, lvl.Level)
				return nil
			})()
		}

		// Monitor snapshot compactions.
		s.compactionWG.Add(1)
		go (func() error {
			defer sentry.Recover()
			defer s.compactionWG.Done()
			s.monitorCompactionLevel(compactionCtx, lfsb.CompactionLevelSnapshot)
			return nil
		})()
	}

	return nil
}

// singletonLockFilename is the advisory lock file created inside a Store's
// data path to enforce that at most one Store (and therefore at most one
// lfsb-server process) can have that path open at a time.
const singletonLockFilename = ".lfsb.lock"

// acquireSingletonLock takes an exclusive, non-blocking flock on
// <path>/.lfsb.lock, failing fast with a clear error if another Store (in
// this process or another) already holds it. The lock is released by Close.
func (s *Store) acquireSingletonLock() error {
	f, err := os.OpenFile(filepath.Join(s.path, singletonLockFilename), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("open singleton lock file: %w", err)
	}

	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return lfsb.Errorf(lfsb.ErrorTypeConflict, "ESINGLETON",
			"data path %q is already locked by another lfsb-server instance; lfsb must run as a singleton per data path/bucket: %s", s.path, err)
	}

	s.lockFile = f
	return nil
}

// Close releases resources acquired by Open, including the metadata sqlite
// database handle, the bucket-scoped singleton lease (see lease.go), and the
// exclusive singleton lock on Path() (see Open / acquireSingletonLock). Safe
// to call even if Open was never called, or failed before acquiring them.
func (s *Store) Close() error {
	var err error

	// G-11: drain any in-flight compaction-monitor goroutines BEFORE
	// releasing the bucket lease or closing the sqlite handle they use (see
	// the compactionCancel/compactionWG field doc).
	if s.compactionCancel != nil {
		s.compactionCancel()
	}
	s.compactionWG.Wait()

	if lerr := s.stopBucketLease(); err == nil {
		err = lerr
	}

	if s.db != nil {
		err = s.db.Close()
		s.db = nil
	}

	if s.lockFile != nil {
		_ = syscall.Flock(int(s.lockFile.Fd()), syscall.LOCK_UN)
		if cerr := s.lockFile.Close(); err == nil {
			err = cerr
		}
		s.lockFile = nil
	}

	return err
}

// migrateLegacyServerDB moves a pre-F-11 metadata DB (and its WAL/SHM
// sidecar files, since the db is opened in WAL mode) from oldPath to
// newPath, best-effort. It is a no-op if newPath already exists (already
// migrated, or a fresh install) or if oldPath does not exist.
func migrateLegacyServerDB(oldPath, newPath string) error {
	if oldPath == newPath {
		return nil
	}
	if _, err := os.Stat(newPath); err == nil {
		return nil // already at the new location
	}
	if _, err := os.Stat(oldPath); err != nil {
		return nil // nothing to migrate
	}

	if err := os.Rename(oldPath, newPath); err != nil {
		return fmt.Errorf("migrate legacy metadata db from %s to %s: %w", oldPath, newPath, err)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(oldPath + suffix); err == nil {
			if err := os.Rename(oldPath+suffix, newPath+suffix); err != nil {
				return fmt.Errorf("migrate legacy metadata db sidecar %s: %w", oldPath+suffix, err)
			}
		}
	}
	return nil
}

// TempDir returns a "tmp" directory under the data directory for temporary files.
func (s *Store) TempDir() string { return filepath.Join(s.path, "tmp") }

func (s *Store) createTemp(pattern string) (*os.File, error) {
	return os.CreateTemp(s.TempDir(), pattern)
}

// WriteTx appends an LTX file to a database.
func (s *Store) WriteTx(ctx context.Context, cluster, database string, r io.Reader, opt *WriteTxOptions) (ltx.Pos, error) {
	logger := s.dbLogger(cluster, database)
	if opt == nil {
		opt = &WriteTxOptions{}
	}

	// Reading the incoming LTX stream must finish BEFORE we take the sqlite
	// write lock (BeginImmediate) below. insertPages now streams pages from
	// this reader instead of pre-buffering the whole page set (F1/F2), but if
	// that reader is a slow/stalled network client, decoding it under the write
	// lock would pin the lock for the duration of the stall and block every
	// other writer to this store
	// (TestConcurrency_WriteTx_StalledClientDoesNotBlockOthers). A local
	// *os.File (RestoreToTx and StoreDatabase pass one) cannot stall, so decode
	// it directly. Any other reader (e.g. the POST /db/upload request body) is
	// first spooled to a temp file with a small fixed-size io.Copy buffer —
	// bounded memory, still no full page-set buffer (F1/F2) — then decoded from
	// local disk, where reads can't stall on the client.
	if _, ok := r.(*os.File); !ok {
		spool, err := s.createTemp("writetx-*.ltx")
		if err != nil {
			return ltx.Pos{}, fmt.Errorf("create spool temp: %w", err)
		}
		defer func() { _ = os.Remove(spool.Name()) }()
		defer func() { _ = spool.Close() }()
		if _, err := io.Copy(spool, r); err != nil {
			return ltx.Pos{}, fmt.Errorf("spool ltx: %w", err)
		}
		if _, err := spool.Seek(0, io.SeekStart); err != nil {
			return ltx.Pos{}, fmt.Errorf("seek spool: %w", err)
		}
		r = spool
	}

	dec := ltx.NewDecoder(r)
	if err := dec.DecodeHeader(); err != nil {
		return ltx.Pos{}, lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADLTX", "decode header: %s", err)
	}
	hdr := dec.Header()

	if opt.AppendSnapshot && !hdr.IsSnapshot() {
		return ltx.Pos{}, fmt.Errorf("ltx file must be a snapshot to append")
	}

	// Override the header timestamp, if requested.
	timestamp := time.UnixMilli(hdr.Timestamp).UTC()
	if !opt.Timestamp.IsZero() {
		timestamp = opt.Timestamp.UTC()
	}

	tx, err := sqliteutil.BeginImmediate(s.db)
	if err != nil {
		return ltx.Pos{}, err
	}
	defer tx.Rollback()

	// Lookup the database entry so we have a database ID to work with.
	db := &DB{
		Cluster: cluster,
		Name:    database,
	}
	if err := createDBIfNotExist(ctx, tx, db); err != nil {
		return ltx.Pos{}, fmt.Errorf("create database: %w", err)
	}

	if db.PageSize == 0 {
		db.PageSize = hdr.PageSize
	} else if db.PageSize != hdr.PageSize {
		return ltx.Pos{}, lfsb.ErrPageSizeMismatch
	}

	minTXID := hdr.MinTXID
	maxTXID := hdr.MaxTXID
	preApplyChecksum := hdr.PreApplyChecksum

	// If this is a restore or a replacement, update the header to be contiguous
	// with the previous transaction. See WriteTxOptions.ExpectedPriorPos: when
	// the caller supplied a fixed prior position, anchor to that instead of a
	// fresh read of db's current position, so the contiguity check just below
	// actually checks something (a concurrent write is a real conflict, not a
	// silent re-anchor).
	if opt.AppendSnapshot {
		anchor := db.Pos()
		if opt.ExpectedPriorPos != nil {
			anchor = *opt.ExpectedPriorPos
		}
		minTXID = anchor.TXID + 1
		maxTXID = anchor.TXID + 1
		preApplyChecksum = anchor.PostApplyChecksum
	}

	// Verify that LTX file is contiguous.
	if (db.Pos() != ltx.Pos{
		TXID:              ltx.TXID(minTXID - 1),
		PostApplyChecksum: preApplyChecksum,
	}) {
		logger.Debug("tx position mismatch",
			slog.String("pos", db.Pos().String()),
			slog.Group("ltx",
				slog.String("min_txid", ltx.TXID(minTXID).String()),
				slog.String("pre_apply_checksum", fmt.Sprintf("%x016x", preApplyChecksum)),
			),
		)
		return ltx.Pos{}, ltx.NewPosMismatchError(db.Pos())
	}

	txn := &Txn{
		DBID:              db.ID,
		MinTXID:           minTXID,
		MaxTXID:           maxTXID,
		PageSize:          hdr.PageSize,
		Commit:            hdr.Commit,
		Timestamp:         timestamp,
		PreApplyChecksum:  preApplyChecksum,
		PostApplyChecksum: ltx.ChecksumFlag, // temporary, updated before end of tx
	}

	if err := createTxn(ctx, tx, txn); err != nil {
		return ltx.Pos{}, fmt.Errorf("create txn: %w", err)
	}

	// Stream pages directly from the decoder into the database, inserting as
	// we go rather than buffering the entire decoded page set in memory first
	// (F1/F2: a multi-hundred-MB/GB LTX file used to require an equal amount
	// of heap here). Returns a rolling post apply checksum.
	postApplyChecksum, err := insertPages(ctx, tx, db, txn, dec)
	if err != nil {
		return ltx.Pos{}, fmt.Errorf("insert pages: %w", err)
	}

	// Read trailer once we've finished with pages. We'll attach the post-apply
	// checksum to indicate that this is the final write of the batch.
	if err := dec.Close(); err != nil {
		return ltx.Pos{}, lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADLTX", "close ltx decoder: %s", err)
	}
	trailerPostApplyChecksum := dec.Trailer().PostApplyChecksum

	// Verify resulting checksum matches the incoming trailer's post-apply checksum.
	if trailerPostApplyChecksum != postApplyChecksum {
		return ltx.Pos{}, lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADCHECKSUM", "incorrect post-apply checksum of %016x, expected %016x",
			trailerPostApplyChecksum, postApplyChecksum)
	}

	// Update write fields and the rolling checksum.
	txn.PostApplyChecksum = postApplyChecksum
	if _, err := tx.Exec(`
		UPDATE txns
		SET post_apply_checksum = ?
		WHERE db_id = ? AND min_txid = ? AND max_txid = ?
	`,
		sqliteutil.Checksum(postApplyChecksum),
		db.ID,
		minTXID,
		maxTXID,
	); err != nil {
		return ltx.Pos{}, fmt.Errorf("finalize txn state: %w", err)
	}

	// Request L1 compaction.
	if err := requestCompaction(ctx, tx, db.ID, 1, int(rand.Int63())); err != nil {
		return ltx.Pos{}, fmt.Errorf("request compaction: %w", err)
	}

	if minTXID == 1 {
		logger.Info("database created", slog.Int64("size", int64(hdr.Commit)*int64(hdr.PageSize)))
	}

	if err := tx.Commit(); err != nil {
		return ltx.Pos{}, err
	}

	logger.Debug("tx written",
		slog.String("pos", txn.PostApplyPos().String()))

	return ltx.Pos{
		TXID:              txn.MaxTXID,
		PostApplyChecksum: txn.PostApplyChecksum,
	}, nil
}

// FindDBByName returns a database entry by cluster/name.
func (s *Store) FindDBByName(ctx context.Context, cluster, name string) (*DB, error) {
	return findDBByName(ctx, s.db, cluster, name)
}

func (s *Store) FindDBsByCluster(ctx context.Context, cluster string) ([]*DB, error) {
	return findDBsByCluster(ctx, s.db, cluster)
}

// FindClusters returns a list of all clusters in the store.
func (s *Store) FindClusters(ctx context.Context) ([]string, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	return findClusters(ctx, tx)
}

// WriteLTXPageRangeFrom writes a compacted LTX file for all updated pages since minTXID inclusive.
// Returns the maximum transaction ID read up to. Returns ENOCOMPACTION if no transactions found.
func (s *Store) WriteLTXPageRangeFrom(ctx context.Context, cluster, database string, minTXID ltx.TXID, w io.Writer) (ltx.Header, ltx.Trailer, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return ltx.Header{}, ltx.Trailer{}, err
	}
	defer func() { _ = tx.Rollback() }()

	db, err := findDBByName(ctx, tx, cluster, database)
	if err != nil {
		return ltx.Header{}, ltx.Trailer{}, err
	}

	var txnN int
	var maxTXID ltx.TXID
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*), IFNULL(MAX(max_txid),0)
		FROM txns
		WHERE db_id = ? AND min_txid >= ?
	`,
		db.ID, minTXID,
	).Scan(
		&txnN, &maxTXID,
	); err != nil {
		return ltx.Header{}, ltx.Trailer{}, fmt.Errorf("count pending txns: %w", err)
	} else if txnN == 0 {
		return ltx.Header{}, ltx.Trailer{}, lfsb.Errorf(lfsb.ErrorTypeNotFound, lfsb.ENOCOMPACTION, "no compaction") // no new data, skip compaction
	}

	header, trailer, err := writeLTXPageRangeTo(ctx, tx, db, minTXID, maxTXID, w)
	if err != nil {
		return ltx.Header{}, ltx.Trailer{}, err
	}
	return header, trailer, nil
}

// FindTXIDByTimestamp returns the TX closest to the given timestamp.
func (s *Store) FindTXIDByTimestamp(ctx context.Context, cluster, database string, timestamp time.Time) (ltx.TXID, error) {
	path, err := s.FindStoragePathByTimestamp(ctx, cluster, database, timestamp)
	if err != nil {
		return 0, err
	}
	return path.MaxTXID, nil
}

func (s *Store) FindStoragePathByTimestamp(ctx context.Context, cluster, database string, timestamp time.Time) (StoragePath, error) {
	// Start at level 2, which is relatively low granularity and long retention and go
	// upper looking for older data.
	for level := CompactionLevelRestoreTarget; s.Levels.IsValidLevel(level); level = s.Levels.NextLevel(level) {
		paths, err := FindStoragePaths(ctx, s.RemoteClient, cluster, database, level, func(p StoragePath) (bool, error) {
			md, err := s.RemoteClient.Metadata(ctx, p)
			if errors.Is(err, os.ErrNotExist) {
				// Path was concurrently removed (e.g. by retention) between
				// the iterator listing it and us fetching its metadata.
				// Retention always prunes the oldest files first, so a path
				// that vanishes mid-scan is virtually certain to be at or
				// before the target timestamp -- treat it as a match and
				// keep scanning rather than aborting the whole lookup.
				return true, nil
			} else if err != nil {
				return false, err
			}
			if !md.Timestamp.After(timestamp) {
				return true, nil
			}

			return false, ErrStopIter
		})
		if err != nil {
			return StoragePath{}, err
		}

		if len(paths) > 0 {
			return paths[len(paths)-1], nil
		}
	}

	return StoragePath{}, lfsb.ErrTimestampNotAvailable

}

// RestoreToTx restores the database to the give TX ID.
func (s *Store) RestoreToTx(ctx context.Context, cluster, database string, txID ltx.TXID) (ltx.TXID, error) {
	logger := s.dbLogger(cluster, database)

	// Read TXID + post-apply checksum from last LTX file. This read happens
	// outside any write lock, so on its own it can be momentarily stale
	// relative to a writer that is in the middle of committing: a txID that a
	// concurrent writer commits microseconds after this read would otherwise
	// spuriously look "not available" (D2). Give such an in-flight commit a
	// brief, bounded window to land before giving up, rather than failing on
	// a read that was simply taken a moment too early.
	db, err := s.FindDBByName(ctx, cluster, database)
	if err != nil {
		return 0, err
	}
	pos := db.Pos()

	const (
		availabilityRetryLimit    = 200
		availabilityRetryInterval = 500 * time.Microsecond
	)
	for attempt := 0; txID > pos.TXID; attempt++ {
		if attempt >= availabilityRetryLimit {
			logger.Debug("restore to non-existing pos requested",
				slog.String("pos", pos.String()),
				slog.String("tx", txID.String()),
			)
			return 0, lfsb.ErrTxNotAvailable
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(availabilityRetryInterval):
		}
		if db, err = s.FindDBByName(ctx, cluster, database); err != nil {
			return 0, err
		}
		pos = db.Pos()
	}

	if txID == pos.TXID {
		logger.Debug("restore to last pos requested",
			slog.String("pos", pos.String()),
			slog.String("tx", txID.String()),
		)
		return pos.TXID, nil
	}

	logger.Info("fetching database for restore",
		slog.String("pos", pos.String()),
		slog.String("tx", txID.String()))

	// Write a full snapshot at the given TXID to a temporary file so we don't
	// block the database when we apply the diff under a write transaction.
	f, err := s.createTemp("restore-*.ltx")
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	defer func() { _ = f.Close() }()

	if err := s.WriteSnapshotTo(ctx, cluster, database, txID, f); err != nil {
		return 0, fmt.Errorf("write snapshot to temp file: %w", err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}

	// pos was observed above, before the potentially slow snapshot fetch
	// (which may hit remote storage). Pass it through as ExpectedPriorPos so
	// WriteTx re-validates it under the write lock, immediately before
	// appending: a write that committed while the snapshot was being built
	// now surfaces as a normal ltx.PosMismatchError/EPOSMISMATCH conflict
	// instead of being silently discarded by re-anchoring on top of it (D1).
	// The caller is expected to retry the restore (against a fresh position)
	// on that error, exactly as it would for any other optimistic-concurrency
	// write conflict.
	newPos, err := s.WriteTx(ctx, cluster, database, f, &WriteTxOptions{
		AppendSnapshot:   true,
		Timestamp:        s.Now(),
		ExpectedPriorPos: &pos,
	})
	if err != nil {
		return 0, err
	}

	logger.Info("database restored", slog.Any("to", txID), slog.Any("newPos", newPos))

	return newPos.TXID, nil
}

// FindRestoreTargetByTXID resolves the restore target for a txid restore using
// the same local-first order as POST /db/restore (RestoreToTx -> WriteSnapshotTo):
// an exact local txn in the L0 window is preferred, and only when the txid is
// not held locally does it consult the remote compaction plan (which, per the
// exact-landing rule in CalcSnapshotPlan, must land exactly on txID). It returns
// the resolved TXID and its timestamp so the dry-run GET /db/restore/check never
// 404s a txid the real restore would serve from local storage (F-21).
func (s *Store) FindRestoreTargetByTXID(ctx context.Context, cluster, database string, txID ltx.TXID) (ltx.TXID, time.Time, error) {
	// Local-first: does the local store hold an exact snapshot for txID? This
	// mirrors WriteLocalSnapshotTo, the first thing RestoreToTx consults.
	tx, err := s.db.Begin()
	if err != nil {
		return 0, time.Time{}, err
	}
	db, err := findDBByName(ctx, tx, cluster, database)
	if err != nil {
		_ = tx.Rollback()
		return 0, time.Time{}, err
	}
	txn, txnErr := findTxnByMaxTXID(ctx, tx, db.ID, txID)
	_ = tx.Rollback()
	if txnErr == nil {
		return txn.MaxTXID, txn.Timestamp, nil
	}
	if lfsb.ErrorCode(txnErr) != "ENOTXID" {
		return 0, time.Time{}, txnErr
	}

	// Fall back to the remote compaction plan. CalcSnapshotPlan enforces the
	// exact-landing rule (F-02), so this surfaces ENOTXID rather than resolving
	// to a coarser, older boundary.
	paths, err := CalcSnapshotPlan(ctx, s.RemoteClient, cluster, database, txID)
	if err != nil {
		return 0, time.Time{}, err
	}
	path := paths[len(paths)-1]
	md, err := s.RemoteClient.Metadata(ctx, path)
	if err != nil {
		return 0, time.Time{}, err
	}
	return path.MaxTXID, md.Timestamp, nil
}

// StoreDatabase stores a SQLite database read from rd as a single LTX file on
// top of any existing LTX files.
func (s *Store) StoreDatabase(ctx context.Context, cluster, database string, source io.Reader) (ltx.Pos, error) {
	source, hdr, err := readSQLiteDatabaseHeader(source)
	if err != nil {
		return ltx.Pos{}, fmt.Errorf("read sqlite header: %w", err)
	}

	// Rewrite database to LTX temp file.
	tempFile, err := s.createTemp("store-*.ltx")
	if err != nil {
		return ltx.Pos{}, err
	}
	defer func() { _ = os.Remove(tempFile.Name()) }()
	defer func() { _ = tempFile.Close() }()

	enc := ltx.NewEncoder(tempFile)
	if err := enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		PageSize:  hdr.pageSize,
		Commit:    hdr.pageN,
		MinTXID:   1,
		MaxTXID:   1,
		Timestamp: s.Now().UnixMilli(),
	}); err != nil {
		return ltx.Pos{}, fmt.Errorf("encode ltx header: %w", err)
	}

	data := make([]byte, hdr.pageSize)
	var postApplyChecksum ltx.Checksum
	for pgno := uint32(1); pgno <= hdr.pageN; pgno++ {
		if _, err := io.ReadFull(source, data); err == io.ErrUnexpectedEOF || err == io.EOF {
			return ltx.Pos{}, lfsb.Errorf(lfsb.ErrorTypeUnprocessable, "EBADHEADER", "truncated database body: read page %d: %s", pgno, err)
		} else if err != nil {
			return ltx.Pos{}, fmt.Errorf("read page %d: %w", pgno, err)
		}

		if pgno == ltx.LockPgno(hdr.pageSize) {
			continue
		}

		postApplyChecksum = ltx.ChecksumFlag | (postApplyChecksum ^ ltx.ChecksumPage(pgno, data))

		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data); err != nil {
			return ltx.Pos{}, fmt.Errorf("encode page %d: %w", pgno, err)
		}
	}

	enc.SetPostApplyChecksum(postApplyChecksum)
	if err := enc.Close(); err != nil {
		return ltx.Pos{}, fmt.Errorf("close ltx encoder: %w", err)
	} else if _, err := tempFile.Seek(0, io.SeekStart); err != nil {
		return ltx.Pos{}, err
	}

	pos, err := s.WriteTx(ctx, cluster, database, tempFile, &WriteTxOptions{AppendSnapshot: true})
	if err != nil {
		return ltx.Pos{}, err
	}

	logger := s.dbLogger(cluster, database)
	logger.InfoContext(ctx, "database stored",
		slog.Any("tx", pos.TXID))

	return pos, nil
}

const (
	SQLITE_DATABASE_HEADER_STRING = "SQLite format 3\x00"

	SQLITE_DATABASE_HEADER_SIZE = 100
)

type sqliteDatabaseHeader struct {
	pageSize uint32
	pageN    uint32
}

func readSQLiteDatabaseHeader(rd io.Reader) (ord io.Reader, hdr sqliteDatabaseHeader, err error) {
	b := make([]byte, SQLITE_DATABASE_HEADER_SIZE)
	if _, err := io.ReadFull(rd, b); err == io.ErrUnexpectedEOF || err == io.EOF {
		return ord, hdr, lfsb.Errorf(lfsb.ErrorTypeUnprocessable, "EBADHEADER", "invalid database header")
	} else if err != nil {
		return ord, hdr, err
	} else if !bytes.Equal(b[:len(SQLITE_DATABASE_HEADER_STRING)], []byte(SQLITE_DATABASE_HEADER_STRING)) {
		return ord, hdr, lfsb.Errorf(lfsb.ErrorTypeUnprocessable, "EBADHEADER", "invalid database header")
	}

	hdr.pageSize = uint32(binary.BigEndian.Uint16(b[16:]))
	hdr.pageN = binary.BigEndian.Uint32(b[28:])
	if hdr.pageSize == 1 {
		hdr.pageSize = 65536
	}

	ord = io.MultiReader(bytes.NewReader(b), rd)

	return ord, hdr, nil
}

// DBInfo holds basic info about a single database.
type DBInfo struct {
	Name            string
	RestorablePaths []StoragePath
}

func (s *Store) Info(ctx context.Context, cluster, database string, all bool) (*DBInfo, error) {
	info := &DBInfo{Name: database}

	// We are restoring from level 2, so for now just list min/max L2 timestamps.
	paths, err := FindStoragePaths(ctx, s.RemoteClient, cluster, database, CompactionLevelRestoreTarget, nil)
	if err != nil {
		return nil, err
	} else if len(paths) == 0 {
		return info, nil // no files at level, not available for restore
	}

	// Fetch upper timestamp bound from last available path.
	last, err := s.RemoteClient.Metadata(ctx, paths[len(paths)-1])
	if err != nil {
		return nil, err
	}
	paths[len(paths)-1].Metadata = last

	info.RestorablePaths = paths
	if !all {
		info.RestorablePaths = []StoragePath{paths[0], paths[len(paths)-1]}
	}

	if err := AttachMetadata(ctx, s.RemoteClient, info.RestorablePaths, 32); err != nil {
		return nil, err
	}

	return info, nil
}
