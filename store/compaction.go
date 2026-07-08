package store

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/db/sqliteutil"
	"github.com/superfly/ltx"
)

const (
	MaxCompactionFileN = 100
)

// monitorCompactionLevel periodically compacts the given level and updates the
// last compaction time for the level. This is used by higher levels to know
// how far in the future to compact to.
func (s *Store) monitorCompactionLevel(ctx context.Context, level int) {
	if level == 0 {
		panic("cannot monitor compactions for level zero")
	}

	logger := slog.With(slog.Int("level", level))

	nextCompactionAt := s.NextCompactionAt(level)
	logger.Debug("waiting for initial compaction", slog.Time("timestamp", nextCompactionAt))
	timer := time.NewTimer(time.Until(nextCompactionAt))
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			nextCompactionAt := s.NextCompactionAt(level)
			logger.Debug("begin compaction", slog.Time("next", nextCompactionAt))
			timer.Reset(time.Until(nextCompactionAt))
		}

		if err := s.ProcessCompactions(ctx, level); err != nil {
			logger.Error("compaction failure", slog.Any("err", err))
		}
	}
}

// NextCompactionAt returns the time until the next compaction occurs.
func (s *Store) NextCompactionAt(level int) time.Time {
	switch level {
	case lfsb.CompactionLevelSnapshot:
		return s.Now().Truncate(s.SnapshotInterval).Add(s.SnapshotInterval)
	default:
		return s.Levels[level].NextCompactionAt(s.Now())
	}
}

// ProcessCompactions attempts to process all compaction requests
// at the given level. Any individual compaction failures are logged.
func (s *Store) ProcessCompactions(ctx context.Context, dstLevel int) error {
	logger := slog.With(
		slog.Int("level", dstLevel),
	)

	// Acquire a local lock so we prevent simultaneuous compactions and also
	// so we can check if we are currently compacting.
	s.compactionMus[dstLevel].Lock()
	defer s.compactionMus[dstLevel].Unlock()

	reqs, err := findCompactionRequestsByLevel(ctx, s.db, dstLevel)
	if err != nil {
		return fmt.Errorf("find compaction requests: %w", err)
	} else if len(reqs) == 0 {
		return nil
	}

	// Iterate over pending requests and process them.
	for _, req := range reqs {
		if err := s.ProcessCompaction(ctx, req); err != nil {
			logger.Error("failed to process compaction", slog.Any("err", err))
		}
	}

	return nil
}

func (s *Store) ProcessCompaction(ctx context.Context, req *CompactionRequest) error {
	logger := s.dbLogger(req.Cluster, req.Database).With(
		slog.Int("level", req.Level),
	)

	tx, err := sqliteutil.BeginImmediate(s.db)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = s.CompactDBToLevel(ctx, tx, req.Cluster, req.Database, req.Level)
	if lfsb.ErrorCode(err) == lfsb.ENOCOMPACTION {
		// It's okay. Fallthrough to marking this one complete.
	} else if lfsb.ErrorCode(err) == lfsb.EPARTIALCOMPACTION {
		logger.Error("partial level compaction occurred, retrying again",
			slog.Any("err", err))
		return nil
	} else if err != nil {
		logger.Error("level compaction failed",
			slog.Any("err", err))
		return nil
	}

	db, err := findDBByName(ctx, tx, req.Cluster, req.Database)
	if err != nil {
		return err
	}

	if err := markCompactionRequestComplete(ctx, tx, db.ID, req.Level, req.IdempotencyKey); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	return nil
}

// CompactDBToLevel compacts all transaction files from the next lower level since
// the last TXID in the level to be compacted. This ensures that higher level
// compactions line up on TXID with lower levels and makes it easier to compute
// the list of files needed to perform a restore.
//
// Returns the path of the newly compacted storage path.
// Returns ENOCOMPACTION if no compaction occurred.
// Returns EPARTIALCOMPACTION if there were too many files to compact.
func (s *Store) CompactDBToLevel(ctx context.Context, tx *sql.Tx, cluster, database string, dstLevel int) (StoragePath, error) {
	// Verify that we are compacting to a level that exists and is not L0.
	// Level 0 is the raw LTX files that we receive from the client.
	if dstLevel == 0 {
		return StoragePath{}, lfsb.ErrCannotCompactToLevelZero
	} else if !s.Levels.IsValidLevel(dstLevel) {
		return StoragePath{}, lfsb.ErrCompactionLevelTooHigh
	}

	// D4/D6: refuse to publish a compaction (or, as its side effect, prune
	// retention-eligible files) to the shared remote bucket unless we
	// currently hold its singleton lease -- see checkLease. The returned
	// token fences the actual remote writes below (G-03): each one
	// re-verifies the lease immediately before mutating remote storage, so
	// a lease lost mid-compaction aborts the write instead of completing
	// unguarded.
	token, err := s.checkLease(ctx)
	if err != nil {
		return StoragePath{}, err
	}

	switch dstLevel {
	case 1:
		return s.compactDBToL1(ctx, tx, cluster, database, token)
	case lfsb.CompactionLevelSnapshot:
		return s.compactDBToSnapshot(ctx, tx, cluster, database, token)
	default:
		return s.compactDBToLevel(ctx, tx, cluster, database, dstLevel, token)
	}
}

// compactDBToL1 compacts from the L0 sqlite database into L1 in remote storage
// and cleans up the sqlite db state (hwm and page retention). token is the
// bucket-lease fencing token from the caller's checkLease (see G-03).
func (s *Store) compactDBToL1(ctx context.Context, tx *sql.Tx, cluster, database string, token string) (StoragePath, error) {
	logger := s.dbLogger(cluster, database).With(
		slog.Group("level", slog.Int("src", 0), slog.Int("dst", 1)))

	// Compact to a temporary file so we can extract metadata.
	tempFile, err := s.createTemp("l0-*.ltx")
	if err != nil {
		return StoragePath{}, err
	}
	defer func() { _ = os.Remove(tempFile.Name()) }()
	defer func() { _ = tempFile.Close() }()

	db, err := findDBByName(ctx, tx, cluster, database)
	if err != nil {
		return StoragePath{}, err
	}

	// Determine the starting TXID based on the highest TXID in the level.
	_, prevMaxTXID, err := StorageTXIDRange(ctx, s.RemoteClient, cluster, database, 1)
	if err != nil {
		return StoragePath{}, fmt.Errorf("level max transaction id: %w", err)
	}
	minTXID := prevMaxTXID + 1

	// D5: a fresh local instance (e.g. bootstrapped from a snapshot after a
	// failover/restart on an already-used bucket) starts its own lineage at
	// whatever TXID its earliest local txn begins at, which can straddle
	// TXIDs that L1 already considered durable from a previous incarnation
	// of the primary. When that happens, minTXID (derived from the stale
	// remote L1 high-water mark) falls INSIDE that local txn's range instead
	// of lining up on one of its boundaries, so no local txn ever starts
	// exactly at minTXID and findTxnByMinTXID fails forever: L1 can never
	// advance even though new writes keep landing locally (livelock).
	//
	// Reseed by realigning to our own lineage's boundary and superseding
	// whatever was in L1 under that range -- since our earliest local txn's
	// range fully covers (and extends past) it, it's the same lineage,
	// just a strict superset.
	var staleL1Paths []StoragePath
	firstTxn, err := findFirstTxn(ctx, tx, db.ID)
	if err != nil {
		return StoragePath{}, fmt.Errorf("find first local txn: %w", err)
	}
	if firstTxn.MinTXID < minTXID && minTXID <= firstTxn.MaxTXID {
		logger.Info("reseeding L1 compaction floor to local lineage boundary",
			slog.String("stale_min_txid", minTXID.String()),
			slog.String("reseed_min_txid", firstTxn.MinTXID.String()))

		minTXID = firstTxn.MinTXID

		if staleL1Paths, err = FindStoragePaths(ctx, s.RemoteClient, cluster, database, 1, nil); err != nil {
			return StoragePath{}, fmt.Errorf("find stale level 1 paths: %w", err)
		}
	}

	header, trailer, err := s.WriteLTXPageRangeFrom(ctx, cluster, database, minTXID, tempFile)
	if err != nil {
		return StoragePath{}, err
	}
	maxTXID := header.MaxTXID

	logger.Debug("compacting to level", slog.String("min_txid", minTXID.String()))

	// Output file is the range of the lowest TXID to the highest TXID.
	outPath := StoragePath{
		Cluster:  cluster,
		Database: database,
		Level:    1,
		MinTXID:  minTXID,
		MaxTXID:  maxTXID,
		Metadata: NewStorageMetadataFromLTX(header, trailer),
	}
	if _, err := tempFile.Seek(0, io.SeekStart); err != nil {
		return StoragePath{}, err
	}
	// G-03: re-verify the lease immediately before the actual remote write
	// rather than relying solely on the checkLease done at dispatch time,
	// which can be seconds stale by the time WriteLTXPageRangeFrom finishes.
	if err := s.checkLeaseFence(ctx, token); err != nil {
		return StoragePath{}, err
	}
	if err := s.RemoteClient.WriteFile(ctx, outPath, tempFile); err != nil {
		return StoragePath{}, fmt.Errorf("write storage file: %w", err)
	}

	// Now that the reseeded file is safely durable, remove the stale files
	// it supersedes so L1 stays gap-free and non-overlapping. D5/G-04: a
	// crash or S3 failure between the WriteFile above and this DeleteFiles
	// leaves BOTH the reseeded superset file and the stale files it was
	// meant to supersede present as overlapping L1 ranges -- nothing on this
	// path retries the cleanup (the reseed condition below no longer holds
	// once the superset file exists), so compactDBToLevel defensively
	// reconciles any such overlap before its own L1->L2 selection.
	if len(staleL1Paths) > 0 {
		if err := s.checkLeaseFence(ctx, token); err != nil {
			return StoragePath{}, err
		}
		if err := s.RemoteClient.DeleteFiles(ctx, staleL1Paths); err != nil {
			return StoragePath{}, fmt.Errorf("delete superseded level 1 files: %w", err)
		}
	}

	if retention := s.Levels[0].Retention; retention > 0 {
		if err := s.EnforceL0Retention(ctx, tx, db, maxTXID, s.Now().Add(-retention)); err != nil {
			return StoragePath{}, err
		}
	}

	// Request next level compaction.
	if nextLevel := s.Levels.NextLevel(1); nextLevel != -1 {
		if err := requestCompaction(ctx, tx, db.ID, nextLevel, rand.Int()); err != nil {
			return StoragePath{}, fmt.Errorf("request next level compaction: %w", err)
		}
	}

	if err := increaseHWM(ctx, tx, db.ID, maxTXID); err != nil {
		return StoragePath{}, fmt.Errorf("increase hwm: %w", err)
	}

	return outPath, nil
}

// compactDBToLevel handles any compactions sourced from L1 or higher. token
// is the bucket-lease fencing token from the caller's checkLease (see G-03).
func (s *Store) compactDBToLevel(ctx context.Context, tx *sql.Tx, cluster, database string, dstLevel int, token string) (StoragePath, error) {
	if dstLevel < 2 {
		return StoragePath{}, fmt.Errorf("invalid destination level")
	}

	srcLevel := s.Levels.PrevLevel(dstLevel)

	logger := s.dbLogger(cluster, database).With(
		slog.Group("level",
			slog.Int("src", srcLevel),
			slog.Int("dst", dstLevel),
		),
	)

	// G-04: reconcile any overlapping files left behind at srcLevel by a
	// crash between compactDBToL1's reseed WriteFile and its stale-file
	// DeleteFiles (D5) before reading its high-water mark or selecting
	// compaction inputs -- ltx.NewCompactor requires a non-overlapping,
	// ordered input set. A no-op in the overwhelmingly common non-crash
	// case (one extra listing call).
	if err := s.reconcileOverlappingLevel(ctx, cluster, database, srcLevel, token); err != nil {
		return StoragePath{}, fmt.Errorf("reconcile overlapping level %d: %w", srcLevel, err)
	}

	// Determine the starting TXID based on the highest TXID in the level.
	_, prevMaxTXID, err := StorageTXIDRange(ctx, s.RemoteClient, cluster, database, dstLevel)
	if err != nil {
		return StoragePath{}, fmt.Errorf("level max transaction id: %w", err)
	}
	minTXID := prevMaxTXID + 1

	// Iterate over list of LTX files in the source level after TXID.
	paths, err := FindStoragePaths(ctx, s.RemoteClient, cluster, database, srcLevel, func(p StoragePath) (bool, error) {
		return p.MinTXID >= minTXID, nil
	})
	if err != nil {
		return StoragePath{}, fmt.Errorf("find storage paths: %w", err)
	} else if len(paths) == 0 {
		logger.Debug("no new data, skipping compaction")
		return StoragePath{}, lfsb.Errorf(lfsb.ErrorTypeNotFound, lfsb.ENOCOMPACTION, "no compaction") // no new data, skip compaction
	}

	// Limit the number of paths that we compact at once.
	var isPartial bool
	if n := MaxCompactionFileN; len(paths) > n {
		logger.Debug("too many paths in one compaction, performing a partial compaction", slog.Int("paths", len(paths)))
		isPartial = true
		paths = paths[:n]
	}

	logger.Debug("compacting to level",
		slog.String("min_txid", minTXID.String()),
		slog.Int("paths", len(paths)),
	)

	// Create list of readers for the compactor; ensure they close by function exit.
	rdrs := make([]io.Reader, 0, len(paths))
	defer func() {
		for _, r := range rdrs {
			_ = r.(io.Closer).Close()
		}
	}()

	// Open files from long-term storage. Compactions should be in the tens of
	// sources so we shouldn't need to worry about an excessively large number
	// of files.
	for i := range paths {
		f, err := s.RemoteClient.OpenFile(ctx, paths[i])
		if err != nil {
			return StoragePath{}, fmt.Errorf("open storage file: %w", err)
		}
		rdrs = append(rdrs, f)
	}

	// Output file is the range of the lowest TXID to the highest TXID.
	outPath := StoragePath{
		Cluster:  cluster,
		Database: database,
		Level:    dstLevel,
		MinTXID:  paths[0].MinTXID,
		MaxTXID:  paths[len(paths)-1].MaxTXID,
	}

	t := time.Now()

	// Compact to a temporary file so we can extract metadata.
	tempFile, err := s.createTemp(fmt.Sprintf("l%d-*.ltx", dstLevel))
	if err != nil {
		return StoragePath{}, err
	}
	defer func() { _ = os.Remove(tempFile.Name()) }()
	defer func() { _ = tempFile.Close() }()

	c := ltx.NewCompactor(tempFile, rdrs)
	c.HeaderFlags = ltx.HeaderFlagCompressLZ4
	if err := c.Compact(ctx); err != nil {
		return StoragePath{}, fmt.Errorf("compact ltx file: %w", err)
	}
	if _, err := tempFile.Seek(0, io.SeekStart); err != nil {
		return StoragePath{}, err
	}

	logger.Debug("level written",
		slog.Group("txid",
			slog.String("min", outPath.MinTXID.String()),
			slog.String("max", outPath.MaxTXID.String()),
		),
		slog.Duration("elapsed", time.Since(t)),
	)

	t = time.Now()

	// Attach metadata before writing to storage.
	outPath.Metadata = NewStorageMetadataFromLTX(c.Header(), c.Trailer())
	if err := s.checkLeaseFence(ctx, token); err != nil { // G-03
		return StoragePath{}, err
	}
	if err := s.RemoteClient.WriteFile(ctx, outPath, tempFile); err != nil {
		return StoragePath{}, fmt.Errorf("write storage file: %w", err)
	}

	// Delete all files that have been compacted and are older than our retention period.
	if err := s.EnforceRemoteRetention(ctx, cluster, database, srcLevel, paths[len(paths)-1].MinTXID); err != nil {
		return StoragePath{}, fmt.Errorf("enforce retention (L0): %w", err)
	}

	logger.Debug("level uploaded",
		slog.Group("txid",
			slog.String("min", outPath.MinTXID.String()),
			slog.String("max", outPath.MaxTXID.String()),
		),
		slog.Duration("elapsed", time.Since(t)),
	)

	// Mark next level as requiring compaction.
	nextLevel := s.Levels.NextLevel(dstLevel)
	if nextLevel != -1 {
		db, err := findDBByName(ctx, tx, cluster, database)
		if err != nil {
			return StoragePath{}, err
		}

		if err := requestCompaction(ctx, tx, db.ID, nextLevel, rand.Int()); err != nil {
			return StoragePath{}, fmt.Errorf("request compaction: %w", err)
		}
	}

	// If this is a partial compaction, return the appropriate error so we
	// will retry again on the next attempt.
	if isPartial {
		return StoragePath{}, lfsb.Errorf(lfsb.ErrorTypeUnprocessable, lfsb.EPARTIALCOMPACTION, "partial compaction")
	}

	return outPath, nil
}

// compactDBToSnapshot generates a snapshot LTX file which goes from TXID 1 to
// the current TXID. Returns the path of the newly compacted storage path.
// Returns ENOCOMPACTION if no compaction occurred. token is the bucket-lease
// fencing token from the caller's checkLease (see G-03).
func (s *Store) compactDBToSnapshot(ctx context.Context, tx *sql.Tx, cluster, database string, token string) (StoragePath, error) {
	logger := s.dbLogger(cluster, database)

	// Determine max TXID of the highest non-snapshot level.
	maxPath, err := MaxStoragePath(ctx, s.RemoteClient, cluster, database, s.Levels.MaxLevel())
	if maxPath.IsZero() {
		logger.Debug("no data in highest non-snapshot level, skipping compaction")
		return StoragePath{}, lfsb.Errorf(lfsb.ErrorTypeNotFound, lfsb.ENOCOMPACTION, "no compaction") // no new data, skip compaction
	} else if err != nil {
		return StoragePath{}, fmt.Errorf("find max path from highest non-snapshot level: %w", err)
	}
	maxTXID := maxPath.MaxTXID

	// Ensure new data has been written to highest level since last snapshot.
	paths, err := FindStoragePaths(ctx, s.RemoteClient, cluster, database, lfsb.CompactionLevelSnapshot, nil)
	if err != nil {
		return StoragePath{}, fmt.Errorf("find snapshot storage paths: %w", err)
	} else if len(paths) > 0 && paths[len(paths)-1].MaxTXID == maxPath.MaxTXID {
		logger.Debug("no new data, skipping snaphot", slog.String("txid", maxTXID.String()))

		// We're caught up (no new data landed on the highest non-snapshot
		// level since the last snapshot), so it's now safe to prune anything
		// that snapshot already covers: the highest non-snapshot level's own
		// retention (DEF-2/F-05) and any old snapshots past SnapshotRetention.
		// We wait for this idle/no-op pass (rather than enforcing right after
		// writing a fresh snapshot) so we never prune source data in the same
		// cycle it was just folded into a snapshot.
		if err := s.EnforceRemoteRetention(ctx, cluster, database, s.Levels.MaxLevel(), maxTXID); err != nil {
			return StoragePath{}, fmt.Errorf("enforce retention (L%d): %w", s.Levels.MaxLevel(), err)
		}
		if err := s.EnforceRemoteRetention(ctx, cluster, database, lfsb.CompactionLevelSnapshot, maxTXID); err != nil {
			return StoragePath{}, fmt.Errorf("enforce snapshot retention: %w", err)
		}

		return StoragePath{}, lfsb.Errorf(lfsb.ErrorTypeNotFound, lfsb.ENOCOMPACTION, "no compaction") // no new data, skip compaction
	}

	logger.Debug("compacting to snapshot",
		slog.Group("txid",
			slog.String("min", ltx.TXID(1).String()),
			slog.String("max", maxTXID.String()),
		),
	)

	t := time.Now()

	// Output file is the range of the lowest TXID to the highest TXID.
	outPath := StoragePath{
		Cluster:  cluster,
		Database: database,
		Level:    lfsb.CompactionLevelSnapshot,
		MinTXID:  1,
		MaxTXID:  maxTXID,
	}

	// Compact to a temporary file so we can extract metadata.
	tempFile, err := s.createTemp("snapshot-*.ltx")
	if err != nil {
		return StoragePath{}, err
	}
	defer func() { _ = os.Remove(tempFile.Name()) }()
	defer func() { _ = tempFile.Close() }()

	// Retrieve a list of input LTX files.
	inputPaths, err := CalcSnapshotPlan(ctx, s.RemoteClient, cluster, database, maxTXID)
	if err != nil {
		return StoragePath{}, fmt.Errorf("calc snapshot plan: %w", err)
	}

	c, close, err := NewCompactorFromPaths(ctx, s.RemoteClient, inputPaths, tempFile)
	if err != nil {
		return StoragePath{}, fmt.Errorf("snapshot compactor: %w", err)
	}
	defer func() { _ = close() }()

	if err := c.Compact(ctx); err != nil {
		return StoragePath{}, fmt.Errorf("compact ltx file: %w", err)
	}
	if err := close(); err != nil {
		return StoragePath{}, fmt.Errorf("close compaction input files: %w", err)
	}

	logger.Debug("snapshot written",
		slog.Group("txid",
			slog.String("min", outPath.MinTXID.String()),
			slog.String("max", outPath.MaxTXID.String()),
		),
		slog.Duration("elapsed", time.Since(t)),
	)

	t = time.Now()

	// Attach metadata before writing to storage.
	outPath.Metadata = NewStorageMetadataFromLTX(c.Header(), c.Trailer())
	if _, err := tempFile.Seek(0, io.SeekStart); err != nil {
		return StoragePath{}, err
	}
	if err := s.checkLeaseFence(ctx, token); err != nil { // G-03
		return StoragePath{}, err
	}
	if err := s.RemoteClient.WriteFile(ctx, outPath, tempFile); err != nil {
		return StoragePath{}, fmt.Errorf("write storage file: %w", err)
	}

	logger.Debug("snapshot compacted",
		slog.Group("txid",
			slog.String("min", outPath.MinTXID.String()),
			slog.String("max", outPath.MaxTXID.String()),
		),
		slog.Duration("elapsed", time.Since(t)),
	)

	// If this snapshot superseded an earlier one, schedule a follow-up
	// snapshot-level pass: once no further data has landed on the highest
	// non-snapshot level by that pass, it will prune the level-3 files and
	// old snapshots this one just made redundant (see the retention
	// enforcement in the "no new data" branch above). We defer enforcement by
	// one pass rather than doing it here so we never delete a source file in
	// the same cycle it was folded into a snapshot. Skip this for a brand
	// new database's first-ever snapshot: there is nothing yet to retire, and
	// requesting one here would leave the level-9 request queue permanently
	// non-empty for idle databases.
	if len(paths) > 0 {
		db, err := findDBByName(ctx, tx, cluster, database)
		if err != nil {
			return StoragePath{}, err
		}
		if err := requestCompaction(ctx, tx, db.ID, lfsb.CompactionLevelSnapshot, rand.Int()); err != nil {
			return StoragePath{}, fmt.Errorf("request retention follow-up: %w", err)
		}
	}

	return outPath, nil
}

// reconcileOverlappingLevel (G-04) deletes any file at level that is fully
// contained within a wider sibling's TXID range. Ordinary compaction only
// ever appends non-overlapping, contiguous files to a level, so the only way
// this can happen is a crash/S3 failure between compactDBToL1's reseed
// WriteFile and its stale-file cleanup DeleteFiles (D5) -- nothing else on
// that path retries the cleanup once the reseed file exists, so without this
// defensive pass the overlap would persist forever and wedge (or silently
// corrupt) every future compaction sourced from this level.
func (s *Store) reconcileOverlappingLevel(ctx context.Context, cluster, database string, level int, token string) error {
	paths, err := FindStoragePaths(ctx, s.RemoteClient, cluster, database, level, nil)
	if err != nil {
		return fmt.Errorf("find storage paths: %w", err)
	}

	stale := containedStoragePaths(paths)
	if len(stale) == 0 {
		return nil
	}

	if err := s.checkLeaseFence(ctx, token); err != nil {
		return err
	}

	slog.Warn("reconciling overlapping storage files left by a crash-interrupted reseed (D5/G-04)",
		slog.String("cluster", cluster),
		slog.String("db", database),
		slog.Int("level", level),
		slog.Int("n", len(stale)))

	if err := s.RemoteClient.DeleteFiles(ctx, stale); err != nil {
		return fmt.Errorf("delete superseded files: %w", err)
	}
	return nil
}

// containedStoragePaths returns every path in paths that is fully contained
// within another (wider) path's [MinTXID, MaxTXID] range, i.e. every stale
// sibling a reseed's superset file supersedes.
func containedStoragePaths(paths []StoragePath) []StoragePath {
	var stale []StoragePath
	for i, p := range paths {
		for j, q := range paths {
			if i == j {
				continue
			}
			if q.MinTXID <= p.MinTXID && p.MaxTXID <= q.MaxTXID {
				stale = append(stale, p)
				break
			}
		}
	}
	return stale
}
