package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/db/sqliteutil"
	"github.com/superfly/ltx"
)

// DeleteCluster hard deletes every database in cluster, both from the
// sqlite metadata database and remote storage.
func (s *Store) DeleteCluster(ctx context.Context, cluster string) error {
	// G-02: DropDB (called below, per database) deletes remote files with
	// no lease check of its own reachable here; check once up front too so
	// a non-holder refuses the whole operation outright rather than getting
	// partway through before DropDB's own check (added by G-02) catches it.
	if _, err := s.checkLease(ctx); err != nil {
		return err
	}

	dbs, err := s.FindDBsByCluster(ctx, cluster)
	if err != nil {
		return fmt.Errorf("find dbs: %w", err)
	}

	slog.Info("deleting cluster",
		slog.String("cluster", cluster),
		slog.Int("dbs", len(dbs)))

	for _, db := range dbs {
		if err := s.DropDB(ctx, cluster, db.Name); err != nil {
			return fmt.Errorf("drop db %s/%s: %w", cluster, db.Name, err)
		}
	}

	return nil
}

// DropDB hard deletes the database from the sqlite database and remote storage.
func (s *Store) DropDB(ctx context.Context, cluster, database string) error {
	// G-02: DropDB reaches sweepRemoteDB -> RemoteClient.DeleteFiles, a
	// destructive remote-write path that (unlike compaction/retention) had
	// no lease check at all -- reachable in production via DELETE /db. A
	// non-holder must refuse with ELEASE rather than racing the true
	// holder's in-flight compaction or leaving orphaned files for a
	// "deleted" db behind (D3's zero-orphan-files invariant is contingent
	// on holding the lease).
	if _, err := s.checkLease(ctx); err != nil {
		return err
	}

	if err := s.sweepRemoteDB(ctx, cluster, database); err != nil {
		return err
	}

	tx, err := sqliteutil.BeginImmediate(s.db)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	db, err := findDBByName(ctx, tx, cluster, database)
	if err != nil {
		return err
	}

	if err := deleteDB(ctx, tx, db.ID); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	// D3: a compaction racing with the sweep above can find the db row still
	// present (it hasn't been deleted yet) and write a brand new remote file
	// for a level we already swept, after we listed & deleted its files but
	// before we deleted the db row. Because sqlite serializes write
	// transactions, that compaction's local commit (which happens only after
	// its remote write) must land either fully before or fully after our
	// delete tx above -- it cannot straddle it. So sweep once more now that
	// the db row is gone: any file such a race left behind is durable by now,
	// and any compaction attempt from this point on will fail to find the
	// (deleted) db and can no longer write anything, so this second pass is
	// guaranteed to leave zero remote files behind.
	return s.sweepRemoteDB(ctx, cluster, database)
}

// sweepRemoteDB deletes all remote storage files for a database across every
// compaction level (L1 through the snapshot level).
//
// G-02: checkLease is re-verified here too, defensively, immediately before
// each level's DeleteFiles -- even though every current caller (DropDB)
// already checks it on entry -- so this destructive remote-delete path
// never fires for a non-holder regardless of how it's reached in the
// future, and so a lease lost partway through a multi-level sweep still
// aborts the remaining deletes.
func (s *Store) sweepRemoteDB(ctx context.Context, cluster, database string) error {
	for level := 1; level <= lfsb.CompactionLevelSnapshot; level++ {
		paths, err := FindStoragePaths(ctx, s.RemoteClient, cluster, database, level, nil)
		if err != nil {
			return err
		} else if len(paths) == 0 {
			continue
		}

		if _, err := s.checkLease(ctx); err != nil {
			return err
		}

		slog.Info("deleting database remote storage files",
			slog.String("cluster", cluster),
			slog.String("db", database),
			slog.Int("level", level),
			slog.Int("n", len(paths)))

		if err := s.RemoteClient.DeleteFiles(ctx, paths); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) EnforceL0Retention(ctx context.Context, tx *sql.Tx, db *DB, maxTXID ltx.TXID, ts time.Time) error {
	txn, err := findMaxTxnBeforeTimestamp(ctx, tx, db.ID, ts)
	if err != nil {
		if !errors.Is(err, lfsb.ErrTxNotAvailable) {
			return fmt.Errorf("find max txn before timestamp %v: %w", ts.Format(time.RFC3339), err)
		} else {
			// It's okay. We can't compact L0 because nothing is past the window yet.
			return nil
		}
	} else if txn.MaxTXID <= maxTXID {
		// Only prune local txns that are BOTH already durable in remote
		// storage (bounded by maxTXID) AND older than the L0 retention window
		// (bounded by txn.MaxTXID, the newest txn that has aged out of the
		// window). Cap the cutoff at maxTXID so the anchor txn at maxTXID -
		// the most recently L1-compacted txn - always survives locally, and
		// cap it at txn.MaxTXID+1 so txns still inside the retention window
		// are never pruned just because a later txn is already durable.
		cutoff := txn.MaxTXID + 1
		if maxTXID < cutoff {
			cutoff = maxTXID
		}
		if err := deleteTxnsBeforeMaxTXID(ctx, tx, db.ID, cutoff); err != nil {
			return fmt.Errorf("delete txns before %s: %w", cutoff, err)
		}
		if err := compactPagesBefore(ctx, tx, db.ID, cutoff); err != nil {
			return fmt.Errorf("compact pages before %s: %w", cutoff, err)
		}
	}

	// It's okay, there is a record with an older timestamp, but not before
	// what we've retained in remote storage.
	return nil
}

// EnforceRemoteRetention removes all files before a given TXID that are past the retention period.
func (s *Store) EnforceRemoteRetention(ctx context.Context, cluster, database string, level int, maxTXID ltx.TXID) error {
	// D4/D6: same bucket-lease gate as CompactDBToLevel (which is the only
	// in-repo caller of this method); re-checked here too as defense in
	// depth for any direct caller. The returned token fences the actual
	// DeleteFiles call below (G-03).
	token, err := s.checkLease(ctx)
	if err != nil {
		return err
	}

	start := time.Now()

	// DEF-4: use the injected clock (s.Now), not the real wall clock, so
	// this is consistent with the L0 retention path (EnforceL0Retention,
	// driven by s.Now() at its call sites) and testable/drivable via a fake
	// clock. start (real time.Now()) is kept separately, only for the
	// elapsed-time debug log below.
	t := s.Now()

	// The snapshot level (CompactionLevelSnapshot) isn't part of s.Levels
	// (see CompactionLevels doc); it has its own retention duration.
	retention := s.SnapshotRetention
	if level != lfsb.CompactionLevelSnapshot {
		retention = s.Levels[level].Retention
	}
	minTime := t.Add(-retention)

	logger := s.dbLogger(cluster, database).With(slog.Int("level", level))

	// DEF-5: a file is only a deletion candidate if its ENTIRE range is
	// strictly before maxTXID (p.MaxTXID < maxTXID). Filtering on
	// p.MinTXID < maxTXID instead would also match a file whose range
	// straddles (or exactly covers up to) maxTXID, and deleting that file
	// would remove data at/above maxTXID that nothing else retains -- a
	// silent gap. Fail safe and never delete a straddling/covering file.
	allPaths, err := FindStoragePaths(ctx, s.RemoteClient, cluster, database, level, func(p StoragePath) (bool, error) {
		return p.MaxTXID < maxTXID, nil
	})
	if err != nil {
		return fmt.Errorf("find storage paths: %w", err)
	}

	// Filter out paths that are older than the retention period. We perform
	// the filter separately than above so we can stop filtering when we see a
	// retained file. This avoids gaps in the storage files.
	deletedPaths := make([]StoragePath, 0, len(allPaths))
	for _, path := range allPaths {
		// If a retention duration is set and the file is within the retention
		// period then we'll keep the file and all files after it.
		if retention != 0 && path.CreatedAt.After(minTime) {
			break
		}
		deletedPaths = append(deletedPaths, path)
	}

	// Skip if we don't have any matching paths.
	if len(deletedPaths) == 0 {
		return nil
	}

	if err := s.checkLeaseFence(ctx, token); err != nil { // G-03
		return err
	}
	if err := s.RemoteClient.DeleteFiles(ctx, deletedPaths); err != nil {
		return fmt.Errorf("delete files: %w", err)
	}

	logger.Debug("removed files per retention",
		slog.Int("n", len(deletedPaths)),
		slog.Group("txid",
			slog.String("min", deletedPaths[0].MinTXID.String()),
			slog.String("max", deletedPaths[len(deletedPaths)-1].MaxTXID.String()),
		),
		slog.Duration("elapsed", time.Since(start)),
	)

	return nil
}
