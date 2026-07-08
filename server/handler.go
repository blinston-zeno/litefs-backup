package server

import (
	"context"
	"io"
	"net/http"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/httputil"
	"github.com/superfly/ltx"
)

// capBody wraps r.Body with http.MaxBytesReader when a request-body cap
// (LFSB_MAX_BODY_BYTES / config.MaxBodyBytes) is configured, so POST /db/tx
// and POST /db/upload can't be used to fill the server's temp directory by
// streaming an unbounded body. A cap of 0 (the default) returns r.Body
// unwrapped, preserving the historical unlimited behavior needed for
// legitimately large database snapshots/uploads.
func (s *Server) capBody(w http.ResponseWriter, r *http.Request) io.Reader {
	if s.config.MaxBodyBytes <= 0 {
		return r.Body
	}
	return http.MaxBytesReader(w, r.Body, s.config.MaxBodyBytes)
}

func (s *Server) handlePostDBTx(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	cluster := httputil.ClusterNameFromContext(ctx)

	name := r.URL.Query().Get("db")
	if err := lfsb.ValidateDatabase(name); err != nil {
		return err
	}

	if _, err := s.store.WriteTx(ctx, cluster, name, s.capBody(w, r), nil); err != nil {
		return httputil.MapBodyTooLarge(err)
	}

	// Return the high-water mark of the position the database has been replicated up to.
	db, err := s.store.FindDBByName(ctx, cluster, name)
	if err != nil {
		return err
	}
	w.Header().Set("Litefs-Hwm", db.HWM.String())

	return nil
}

func (s *Server) handleGetPos(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	cluster := httputil.ClusterNameFromContext(ctx)

	// Determine the current replication position for all databases.
	dbs, err := s.store.FindDBsByCluster(ctx, cluster)
	if err != nil {
		return err
	}

	m := make(map[string]ltx.Pos)
	for _, db := range dbs {
		m[db.Name] = db.Pos()
	}

	return httputil.RenderResponse(w, m)
}

func (s *Server) handleGetDBSnapshot(ctx context.Context, w http.ResponseWriter, r *http.Request) (err error) {
	q := r.URL.Query()
	cluster := httputil.ClusterNameFromContext(ctx)

	name := q.Get("db")
	if err := lfsb.ValidateDatabase(name); err != nil {
		return err
	}

	// Determine the current replication position of the database.
	db, err := s.store.FindDBByName(r.Context(), cluster, name)
	if err != nil {
		return err
	}

	// Generate a snapshot up to the TXID of the read position.
	w.Header().Set("Content-Type", "application/octet-stream")
	switch q.Get("format") {
	case "", "ltx":
		return s.store.WriteSnapshotTo(ctx, cluster, name, db.TXID, w)
	case "sqlite":
		return s.store.WriteDatabaseTo(ctx, cluster, name, db.TXID, w)
	default:
		return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADFORMAT", "unsupported snapshot format")
	}
}

func (s *Server) handleGetRestoreCheck(ctx context.Context, w http.ResponseWriter, r *http.Request) (err error) {
	q := r.URL.Query()
	cluster := httputil.ClusterNameFromContext(ctx)

	name := q.Get("db")
	if err := lfsb.ValidateDatabase(name); err != nil {
		return err
	}

	var txID ltx.TXID
	if txIDStr := q.Get("txid"); txIDStr != "" {
		if txID, err = ltx.ParseTXID(q.Get("txid")); err != nil {
			return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADINPUT", "invalid txid")
		}
	}

	var timestamp time.Time
	if timestampStr := q.Get("timestamp"); timestampStr != "" {
		if timestamp, err = ltx.ParseTimestamp(timestampStr); err != nil {
			return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADINPUT", "invalid timestamp")
		}
	}

	if txID != 0 && !timestamp.IsZero() {
		return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADINPUT", "can't specify both 'txid' and 'timestamp'")
	} else if txID == 0 && timestamp.IsZero() {
		return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADINPUT", "'txid' or 'timestamp' required")
	}

	// txid restore: resolve the target local-first so this dry-run agrees with
	// POST /db/restore, which serves exact txids from the local L0 window before
	// consulting remote storage. Resolving remote-only here (the old behavior)
	// would 404 a txid the real restore would happily serve locally (F-21).
	if timestamp.IsZero() {
		// Look up the database first so an unknown database 404s as ENODB,
		// consistent with POST /db/restore, instead of falling through and
		// reporting the less specific ENOTXID.
		db, dbErr := s.store.FindDBByName(ctx, cluster, name)
		if dbErr != nil {
			return dbErr
		}
		// Reject a txid ahead of the database's current position outright so
		// this dry-run check agrees with the real restore (RestoreToTx makes
		// the same comparison).
		if txID > db.Pos().TXID {
			return lfsb.ErrTxNotAvailable
		}

		// Resolve the restore target exactly as RestoreToTx would (local L0
		// first, then the exact-landing remote plan). The resolved TXID is
		// reported instead of the requested one so the response never certifies
		// a restore point that differs from what would actually be restored.
		resolvedTXID, ts, err := s.store.FindRestoreTargetByTXID(ctx, cluster, name, txID)
		if err != nil {
			return err
		}
		// Attempt to write out the snapshot to verify this txid is restorable.
		if err := s.store.WriteSnapshotTo(ctx, cluster, name, resolvedTXID, io.Discard); err != nil {
			return err
		}
		return httputil.RenderResponse(w, getRestoreCheckResponse{TXID: resolvedTXID, Timestamp: ts})
	}

	// timestamp restore: resolve via remote storage timestamps, matching
	// POST /db/restore (FindTXIDByTimestamp -> FindStoragePathByTimestamp).
	path, err := s.store.FindStoragePathByTimestamp(ctx, cluster, name, timestamp)
	if err != nil {
		return err
	}
	if path.IsZero() {
		return lfsb.ErrTxNotAvailable
	}
	txID = path.MaxTXID

	md, err := s.store.RemoteClient.Metadata(ctx, path)
	if err != nil {
		return err
	}

	// Attempt to write out the snapshot to verify this timestamp is ok.
	if err := s.store.WriteSnapshotTo(ctx, cluster, name, txID, io.Discard); err != nil {
		return err
	}

	return httputil.RenderResponse(w, getRestoreCheckResponse{TXID: txID, Timestamp: md.Timestamp})
}

type getRestoreCheckResponse struct {
	Timestamp time.Time `json:"timestamp"`
	TXID      ltx.TXID  `json:"txID"`
}

func (s *Server) handlePostRestore(ctx context.Context, w http.ResponseWriter, r *http.Request) (err error) {
	q := r.URL.Query()
	cluster := httputil.ClusterNameFromContext(ctx)

	name := q.Get("db")
	if err := lfsb.ValidateDatabase(name); err != nil {
		return err
	}

	var txID ltx.TXID
	if txIDStr := q.Get("txid"); txIDStr != "" {
		if txID, err = ltx.ParseTXID(q.Get("txid")); err != nil {
			return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADINPUT", "invalid txid")
		}
	}

	var timestamp time.Time
	if timestampStr := q.Get("timestamp"); timestampStr != "" {
		if timestamp, err = ltx.ParseTimestamp(timestampStr); err != nil {
			return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADINPUT", "invalid timestamp")
		}
	}

	var newTX ltx.TXID
	if txID != 0 && !timestamp.IsZero() {
		return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADINPUT", "can't specify both 'txid' and 'timestamp'")
	} else if txID == 0 && timestamp.IsZero() {
		return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADINPUT", "'txid' or 'timestamp' required")
	}

	// G-18: resolve the target's timestamp up front (before actually
	// restoring) so the response can report it alongside the TXID -- an
	// operator restoring by (necessarily coarser) timestamp is otherwise
	// never told which exact point the request landed on, and a txid
	// restore's timestamp was not reported at all.
	var targetTimestamp time.Time
	if !timestamp.IsZero() {
		// Mirrors GET /db/restore/check's timestamp branch: resolve via
		// remote storage and take the Metadata timestamp of the resolved
		// file, which is the file's ACTUAL timestamp, not necessarily the
		// requested one (timestamp restore lands on the nearest boundary at
		// or before it).
		path, ferr := s.store.FindStoragePathByTimestamp(ctx, cluster, name, timestamp)
		if ferr != nil {
			return ferr
		}
		if path.IsZero() {
			return lfsb.ErrTxNotAvailable
		}
		txID = path.MaxTXID

		md, merr := s.store.RemoteClient.Metadata(ctx, path)
		if merr != nil {
			return merr
		}
		targetTimestamp = md.Timestamp
	} else {
		// Mirrors GET /db/restore/check's txid branch (local-first
		// resolution; F-21) so the reported timestamp is consistent with
		// what the dry-run check would certify for the same txid.
		_, ts, rerr := s.store.FindRestoreTargetByTXID(ctx, cluster, name, txID)
		if rerr != nil {
			return rerr
		}
		targetTimestamp = ts
	}

	newTX, err = s.store.RestoreToTx(ctx, cluster, name, txID)
	if err != nil {
		return err
	}

	return httputil.RenderResponse(w, postRestoreResponse{TXID: newTX, Timestamp: targetTimestamp})
}

type postRestoreResponse struct {
	TXID      ltx.TXID  `json:"txID"`
	Timestamp time.Time `json:"timestamp"`
}

func (s *Server) handlePostUpload(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	cluster := httputil.ClusterNameFromContext(ctx)

	name := q.Get("db")
	if err := lfsb.ValidateDatabase(name); err != nil {
		return err
	}

	pos, err := s.store.StoreDatabase(ctx, cluster, name, s.capBody(w, r))
	if err != nil {
		return httputil.MapBodyTooLarge(err)
	}

	return httputil.RenderResponse(w, postUploadResponse{TXID: pos.TXID})
}

type postUploadResponse struct {
	TXID ltx.TXID `json:"txID"`
}

func (s *Server) handleGetDBInfo(ctx context.Context, w http.ResponseWriter, r *http.Request) (err error) {
	q := r.URL.Query()
	cluster := httputil.ClusterNameFromContext(ctx)

	name := q.Get("db")
	if err := lfsb.ValidateDatabase(name); err != nil {
		return err
	}
	_, err = s.store.FindDBByName(ctx, cluster, name)
	if err != nil {
		return err
	}

	info, err := s.store.Info(ctx, cluster, name, q.Has("all"))
	if err != nil {
		return err
	}

	paths := make([]getDBInfoResponsePath, 0, len(info.RestorablePaths))
	for _, p := range info.RestorablePaths {
		paths = append(paths, getDBInfoResponsePath{
			MaxTXID:           p.MaxTXID.String(),
			Timestamp:         &p.Metadata.Timestamp,
			PostApplyChecksum: p.Metadata.PostApplyChecksum.String(),
		})
	}
	resp := getDBInfoResponse{Name: name, RestorablePaths: paths}

	return httputil.RenderResponse(w, resp)
}

type getDBInfoResponse struct {
	Name            string                  `json:"name"`
	RestorablePaths []getDBInfoResponsePath `json:"restorablePaths"`
}

type getDBInfoResponsePath struct {
	MaxTXID           string     `json:"maxTxId"`
	Timestamp         *time.Time `json:"maxTimestamp,omitempty"`
	PostApplyChecksum string     `json:"postApplyChecksum"`
}

func (s *Server) handleDeleteDB(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	cluster := httputil.ClusterNameFromContext(ctx)
	if err := lfsb.ValidateClusterName(cluster); err != nil {
		return err
	}

	name := q.Get("db")
	if err := lfsb.ValidateDatabase(name); err != nil {
		return err
	}
	if _, err := s.store.FindDBByName(ctx, cluster, name); err != nil {
		return err
	}

	return s.store.DropDB(ctx, cluster, name)
}
