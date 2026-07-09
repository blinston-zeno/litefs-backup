package server

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/httputil"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// slowBodyReadTimeout bounds how long a single Read of a request body may
// block waiting for the client to send more bytes, sliding forward on every
// successful read (see deadlineBodyReader). ReadHeaderTimeout (server.go)
// only bounds the time to receive the request line + headers; it provides
// no protection once the body starts streaming. Without this, a client
// that sends valid headers quickly and then trickles the body a byte at a
// time would pin a goroutine - and, for POST /db/tx and POST /db/upload, a
// growing spooled temp file - open indefinitely (G-06). A fast,
// legitimately large upload is unaffected: the deadline resets on every
// Read, so only a STALL between reads is bounded, not total transfer time.
const slowBodyReadTimeout = 60 * time.Second

// deadlineBodyReader wraps a request body reader with a sliding per-Read
// deadline via http.ResponseController.SetReadDeadline, so a stalled body
// read is cut off without truncating a fast (even multi-GB) upload: the
// deadline is pushed forward before every Read call, so it only fires when
// no bytes arrive for slowBodyReadTimeout, not based on total elapsed time.
//
// If the underlying ResponseWriter doesn't support setting a read deadline
// (SetReadDeadline returns http.ErrNotSupported - some test harnesses fall
// in this bucket), the error is ignored and the read proceeds unbounded,
// matching the pre-hardening behavior rather than failing the request.
type deadlineBodyReader struct {
	rc *http.ResponseController
	r  io.Reader
}

func (d *deadlineBodyReader) Read(p []byte) (int, error) {
	_ = d.rc.SetReadDeadline(time.Now().Add(slowBodyReadTimeout))
	return d.r.Read(p)
}

// capBody wraps r.Body with http.MaxBytesReader when a request-body cap
// (LFSB_MAX_BODY_BYTES / config.MaxBodyBytes) is configured, so POST /db/tx
// and POST /db/upload can't be used to fill the server's temp directory by
// streaming an unbounded body. A cap of 0 (the default) leaves the body
// unwrapped by MaxBytesReader, preserving the historical unlimited-size
// behavior needed for legitimately large database snapshots/uploads.
//
// Independent of the size cap, the returned reader is always wrapped with
// a sliding per-Read deadline (deadlineBodyReader) so a slow-body DoS
// (valid headers, then a trickled body) can't pin the connection open
// forever even when no size cap is configured (G-06).
func (s *Server) capBody(w http.ResponseWriter, r *http.Request) io.Reader {
	var body io.Reader = r.Body
	if s.config.MaxBodyBytes > 0 {
		body = http.MaxBytesReader(w, r.Body, s.config.MaxBodyBytes)
	}
	return &deadlineBodyReader{rc: http.NewResponseController(w), r: body}
}

func (s *Server) handlePostDBTx(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	cluster := httputil.ClusterNameFromContext(ctx)

	name := r.URL.Query().Get("db")
	if err := lfsb.ValidateDatabase(name); err != nil {
		return err
	}

	pos, err := s.store.WriteTx(ctx, cluster, name, s.capBody(w, r), nil)
	if err != nil {
		return httputil.MapBodyTooLarge(err)
	}

	// Return the high-water mark of the position the database has been
	// replicated up to. The write above already committed durably - a
	// failure in this second, purely informational lookup (done only to
	// report the current HWM in the response header) must not turn a
	// successful commit into a 500: LiteFS's WriteTx client treats any
	// non-2xx response (or a missing/unparseable Litefs-Hwm header) as a
	// failed write and re-sends the same tx, which then 409s as
	// EPOSMISMATCH because the backup is already ahead (G-16).
	db, lookupErr := s.store.FindDBByName(ctx, cluster, name)
	if lookupErr != nil {
		slog.Error("post-commit hwm lookup failed after a successful write; reporting the write position instead",
			slog.String("cluster", cluster), slog.String("db", name), slog.Any("error", lookupErr))
	}
	w.Header().Set("Litefs-Hwm", hwmHeaderValue(pos, db, lookupErr))

	return nil
}

// hwmHeaderValue picks the Litefs-Hwm header value to report for a
// successful POST /db/tx commit. The common case uses the freshly
// looked-up db's HWM (the durable, remote-backed high-water mark,
// advanced by L1 compaction - see store.increaseHWM). If that lookup
// failed, db is nil/stale and the write's own resulting position (pos,
// returned directly by store.WriteTx) is reported instead - not
// necessarily identical to the durable HWM a healthy lookup would report,
// but always at least as fresh, so the client is never told a durably
// committed write was lost (G-16).
func hwmHeaderValue(pos ltx.Pos, db *store.DB, lookupErr error) string {
	if lookupErr != nil {
		return pos.TXID.String()
	}
	return db.HWM.String()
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

// handleGetHWM serves GET /hwm, backing the client library's Client.HWM(),
// which previously called a route the server never registered (G-15). It
// mirrors handleGetPos but reports each database's high-water mark
// (db.HWM) instead of its full replication position.
func (s *Server) handleGetHWM(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	cluster := httputil.ClusterNameFromContext(ctx)

	dbs, err := s.store.FindDBsByCluster(ctx, cluster)
	if err != nil {
		return err
	}

	m := make(map[string]ltx.TXID)
	for _, db := range dbs {
		m[db.Name] = db.HWM
	}

	return httputil.RenderResponse(w, m)
}

// handleGetDBSnapshot serves GET /db/snapshot. The response status/headers
// are committed lazily (see snapshotBodyWriter) on the first byte the store
// actually writes, so an error surfacing before any snapshot data has been
// produced still gets a clean 4xx/5xx JSON error body instead of being
// appended to an already-committed 200 octet-stream (G-17).
//
// This can only cover the pre-first-byte window: once streaming has begun,
// headers are unavoidably committed, and a store error after that point
// still gets appended to the (now truncated) 200 response body - detectable
// downstream only by integrity-verifying the stream. Both current
// consumers already do this (the export CLI stages to a temp file and runs
// ltx.Verify; LiteFS's FetchSnapshot checks the LTX checksum trailer), but
// any other consumer of this endpoint MUST do the same and must not treat
// a 200 status alone as proof the snapshot is complete/uncorrupted.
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
	sw := &snapshotBodyWriter{w: w}
	var werr error
	switch q.Get("format") {
	case "", "ltx":
		werr = s.store.WriteSnapshotTo(ctx, cluster, name, db.TXID, sw)
	case "sqlite":
		werr = s.store.WriteDatabaseTo(ctx, cluster, name, db.TXID, sw)
	default:
		return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADFORMAT", "unsupported snapshot format")
	}
	if werr != nil {
		return werr
	}
	// Success: flush whatever was still sitting in the buffer (a snapshot
	// small enough to have never crossed snapshotBodyWriterBufSize). If
	// nothing was ever written (a genuinely empty snapshot), leave it
	// unflushed and let the handler return normally, which sends the
	// default empty 200 - identical to the pre-fix behavior for that case.
	return sw.Flush()
}

// snapshotBodyWriterBufSize bounds how much of the snapshot stream
// snapshotBodyWriter holds back before committing to the real
// http.ResponseWriter. It's deliberately small (a store error occurring
// beyond this many bytes in is assumed to be a true mid-stream failure,
// not a startup failure) so it doesn't meaningfully add to memory use even
// though snapshots can be multi-GB.
const snapshotBodyWriterBufSize = 32 * 1024

// snapshotBodyWriter buffers up to snapshotBodyWriterBufSize bytes before
// forwarding anything to the real http.ResponseWriter (which implicitly
// commits the 200 status/headers on its first Write). This gives
// handleGetDBSnapshot a bounded "pre-first-byte" window: a store error
// that surfaces before the buffer fills (the common case for e.g. a
// missing/corrupt storage path or a failed remote lookup, which fail
// before any real snapshot data is produced) still reaches
// httputil.APIHandler with nothing committed to the client, so Error() can
// send a proper 4xx/5xx JSON body instead of appending it after an
// already-sent 200 (G-17).
//
// This is necessarily bounded, not a guarantee for the whole stream: once
// the buffer fills (or the store call finishes and Flush is called), the
// buffered bytes commit to the wire and a LATER error can only be appended
// to the now-truncated 200 body, exactly as before. See the doc comment on
// handleGetDBSnapshot for why that residual case is an accepted,
// documented tradeoff.
type snapshotBodyWriter struct {
	w         http.ResponseWriter
	buf       bytes.Buffer
	committed bool // true once buf has been flushed to w at least once
}

func (sw *snapshotBodyWriter) Write(p []byte) (int, error) {
	if sw.committed {
		return sw.w.Write(p)
	}

	n, _ := sw.buf.Write(p) // bytes.Buffer.Write never returns a non-nil error
	if sw.buf.Len() < snapshotBodyWriterBufSize {
		return n, nil
	}
	if err := sw.flushLocked(); err != nil {
		return 0, err
	}
	return n, nil
}

// Flush commits any buffered-but-not-yet-written bytes to the real
// ResponseWriter. Called once, after the store call that fills sw returns
// successfully; a no-op if Write already flushed (crossed
// snapshotBodyWriterBufSize) or if nothing was ever written.
func (sw *snapshotBodyWriter) Flush() error {
	if sw.committed || sw.buf.Len() == 0 {
		return nil
	}
	return sw.flushLocked()
}

func (sw *snapshotBodyWriter) flushLocked() error {
	sw.committed = true
	_, err := sw.w.Write(sw.buf.Bytes())
	sw.buf.Reset()
	return err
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
