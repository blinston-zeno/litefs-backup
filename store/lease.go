package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/getsentry/sentry-go"
	lfsb "github.com/stephen/litefs-backup"
)

// singletonLeaseKey is the well-known object key used to coordinate at most
// one *Store as the active writer against a given remote bucket at a time.
//
// The local advisory flock acquired by acquireSingletonLock (see store.go)
// only protects a single Store's DATA PATH: two Store instances configured
// with distinct data paths but pointed at the SAME remote bucket sail
// straight through it and can interleave/clobber each other's compaction
// writes and retention deletes under identical remote keys (D4, D6). This
// lease adds the missing bucket-wide coordination.
//
// The key intentionally lives at the ROOT of the bucket, OUTSIDE the
// cluster/database/level hierarchy that StoragePath addresses: a
// leading "." also fails lfsb.ValidateClusterName's isWord check (see
// validation.go), so this key can never collide with, or be enumerated as,
// a real cluster/database/LTX file by Clusters/Databases/Levels/Iterator on
// either StorageClient implementation.
//
// G-24: this lease is a COOPERATION primitive between trusted writers, not
// an authorization boundary. owner_id is a locally-generated value that any
// principal with write access to the bucket can forge, steal, or overwrite
// outright, and the lease object lives in the same bucket its writers
// already have full read/write/delete access to. It is correct under the
// "all bucket-credentialed principals are trusted" model this project
// assumes (see README/DEPLOYMENT.md) -- IAM/bucket policy is the real
// authorization boundary, not this lease.
const singletonLeaseKey = ".lfsb-lease"

const (
	// leaseTTL is how long an acquired/renewed lease remains valid without a
	// successful renewal.
	leaseTTL = 30 * time.Second

	// leaseRenewInterval is how often the background heartbeat (started
	// only when CompactionEnabled, mirroring the compaction-monitor
	// goroutines started right alongside it in Open) renews an already-held
	// lease, so an owner idling between compaction/retention calls doesn't
	// lose it to TTL expiry. Kept well under leaseTTL so a single
	// slow/failed renewal attempt doesn't spuriously expire a live, healthy
	// owner.
	leaseRenewInterval = 10 * time.Second

	// leaseSkewGrace (G-12) bounds how far two hosts' wall clocks are
	// assumed able to drift from each other. A peer only treats a lease as
	// expired -- and therefore eligible for takeover -- once it is expired
	// by MORE than this margin, so ordinary NTP-class clock skew can't make
	// a live, healthy owner's lease look expired to a peer (a premature
	// takeover would reintroduce the exact split-brain window G-01 closes).
	leaseSkewGrace = 5 * time.Second

	// stopBucketLeaseTimeout (G-13) bounds how long Close/stopBucketLease
	// will wait on the release read+delete. Releasing the lease on shutdown
	// is a best-effort courtesy (a healthy peer can always reclaim it once
	// leaseTTL elapses); it must never block a restart for the SDK's full
	// retry budget just because the remote endpoint is slow/unreachable.
	stopBucketLeaseTimeout = 10 * time.Second
)

// errCorruptLease marks a lease read that decoded successfully at the
// transport level (an ETag and bytes came back) but failed to json.Unmarshal
// into a leaseDoc -- e.g. a partial PUT, foreign write to the well-known
// key, or backend corruption (G-05).
var errCorruptLease = errors.New("singleton lease document is corrupt/undecodable")

// leaseDoc is the JSON body stored at singletonLeaseKey.
type leaseDoc struct {
	OwnerID    string    `json:"owner_id"`
	Hostname   string    `json:"hostname"`
	AcquiredAt time.Time `json:"acquired_at"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// expiredWithGrace reports whether the lease is no longer valid as of now,
// with leaseSkewGrace's margin (G-12) so ordinary clock skew between hosts
// can't make a live owner's lease look expired to a peer.
func (d leaseDoc) expiredWithGrace(now time.Time) bool {
	return now.After(d.ExpiresAt.Add(leaseSkewGrace))
}

// leaseRandRead is crypto/rand.Read, overridable in tests so the
// crypto/rand-failure fallback branch of newLeaseOwnerID can be exercised
// deterministically without depending on crypto/rand actually failing
// (G-25).
var leaseRandRead = rand.Read

// newLeaseOwnerID returns a fresh random identifier distinguishing this
// *Store instance -- even from another instance on the same host, or a
// prior instance that held the data path before this process -- for the
// lifetime of one Open/Close cycle.
func newLeaseOwnerID() string {
	var b [16]byte
	if _, err := leaseRandRead(b[:]); err != nil {
		// crypto/rand failing is effectively unrecoverable, but a
		// process-unique fallback still keeps the lease meaningful rather
		// than panicking Open().
		return fmt.Sprintf("pid-%d-%d", os.Getpid(), time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// startBucketLease assigns this Store's lease identity and, if background
// compactions are enabled, starts the heartbeat goroutine that keeps a held
// lease renewed between writes. It deliberately does NOT attempt to acquire
// the lease itself: Open() must not block on remote storage (a Store may be
// opened read-only/standby against a bucket another instance is actively
// writing -- see TestStoreEngine_Snapshot_RemoteFallbackAfterLocalLoss --
// and a slow/unreachable remote endpoint must not stall startup). checkLease
// (called immediately before every remote compaction/retention write) does
// the actual, authoritative acquire-or-refuse check, so the lease is always
// re-verified live at the point it matters (D4, D6) regardless of whether
// the heartbeat has ticked yet.
//
// Mirrors monitorCompactionLevel's goroutine/ctx-cancel shape and is stopped
// the same way: via ctx cancellation or stopBucketLease (called from
// Close).
func (s *Store) startBucketLease(ctx context.Context) {
	s.leaseOwnerID = newLeaseOwnerID()
	s.leaseHostname, _ = os.Hostname()

	if !s.CompactionEnabled {
		return
	}

	leaseCtx, cancel := context.WithCancel(ctx)
	s.leaseCancel = cancel

	s.leaseWG.Add(1)
	go func() {
		defer sentry.Recover()
		defer s.leaseWG.Done()

		ticker := time.NewTicker(leaseRenewInterval)
		defer ticker.Stop()

		for {
			select {
			case <-leaseCtx.Done():
				return
			case <-ticker.C:
				_, ok := s.tryAcquireOrRenewLease(leaseCtx)
				s.leaseHeld.Store(ok)
			}
		}
	}()
}

// tryAcquireOrRenewLease attempts to (re)claim ownership of singletonLeaseKey
// for this Store, returning the lease object's ETag and true if it holds the
// lease after the attempt.
//
// A fresh PutIfAbsent is tried first (the common, uncontested case: no
// object exists yet). If one already exists, its contents are read to
// decide whether it's safe to (over)write: either it's already ours
// (renewal), it has expired by more than the skew grace (takeover from a
// dead/unreachable owner), or it's undecodable (G-05: self-heal rather than
// wedge forever); otherwise it's held by a live peer and this attempt
// fails.
//
// G-01: the (over)write itself is always a CAS -- PutObjectIfMatch
// conditioned on the exact ETag just read -- never an unconditional
// PutObject. If a peer wins the race between our read and this write, the
// conditional write fails with ELEASE and we come away NOT holding the
// lease, closing the split-brain window where two Stores both believed
// they'd won an expired-lease takeover.
func (s *Store) tryAcquireOrRenewLease(ctx context.Context) (etag string, ok bool) {
	now := s.Now()
	doc := leaseDoc{
		OwnerID:    s.leaseOwnerID,
		Hostname:   s.leaseHostname,
		AcquiredAt: now,
		ExpiresAt:  now.Add(leaseTTL),
	}
	data, err := json.Marshal(doc)
	if err != nil {
		slog.Error("marshal singleton lease", slog.Any("err", err))
		return "", false
	}

	if newEtag, err := s.RemoteClient.PutIfAbsent(ctx, singletonLeaseKey, data); err == nil {
		return newEtag, true
	} else if lfsb.ErrorCode(err) != lfsb.ELEASE {
		slog.Error("acquire singleton lease", slog.Any("err", err))
		return "", false
	}

	cur, curEtag, err := s.readLease(ctx)
	if err != nil {
		if !errors.Is(err, errCorruptLease) {
			slog.Error("read singleton lease", slog.Any("err", err))
			return "", false
		}
		// G-05: an undecodable lease document can never be proven "ours" or
		// "expired" by inspecting its (nonexistent) fields, so refusing to
		// touch it would wedge the primary forever -- there would be no
		// path back to a valid lease. Treat it the same as an expired lease
		// and CAS-reclaim it: PutObjectIfMatch on the exact bytes' ETag
		// either wins outright (self-heal) or loses to a peer's own
		// concurrent self-heal/legitimate write, which is exactly the
		// outcome we want either way.
		slog.Warn("singleton lease document is corrupt/undecodable; reclaiming",
			slog.Any("err", err))
		return s.casLease(ctx, data, curEtag)
	}

	if cur.OwnerID != s.leaseOwnerID && !cur.expiredWithGrace(now) {
		return "", false // held by a live peer
	}

	// Either ours already (renewal) or expired-with-grace (takeover):
	// CAS-(re)claim it, conditioned on the exact version just read.
	return s.casLease(ctx, data, curEtag)
}

// casLease performs the conditional (re)claim write shared by the renewal,
// takeover, and corrupt-lease-recovery branches of tryAcquireOrRenewLease.
func (s *Store) casLease(ctx context.Context, data []byte, etag string) (string, bool) {
	newEtag, err := s.RemoteClient.PutObjectIfMatch(ctx, singletonLeaseKey, data, etag)
	if err != nil {
		if lfsb.ErrorCode(err) != lfsb.ELEASE {
			slog.Error("renew/reclaim singleton lease", slog.Any("err", err))
		}
		return "", false
	}
	return newEtag, true
}

// readLease reads and decodes the current lease object, along with its
// ETag. If the object exists but fails to decode, the returned error wraps
// errCorruptLease (checked via errors.Is) -- the ETag is still returned in
// that case so a caller can CAS-overwrite the exact version it observed
// (see G-05).
func (s *Store) readLease(ctx context.Context) (leaseDoc, string, error) {
	data, etag, err := s.RemoteClient.GetObjectWithETag(ctx, singletonLeaseKey)
	if err != nil {
		return leaseDoc{}, "", err
	}
	var doc leaseDoc
	if err := json.Unmarshal(data, &doc); err != nil {
		return leaseDoc{}, etag, fmt.Errorf("%w: %w", errCorruptLease, err)
	}
	return doc, etag, nil
}

// stopBucketLease cancels the heartbeat goroutine (if any), waits for it to
// exit, and -- if this Store's own lease is still the one on record --
// releases it, so a subsequent Store can acquire it immediately rather than
// waiting out leaseTTL.
//
// G-13: the release itself is bounded (stopBucketLeaseTimeout) so a
// slow/unreachable remote endpoint at shutdown can't block Close for the
// SDK's full retry budget, and conditional (DeleteObjectIfMatch on the
// exact ETag just read) so a peer that has already taken the lease over
// between this read and the delete is never clobbered -- the prior
// unconditional DeleteObject was a TOCTOU with the same root cause as G-01.
func (s *Store) stopBucketLease() error {
	if s.leaseCancel != nil {
		s.leaseCancel()
	}
	s.leaseWG.Wait()

	if !s.leaseHeld.Load() {
		return nil
	}
	s.leaseHeld.Store(false)

	ctx, cancel := context.WithTimeout(context.Background(), stopBucketLeaseTimeout)
	defer cancel()

	cur, etag, err := s.readLease(ctx)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errCorruptLease) {
			return nil // nothing recognizable as ours left to release
		}
		return fmt.Errorf("read singleton lease before release: %w", err)
	}
	if cur.OwnerID != s.leaseOwnerID {
		return nil // already taken over by a peer; nothing of ours to remove
	}
	return s.RemoteClient.DeleteObjectIfMatch(ctx, singletonLeaseKey, etag)
}

// checkLease performs a live, authoritative acquire-or-renew attempt against
// this Store's remote bucket lease. On success it returns a fencing token
// (the lease document's ETag immediately after the successful
// acquire/renew) that MUST be passed to checkLeaseFence immediately before
// each subsequent destructive remote write made during the same
// compaction/retention pass (see G-03): checkLease alone only proves the
// lease was held at the START of what can be a multi-second operation, not
// that it is still held when WriteFile/DeleteFiles actually runs.
//
// Returns an *lfsb.Error (ErrorTypeConflict, ELEASE) if it does not come
// away holding the lease. Called immediately before any remote
// compaction/retention write (CompactDBToLevel's dispatcher,
// EnforceRemoteRetention, DropDB/DeleteCluster) so a Store that has lost --
// or never held -- the lease refuses to write instead of silently
// interleaving with, or clobbering, whichever Store actually holds it (D4,
// D6).
func (s *Store) checkLease(ctx context.Context) (string, error) {
	etag, ok := s.tryAcquireOrRenewLease(ctx)
	if !ok {
		s.leaseHeld.Store(false)
		return "", lfsb.Errorf(lfsb.ErrorTypeConflict, lfsb.ELEASE,
			"remote bucket singleton lease not held; refusing remote write")
	}
	s.leaseHeld.Store(true)
	return etag, nil
}

// checkLeaseFence (G-03) performs a lightweight, read-only re-verification
// that this Store still holds the bucket lease. Call it immediately before
// each remote-mutating write within a single compaction/retention pass so a
// lease lost or taken over mid-operation aborts that write instead of
// completing unguarded.
//
// Cheaper than a full checkLease: a single read, no write, so it's safe to
// call as often as needed without materially adding to lease-related S3
// traffic under the sqlite write lock.
//
// The token parameter (the ETag returned by the pass's earlier checkLease) is
// retained for call-site provenance but is deliberately NOT required to still
// equal the current object's ETag: this Store's own heartbeat goroutine
// renews the lease every leaseRenewInterval, which rewrites the object and
// advances its ETag while leaving OwnerID unchanged. An ETag-equality fence
// would therefore spuriously trip (ELEASE) on our OWN renewal and livelock any
// compaction that outlives a single heartbeat tick -- a large snapshot
// compaction reliably does, so it would never be able to publish. OwnerID
// identity is both necessary and sufficient for the safety property the fence
// exists to enforce: a peer can only take the lease away from us via a CAS
// takeover that overwrites OwnerID (see tryAcquireOrRenewLease -- takeover is
// gated on expiredWithGrace and a PutObjectIfMatch), so "OwnerID is still ours
// AND the lease has not expired past the skew grace" proves no peer currently
// holds the lease and this write cannot interleave with a peer's.
func (s *Store) checkLeaseFence(ctx context.Context, token string) error {
	_ = token
	cur, _, err := s.readLease(ctx)
	if err != nil {
		s.leaseHeld.Store(false)
		return lfsb.Errorf(lfsb.ErrorTypeConflict, lfsb.ELEASE,
			"singleton bucket lease no longer readable; refusing remote write: %v", err)
	}
	if cur.OwnerID != s.leaseOwnerID || cur.expiredWithGrace(s.Now()) {
		s.leaseHeld.Store(false)
		return lfsb.Errorf(lfsb.ErrorTypeConflict, lfsb.ELEASE,
			"singleton bucket lease fenced out mid-operation; refusing remote write")
	}
	return nil
}
