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
)

// leaseDoc is the JSON body stored at singletonLeaseKey.
type leaseDoc struct {
	OwnerID    string    `json:"owner_id"`
	Hostname   string    `json:"hostname"`
	AcquiredAt time.Time `json:"acquired_at"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// expired reports whether the lease is no longer valid as of now.
func (d leaseDoc) expired(now time.Time) bool { return !now.Before(d.ExpiresAt) }

// newLeaseOwnerID returns a fresh random identifier distinguishing this
// *Store instance -- even from another instance on the same host, or a
// prior instance that held the data path before this process -- for the
// lifetime of one Open/Close cycle.
func newLeaseOwnerID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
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
				s.leaseHeld.Store(s.tryAcquireOrRenewLease(leaseCtx))
			}
		}
	}()
}

// tryAcquireOrRenewLease attempts to (re)claim ownership of singletonLeaseKey
// for this Store, returning true if it holds the lease after the attempt.
//
// A fresh PutIfAbsent is tried first (the common, uncontested case: no
// object exists yet). If one already exists, its contents are read to
// decide whether it's safe to (over)write: either it's already ours
// (renewal) or it has expired (takeover from a dead/unreachable owner);
// otherwise it's held by a live peer and this attempt fails.
func (s *Store) tryAcquireOrRenewLease(ctx context.Context) bool {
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
		return false
	}

	if err := s.RemoteClient.PutIfAbsent(ctx, singletonLeaseKey, data); err == nil {
		return true
	} else if lfsb.ErrorCode(err) != lfsb.ELEASE {
		slog.Error("acquire singleton lease", slog.Any("err", err))
		return false
	}

	cur, err := s.readLease(ctx)
	if err != nil {
		slog.Error("read singleton lease", slog.Any("err", err))
		return false
	}
	if cur.OwnerID != s.leaseOwnerID && !cur.expired(now) {
		return false // held by a live peer
	}

	// Either ours already (renewal) or expired (takeover): (re)claim it.
	if err := s.RemoteClient.PutObject(ctx, singletonLeaseKey, data); err != nil {
		slog.Error("renew/reclaim singleton lease", slog.Any("err", err))
		return false
	}
	return true
}

// readLease reads and decodes the current lease object.
func (s *Store) readLease(ctx context.Context) (leaseDoc, error) {
	data, err := s.RemoteClient.GetObject(ctx, singletonLeaseKey)
	if err != nil {
		return leaseDoc{}, err
	}
	var doc leaseDoc
	if err := json.Unmarshal(data, &doc); err != nil {
		return leaseDoc{}, fmt.Errorf("decode singleton lease: %w", err)
	}
	return doc, nil
}

// stopBucketLease cancels the heartbeat goroutine (if any), waits for it to
// exit, and -- if this Store's own lease is still the one on record --
// releases it, so a subsequent Store can acquire it immediately rather than
// waiting out leaseTTL.
func (s *Store) stopBucketLease() error {
	if s.leaseCancel != nil {
		s.leaseCancel()
	}
	s.leaseWG.Wait()

	if !s.leaseHeld.Load() {
		return nil
	}
	s.leaseHeld.Store(false)

	ctx := context.Background()
	cur, err := s.readLease(ctx)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read singleton lease before release: %w", err)
	}
	if cur.OwnerID != s.leaseOwnerID {
		return nil // already taken over by a peer; nothing of ours to remove
	}
	return s.RemoteClient.DeleteObject(ctx, singletonLeaseKey)
}

// checkLease performs a live, authoritative acquire-or-renew attempt against
// this Store's remote bucket lease and returns an *lfsb.Error
// (ErrorTypeConflict, ELEASE) if it does not come away holding it. Called
// immediately before any remote compaction/retention write (CompactDBToLevel's
// dispatcher, EnforceRemoteRetention) so a Store that has lost -- or never
// held -- the lease refuses to write instead of silently interleaving with,
// or clobbering, whichever Store actually holds it (D4, D6).
func (s *Store) checkLease(ctx context.Context) error {
	if s.tryAcquireOrRenewLease(ctx) {
		s.leaseHeld.Store(true)
		return nil
	}
	s.leaseHeld.Store(false)
	return lfsb.Errorf(lfsb.ErrorTypeConflict, lfsb.ELEASE,
		"remote bucket singleton lease not held; refusing remote write")
}
