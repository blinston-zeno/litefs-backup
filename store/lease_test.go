package store

// White-box (package store, not store_test) tests for the bucket-scoped
// singleton lease (see lease.go). Kept in-package so tests can drive the
// unexported acquire/renew/fence primitives directly with a fake clock,
// rather than only observing the lease indirectly through checkLease's two
// call sites (CompactDBToLevel, EnforceRemoteRetention) as the store_test
// black-box suite does.
//
// leaseMemClient below is a small, self-contained StorageClient double
// implementing just the bucket-lease primitives with real CAS semantics
// (content-hash ETags) plus fault-injection hooks (G-10). It intentionally
// does NOT reuse internal/testingutil.FileStorageClient: that package
// imports "store", and Go treats an in-package ("package store") test file
// importing a package that itself imports "store" as an import cycle (see
// noopStorageClient's doc in internal_engine_test.go for the same
// constraint) -- only external "store_test" files can do that.
import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
)

// leaseMemClient is an in-memory StorageClient double covering only the
// bucket-lease's raw-key primitives (with real, content-hash-based CAS
// semantics) plus fault-injection hooks. Every other StorageClient method is
// a trivial stub, mirroring noopStorageClient: lease tests never exercise
// compaction/remote-file codepaths.
type leaseMemClient struct {
	mu   sync.Mutex
	objs map[string][]byte

	// *Err hooks (G-10), if non-nil, are consulted before the corresponding
	// primitive actually runs; a non-nil return short-circuits with that
	// error, simulating a transient remote fault.
	putIfAbsentErr   func(key string) error
	getWithETagErr   func(key string) error
	putIfMatchErr    func(key string) error
	deleteIfMatchErr func(key string) error

	// beforeDelete, if set, runs synchronously at the top of
	// DeleteObjectIfMatch, before the CAS check -- used to inject a peer's
	// write into the exact TOCTOU window between a caller's read and its
	// conditional delete (see TestBucketLease_CloseDoesNotDeletePeerLease).
	beforeDelete func()
}

func newLeaseMemClient() *leaseMemClient {
	return &leaseMemClient{objs: make(map[string][]byte)}
}

func etagOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (c *leaseMemClient) Close() error { return nil }
func (c *leaseMemClient) Clusters(ctx context.Context) ([]string, error) {
	return nil, nil
}
func (c *leaseMemClient) Databases(ctx context.Context, cluster string) ([]string, error) {
	return nil, nil
}
func (c *leaseMemClient) Levels(ctx context.Context, cluster, database string) ([]int, error) {
	return nil, nil
}
func (c *leaseMemClient) Metadata(ctx context.Context, path StoragePath) (StorageMetadata, error) {
	return StorageMetadata{}, nil
}
func (c *leaseMemClient) OpenFile(ctx context.Context, path StoragePath) (io.ReadCloser, error) {
	return nil, os.ErrNotExist
}
func (c *leaseMemClient) WriteFile(ctx context.Context, path StoragePath, r io.Reader) error {
	return nil
}
func (c *leaseMemClient) DeleteFiles(ctx context.Context, paths []StoragePath) error { return nil }
func (c *leaseMemClient) Iterator(ctx context.Context, cluster, database string, level int) (StoragePathIterator, error) {
	return NewStoragePathSliceIterator(nil), nil
}

// writeRaw seeds/overwrites key directly, bypassing every CAS check --
// simulates a partial PUT / foreign write / backend corruption (G-05), or a
// peer's already-completed write for test setup.
func (c *leaseMemClient) writeRaw(key string, data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.objs[key] = append([]byte(nil), data...)
}

func (c *leaseMemClient) PutIfAbsent(ctx context.Context, key string, data []byte) (string, error) {
	if c.putIfAbsentErr != nil {
		if err := c.putIfAbsentErr(key); err != nil {
			return "", err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.objs[key]; ok {
		return "", lfsb.Errorf(lfsb.ErrorTypeConflict, lfsb.ELEASE, "object already exists: %s", key)
	}
	c.objs[key] = append([]byte(nil), data...)
	return etagOf(data), nil
}

func (c *leaseMemClient) GetObjectWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if c.getWithETagErr != nil {
		if err := c.getWithETagErr(key); err != nil {
			return nil, "", err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	data, ok := c.objs[key]
	if !ok {
		return nil, "", os.ErrNotExist
	}
	cp := append([]byte(nil), data...)
	return cp, etagOf(cp), nil
}

func (c *leaseMemClient) PutObjectIfMatch(ctx context.Context, key string, data []byte, etag string) (string, error) {
	if c.putIfMatchErr != nil {
		if err := c.putIfMatchErr(key); err != nil {
			return "", err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cur, ok := c.objs[key]
	if !ok || etagOf(cur) != etag {
		return "", lfsb.Errorf(lfsb.ErrorTypeConflict, lfsb.ELEASE, "object changed since last read: %s", key)
	}
	c.objs[key] = append([]byte(nil), data...)
	return etagOf(data), nil
}

func (c *leaseMemClient) DeleteObjectIfMatch(ctx context.Context, key string, etag string) error {
	if c.beforeDelete != nil {
		c.beforeDelete()
	}
	if c.deleteIfMatchErr != nil {
		if err := c.deleteIfMatchErr(key); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cur, ok := c.objs[key]
	if !ok || etagOf(cur) != etag {
		return nil // already gone, or replaced by someone else -- no-op
	}
	delete(c.objs, key)
	return nil
}

var _ StorageClient = (*leaseMemClient)(nil)

// testClock is a fake, manually-advanced clock for driving Store.Now in
// lease expiry/takeover tests without depending on real wall-clock delays.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func newTestClock(t time.Time) *testClock { return &testClock{t: t} }

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// newRawLeaseStore returns a minimal, opened Store backed by remote,
// suitable for white-box lease tests. CompactionEnabled is left false so no
// heartbeat goroutine is started -- lease tests drive
// checkLease/tryAcquireOrRenewLease/checkLeaseFence directly and explicitly.
func newRawLeaseStore(tb testing.TB, remote StorageClient) *Store {
	tb.Helper()
	s := NewStore(&lfsb.Config{Path: tb.TempDir()})
	s.CompactionEnabled = false
	s.RemoteClient = remote
	s.Levels = []*CompactionLevel{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
	}
	if err := s.Open(context.Background()); err != nil {
		tb.Fatal(err)
	}
	return s
}

// TestBucketLease_CorruptLeaseDoc pins the G-05 fix: an undecodable lease
// document (partial PUT / foreign write / backend corruption) must
// self-heal via checkLease rather than permanently wedging the primary.
func TestBucketLease_CorruptLeaseDoc(t *testing.T) {
	rc := newLeaseMemClient()
	rc.writeRaw(singletonLeaseKey, []byte("not json"))

	s := newRawLeaseStore(t, rc)
	defer func() { _ = s.Close() }()

	if _, err := s.checkLease(context.Background()); err != nil {
		t.Fatalf("checkLease did not self-heal a corrupt lease document: %v", err)
	}
	if !s.leaseHeld.Load() {
		t.Fatal("leaseHeld=false after checkLease self-healed a corrupt lease")
	}

	doc, _, err := s.readLease(context.Background())
	if err != nil {
		t.Fatalf("readLease after self-heal: %v", err)
	}
	if doc.OwnerID != s.leaseOwnerID {
		t.Fatalf("OwnerID=%q after self-heal, want %q", doc.OwnerID, s.leaseOwnerID)
	}
}

// TestBucketLease_TakeoverAfterExpiry pins G-01 (the CAS fix) via the
// scenario G-10 calls out: at most one of two Stores may come away holding
// the lease after a takeover, even though both observe the same expired
// document.
func TestBucketLease_TakeoverAfterExpiry(t *testing.T) {
	rc := newLeaseMemClient()
	clock := newTestClock(time.Now())

	sA := newRawLeaseStore(t, rc)
	sA.Now = clock.Now
	defer func() { _ = sA.Close() }()

	sB := newRawLeaseStore(t, rc)
	sB.Now = clock.Now
	defer func() { _ = sB.Close() }()

	if _, err := sA.checkLease(context.Background()); err != nil {
		t.Fatalf("sA initial acquire: %v", err)
	}
	if !sA.leaseHeld.Load() {
		t.Fatal("sA does not hold the lease after acquiring it")
	}

	// Advance past leaseTTL + the skew grace so sB judges sA's (unrenewed --
	// CompactionEnabled=false, no heartbeat) lease expired and attempts a
	// takeover.
	clock.Advance(leaseTTL + leaseSkewGrace + time.Second)

	if _, err := sB.checkLease(context.Background()); err != nil {
		t.Fatalf("sB takeover after expiry: %v", err)
	}
	if !sB.leaseHeld.Load() {
		t.Fatal("sB does not hold the lease after taking it over")
	}

	// [G-01] sA must NOT come away holding the lease too: its next check
	// reads sB's now-current (unexpired) doc and must be refused, closing
	// the split-brain window the prior unconditional PutObject left open.
	if _, err := sA.checkLease(context.Background()); lfsb.ErrorCode(err) != lfsb.ELEASE {
		t.Fatalf("sA re-check after sB's takeover: err=%v, want ELEASE (split-brain: both stores hold the lease)", err)
	}
	if sA.leaseHeld.Load() {
		t.Fatal("[G-01] sA reports holding the lease after sB's takeover -- split-brain")
	}
}

// TestBucketLease_HeartbeatRenewsWhileIdle exercises the renewal codepath
// the heartbeat goroutine calls on every tick (tryAcquireOrRenewLease)
// directly rather than waiting on the real leaseRenewInterval ticker, which
// would make this test slow/flaky without adding coverage: the goroutine in
// lease.go is a thin ticker loop around exactly this call.
func TestBucketLease_HeartbeatRenewsWhileIdle(t *testing.T) {
	rc := newLeaseMemClient()
	clock := newTestClock(time.Now())
	s := newRawLeaseStore(t, rc)
	s.Now = clock.Now
	defer func() { _ = s.Close() }()

	if _, err := s.checkLease(context.Background()); err != nil {
		t.Fatalf("initial acquire: %v", err)
	}
	first, _, err := s.readLease(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	// Idle (no compaction/retention activity) well inside the TTL -- exactly
	// what the heartbeat exists to bridge.
	clock.Advance(leaseRenewInterval)
	if _, ok := s.tryAcquireOrRenewLease(context.Background()); !ok {
		t.Fatal("renewal while idle failed")
	}

	second, _, err := s.readLease(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !second.ExpiresAt.After(first.ExpiresAt) {
		t.Fatalf("ExpiresAt did not advance on renewal: first=%s second=%s", first.ExpiresAt, second.ExpiresAt)
	}
	if second.OwnerID != first.OwnerID {
		t.Fatalf("renewal changed OwnerID: %q -> %q (should be a renewal, not a new acquire)", first.OwnerID, second.OwnerID)
	}
}

// TestBucketLease_TransientRemoteError_RecoversNextCheck pins that a
// transient remote error (a genuine transport/backend failure, distinct
// from an ELEASE precondition failure) on one checkLease attempt does not
// wedge the Store: the very next attempt, once the fault clears, recovers.
func TestBucketLease_TransientRemoteError_RecoversNextCheck(t *testing.T) {
	rc := newLeaseMemClient()
	s := newRawLeaseStore(t, rc)
	defer func() { _ = s.Close() }()

	if _, err := s.checkLease(context.Background()); err != nil {
		t.Fatalf("initial acquire: %v", err)
	}

	var failed atomic.Bool
	rc.putIfMatchErr = func(key string) error {
		if failed.Load() {
			return nil
		}
		failed.Store(true)
		return errors.New("simulated transient remote error")
	}

	if _, err := s.checkLease(context.Background()); err == nil {
		t.Fatal("expected checkLease to fail on the simulated transient error")
	}
	if s.leaseHeld.Load() {
		t.Fatal("leaseHeld=true despite the simulated transient error")
	}
	if !failed.Load() {
		t.Fatal("simulated fault never fired -- test setup didn't reach the renewal path")
	}

	if _, err := s.checkLease(context.Background()); err != nil {
		t.Fatalf("checkLease did not recover on the next attempt: %v", err)
	}
	if !s.leaseHeld.Load() {
		t.Fatal("leaseHeld=false after recovering from the transient error")
	}
}

// TestBucketLease_ColdStartRace exercises G-01/G-10's cold-start case: two
// Stores racing to create the lease from scratch (neither has ever held it)
// must not both come away believing they created it.
func TestBucketLease_ColdStartRace(t *testing.T) {
	rc := newLeaseMemClient()
	sA := newRawLeaseStore(t, rc)
	defer func() { _ = sA.Close() }()
	sB := newRawLeaseStore(t, rc)
	defer func() { _ = sB.Close() }()

	var wg sync.WaitGroup
	wg.Add(2)
	var okA, okB bool
	go func() { defer wg.Done(); _, okA = sA.tryAcquireOrRenewLease(context.Background()) }()
	go func() { defer wg.Done(); _, okB = sB.tryAcquireOrRenewLease(context.Background()) }()
	wg.Wait()

	if okA && okB {
		t.Fatal("[G-01] both sA and sB acquired the lease on a cold-start race")
	}
	if !okA && !okB {
		t.Fatal("neither sA nor sB acquired the lease")
	}
}

// TestBucketLease_CloseDoesNotDeletePeerLease pins G-13: releasing the
// lease on Close must be conditional on the exact version last observed, so
// a peer that takes over in the TOCTOU window between the release's read
// and its delete is never clobbered. beforeDelete injects the peer's write
// at exactly that window.
func TestBucketLease_CloseDoesNotDeletePeerLease(t *testing.T) {
	rc := newLeaseMemClient()
	s := newRawLeaseStore(t, rc)

	if _, err := s.checkLease(context.Background()); err != nil {
		t.Fatalf("acquire: %v", err)
	}

	const peerDoc = `{"owner_id":"peer-took-over","hostname":"peer","acquired_at":"2000-01-01T00:00:00Z","expires_at":"2999-01-01T00:00:00Z"}`
	rc.beforeDelete = func() {
		rc.writeRaw(singletonLeaseKey, []byte(peerDoc))
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	data, _, err := rc.GetObjectWithETag(context.Background(), singletonLeaseKey)
	if err != nil {
		t.Fatalf("[G-13] Close deleted the peer's lease that took over mid-release: %v", err)
	}
	if !strings.Contains(string(data), "peer-took-over") {
		t.Fatalf("lease contents=%q after Close, want the peer's write left intact", data)
	}
}

// TestBucketLease_CheckLeaseFence_DetectsLostLease pins G-03: a fencing
// token captured by an earlier checkLease must be refused by
// checkLeaseFence once the lease has been taken over by a peer, even though
// the original checkLease call itself succeeded.
func TestBucketLease_CheckLeaseFence_DetectsLostLease(t *testing.T) {
	rc := newLeaseMemClient()
	clock := newTestClock(time.Now())

	sA := newRawLeaseStore(t, rc)
	sA.Now = clock.Now
	defer func() { _ = sA.Close() }()

	sB := newRawLeaseStore(t, rc)
	sB.Now = clock.Now
	defer func() { _ = sB.Close() }()

	token, err := sA.checkLease(context.Background())
	if err != nil {
		t.Fatalf("sA acquire: %v", err)
	}

	if err := sA.checkLeaseFence(context.Background(), token); err != nil {
		t.Fatalf("checkLeaseFence right after acquire: %v", err)
	}

	clock.Advance(leaseTTL + leaseSkewGrace + time.Second)
	if _, err := sB.checkLease(context.Background()); err != nil {
		t.Fatalf("sB takeover: %v", err)
	}

	if err := sA.checkLeaseFence(context.Background(), token); lfsb.ErrorCode(err) != lfsb.ELEASE {
		t.Fatalf("[G-03] checkLeaseFence after peer takeover: err=%v, want ELEASE", err)
	}
}

// TestBucketLease_CheckLeaseFence_SurvivesSelfRenewal pins the merge-gate
// fix to G-03's write fence: this Store's OWN heartbeat renewal
// (tryAcquireOrRenewLease) advances the lease object's ETag while leaving
// OwnerID unchanged, and must NOT cause checkLeaseFence -- called with a token
// captured before that renewal, exactly as a long compaction pass does -- to
// spuriously refuse the write with ELEASE. An ETag-equality fence would
// livelock any compaction that outlives a single leaseRenewInterval tick (a
// large snapshot reliably does), so the fence keys on OwnerID identity, not
// ETag equality.
func TestBucketLease_CheckLeaseFence_SurvivesSelfRenewal(t *testing.T) {
	rc := newLeaseMemClient()
	clock := newTestClock(time.Now())
	s := newRawLeaseStore(t, rc)
	s.Now = clock.Now
	defer func() { _ = s.Close() }()

	// Capture a fencing token exactly as a compaction pass does at entry.
	token, err := s.checkLease(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	// Simulate the heartbeat goroutine renewing the lease mid-compaction:
	// same OwnerID, a fresh ExpiresAt, and therefore a NEW ETag.
	clock.Advance(leaseRenewInterval)
	if _, ok := s.tryAcquireOrRenewLease(context.Background()); !ok {
		t.Fatal("self renewal failed")
	}

	// Sanity-check the premise: the renewal must actually have changed the
	// ETag, otherwise the test proves nothing about ETag-independence.
	_, newEtag, err := s.readLease(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if newEtag == token {
		t.Fatal("test setup: ETag did not change across renewal; cannot exercise the self-renewal fence")
	}

	// The fence must still pass: we never lost the lease (OwnerID unchanged),
	// the ETag churn was purely our own renewal.
	if err := s.checkLeaseFence(context.Background(), token); err != nil {
		t.Fatalf("[G-03 self-renewal] checkLeaseFence spuriously fenced out our own heartbeat renewal: %v", err)
	}
}

// TestNewLeaseOwnerID_RandFailureFallback pins G-25: the crypto/rand-failure
// fallback in newLeaseOwnerID (previously uncovered) produces the
// documented pid+nanos identifier rather than panicking or returning an
// empty/degenerate ID.
func TestNewLeaseOwnerID_RandFailureFallback(t *testing.T) {
	orig := leaseRandRead
	defer func() { leaseRandRead = orig }()

	leaseRandRead = func(b []byte) (int, error) { return 0, errors.New("simulated crypto/rand failure") }

	id := newLeaseOwnerID()
	if !strings.HasPrefix(id, "pid-") {
		t.Fatalf("newLeaseOwnerID()=%q, want a pid-<pid>-<nanos> fallback when crypto/rand fails", id)
	}
}
