package store_test

// FaultStorageClient wraps another store.StorageClient (usually the
// FileStorageClient) with targeted, test-controlled fault injection and call
// accounting, for the store-level fault propagation & convergence tests in
// store_failure_test.go (spec area s3-failure-injection, harness B).
import (
	"context"
	"io"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
)

var _ store.StorageClient = (*FaultStorageClient)(nil)

// FaultStorageClient forces every call through Inner by default (passthrough)
// and applies a per-method fault hook when set.
type FaultStorageClient struct {
	Inner store.StorageClient // usually NewFileStorageClient(dir)

	// WriteFileErr, if non-nil, is returned INSTEAD of calling Inner.WriteFile
	// unless WriteThrough is set.
	WriteFileErr func(path store.StoragePath) error
	// WriteThrough: if true and WriteFileErr != nil, call Inner.WriteFile
	// first (so the write actually lands), then still return the injected
	// error — models an ambiguous S3 commit (response lost after the object
	// landed).
	WriteThrough bool

	OpenFileErr func(path store.StoragePath) error
	// TruncateOpenAt, if > 0, wraps the reader returned by Inner.OpenFile so
	// that reads past N bytes return io.ErrUnexpectedEOF.
	TruncateOpenAt func(path store.StoragePath) int64

	DeleteFilesErr func(paths []store.StoragePath) error
	// DeleteThrough: silently-partial mode. Deletes all but paths[0] via
	// Inner, then returns nil — models the current S3-DELETE-PARTIAL defect
	// at the interface boundary without depending on the real S3 client.
	DeleteThrough bool

	MetadataErr func(path store.StoragePath) error

	IteratorErr func(level int) error

	// PutIfAbsentErr, GetObjectWithETagErr, PutObjectIfMatchErr, and
	// DeleteObjectIfMatchErr (G-10), if non-nil, are returned INSTEAD of
	// calling Inner's corresponding lease-primitive method -- letting lease
	// fault-injection tests simulate a transient remote error (e.g. "S3
	// blip") on any one of the bucket-scoped singleton lease's primitives
	// (see store/lease.go) without depending on a real S3/MinIO backend.
	PutIfAbsentErr         func(key string) error
	GetObjectWithETagErr   func(key string) error
	PutObjectIfMatchErr    func(key string) error
	DeleteObjectIfMatchErr func(key string) error

	mu         sync.Mutex
	OpenCount  int
	CloseCount int // incremented by wrapped ReadClosers; oracle for fd leaks
	Writes     []store.StoragePath
	Deletes    []store.StoragePath
}

func (c *FaultStorageClient) Close() error { return c.Inner.Close() }

func (c *FaultStorageClient) Clusters(ctx context.Context) ([]string, error) {
	return c.Inner.Clusters(ctx)
}

func (c *FaultStorageClient) Databases(ctx context.Context, cluster string) ([]string, error) {
	return c.Inner.Databases(ctx, cluster)
}

func (c *FaultStorageClient) Levels(ctx context.Context, cluster, database string) ([]int, error) {
	return c.Inner.Levels(ctx, cluster, database)
}

func (c *FaultStorageClient) Metadata(ctx context.Context, path store.StoragePath) (store.StorageMetadata, error) {
	if c.MetadataErr != nil {
		if err := c.MetadataErr(path); err != nil {
			return store.StorageMetadata{}, err
		}
	}
	return c.Inner.Metadata(ctx, path)
}

func (c *FaultStorageClient) OpenFile(ctx context.Context, path store.StoragePath) (io.ReadCloser, error) {
	if c.OpenFileErr != nil {
		if err := c.OpenFileErr(path); err != nil {
			return nil, err
		}
	}

	rc, err := c.Inner.OpenFile(ctx, path)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	c.OpenCount++
	c.mu.Unlock()

	wrapped := &countingReadCloser{rc: rc, c: c}

	if c.TruncateOpenAt != nil {
		if n := c.TruncateOpenAt(path); n > 0 {
			return &truncatingReadCloser{rc: wrapped, remaining: n}, nil
		}
	}
	return wrapped, nil
}

func (c *FaultStorageClient) WriteFile(ctx context.Context, path store.StoragePath, r io.Reader) error {
	if c.WriteFileErr != nil {
		if err := c.WriteFileErr(path); err != nil {
			if c.WriteThrough {
				_ = c.Inner.WriteFile(ctx, path, r)
				c.mu.Lock()
				c.Writes = append(c.Writes, path)
				c.mu.Unlock()
			}
			return err
		}
	}

	if err := c.Inner.WriteFile(ctx, path, r); err != nil {
		return err
	}
	c.mu.Lock()
	c.Writes = append(c.Writes, path)
	c.mu.Unlock()
	return nil
}

func (c *FaultStorageClient) DeleteFiles(ctx context.Context, paths []store.StoragePath) error {
	if c.DeleteThrough {
		if len(paths) > 1 {
			if err := c.Inner.DeleteFiles(ctx, paths[1:]); err != nil {
				return err
			}
			c.mu.Lock()
			c.Deletes = append(c.Deletes, paths[1:]...)
			c.mu.Unlock()
		}
		return nil
	}

	if c.DeleteFilesErr != nil {
		if err := c.DeleteFilesErr(paths); err != nil {
			return err
		}
	}

	if err := c.Inner.DeleteFiles(ctx, paths); err != nil {
		return err
	}
	c.mu.Lock()
	c.Deletes = append(c.Deletes, paths...)
	c.mu.Unlock()
	return nil
}

func (c *FaultStorageClient) Iterator(ctx context.Context, cluster, database string, level int) (store.StoragePathIterator, error) {
	if c.IteratorErr != nil {
		if err := c.IteratorErr(level); err != nil {
			return nil, err
		}
	}
	return c.Inner.Iterator(ctx, cluster, database, level)
}

// PutIfAbsent, GetObjectWithETag, PutObjectIfMatch, and DeleteObjectIfMatch
// (the bucket-scoped singleton lease's primitives; see store/lease.go) pass
// straight through to Inner unless the corresponding *Err hook is set
// (G-10).

func (c *FaultStorageClient) PutIfAbsent(ctx context.Context, key string, data []byte) (string, error) {
	if c.PutIfAbsentErr != nil {
		if err := c.PutIfAbsentErr(key); err != nil {
			return "", err
		}
	}
	return c.Inner.PutIfAbsent(ctx, key, data)
}

func (c *FaultStorageClient) GetObjectWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if c.GetObjectWithETagErr != nil {
		if err := c.GetObjectWithETagErr(key); err != nil {
			return nil, "", err
		}
	}
	return c.Inner.GetObjectWithETag(ctx, key)
}

func (c *FaultStorageClient) PutObjectIfMatch(ctx context.Context, key string, data []byte, etag string) (string, error) {
	if c.PutObjectIfMatchErr != nil {
		if err := c.PutObjectIfMatchErr(key); err != nil {
			return "", err
		}
	}
	return c.Inner.PutObjectIfMatch(ctx, key, data, etag)
}

func (c *FaultStorageClient) DeleteObjectIfMatch(ctx context.Context, key string, etag string) error {
	if c.DeleteObjectIfMatchErr != nil {
		if err := c.DeleteObjectIfMatchErr(key); err != nil {
			return err
		}
	}
	return c.Inner.DeleteObjectIfMatch(ctx, key, etag)
}

// countingReadCloser increments FaultStorageClient.CloseCount on Close, so
// tests can assert OpenCount == CloseCount (no fd leak).
type countingReadCloser struct {
	rc io.ReadCloser
	c  *FaultStorageClient
}

func (r *countingReadCloser) Read(p []byte) (int, error) { return r.rc.Read(p) }

func (r *countingReadCloser) Close() error {
	r.c.mu.Lock()
	r.c.CloseCount++
	r.c.mu.Unlock()
	return r.rc.Close()
}

// truncatingReadCloser returns io.ErrUnexpectedEOF once `remaining` bytes
// have been read, simulating a mid-stream disconnect.
type truncatingReadCloser struct {
	rc        io.ReadCloser
	remaining int64
}

func (r *truncatingReadCloser) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.ErrUnexpectedEOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.rc.Read(p)
	r.remaining -= int64(n)
	if err == io.EOF {
		// Backing reader ran out before we hit our truncation point; that's
		// just a short (but real) file — pass EOF through unchanged.
		return n, io.EOF
	}
	if err == nil && r.remaining <= 0 {
		return n, nil // caller's next Read() will observe the truncation
	}
	return n, err
}

func (r *truncatingReadCloser) Close() error { return r.rc.Close() }

// newFaultStore mirrors newStore but installs a FaultStorageClient (wrapping
// a FileStorageClient) as s.RemoteClient so store-level tests can inject
// faults without any real S3/MinIO dependency.
func newFaultStore(tb testing.TB, dir string) (*store.Store, *FaultStorageClient) {
	tb.Helper()

	s := newStore(tb, dir)
	fc := &FaultStorageClient{Inner: NewFileStorageClient(filepath.Dir(dir))}
	s.RemoteClient = fc
	if err := s.Open(context.Background()); err != nil {
		tb.Fatalf("open fault store: %s", err)
	}
	return s, fc
}

// seedThreeLevels writes 6 single-page transactions and compacts up through
// L2, leaving deterministic files in L1 and L2 plus rows in L0.
func seedThreeLevels(tb testing.TB, s *store.Store) *testingutil.StatefulBlob {
	tb.Helper()

	blob := testingutil.NewStatefulBlob(0, 512)
	for k := int64(1); k <= 6; k++ {
		if _, err := s.WriteTx(context.Background(), "bkt", "db", blob.Extend(tb, 512*k), nil); err != nil {
			tb.Fatalf("seedThreeLevels: write tx %d: %s", k, err)
		}
	}
	compactUpToLevel(tb, s, "bkt", "db", 2)
	return blob
}

// alwaysPathErr returns a func(store.StoragePath) error that always returns err.
func alwaysPathErr(err error) func(store.StoragePath) error {
	return func(store.StoragePath) error { return err }
}

// alwaysPathsErr returns a func([]store.StoragePath) error that always returns err.
func alwaysPathsErr(err error) func([]store.StoragePath) error {
	return func([]store.StoragePath) error { return err }
}

// alwaysLevelErr returns a func(int) error that always returns err.
func alwaysLevelErr(err error) func(int) error {
	return func(int) error { return err }
}
