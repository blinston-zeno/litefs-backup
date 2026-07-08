package s3_test

// This file implements the hardening test spec for store/s3 (see
// litefs-backup-hardening/specs/s3-integration.md). Case IDs from the spec
// (A1, B7c, ...) are noted in comments for traceability.
//
// NOTE ON STRUCTURE: the spec describes several cases as "extend the
// existing TestStorageClient_Foo with a new subtest", but Go does not allow
// reopening a function across files, and s3_test.go is otherwise off limits
// (spec section 8, item 1). Those cases are implemented as new top-level
// funcs named TestStorageClient_Foo_Bar (still following the
// TestStorageClient_* convention) rather than literal subtests of the
// existing func.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"math/rand"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/stephen/litefs-backup/store/s3"
	"github.com/superfly/ltx"
	"golang.org/x/sync/errgroup"
)

// noSuchBucket is a bucket name that must never exist. createbuckets only
// creates lfsb-integration-test + lfsb-e2e.
const noSuchBucket = "lfsb-does-not-exist"

// ---------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------

// rawS3 builds a raw *awss3.Client (aws-sdk-go-v2) from the same env the
// StorageClient uses (AWS_ENDPOINT_URL_S3 + path-style), for planting junk
// keys / foreign metadata that StorageClient itself cannot write.
func rawS3(tb testing.TB) *awss3.Client {
	tb.Helper()

	cfg, err := awsconfig.LoadDefaultConfig(context.Background())
	if err != nil {
		tb.Fatalf("cannot load aws config: %s", err)
	}
	return awss3.NewFromConfig(cfg, func(o *awss3.Options) {
		if endpoint := os.Getenv("AWS_ENDPOINT_URL_S3"); endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		}
	})
}

// putRawObject writes arbitrary key/body/user-metadata into Bucket. Used for
// junk-tolerance and malformed-metadata cases. Cleaned up by
// newOpenStorageClient's DeleteAll (it lists the whole bucket).
func putRawObject(tb testing.TB, svc *awss3.Client, key, body string, meta map[string]string) {
	tb.Helper()

	if _, err := svc.PutObject(context.Background(), &awss3.PutObjectInput{
		Bucket:   aws.String(Bucket),
		Key:      aws.String(key),
		Body:     strings.NewReader(body),
		Metadata: meta,
	}); err != nil {
		tb.Fatalf("cannot put raw object %q: %s", key, err)
	}
}

// newOpenStorageClientForBucket opens a client against an arbitrary bucket
// name WITHOUT the DeleteAll setup/cleanup (needed for nonexistent-bucket
// cases where DeleteAll itself would fail).
func newOpenStorageClientForBucket(tb testing.TB, bucket string) *s3.StorageClient {
	tb.Helper()
	if !*integration {
		tb.Skip("integration tests not enabled, skipping")
	}

	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: bucket, S3Endpoint: os.Getenv("AWS_ENDPOINT_URL_S3")})
	if err := client.Open(context.Background()); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := client.Close(); err != nil {
			tb.Fatalf("cannot close s3 client: %s", err)
		}
	})
	return client
}

// mustWriteFile writes path with the given body and a minimal non-zero
// metadata (PageSize: 512 unless the path already carries metadata). Fails
// the test on error.
func mustWriteFile(tb testing.TB, c *s3.StorageClient, p store.StoragePath, body string) {
	tb.Helper()
	if p.Metadata.IsZero() {
		p.Metadata = store.StorageMetadata{PageSize: 512}
	}
	if err := c.WriteFile(context.Background(), p, strings.NewReader(body)); err != nil {
		tb.Fatalf("cannot write file %s: %s", p, err)
	}
}

// writeMany writes n paths {cluster,db,level, txid i..i} concurrently
// (errgroup, parallelism 32) — for pagination fixtures.
func writeMany(tb testing.TB, c *s3.StorageClient, cluster, db string, level, n int) {
	tb.Helper()

	g, ctx := errgroup.WithContext(context.Background())
	g.SetLimit(32)
	for i := 1; i <= n; i++ {
		i := i
		g.Go(func() error {
			p := store.NewStoragePath(cluster, db, level, ltx.TXID(i), ltx.TXID(i))
			p.Metadata = store.StorageMetadata{PageSize: 512}
			return c.WriteFile(ctx, p, strings.NewReader(strconv.Itoa(i)))
		})
	}
	if err := g.Wait(); err != nil {
		tb.Fatalf("writeMany: %s", err)
	}
}

// watchdog runs fn in a goroutine and fails the test (from the main test
// goroutine) if it hasn't returned within d.
func watchdog(tb testing.TB, d time.Duration, name string, fn func() error) {
	tb.Helper()

	done := make(chan error, 1)
	go func() {
		done <- fn()
	}()

	select {
	case err := <-done:
		if err != nil {
			tb.Fatalf("%s: unexpected error: %s", name, err)
		}
	case <-time.After(d):
		tb.Fatalf("%s: timed out after %s (deadlock)", name, d)
	}
}

// drainIterator consumes NextStoragePath until io.EOF/err; returns paths.
func drainIterator(tb testing.TB, itr store.StoragePathIterator) []store.StoragePath {
	tb.Helper()

	var a []store.StoragePath
	for {
		p, err := itr.NextStoragePath(context.Background())
		if err == io.EOF {
			return a
		} else if err != nil {
			tb.Fatalf("drainIterator: %s", err)
		}
		a = append(a, p)
	}
}

// assertMetadataEqual compares two StorageMetadata values field-by-field,
// using time.Time.Equal for Timestamp. A plain reflect.DeepEqual/== on the
// whole struct is unsafe here: any metadata that has round-tripped through
// the S3 codec (encode->decode) gets a Timestamp with an explicit UTC
// *Location, while a zero-value time.Time{} literal has a nil *Location —
// .Equal() treats these the same, DeepEqual does not (see A9 "Zero").
func assertMetadataEqual(tb testing.TB, got, want store.StorageMetadata) {
	tb.Helper()
	if got.PageSize != want.PageSize ||
		got.Commit != want.Commit ||
		got.PreApplyChecksum != want.PreApplyChecksum ||
		got.PostApplyChecksum != want.PostApplyChecksum {
		tb.Fatalf("metadata mismatch: got %#v, want %#v", got, want)
	}
	if !got.Timestamp.Equal(want.Timestamp) {
		tb.Fatalf("metadata timestamp mismatch: got %v, want %v", got.Timestamp, want.Timestamp)
	}
}

// isNilIterator reports whether itr is a nil iterator, correctly handling
// the classic Go "typed nil wrapped in an interface" case: a
// store.StoragePathIterator holding a nil *s3.StoragePathIterator compares
// != nil with a plain `itr == nil` check.
func isNilIterator(itr store.StoragePathIterator) bool {
	if itr == nil {
		return true
	}
	v := reflect.ValueOf(itr)
	return v.Kind() == reflect.Ptr && v.IsNil()
}

// ---------------------------------------------------------------------
// Group A — pure unit tests (no -integration gate, no MinIO, no network)
// ---------------------------------------------------------------------

// A1
func TestNewStorageClient(t *testing.T) {
	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: "bkt", S3Endpoint: "http://x:9000"})
	if got, want := client.Type(), "s3"; got != want {
		t.Fatalf("Type()=%q, want %q", got, want)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close(): %s", err)
	}
}

// A2
func TestStorageClient_Open(t *testing.T) {
	t.Run("NoEndpoint", func(t *testing.T) {
		// Open() now resolves+validates region and credentials at startup
		// (C12/K7/S6): set both hermetically so this stays a pure, offline,
		// host-independent unit test.
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY_ID", "id")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")

		client := s3.NewStorageClient(&lfsb.Config{S3Bucket: "bkt"})
		if err := client.Open(context.Background()); err != nil {
			t.Fatalf("Open(): %s", err)
		}
		if err := client.Close(); err != nil {
			t.Fatalf("Close(): %s", err)
		}
	})
}

// A3
func TestStorageClient_WriteFile_Validation(t *testing.T) {
	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: "bkt"})
	ctx := context.Background()

	t.Run("MetadataRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "db", 0, 1, 1)
		err := client.WriteFile(ctx, p, strings.NewReader("x"))
		if err == nil || !strings.Contains(err.Error(), "storage path metadata required") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("ErrClusterRequired", func(t *testing.T) {
		p := store.NewStoragePath("", "db", 0, 1, 1)
		p.Metadata = store.StorageMetadata{PageSize: 512}
		if err := client.WriteFile(ctx, p, strings.NewReader("x")); err != lfsb.ErrClusterRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("ErrDatabaseRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "", 0, 1, 1)
		p.Metadata = store.StorageMetadata{PageSize: 512}
		if err := client.WriteFile(ctx, p, strings.NewReader("x")); err != lfsb.ErrDatabaseRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("ErrMinTXIDRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "db", 0, 0, 1)
		p.Metadata = store.StorageMetadata{PageSize: 512}
		if err := client.WriteFile(ctx, p, strings.NewReader("x")); err != lfsb.ErrMinTXIDRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("ErrMaxTXIDRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "db", 0, 1, 0)
		p.Metadata = store.StorageMetadata{PageSize: 512}
		if err := client.WriteFile(ctx, p, strings.NewReader("x")); err != lfsb.ErrMaxTXIDRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

// A4
func TestStorageClient_OpenFile_Validation(t *testing.T) {
	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: "bkt"})
	ctx := context.Background()

	t.Run("ErrClusterRequired", func(t *testing.T) {
		p := store.NewStoragePath("", "db", 0, 1, 1)
		if _, err := client.OpenFile(ctx, p); err != lfsb.ErrClusterRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("ErrDatabaseRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "", 0, 1, 1)
		if _, err := client.OpenFile(ctx, p); err != lfsb.ErrDatabaseRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("ErrMinTXIDRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "db", 0, 0, 1)
		if _, err := client.OpenFile(ctx, p); err != lfsb.ErrMinTXIDRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("ErrMaxTXIDRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "db", 0, 1, 0)
		if _, err := client.OpenFile(ctx, p); err != lfsb.ErrMaxTXIDRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

// A5
func TestStorageClient_Metadata_Validation(t *testing.T) {
	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: "bkt"})
	ctx := context.Background()

	t.Run("ErrClusterRequired", func(t *testing.T) {
		p := store.NewStoragePath("", "db", 0, 1, 1)
		if _, err := client.Metadata(ctx, p); err != lfsb.ErrClusterRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("ErrDatabaseRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "", 0, 1, 1)
		if _, err := client.Metadata(ctx, p); err != lfsb.ErrDatabaseRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("ErrMinTXIDRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "db", 0, 0, 1)
		if _, err := client.Metadata(ctx, p); err != lfsb.ErrMinTXIDRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("ErrMaxTXIDRequired", func(t *testing.T) {
		p := store.NewStoragePath("cluster", "db", 0, 1, 0)
		if _, err := client.Metadata(ctx, p); err != lfsb.ErrMaxTXIDRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

// A6
func TestStorageClient_DeleteFiles_Validation(t *testing.T) {
	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: "bkt"})
	ctx := context.Background()

	t.Run("Empty", func(t *testing.T) {
		if err := client.DeleteFiles(ctx, nil); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("InvalidFirstPath", func(t *testing.T) {
		paths := []store.StoragePath{store.NewStoragePath("", "db", 0, 1, 1)}
		if err := client.DeleteFiles(ctx, paths); err != lfsb.ErrClusterRequired {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

// A7
func TestStorageClient_Iterator_Validation(t *testing.T) {
	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: "bkt"})
	ctx := context.Background()

	t.Run("ErrClusterRequired", func(t *testing.T) {
		itr, err := client.Iterator(ctx, "", "db", 0)
		if err != lfsb.ErrClusterRequired {
			t.Fatalf("unexpected error: %v", err)
		}
		if !isNilIterator(itr) {
			t.Fatalf("expected nil iterator, got %#v", itr)
		}
	})
	t.Run("ErrDatabaseRequired", func(t *testing.T) {
		itr, err := client.Iterator(ctx, "c", "", 0)
		if err != lfsb.ErrDatabaseRequired {
			t.Fatalf("unexpected error: %v", err)
		}
		if !isNilIterator(itr) {
			t.Fatalf("expected nil iterator, got %#v", itr)
		}
	})
}

// A8
func TestDecodeStorageMetadata(t *testing.T) {
	t.Run("NilMap", func(t *testing.T) {
		md, err := s3.DecodeStorageMetadata(nil)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !md.IsZero() {
			t.Fatalf("expected zero metadata, got %#v", md)
		}
	})

	t.Run("EmptyMap", func(t *testing.T) {
		md, err := s3.DecodeStorageMetadata(map[string]string{})
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !md.IsZero() {
			t.Fatalf("expected zero metadata, got %#v", md)
		}
	})

	t.Run("PartialOnlyPageSize", func(t *testing.T) {
		md, err := s3.DecodeStorageMetadata(map[string]string{"page-size": "4096"})
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if md.PageSize != 4096 {
			t.Fatalf("PageSize=%d, want 4096", md.PageSize)
		}
	})

	t.Run("BadPageSize", func(t *testing.T) {
		if _, err := s3.DecodeStorageMetadata(map[string]string{"page-size": "abc"}); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("PageSizeOverflow", func(t *testing.T) {
		if _, err := s3.DecodeStorageMetadata(map[string]string{"page-size": "4294967296"}); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("BadCommit", func(t *testing.T) {
		if _, err := s3.DecodeStorageMetadata(map[string]string{"commit": "-1"}); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("BadTimestamp", func(t *testing.T) {
		if _, err := s3.DecodeStorageMetadata(map[string]string{"timestamp": "not-a-time"}); err == nil {
			t.Fatal("expected error")
		}
	})

	// documents foreign-writer zone handling.
	t.Run("TimestampWithOffset", func(t *testing.T) {
		md, err := s3.DecodeStorageMetadata(map[string]string{"timestamp": "2000-01-01T05:00:00.000+05:00"})
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		want := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
		if !md.Timestamp.Equal(want) {
			t.Fatalf("Timestamp=%v, want %v", md.Timestamp, want)
		}
	})

	t.Run("BadPreApplyChecksum", func(t *testing.T) {
		if _, err := s3.DecodeStorageMetadata(map[string]string{"pre-apply-checksum": "zz"}); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("ChecksumOverflow", func(t *testing.T) {
		if _, err := s3.DecodeStorageMetadata(map[string]string{"post-apply-checksum": "1ffffffffffffffff"}); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("MaxChecksum", func(t *testing.T) {
		md, err := s3.DecodeStorageMetadata(map[string]string{"pre-apply-checksum": "ffffffffffffffff"})
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if got, want := md.PreApplyChecksum, ltx.Checksum(uint64(math.MaxUint64)); got != want {
			t.Fatalf("PreApplyChecksum=%s, want %s", got, want)
		}
	})

	// decode continues past errors — pins the retErr-latch behavior: the
	// FIRST error encountered (in field-check order: Page-Size, Commit,
	// Timestamp, Pre-Apply-Checksum, Post-Apply-Checksum) wins, but later
	// fields are still parsed and assigned.
	t.Run("FirstErrorWins", func(t *testing.T) {
		md, err := s3.DecodeStorageMetadata(map[string]string{
			"page-size": "abc",
			"commit":    "def",
			"timestamp": "2000-01-01T00:00:00.000Z",
		})
		if err == nil {
			t.Fatal("expected error")
		}
		want := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
		if !md.Timestamp.Equal(want) {
			t.Fatalf("Timestamp=%v, want %v (decode should continue past the first error)", md.Timestamp, want)
		}
	})

	// F-14: v2 lowercases every user-metadata key it returns, and old
	// objects written by the v1 binary carry HTTP-canonicalized
	// "Page-Size"-style keys. DecodeStorageMetadata must accept ANY casing
	// so both a v2-written object and an old v1-written one round-trip
	// correctly - a case-sensitive lookup here would silently return a
	// zero-value StorageMetadata with a nil error (see s3.go's doc comment
	// on DecodeStorageMetadata).
	t.Run("CaseInsensitiveKeys", func(t *testing.T) {
		for _, key := range []string{"page-size", "Page-Size", "PAGE-SIZE", "pAgE-sIzE"} {
			md, err := s3.DecodeStorageMetadata(map[string]string{key: "4096"})
			if err != nil {
				t.Fatalf("key %q: unexpected error: %s", key, err)
			}
			if md.PageSize != 4096 {
				t.Fatalf("key %q: PageSize=%d, want 4096", key, md.PageSize)
			}
		}
	})

	// A v1-written object's full header set (v1's canonical casing) must
	// decode identically to the lowercase form - the actual wire-compat
	// contract described in design-aws-sdk-v2.md §2.7.
	t.Run("V1CasingRoundTrip", func(t *testing.T) {
		md, err := s3.DecodeStorageMetadata(map[string]string{
			"Page-Size":           "512",
			"Commit":              "7",
			"Timestamp":           "2000-01-01T00:00:00.000Z",
			"Pre-Apply-Checksum":  "0000000000000001",
			"Post-Apply-Checksum": "0000000000000002",
		})
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		want := store.StorageMetadata{
			PageSize:          512,
			Commit:            7,
			Timestamp:         time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC),
			PreApplyChecksum:  1,
			PostApplyChecksum: 2,
		}
		assertMetadataEqual(t, md, want)
	})
}

// A9
func TestEncodeStorageMetadata_RoundTrip(t *testing.T) {
	t.Run("Zero", func(t *testing.T) {
		md := store.StorageMetadata{}
		m := s3.EncodeStorageMetadata(md)
		got, err := s3.DecodeStorageMetadata(m)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		assertMetadataEqual(t, got, md)
	})

	t.Run("MaxValues", func(t *testing.T) {
		md := store.StorageMetadata{
			PageSize:          math.MaxUint32,
			Commit:            math.MaxUint32,
			Timestamp:         time.Date(2038, time.January, 19, 3, 14, 7, 999000000, time.UTC),
			PreApplyChecksum:  ltx.Checksum(uint64(math.MaxUint64)),
			PostApplyChecksum: ltx.Checksum(uint64(math.MaxUint64)),
		}
		m := s3.EncodeStorageMetadata(md)
		if got, want := m["page-size"], "4294967295"; got != want {
			t.Fatalf("page-size=%q, want %q", got, want)
		}
		if got, want := m["pre-apply-checksum"], "ffffffffffffffff"; got != want {
			t.Fatalf("pre-apply-checksum=%q, want %q", got, want)
		}

		got, err := s3.DecodeStorageMetadata(m)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		assertMetadataEqual(t, got, md)
	})

	// documents ms precision of PITR metadata timestamps.
	t.Run("SubMillisecondTruncation", func(t *testing.T) {
		md := store.StorageMetadata{Timestamp: time.Date(2000, time.January, 1, 0, 0, 0, 123456789, time.UTC)}
		m := s3.EncodeStorageMetadata(md)
		if got := m["timestamp"]; !strings.HasSuffix(got, ".123Z") {
			t.Fatalf("timestamp=%q, want suffix %q", got, ".123Z")
		}

		got, err := s3.DecodeStorageMetadata(m)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		want := md
		want.Timestamp = md.Timestamp.Truncate(time.Millisecond)
		assertMetadataEqual(t, got, want)
	})
}

// ---------------------------------------------------------------------
// Group B — MinIO integration (gated by -integration)
// ---------------------------------------------------------------------

// B1a
func TestStorageClient_WriteFile_EmptyBody(t *testing.T) {
	client := newOpenStorageClient(t)
	p := store.NewStoragePath("cluster0", "db0", 0, 1, 1)
	p.Metadata = store.StorageMetadata{PageSize: 512}
	if err := client.WriteFile(context.Background(), p, strings.NewReader("")); err != nil {
		t.Fatal(err)
	}

	rc, err := client.OpenFile(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	buf, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(buf) != 0 {
		t.Fatalf("got %d bytes, want 0", len(buf))
	}

	md, err := client.Metadata(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	assertMetadataEqual(t, md, store.StorageMetadata{PageSize: 512})
}

// B1b
func TestStorageClient_WriteFile_Overwrite(t *testing.T) {
	client := newOpenStorageClient(t)
	p := store.NewStoragePath("cluster0", "db0", 0, 1, 1)

	p.Metadata = store.StorageMetadata{PageSize: 512, Commit: 1}
	if err := client.WriteFile(context.Background(), p, strings.NewReader("v1")); err != nil {
		t.Fatal(err)
	}

	p.Metadata = store.StorageMetadata{PageSize: 4096, Commit: 2}
	if err := client.WriteFile(context.Background(), p, strings.NewReader("v2")); err != nil {
		t.Fatal(err)
	}

	rc, err := client.OpenFile(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	buf, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(buf), "v2"; got != want {
		t.Fatalf("got=%q, want %q", got, want)
	}

	md, err := client.Metadata(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	assertMetadataEqual(t, md, store.StorageMetadata{PageSize: 4096, Commit: 2})
}

// deterministicRandReader streams n deterministic pseudo-random bytes
// without holding the whole payload in memory.
type deterministicRandReader struct {
	rnd *rand.Rand
	n   int64
}

func (r *deterministicRandReader) Read(p []byte) (int, error) {
	if r.n <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.n {
		p = p[:r.n]
	}
	n, err := r.rnd.Read(p)
	r.n -= int64(n)
	return n, err
}

// B1c
func TestStorageClient_WriteFile_MultipartLarge(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multipart test in short mode")
	}
	client := newOpenStorageClient(t)

	const size = 12 << 20 // 12 MiB > 2x s3manager's 5 MiB part size.

	src := &deterministicRandReader{rnd: rand.New(rand.NewSource(0)), n: size}
	srcHash := sha256.New()

	p := store.NewStoragePath("cluster0", "db0", 0, 1, 1)
	p.Metadata = store.StorageMetadata{
		PageSize:          512,
		Commit:            100,
		Timestamp:         time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC),
		PreApplyChecksum:  1,
		PostApplyChecksum: 2,
	}
	if err := client.WriteFile(context.Background(), p, io.TeeReader(src, srcHash)); err != nil {
		t.Fatal(err)
	}

	rc, err := client.OpenFile(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()

	dstHash := sha256.New()
	n, err := io.Copy(dstHash, rc)
	if err != nil {
		t.Fatal(err)
	}
	if n != size {
		t.Fatalf("read %d bytes, want %d", n, size)
	}
	if !bytes.Equal(dstHash.Sum(nil), srcHash.Sum(nil)) {
		t.Fatal("sha256 mismatch between written and read content")
	}

	md, err := client.Metadata(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	assertMetadataEqual(t, md, p.Metadata)

	itr, err := client.Iterator(context.Background(), "cluster0", "db0", 0)
	if err != nil {
		t.Fatal(err)
	}
	got := drainIterator(t, itr)
	if len(got) != 1 || got[0].Size != size {
		t.Fatalf("got=%v, want single path with Size=%d", got, int64(size))
	}
}

// B1d
func TestStorageClient_WriteFile_RealLTXPayload(t *testing.T) {
	client := newOpenStorageClient(t)

	blob := testingutil.NewStatefulBlob(0, 512)
	r := blob.Extend(t, 512*10)
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}

	dec := ltx.NewDecoder(bytes.NewReader(data))
	if err := dec.Verify(); err != nil {
		t.Fatalf("cannot verify generated LTX fixture: %s", err)
	}
	md := store.NewStorageMetadataFromLTX(dec.Header(), dec.Trailer())

	p := store.NewStoragePath("cluster0", "db0", 0, 1, 1)
	p.Metadata = md
	if err := client.WriteFile(context.Background(), p, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}

	gotMD, err := client.Metadata(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	assertMetadataEqual(t, gotMD, md)

	rc, err := client.OpenFile(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()

	if err := ltx.NewDecoder(rc).Verify(); err != nil {
		t.Fatalf("re-verify of round-tripped LTX bytes failed: %s", err)
	}
}

// B2b
func TestStorageClient_OpenFile_NoSuchBucketIsNotNotExist(t *testing.T) {
	client := newOpenStorageClientForBucket(t, noSuchBucket)

	_, err := client.OpenFile(context.Background(), store.NewStoragePath("cluster", "database", 1, 1, 1))
	if err == nil {
		t.Fatal("expected error")
	}
	if errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected a non-NotExist error, got: %v", err)
	}

	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected a smithy.APIError, got %T: %v", err, err)
	}
	if got, want := apiErr.ErrorCode(), (&types.NoSuchBucket{}).ErrorCode(); got != want {
		t.Fatalf("ErrorCode()=%q, want %q", got, want)
	}
}

// B3b — [EXPECTED-FAIL — defect D1]
func TestStorageClient_Metadata_ErrNotExists(t *testing.T) {
	client := newOpenStorageClient(t)
	_, err := client.Metadata(context.Background(), store.NewStoragePath("cluster", "database", 1, 1000, 1000))
	t.Logf("got error: %[1]T %[1]v", err)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected os.ErrNotExist, got: %v", err)
	}
}

// B3c
func TestStorageClient_Metadata_ForeignObjectWithoutMetadata(t *testing.T) {
	client := newOpenStorageClient(t)
	svc := rawS3(t)

	key := "cluster0/database0/1/0000000000000001-0000000000000001.ltx"
	putRawObject(t, svc, key, "x", nil)

	// NOTE: silent zeros — see spec §2 (Metadata on an object with no user
	// metadata returns a zero StorageMetadata and nil error).
	md, err := client.Metadata(context.Background(), store.NewStoragePath("cluster0", "database0", 1, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if !md.IsZero() {
		t.Fatalf("expected zero metadata, got %#v", md)
	}
}

// B3d
func TestStorageClient_Metadata_MalformedForeignMetadata(t *testing.T) {
	client := newOpenStorageClient(t)
	svc := rawS3(t)

	key := "cluster0/database0/1/0000000000000001-0000000000000001.ltx"
	putRawObject(t, svc, key, "x", map[string]string{"Page-Size": "banana"})

	md, err := client.Metadata(context.Background(), store.NewStoragePath("cluster0", "database0", 1, 1, 1))
	if err == nil {
		t.Fatal("expected error")
	}
	if md.PageSize != 0 {
		t.Fatalf("PageSize=%d, want 0", md.PageSize)
	}
}

// B4b
func TestStorageClient_Clusters_EmptyBucket(t *testing.T) {
	client := newOpenStorageClient(t)
	a, err := client.Clusters(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 0 {
		t.Fatalf("got %v, want empty", a)
	}
}

// B4c
func TestStorageClient_Clusters_SkipsInvalidNames(t *testing.T) {
	client := newOpenStorageClient(t)
	svc := rawS3(t)

	putRawObject(t, svc, ".hidden/db/0/0000000000000001-0000000000000001.ltx", "x", nil)
	putRawObject(t, svc, "bad name/db/0/0000000000000001-0000000000000001.ltx", "x", nil)
	putRawObject(t, svc, strings.Repeat("a", 33)+"/db/0/0000000000000001-0000000000000001.ltx", "x", nil)
	putRawObject(t, svc, "stray.txt", "x", nil)
	mustWriteFile(t, client, store.NewStoragePath("okcluster", "db0", 0, 1, 1), "x")

	a, err := client.Clusters(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got, want := a, []string{"okcluster"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want %v", got, want)
	}
}

// B5c
func TestStorageClient_Databases_NoSuchCluster(t *testing.T) {
	client := newOpenStorageClient(t)
	a, err := client.Databases(context.Background(), "ghostcluster")
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 0 {
		t.Fatalf("got %v, want empty", a)
	}
}

// B5d
func TestStorageClient_Databases_SkipsInvalidNames(t *testing.T) {
	client := newOpenStorageClient(t)
	svc := rawS3(t)

	putRawObject(t, svc, "cluster0/bad name/0/0000000000000001-0000000000000001.ltx", "x", nil)
	mustWriteFile(t, client, store.NewStoragePath("cluster0", "gooddb", 0, 1, 1), "x")

	a, err := client.Databases(context.Background(), "cluster0")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := a, []string{"gooddb"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want %v", got, want)
	}
}

// B5e — FIXED (F-03): Databases() used to derive a database name via
// path.Base, which collapses a degenerate ("cluster0//...") CommonPrefix
// down to the cluster's own name, fabricating a phantom database. The v2
// port derives the segment by trimming the exact requested prefix instead
// (store/s3/s3.go trimPathSegment), so this is now a plain regression guard
// rather than an XFAIL.
func TestStorageClient_Databases_DoubleSlashPhantom(t *testing.T) {
	client := newOpenStorageClient(t)
	svc := rawS3(t)

	key := "cluster0//1/0000000000000001-0000000000000001.ltx"
	if _, err := svc.PutObject(context.Background(), &awss3.PutObjectInput{
		Bucket: aws.String(Bucket),
		Key:    aws.String(key),
		Body:   strings.NewReader("x"),
	}); err != nil {
		t.Skipf("minio rejects double-slash keys: %s", err)
	}

	// Some S3-compatible servers (and/or the SDK's path-style request
	// construction) silently collapse "//" in the URL path, so the object
	// may land at "cluster0/1/...ltx" instead of the literal double-slash
	// key. In that case the phantom-database mechanism this case targets
	// cannot occur here at all — skip rather than let the assertion below
	// pass vacuously.
	listOut, err := svc.ListObjectsV2(context.Background(), &awss3.ListObjectsV2Input{
		Bucket: aws.String(Bucket),
		Prefix: aws.String("cluster0"),
	})
	if err != nil {
		t.Fatal(err)
	}
	var storedAsDoubleSlash bool
	for _, obj := range listOut.Contents {
		if obj.Key != nil && *obj.Key == key {
			storedAsDoubleSlash = true
		}
	}
	if !storedAsDoubleSlash {
		t.Skip("minio/SDK collapsed the double-slash key before storage; phantom-database mechanism not reachable here")
	}

	a, err := client.Databases(context.Background(), "cluster0")
	if err != nil {
		t.Fatal(err)
	}
	for _, db := range a {
		if db == "cluster0" {
			t.Fatalf("phantom database %q present in %v (path.Base(\"cluster0//\") == \"cluster0\")", db, a)
		}
	}
}

// B6d
func TestStorageClient_Levels_SkipsInvalidLevels(t *testing.T) {
	client := newOpenStorageClient(t)
	svc := rawS3(t)

	mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 0, 1, 1), "x")
	mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 9, 1, 1), "x")
	putRawObject(t, svc, "cluster0/db0/10/0000000000000001-0000000000000001.ltx", "x", nil)  // > CompactionLevelSnapshot
	putRawObject(t, svc, "cluster0/db0/-1/0000000000000001-0000000000000001.ltx", "x", nil)  // negative
	putRawObject(t, svc, "cluster0/db0/foo/0000000000000001-0000000000000001.ltx", "x", nil) // non-numeric

	a, err := client.Levels(context.Background(), "cluster0", "db0")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := a, []int{0, 9}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want %v", got, want)
	}
}

// B6e
func TestStorageClient_Levels_NoSuchDatabase(t *testing.T) {
	client := newOpenStorageClient(t)
	a, err := client.Levels(context.Background(), "cluster0", "ghost")
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 0 {
		t.Fatalf("got %v, want empty", a)
	}
}

// B7b
func TestStorageClient_Iterator_EmptyLevel(t *testing.T) {
	client := newOpenStorageClient(t)
	itr, err := client.Iterator(context.Background(), "cluster0", "database0", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = itr.Close() }()

	if _, err := itr.NextStoragePath(context.Background()); err != io.EOF {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, err := itr.NextStoragePath(context.Background()); err != io.EOF {
		t.Fatalf("second call: unexpected error: %v", err)
	}
	if err := itr.Close(); err != nil {
		t.Fatal(err)
	}
}

// B7c
func TestStorageClient_Iterator_SkipsNonLTXKeys(t *testing.T) {
	client := newOpenStorageClient(t)
	svc := rawS3(t)

	putRawObject(t, svc, "cluster0/database0/1/garbage.txt", "x", nil)
	putRawObject(t, svc, "cluster0/database0/1/0000000000000001-000000000000000g.ltx", "x", nil) // bad hex
	putRawObject(t, svc, "cluster0/database0/1/0000000000000001-0000000000000002.ltx.tmp", "x", nil)
	putRawObject(t, svc, "cluster0/database0/1/sub/0000000000000001-0000000000000001.ltx", "x", nil) // nested
	mustWriteFile(t, client, store.NewStoragePath("cluster0", "database0", 1, 5, 6), "x")

	itr, err := client.Iterator(context.Background(), "cluster0", "database0", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = itr.Close() }()

	got := drainIterator(t, itr)
	want := store.NewStoragePath("cluster0", "database0", 1, 5, 6)
	if len(got) != 1 || !got[0].Equal(want) {
		t.Fatalf("got=%v, want [%v]", got, want)
	}
}

// B7d
func TestStorageClient_Iterator_SizeAndCreatedAt(t *testing.T) {
	client := newOpenStorageClient(t)

	before := time.Now().Add(-5 * time.Minute)
	mustWriteFile(t, client, store.NewStoragePath("cluster0", "database0", 1, 1, 1), "hello")
	after := time.Now().Add(5 * time.Minute)

	itr, err := client.Iterator(context.Background(), "cluster0", "database0", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = itr.Close() }()

	p, err := itr.NextStoragePath(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if p.Size != 5 {
		t.Fatalf("Size=%d, want 5", p.Size)
	}
	if p.CreatedAt.Before(before) || p.CreatedAt.After(after) {
		t.Fatalf("CreatedAt=%v, want within [%v,%v]", p.CreatedAt, before, after)
	}
	if p.CreatedAt.Location() != time.UTC {
		t.Fatalf("CreatedAt location=%v, want UTC", p.CreatedAt.Location())
	}
	if !p.Metadata.IsZero() {
		t.Fatalf("expected zero metadata (iterator never fetches metadata), got %#v", p.Metadata)
	}
}

// B7e
func TestStorageClient_Iterator_HexOrdering(t *testing.T) {
	client := newOpenStorageClient(t)

	sortedTXIDs := []ltx.TXID{9, 10, 15, 16, 255, 256, 0xffffffffffffff00}
	insertOrder := []int{4, 0, 6, 2, 5, 1, 3} // shuffled indexes into sortedTXIDs
	for _, idx := range insertOrder {
		txid := sortedTXIDs[idx]
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "database0", 1, txid, txid), "x")
	}

	itr, err := client.Iterator(context.Background(), "cluster0", "database0", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = itr.Close() }()

	got := drainIterator(t, itr)
	if len(got) != len(sortedTXIDs) {
		t.Fatalf("got %d paths, want %d", len(got), len(sortedTXIDs))
	}
	for i, p := range got {
		if p.MinTXID != sortedTXIDs[i] {
			t.Fatalf("index %d: MinTXID=%s, want %s", i, p.MinTXID, sortedTXIDs[i])
		}
		if i > 0 && got[i-1].MinTXID >= p.MinTXID {
			t.Fatalf("not strictly ascending at index %d", i)
		}
	}
}

// B7f (+ B10b pagination fold-in)
func TestStorageClient_Iterator_PaginationOrdering(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping pagination test in short mode")
	}
	client := newOpenStorageClient(t)
	writeMany(t, client, "cluster0", "db0", 1, 1002)

	itr, err := client.Iterator(context.Background(), "cluster0", "db0", 1)
	if err != nil {
		t.Fatal(err)
	}
	paths := drainIterator(t, itr)
	if err := itr.Close(); err != nil {
		t.Fatal(err)
	}

	if len(paths) != 1002 {
		t.Fatalf("got %d paths, want 1002", len(paths))
	}
	for i := 1; i < len(paths); i++ {
		if paths[i-1].MinTXID >= paths[i].MinTXID {
			t.Fatalf("not strictly ascending at index %d: %s >= %s", i, paths[i-1].MinTXID, paths[i].MinTXID)
		}
	}
	if got, want := paths[0].MinTXID, ltx.TXID(1); got != want {
		t.Fatalf("first MinTXID=%s, want %s", got, want)
	}
	if got, want := paths[len(paths)-1].MaxTXID, ltx.TXID(1002); got != want {
		t.Fatalf("last MaxTXID=%s, want %s", got, want)
	}

	// B10b: DeleteAll pagination (>1000 objects) folded in here to avoid a
	// second 1000+ object fixture.
	n, err := client.DeleteAll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if n != 1002 {
		t.Fatalf("DeleteAll count=%d, want 1002", n)
	}

	clusters, err := client.Clusters(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(clusters) != 0 {
		t.Fatalf("Clusters after DeleteAll=%v, want empty", clusters)
	}
}

// B7g
func TestStorageClient_Iterator_NextCtxCancelled(t *testing.T) {
	client := newOpenStorageClient(t)
	mustWriteFile(t, client, store.NewStoragePath("cluster0", "database0", 1, 1, 1), "x")

	itr, err := client.Iterator(context.Background(), "cluster0", "database0", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = itr.Close() }()

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := itr.NextStoragePath(cancelledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected error: %v", err)
	}

	// Iterator must not be poisoned by a cancelled *caller* ctx.
	p, err := itr.NextStoragePath(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := store.NewStoragePath("cluster0", "database0", 1, 1, 1); !p.Equal(want) {
		t.Fatalf("got=%v, want %v", p, want)
	}

	if _, err := itr.NextStoragePath(context.Background()); err != io.EOF {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := itr.Close(); err != nil {
		t.Fatal(err)
	}
}

// B7h
func TestStorageClient_Iterator_CloseEarlyMidIteration(t *testing.T) {
	client := newOpenStorageClient(t)
	for i := 1; i <= 5; i++ {
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "database0", 1, ltx.TXID(i), ltx.TXID(i)), "x")
	}

	itr, err := client.Iterator(context.Background(), "cluster0", "database0", 1)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := itr.NextStoragePath(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The per-item send (s3.go:365-369) is ctx-guarded, so Close must not
	// hang even though the fetch goroutine has more items queued up.
	watchdog(t, 10*time.Second, "Close", itr.Close)

	if _, err := itr.NextStoragePath(context.Background()); err == nil {
		t.Fatal("expected error after Close, got nil")
	}
}

// B7i — control case for defect D2 (error IS consumed here).
func TestStorageClient_Iterator_FetchErrorDelivered(t *testing.T) {
	client := newOpenStorageClientForBucket(t, noSuchBucket)

	itr, err := client.Iterator(context.Background(), "cluster0", "database0", 1)
	if err != nil {
		t.Fatal(err)
	}

	_, nextErr := itr.NextStoragePath(context.Background())
	if nextErr == nil {
		t.Fatal("expected error")
	}
	var apiErr smithy.APIError
	if !errors.As(nextErr, &apiErr) || apiErr.ErrorCode() != (&types.NoSuchBucket{}).ErrorCode() {
		t.Fatalf("expected a NoSuchBucket API error in the chain, got: %v", nextErr)
	}

	// The error was consumed by NextStoragePath above, so the goroutine's
	// send already completed — Close must return promptly.
	watchdog(t, 10*time.Second, "Close", itr.Close)
}

// B8 — the D2 deadlock, two deterministic repros. Both [EXPECTED-FAIL].
func TestStorageClient_Iterator_CloseDeadlock(t *testing.T) {
	t.Run("PreCancelledContext", func(t *testing.T) {
		client := newOpenStorageClient(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		itr, err := client.Iterator(ctx, "cluster0", "database0", 1)
		if err != nil {
			t.Fatal(err)
		}

		// Mechanism: fetch fails immediately (RequestCanceled), the
		// goroutine blocks on the unguarded error send at s3.go:312, and
		// g.Wait() in Close() never returns.
		watchdog(t, 10*time.Second, "Close", itr.Close)
	})

	t.Run("UnconsumedFetchError", func(t *testing.T) {
		client := newOpenStorageClientForBucket(t, noSuchBucket)
		itr, err := client.Iterator(context.Background(), "c", "d", 0)
		if err != nil {
			t.Fatal(err)
		}

		// Let fetch hit NoSuchBucket and block on the unguarded send.
		time.Sleep(500 * time.Millisecond)

		// This is the exact shape of the production hang in
		// FindStoragePathByTimestamp's ErrStopIter path.
		watchdog(t, 10*time.Second, "Close", itr.Close)
	})
}

// B9 — currently ZERO coverage of DeleteFiles.
func TestStorageClient_DeleteFiles(t *testing.T) {
	t.Run("DeletesSubset", func(t *testing.T) {
		client := newOpenStorageClient(t)
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 1, 1, 1), "x")
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 1, 2, 2), "x")
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 1, 3, 3), "x")

		if err := client.DeleteFiles(context.Background(), []store.StoragePath{
			store.NewStoragePath("cluster0", "db0", 1, 1, 1),
			store.NewStoragePath("cluster0", "db0", 1, 3, 3),
		}); err != nil {
			t.Fatal(err)
		}

		if _, err := client.OpenFile(context.Background(), store.NewStoragePath("cluster0", "db0", 1, 2, 2)); err != nil {
			t.Fatalf("expected {2,2} to survive: %v", err)
		}
		if _, err := client.OpenFile(context.Background(), store.NewStoragePath("cluster0", "db0", 1, 1, 1)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected {1,1} deleted: %v", err)
		}
		if _, err := client.OpenFile(context.Background(), store.NewStoragePath("cluster0", "db0", 1, 3, 3)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected {3,3} deleted: %v", err)
		}

		itr, err := client.Iterator(context.Background(), "cluster0", "db0", 1)
		if err != nil {
			t.Fatal(err)
		}
		got := drainIterator(t, itr)
		want := store.NewStoragePath("cluster0", "db0", 1, 2, 2)
		if len(got) != 1 || !got[0].Equal(want) {
			t.Fatalf("got=%v, want [%v]", got, want)
		}
	})

	t.Run("NonexistentKeysAreIdempotent", func(t *testing.T) {
		client := newOpenStorageClient(t)
		if err := client.DeleteFiles(context.Background(), []store.StoragePath{
			store.NewStoragePath("cluster0", "db0", 1, 100, 100),
			store.NewStoragePath("cluster0", "db0", 1, 101, 101),
			store.NewStoragePath("cluster0", "db0", 1, 102, 102),
		}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("ChunksOver1000", func(t *testing.T) {
		client := newOpenStorageClient(t)
		real := map[int]bool{1: true, 1000: true, 1001: true, 1500: true}

		all := make([]store.StoragePath, 0, 1500)
		for i := 1; i <= 1500; i++ {
			p := store.NewStoragePath("cluster0", "db0", 1, ltx.TXID(i), ltx.TXID(i))
			all = append(all, p)
			if real[i] {
				mustWriteFile(t, client, p, "x")
			}
		}

		if err := client.DeleteFiles(context.Background(), all); err != nil {
			t.Fatal(err)
		}

		for i := range real {
			p := store.NewStoragePath("cluster0", "db0", 1, ltx.TXID(i), ltx.TXID(i))
			if _, err := client.OpenFile(context.Background(), p); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected TXID %d deleted: %v", i, err)
			}
		}
	})

	t.Run("InvalidPathInSecondChunk", func(t *testing.T) {
		client := newOpenStorageClient(t)
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 1, 5, 5), "x")

		paths := make([]store.StoragePath, 0, 1001)
		for i := 0; i < 1000; i++ {
			if i == 5 {
				paths = append(paths, store.NewStoragePath("cluster0", "db0", 1, 5, 5))
				continue
			}
			txid := ltx.TXID(i + 10000)
			paths = append(paths, store.NewStoragePath("cluster0", "db0", 1, txid, txid))
		}
		// Index 1000 (chunk 2, first entry) is invalid.
		paths = append(paths, store.NewStoragePath("", "db", 1, 1, 1))

		if err := client.DeleteFiles(context.Background(), paths); err != lfsb.ErrClusterRequired {
			t.Fatalf("unexpected error: %v", err)
		}

		// Hazard: chunk 1 (which included the real object at index 5) was
		// already sent for deletion before the error in chunk 2 surfaced.
		if _, err := client.OpenFile(context.Background(), store.NewStoragePath("cluster0", "db0", 1, 5, 5)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected real object at index 5 already deleted (partial-deletion hazard): %v", err)
		}
	})
}

// B10a
func TestStorageClient_DeleteAll(t *testing.T) {
	t.Run("CountAndEmpty", func(t *testing.T) {
		client := newOpenStorageClient(t)
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 0, 1, 1), "x")
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 0, 2, 2), "x")
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 1, 1, 1), "x")
		mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 1, 2, 2), "x")
		mustWriteFile(t, client, store.NewStoragePath("cluster1", "db1", 0, 1, 1), "x")
		mustWriteFile(t, client, store.NewStoragePath("cluster1", "db1", 0, 2, 2), "x")
		mustWriteFile(t, client, store.NewStoragePath("cluster1", "db1", 1, 1, 1), "x")

		n, err := client.DeleteAll(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n != 7 {
			t.Fatalf("DeleteAll count=%d, want 7", n)
		}

		clusters, err := client.Clusters(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(clusters) != 0 {
			t.Fatalf("Clusters after DeleteAll=%v, want empty", clusters)
		}

		n2, err := client.DeleteAll(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n2 != 0 {
			t.Fatalf("second DeleteAll count=%d, want 0", n2)
		}
	})
}

// ---------------------------------------------------------------------
// Group C — concurrency & production-path cross-checks
// ---------------------------------------------------------------------

// C1
func TestStorageClient_AttachMetadata_Concurrent(t *testing.T) {
	client := newOpenStorageClient(t)
	base := time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)

	want := make(map[ltx.TXID]store.StorageMetadata, 20)
	for i := 1; i <= 20; i++ {
		md := store.StorageMetadata{
			PageSize:          512,
			Commit:            uint32(i),
			Timestamp:         base.Add(time.Duration(i) * time.Minute).Truncate(time.Millisecond),
			PreApplyChecksum:  ltx.Checksum(i),
			PostApplyChecksum: ltx.Checksum(i + 100),
		}
		p := store.NewStoragePath("cluster0", "db0", 2, ltx.TXID(i), ltx.TXID(i))
		p.Metadata = md
		if err := client.WriteFile(context.Background(), p, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
		want[ltx.TXID(i)] = md
	}

	paths, err := store.FindStoragePaths(context.Background(), client, "cluster0", "db0", 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 20 {
		t.Fatalf("len(paths)=%d, want 20", len(paths))
	}

	if err := store.AttachMetadata(context.Background(), client, paths, 8); err != nil {
		t.Fatal(err)
	}

	for _, p := range paths {
		wmd, ok := want[p.MinTXID]
		if !ok {
			t.Fatalf("unexpected TXID %s", p.MinTXID)
		}
		assertMetadataEqual(t, p.Metadata, wmd)
	}
}

// C2
func TestStorageClient_ConcurrentWriters(t *testing.T) {
	client := newOpenStorageClient(t)

	g, ctx := errgroup.WithContext(context.Background())
	for w := 0; w < 8; w++ {
		w := w
		g.Go(func() error {
			for i := 0; i < 25; i++ {
				txid := ltx.TXID(w*25 + i + 1)
				p := store.NewStoragePath("cluster0", "db0", 0, txid, txid)
				p.Metadata = store.StorageMetadata{PageSize: 512}
				if err := client.WriteFile(ctx, p, strings.NewReader(txid.String())); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}

	itr, err := client.Iterator(context.Background(), "cluster0", "db0", 0)
	if err != nil {
		t.Fatal(err)
	}
	got := drainIterator(t, itr)
	if len(got) != 200 {
		t.Fatalf("len(got)=%d, want 200", len(got))
	}

	seen := make(map[ltx.TXID]bool, 200)
	for i, p := range got {
		if seen[p.MinTXID] {
			t.Fatalf("duplicate TXID %s", p.MinTXID)
		}
		seen[p.MinTXID] = true
		if i > 0 && got[i-1].MinTXID >= p.MinTXID {
			t.Fatalf("not strictly ascending at index %d", i)
		}
	}

	for _, txid := range []ltx.TXID{1, 100, 200} {
		rc, err := client.OpenFile(context.Background(), store.NewStoragePath("cluster0", "db0", 0, txid, txid))
		if err != nil {
			t.Fatal(err)
		}
		buf, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(buf), txid.String(); got != want {
			t.Fatalf("TXID %s body=%q, want %q", txid, got, want)
		}
	}
}

// C3
func TestStorageClient_MaxStoragePath(t *testing.T) {
	client := newOpenStorageClient(t)
	mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 3, 1, 1), "x")
	mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 3, 2, 3), "x")
	mustWriteFile(t, client, store.NewStoragePath("cluster0", "db0", 3, 4, 9), "x")

	p, err := store.MaxStoragePath(context.Background(), client, "cluster0", "db0", 3)
	if err != nil {
		t.Fatal(err)
	}
	if want := store.NewStoragePath("cluster0", "db0", 3, 4, 9); !p.Equal(want) {
		t.Fatalf("got=%v, want %v", p, want)
	}

	p2, err := store.MaxStoragePath(context.Background(), client, "cluster0", "emptydb", 3)
	if err != nil {
		t.Fatal(err)
	}
	if !p2.IsZero() {
		t.Fatalf("expected zero path, got %v", p2)
	}
}
