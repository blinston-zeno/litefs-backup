package s3_test

// S3 failure-injection test suite (spec area s3-failure-injection, groups
// A-I). See faultproxy_test.go for the shared harness (faultProxy, canned
// Handle implementations, newFaultS3Client, assertNoGoroutineGrowth).
//
// [synthetic] tests use a proxy with no backend and run anywhere.
// [minio] tests forward to the docker-compose MinIO sidecar and are gated
// behind -integration (same convention as s3_test.go).
import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/aws/session"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/stephen/litefs-backup/store/s3"
	"github.com/superfly/ltx"
	"golang.org/x/sync/errgroup"
)

// minioBackendURL returns the MinIO endpoint from AWS_ENDPOINT_URL_S3,
// skipping the test if -integration isn't set or the endpoint isn't
// configured (same gating convention as s3_test.go).
func minioBackendURL(t *testing.T) *url.URL {
	t.Helper()
	if !*integration {
		t.Skip("integration tests not enabled, skipping")
	}
	endpoint := os.Getenv("AWS_ENDPOINT_URL_S3")
	if endpoint == "" {
		t.Skip("AWS_ENDPOINT_URL_S3 not set, skipping")
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		t.Fatalf("parse AWS_ENDPOINT_URL_S3: %s", err)
	}
	return u
}

// --- Group A: SDK retry characterization ---

func TestS3RetryPolicy(t *testing.T) {
	t.Run("GetObject500ThenSuccess", func(t *testing.T) {
		backend := minioBackendURL(t)
		direct := newOpenStorageClient(t)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		path.Metadata = store.StorageMetadata{PageSize: 512}
		if err := direct.WriteFile(context.Background(), path, strings.NewReader("foo")); err != nil {
			t.Fatal(err)
		}

		proxy := newFaultProxy(t, backend)
		proxy.AddRule(faultRule{Op: opGetObject, N: 2, Handle: respondStatus(500, "InternalError")})
		client := newFaultS3Client(t, proxy)

		rc, err := client.OpenFile(context.Background(), path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rc.Close() }()

		data, err := io.ReadAll(rc)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(data), "foo"; got != want {
			t.Fatalf("body=%q, want %q", got, want)
		}
		if got, want := proxy.Count(opGetObject), 3; got != want {
			t.Fatalf("Count(GetObject)=%d, want %d", got, want)
		}
	})

	t.Run("GetObject500Exhausted", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opGetObject, N: 0, Handle: respondStatus(500, "InternalError")})
		client := newFaultS3Client(t, proxy)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		_, err := client.OpenFile(context.Background(), path)
		if err == nil {
			t.Fatal("expected error")
		}
		var awsErr awserr.Error
		if !errors.As(err, &awsErr) {
			t.Fatalf("expected awserr.Error, got %T: %v", err, err)
		}
		if got, want := awsErr.Code(), "InternalError"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if errors.Is(err, os.ErrNotExist) {
			t.Fatal("a 500 must not be mapped to os.ErrNotExist")
		}
		if got, want := proxy.Count(opGetObject), 4; got != want {
			t.Fatalf("Count(GetObject)=%d, want %d (1 + DefaultRetryer's 3)", got, want)
		}
	})

	t.Run("PutObject503SlowDownThenSuccess", func(t *testing.T) {
		backend := minioBackendURL(t)
		direct := newOpenStorageClient(t)

		proxy := newFaultProxy(t, backend)
		proxy.AddRule(faultRule{Op: opPutObject, N: 2, Handle: respondStatus(503, "SlowDown")})
		client := newFaultS3Client(t, proxy)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		path.Metadata = store.StorageMetadata{PageSize: 512}
		if err := client.WriteFile(context.Background(), path, strings.NewReader("bar")); err != nil {
			t.Fatal(err)
		}
		if got, want := proxy.Count(opPutObject), 3; got != want {
			t.Fatalf("Count(PutObject)=%d, want %d", got, want)
		}

		rc, err := direct.OpenFile(context.Background(), path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rc.Close() }()
		data, err := io.ReadAll(rc)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(data), "bar"; got != want {
			t.Fatalf("body=%q, want %q", got, want)
		}
	})

	t.Run("NoRetryOn4xx", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opGetObject, N: 0, Handle: respondStatus(403, "AccessDenied")})
		client := newFaultS3Client(t, proxy)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		_, err := client.OpenFile(context.Background(), path)
		var awsErr awserr.Error
		if !errors.As(err, &awsErr) || awsErr.Code() != "AccessDenied" {
			t.Fatalf("expected AccessDenied awserr, got %v", err)
		}
		if got, want := proxy.Count(opGetObject), 1; got != want {
			t.Fatalf("Count(GetObject)=%d, want %d (4xx must not burn retries)", got, want)
		}
	})

	t.Run("ListObjects500Exhausted", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			call func(c *s3.StorageClient) error
		}{
			{"Clusters", func(c *s3.StorageClient) error {
				_, err := c.Clusters(context.Background())
				return err
			}},
			{"Databases", func(c *s3.StorageClient) error {
				_, err := c.Databases(context.Background(), "cluster")
				return err
			}},
			{"Levels", func(c *s3.StorageClient) error {
				_, err := c.Levels(context.Background(), "cluster", "db")
				return err
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				proxy := newFaultProxy(t, nil)
				proxy.AddRule(faultRule{Op: opListObjectsV2, N: 0, Handle: respondStatus(500, "InternalError")})
				client := newFaultS3Client(t, proxy)

				if err := tc.call(client); err == nil {
					t.Fatal("expected error, got nil slice with no error")
				}
				if got, want := proxy.Count(opListObjectsV2), 4; got != want {
					t.Fatalf("Count(ListObjectsV2)=%d, want %d", got, want)
				}
			})
		}
	})

	t.Run("ConcurrentFlakyReads", func(t *testing.T) {
		if testing.Short() {
			t.Skip("skipping stress case in -short mode")
		}
		backend := minioBackendURL(t)
		direct := newOpenStorageClient(t)

		const n = 20
		paths := make([]store.StoragePath, n)
		for i := range paths {
			paths[i] = store.NewStoragePath("cluster", "db", 1, ltx.TXID(i+1), ltx.TXID(i+1))
			paths[i].Metadata = store.StorageMetadata{PageSize: 512}
			if err := direct.WriteFile(context.Background(), paths[i], strings.NewReader(fmt.Sprintf("data-%02d", i))); err != nil {
				t.Fatal(err)
			}
		}

		proxy := newFaultProxy(t, backend)
		// Fault ~30% of keys' first GetObject attempt exactly once each —
		// deterministic (one fault per chain, well under the retry budget of
		// 3) rather than probabilistic, so success stays guaranteed.
		for i, p := range paths {
			if i%3 != 0 {
				continue
			}
			key, err := store.FormatStoragePath(p, '/')
			if err != nil {
				t.Fatal(err)
			}
			proxy.AddRule(faultRule{Op: opGetObject, KeyGlob: key, N: 1, Handle: respondStatus(500, "InternalError")})
		}
		proxy.AddRule(faultRule{Op: opListObjectsV2, N: 1, Handle: respondStatus(500, "InternalError")})

		client := newFaultS3Client(t, proxy)
		baseline := runtime.NumGoroutine()

		var g errgroup.Group
		for gi := 0; gi < 8; gi++ {
			g.Go(func() error {
				found, err := store.FindStoragePaths(context.Background(), client, "cluster", "db", 1, nil)
				if err != nil {
					return err
				}
				for _, p := range found {
					rc, err := client.OpenFile(context.Background(), p)
					if err != nil {
						return fmt.Errorf("open %s: %w", p, err)
					}
					if _, err := io.ReadAll(rc); err != nil {
						_ = rc.Close()
						return fmt.Errorf("read %s: %w", p, err)
					}
					if err := rc.Close(); err != nil {
						return fmt.Errorf("close %s: %w", p, err)
					}
				}
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			t.Fatal(err)
		}
		assertNoGoroutineGrowth(t, baseline)
	})
}

// --- Group B: timeouts & hangs ---

func TestS3Timeouts(t *testing.T) {
	t.Run("WriteFileBlackholeCtxDeadline", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		// Use an explicit release (rather than relying solely on the server
		// seeing the client's TCP connection close on ctx cancellation,
		// which is not reliably prompt) so the httptest.Server's Close (run
		// via t.Cleanup) can never hang waiting on this handler.
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		proxy.AddRule(faultRule{Op: opPutObject, N: 0, Handle: blackhole(release)})
		client := newFaultS3Client(t, proxy)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		path.Metadata = store.StorageMetadata{PageSize: 512}

		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		start := time.Now()
		err := client.WriteFile(ctx, path, strings.NewReader("x"))
		elapsed := time.Since(start)

		// Documents that ONLY the caller's ctx bounds a hang — there is no
		// client-level timeout. Hardening risk: monitorCompactionLevel passes
		// the long-lived server ctx, so a blackholed S3 wedges that
		// compaction level forever.
		if elapsed > 3*time.Second {
			t.Fatalf("WriteFile took %s, expected to return promptly after the 500ms ctx deadline", elapsed)
		}
		if err == nil {
			t.Fatal("expected error")
		}
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Fatalf("expected ctx.Err()=DeadlineExceeded, got %v", ctx.Err())
		}
		var awsErr awserr.Error
		if !errors.As(err, &awsErr) || awsErr.Code() != request.CanceledErrorCode {
			t.Fatalf("expected %s awserr, got %v", request.CanceledErrorCode, err)
		}
	})

	t.Run("OpenFileBlackholeCtxDeadline", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		proxy.AddRule(faultRule{Op: opGetObject, N: 0, Handle: blackhole(release)})
		client := newFaultS3Client(t, proxy)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)

		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		start := time.Now()
		_, err := client.OpenFile(ctx, path)
		elapsed := time.Since(start)

		if elapsed > 3*time.Second {
			t.Fatalf("OpenFile took %s, expected to return promptly after the 500ms ctx deadline", elapsed)
		}
		if err == nil {
			t.Fatal("expected error")
		}
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Fatalf("expected ctx.Err()=DeadlineExceeded, got %v", ctx.Err())
		}
		var awsErr awserr.Error
		if !errors.As(err, &awsErr) || awsErr.Code() != request.CanceledErrorCode {
			t.Fatalf("expected %s awserr, got %v", request.CanceledErrorCode, err)
		}
	})

	t.Run("BodyStallUnblockedByCancel", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		proxy.AddRule(faultRule{Op: opGetObject, N: 0, Handle: stallBody(1024, 512, release)})
		client := newFaultS3Client(t, proxy)

		ctx, cancel := context.WithCancel(context.Background())
		path := store.NewStoragePath("cluster", "db", 1, 1, 1)

		rc, err := client.OpenFile(ctx, path)
		if err != nil {
			t.Fatal(err)
		}

		buf := make([]byte, 512)
		if _, err := io.ReadFull(rc, buf); err != nil {
			t.Fatalf("initial 512-byte read: %s", err)
		}

		readErrCh := make(chan error, 1)
		go func() {
			_, err := io.ReadAll(rc)
			readErrCh <- err
		}()

		time.Sleep(50 * time.Millisecond) // let the blocked Read start
		cancel()

		select {
		case err := <-readErrCh:
			if err == nil {
				t.Fatal("expected the blocked Read to return an error after ctx cancel")
			}
		case <-time.After(2 * time.Second):
			// SEVERE finding if this fires: snapshot restores could hang
			// forever on a stalled body. Would be flagged as S3-BODY-CTX.
			t.Fatal("blocked Read did not return within 2s of context cancellation (S3-BODY-CTX risk)")
		}

		if err := rc.Close(); err != nil {
			t.Fatalf("Close should not hang or error: %s", err)
		}
	})
}

// --- Group C: partial reads ---

func TestS3PartialRead(t *testing.T) {
	seed := func(t *testing.T) (store.StoragePath, []byte) {
		t.Helper()
		direct := newOpenStorageClient(t)
		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		path.Metadata = store.StorageMetadata{PageSize: 512}
		body := make([]byte, 64<<10)
		if _, err := rand.New(rand.NewSource(1)).Read(body); err != nil {
			t.Fatal(err)
		}
		if err := direct.WriteFile(context.Background(), path, bytes.NewReader(body)); err != nil {
			t.Fatal(err)
		}
		return path, body
	}

	t.Run("TruncatedBodyDetected", func(t *testing.T) {
		backend := minioBackendURL(t)
		path, body := seed(t)

		proxy := newFaultProxy(t, backend)
		proxy.AddRule(faultRule{Op: opGetObject, N: 1, Handle: proxy.truncateBody(0.5)})
		client := newFaultS3Client(t, proxy)

		rc, err := client.OpenFile(context.Background(), path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rc.Close() }()

		data, err := io.ReadAll(rc)
		if err == nil {
			t.Fatal("expected an error from the truncated body (unexpected EOF / connection reset)")
		}
		if len(data) >= len(body) {
			t.Fatalf("expected a short read, got %d of %d bytes", len(data), len(body))
		}
	})

	t.Run("NoBodyLevelRetry", func(t *testing.T) {
		backend := minioBackendURL(t)
		path, _ := seed(t)

		proxy := newFaultProxy(t, backend)
		proxy.AddRule(faultRule{Op: opGetObject, N: 1, Handle: proxy.truncateBody(0.5)})
		client := newFaultS3Client(t, proxy)

		rc, err := client.OpenFile(context.Background(), path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rc.Close() }()

		if _, err := io.ReadAll(rc); err == nil {
			t.Fatal("expected an error from the truncated body")
		}
		if got, want := proxy.Count(opGetObject), 1; got != want {
			t.Fatalf("Count(GetObject)=%d, want %d — body failures are not retried/resumed, callers must re-OpenFile", got, want)
		}
	})
}

// --- Group D: multipart upload failures ---

func make12MiBDeterministic() []byte {
	buf := make([]byte, 12<<20)
	_, _ = rand.New(rand.NewSource(1)).Read(buf)
	return buf
}

func assertNoPendingMultipartUploads(t *testing.T, backend *url.URL, key string) {
	t.Helper()

	sess, err := session.NewSession(&aws.Config{
		Endpoint:         aws.String(backend.String()),
		Region:           aws.String("us-east-1"),
		S3ForcePathStyle: aws.Bool(true),
		Credentials:      credentials.NewStaticCredentials("minioadmin", "minioadmin", ""),
	})
	if err != nil {
		t.Fatal(err)
	}
	svc := awss3.New(sess)

	out, err := svc.ListMultipartUploadsWithContext(context.Background(), &awss3.ListMultipartUploadsInput{
		Bucket: aws.String(Bucket),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range out.Uploads {
		if u.Key != nil && *u.Key == key {
			t.Fatalf("found a pending (leaked) multipart upload for key %q (uploadId=%s)", key, aws.StringValue(u.UploadId))
		}
	}
}

func TestS3MultipartFailures(t *testing.T) {
	t.Run("UploadPartFailsAborts", func(t *testing.T) {
		backend := minioBackendURL(t)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		path.Metadata = store.StorageMetadata{PageSize: 512}
		key, err := store.FormatStoragePath(path, '/')
		if err != nil {
			t.Fatal(err)
		}

		proxy := newFaultProxy(t, backend)
		proxy.AddRule(faultRule{Op: opUploadPart, KeyGlob: key, N: 0, Handle: respondStatus(500, "InternalError")})
		client := newFaultS3Client(t, proxy)

		if err := client.WriteFile(context.Background(), path, bytes.NewReader(make12MiBDeterministic())); err == nil {
			t.Fatal("expected error")
		}
		if !proxy.Saw(opAbortMPU) {
			t.Fatal("expected AbortMultipartUpload to be observed (LeavePartsOnError defaults to false)")
		}
		assertNoPendingMultipartUploads(t, backend, key)
	})

	t.Run("CompleteFailsAborts", func(t *testing.T) {
		backend := minioBackendURL(t)
		direct := newOpenStorageClient(t)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		path.Metadata = store.StorageMetadata{PageSize: 512}
		key, err := store.FormatStoragePath(path, '/')
		if err != nil {
			t.Fatal(err)
		}

		proxy := newFaultProxy(t, backend)
		proxy.AddRule(faultRule{Op: opCompleteMPU, KeyGlob: key, N: 0, Handle: respondStatus(500, "InternalError")})
		client := newFaultS3Client(t, proxy)

		if err := client.WriteFile(context.Background(), path, bytes.NewReader(make12MiBDeterministic())); err == nil {
			t.Fatal("expected error")
		}
		if !proxy.Saw(opAbortMPU) {
			t.Fatal("expected AbortMultipartUpload to be observed")
		}
		assertNoPendingMultipartUploads(t, backend, key)

		if _, err := direct.OpenFile(context.Background(), path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected the object to not exist (no torn write visible), got %v", err)
		}
	})

	t.Run("CompleteResponseLost", func(t *testing.T) {
		backend := minioBackendURL(t)
		direct := newOpenStorageClient(t)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		path.Metadata = store.StorageMetadata{PageSize: 512}

		proxy := newFaultProxy(t, backend)
		proxy.AddRule(faultRule{Op: opCompleteMPU, N: 1, Handle: proxy.forwardThen500()})
		client := newFaultS3Client(t, proxy)

		err := client.WriteFile(context.Background(), path, bytes.NewReader(make12MiBDeterministic()))
		t.Logf("WriteFile result under an ambiguous (response-lost) commit: %v", err)

		objectExists := false
		if rc, existsErr := direct.OpenFile(context.Background(), path); existsErr == nil {
			_ = rc.Close()
			objectExists = true
		}
		if !objectExists {
			t.Fatal("expected the object to exist despite the lost Complete response (the write actually committed on the backend)")
		}
	})
}

// --- Group E: DeleteObjects failures ---

func TestS3DeleteFiles(t *testing.T) {
	t.Run("PartialErrorsIgnored", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "S3-DELETE-PARTIAL: DeleteObjectsOutput.Errors is discarded (s3.go:228), "+
			"so DeleteFiles returns nil even when S3 reports a per-key failure in Quiet mode; "+
			"retention/DropDB then believe data was deleted when it wasn't.")

		paths := []store.StoragePath{
			store.NewStoragePath("cluster", "db", 1, 1, 1),
			store.NewStoragePath("cluster", "db", 1, 2, 2),
			store.NewStoragePath("cluster", "db", 1, 3, 3),
		}
		failedKey, err := store.FormatStoragePath(paths[1], '/')
		if err != nil {
			t.Fatal(err)
		}

		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opDeleteObjects, N: 0, Handle: syntheticDeleteResult([]string{failedKey})})
		client := newFaultS3Client(t, proxy)

		if err := client.DeleteFiles(context.Background(), paths); err == nil {
			t.Fatal("desired: DeleteFiles should return an error mentioning the failed key")
		} else if !strings.Contains(err.Error(), failedKey) {
			t.Fatalf("expected error to mention the failed key %q, got %v", failedKey, err)
		}
	})

	t.Run("ChunksAt1000Keys", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opDeleteObjects, N: 0, Handle: syntheticDeleteResult(nil)})
		client := newFaultS3Client(t, proxy)

		paths := make([]store.StoragePath, 1001)
		for i := range paths {
			paths[i] = store.NewStoragePath("cluster", "db", 1, ltx.TXID(i+1), ltx.TXID(i+1))
		}

		if err := client.DeleteFiles(context.Background(), paths); err != nil {
			t.Fatal(err)
		}
		if got, want := proxy.Count(opDeleteObjects), 2; got != want {
			t.Fatalf("Count(DeleteObjects)=%d, want %d", got, want)
		}

		var delReqs []requestLog
		for _, r := range proxy.Requests() {
			if r.Op == opDeleteObjects {
				delReqs = append(delReqs, r)
			}
		}
		if len(delReqs) != 2 {
			t.Fatalf("expected 2 captured DeleteObjects requests, got %d", len(delReqs))
		}
		if got, want := len(extractDeleteKeys(string(delReqs[0].Body))), 1000; got != want {
			t.Fatalf("first request key count=%d, want %d", got, want)
		}
		if got, want := len(extractDeleteKeys(string(delReqs[1].Body))), 1; got != want {
			t.Fatalf("second request key count=%d, want %d", got, want)
		}
	})

	t.Run("RequestErrorPropagates", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opDeleteObjects, N: 0, Handle: respondStatus(500, "InternalError")})
		client := newFaultS3Client(t, proxy)

		paths := []store.StoragePath{store.NewStoragePath("cluster", "db", 1, 1, 1)}
		if err := client.DeleteFiles(context.Background(), paths); err == nil {
			t.Fatal("expected error")
		}
		if got, want := proxy.Count(opDeleteObjects), 4; got != want {
			t.Fatalf("Count(DeleteObjects)=%d, want %d", got, want)
		}
	})
}

// --- Group F: StoragePathIterator lifecycle ---

func TestStoragePathIterator_Faults(t *testing.T) {
	t.Run("CloseWhileListInFlight", func(t *testing.T) {
		testingutil.SkipUntilFixed(t, "S3-ITER-DEADLOCK: the fetch goroutine's unguarded terminal-error send "+
			"itr.ch <- {err} (s3.go:312) blocks forever with no receiver once Close() cancels an in-flight "+
			"ListObjectsV2 call, so Close() deadlocks and leaks the goroutine.")

		proxy := newFaultProxy(t, nil)
		release := make(chan struct{})
		defer close(release)
		proxy.AddRule(faultRule{Op: opListObjectsV2, N: 0, Handle: blackhole(release)})
		client := newFaultS3Client(t, proxy)

		baseline := runtime.NumGoroutine()

		itr, err := client.Iterator(context.Background(), "cluster", "db", 1)
		if err != nil {
			t.Fatal(err)
		}

		for i := 0; i < 100 && proxy.Count(opListObjectsV2) == 0; i++ {
			time.Sleep(10 * time.Millisecond)
		}
		if proxy.Count(opListObjectsV2) == 0 {
			t.Fatal("fetch goroutine never reached the HTTP call")
		}

		done := make(chan error, 1)
		go func() { done <- itr.Close() }()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Close returned an error: %s", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close() deadlocked: fetch goroutine blocked sending the terminal error on itr.ch with no receiver (s3.go:312)")
		}

		assertNoGoroutineGrowth(t, baseline)
	})

	t.Run("ListErrorPropagatedToNext", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opListObjectsV2, N: 0, Handle: respondStatus(500, "InternalError")})
		client := newFaultS3Client(t, proxy)
		baseline := runtime.NumGoroutine()

		itr, err := client.Iterator(context.Background(), "cluster", "db", 1)
		if err != nil {
			t.Fatal(err)
		}

		if _, err := itr.NextStoragePath(context.Background()); err == nil || err == io.EOF {
			t.Fatalf("expected a non-EOF error, got %v", err)
		}

		done := make(chan error, 1)
		go func() { done <- itr.Close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Close error: %s", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close did not return promptly")
		}
		assertNoGoroutineGrowth(t, baseline)
	})

	t.Run("ErrorThenEOFMasking", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opListObjectsV2, N: 0, Handle: respondStatus(500, "InternalError")})
		client := newFaultS3Client(t, proxy)

		itr, err := client.Iterator(context.Background(), "cluster", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = itr.Close() }()

		if _, err := itr.NextStoragePath(context.Background()); err == nil || err == io.EOF {
			t.Fatalf("expected a non-EOF error on the first call, got %v", err)
		}

		// Characterization pin, not a defect while all current callers
		// return on the first error: the terminal error is delivered
		// exactly once, then the channel is closed. A future caller that
		// loops "until EOF" while ignoring an interim error would treat a
		// failed listing as an empty level — which upstream
		// (StorageTXIDRange -> compactDBToL1 minTXID=1) would produce
		// duplicate TXID ranges.
		if _, err := itr.NextStoragePath(context.Background()); err != io.EOF {
			t.Fatalf("expected io.EOF on the second call, got %v", err)
		}
	})

	t.Run("CancelWhileBlockedOnSend", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opListObjectsV2, N: 0, Handle: syntheticList([]syntheticListPage{
			{
				"cluster/db/1/0000000000000001-0000000000000001.ltx",
				"cluster/db/1/0000000000000002-0000000000000002.ltx",
				"cluster/db/1/0000000000000003-0000000000000003.ltx",
			},
		}, -1)})
		client := newFaultS3Client(t, proxy)
		baseline := runtime.NumGoroutine()

		itr, err := client.Iterator(context.Background(), "cluster", "db", 1)
		if err != nil {
			t.Fatal(err)
		}

		p, err := itr.NextStoragePath(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := p.MinTXID, ltx.TXID(1); got != want {
			t.Fatalf("MinTXID=%s, want %s", got, want)
		}

		// The fetch goroutine is now blocked trying to send path #2 on
		// itr.ch (nobody has called NextStoragePath again); the guarded
		// select there (s3.go:365-369) DOES watch ctx.Done(), unlike the
		// terminal-error send in F1.
		done := make(chan error, 1)
		go func() { done <- itr.Close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Close error: %s", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close did not return within 2s (guarded send path should not block)")
		}

		_, err = itr.NextStoragePath(context.Background())
		// NOTE: once Close() has returned, both itr.ctx.Done() and the
		// (now-closed) itr.ch are simultaneously ready, and Go's select
		// picks pseudo-randomly among ready cases — so either ctx.Canceled
		// (via itr.ctx.Done(), s3.go:332-333) or io.EOF (channel closed) is
		// a valid, non-flaky-by-design outcome here. Both signal "iterator
		// is done"; we accept either rather than asserting a specific one.
		if err != io.EOF && !errors.Is(err, context.Canceled) {
			t.Fatalf("expected io.EOF or context.Canceled after Close, got %v", err)
		}

		assertNoGoroutineGrowth(t, baseline)
	})

	t.Run("PaginationErrorMidStream", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opListObjectsV2, N: 0, Handle: syntheticListThenError([]string{
			"cluster/db/1/0000000000000001-0000000000000001.ltx",
			"cluster/db/1/0000000000000002-0000000000000002.ltx",
		})})
		client := newFaultS3Client(t, proxy)

		itr, err := client.Iterator(context.Background(), "cluster", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = itr.Close() }()

		p1, err := itr.NextStoragePath(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if p1.MinTXID != 1 || p1.MaxTXID != 1 {
			t.Fatalf("path1=%#v", p1)
		}
		if p1.Size == 0 {
			t.Fatal("expected non-zero Size")
		}
		if p1.CreatedAt.IsZero() {
			t.Fatal("expected non-zero CreatedAt")
		}

		p2, err := itr.NextStoragePath(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if p2.MinTXID != 2 || p2.MaxTXID != 2 {
			t.Fatalf("path2=%#v", p2)
		}

		if _, err := itr.NextStoragePath(context.Background()); err == nil || err == io.EOF {
			t.Fatalf("expected a non-EOF error for the failed continuation, got %v", err)
		}
	})

	t.Run("CloseIdempotentAfterEOF", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opListObjectsV2, N: 0, Handle: syntheticList([]syntheticListPage{
			{"cluster/db/1/0000000000000001-0000000000000001.ltx"},
		}, -1)})
		client := newFaultS3Client(t, proxy)
		baseline := runtime.NumGoroutine()

		itr, err := client.Iterator(context.Background(), "cluster", "db", 1)
		if err != nil {
			t.Fatal(err)
		}

		if _, err := itr.NextStoragePath(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := itr.NextStoragePath(context.Background()); err != io.EOF {
			t.Fatalf("expected io.EOF, got %v", err)
		}

		if err := itr.Close(); err != nil {
			t.Fatalf("first Close: %s", err)
		}
		if err := itr.Close(); err != nil {
			t.Fatalf("second Close: %s", err)
		}
		assertNoGoroutineGrowth(t, baseline)
	})

	t.Run("NonLTXKeysSkipped", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opListObjectsV2, N: 0, Handle: syntheticList([]syntheticListPage{
			{"cluster/db/1/garbage.txt", "cluster/db/1/.hidden", "cluster/db/1/0000000000000005-0000000000000005.ltx"},
		}, -1)})
		client := newFaultS3Client(t, proxy)

		itr, err := client.Iterator(context.Background(), "cluster", "db", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = itr.Close() }()

		p, err := itr.NextStoragePath(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if p.MinTXID != 5 || p.MaxTXID != 5 {
			t.Fatalf("expected only the valid LTX key to be yielded, got %#v", p)
		}

		if _, err := itr.NextStoragePath(context.Background()); err != io.EOF {
			t.Fatalf("expected io.EOF, got %v", err)
		}
	})
}

// --- Group G: Metadata/HEAD faults ---

func TestS3Metadata_Faults(t *testing.T) {
	t.Run("NotFoundMapsToErrNotExist", func(t *testing.T) {
		t.Run("Synthetic", func(t *testing.T) {
			testingutil.SkipUntilFixed(t, "S3-HEAD-404: Metadata() only maps awserr code NoSuchKey to os.ErrNotExist "+
				"(s3.go:158), but a HeadObject 404 carries code NotFound with an empty body (S3 HEAD semantics), so "+
				"the mapping never fires and callers get a raw awserr.")

			proxy := newFaultProxy(t, nil)
			proxy.AddRule(faultRule{Op: opHeadObject, N: 0, Handle: respondStatus(404, "NotFound")})
			client := newFaultS3Client(t, proxy)

			path := store.NewStoragePath("cluster", "db", 1, 1, 1)
			_, err := client.Metadata(context.Background(), path)
			if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("desired: HEAD 404 should map to os.ErrNotExist, got %v", err)
			}
		})

		t.Run("MinIO", func(t *testing.T) {
			testingutil.SkipUntilFixed(t, "S3-HEAD-404: same defect reproduced against a real S3 implementation (MinIO), not just the synthetic fake.")

			client := newOpenStorageClient(t)
			path := store.NewStoragePath("cluster", "db", 1, 1, 1)
			_, err := client.Metadata(context.Background(), path)
			if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("desired: HEAD 404 should map to os.ErrNotExist, got %v", err)
			}
		})
	})

	t.Run("CorruptMetadataValues", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opHeadObject, N: 0, Handle: func(w http.ResponseWriter, r *http.Request, attempt int) bool {
			w.Header().Set("x-amz-meta-page-size", "banana") // first failure: pins retErr latching to this one
			w.Header().Set("x-amz-meta-commit", "12")
			w.Header().Set("x-amz-meta-timestamp", "2000-01-01T00:00:00Z")
			w.Header().Set("x-amz-meta-pre-apply-checksum", "0000000000000001")
			w.Header().Set("x-amz-meta-post-apply-checksum", "0000000000000002")
			w.WriteHeader(http.StatusOK)
			return true
		}})
		client := newFaultS3Client(t, proxy)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		_, err := client.Metadata(context.Background(), path)
		if err == nil {
			t.Fatal("expected an error from the corrupt Page-Size metadata value")
		}
		t.Logf("decode error (expected strconv failure on Page-Size): %v", err)
	})

	t.Run("DecodeStorageMetadataTable", func(t *testing.T) {
		t.Run("MissingKeysYieldZeroFieldsNoError", func(t *testing.T) {
			md, err := s3.DecodeStorageMetadata(map[string]*string{})
			if err != nil {
				t.Fatal(err)
			}
			if md != (store.StorageMetadata{}) {
				t.Fatalf("expected zero value, got %#v", md)
			}
		})
		t.Run("BadTimestamp", func(t *testing.T) {
			bad := "not-a-timestamp"
			if _, err := s3.DecodeStorageMetadata(map[string]*string{"Timestamp": &bad}); err == nil {
				t.Fatal("expected error")
			}
		})
		t.Run("BadHexChecksum", func(t *testing.T) {
			bad := "not-hex"
			if _, err := s3.DecodeStorageMetadata(map[string]*string{"Pre-Apply-Checksum": &bad}); err == nil {
				t.Fatal("expected error")
			}
		})
		t.Run("HighBitChecksumRoundTrips", func(t *testing.T) {
			md := store.StorageMetadata{PostApplyChecksum: ltx.Checksum(0x8000000000000001)}
			got, err := s3.DecodeStorageMetadata(s3.EncodeStorageMetadata(md))
			if err != nil {
				t.Fatal(err)
			}
			if got.PostApplyChecksum != md.PostApplyChecksum {
				t.Fatalf("got %016x, want %016x", got.PostApplyChecksum, md.PostApplyChecksum)
			}
		})
	})

	t.Run("Head500Propagates", func(t *testing.T) {
		proxy := newFaultProxy(t, nil)
		proxy.AddRule(faultRule{Op: opHeadObject, N: 0, Handle: respondStatus(500, "InternalError")})
		client := newFaultS3Client(t, proxy)

		path := store.NewStoragePath("cluster", "db", 1, 1, 1)
		_, err := client.Metadata(context.Background(), path)
		if err == nil {
			t.Fatal("expected error")
		}
		if errors.Is(err, os.ErrNotExist) {
			t.Fatal("a 500 must not be mapped to os.ErrNotExist")
		}
		if got, want := proxy.Count(opHeadObject), 4; got != want {
			t.Fatalf("Count(HeadObject)=%d, want %d", got, want)
		}
	})
}

// --- Group I: session/config surface ---

// TestS3Open_CredentialSurface pins the K7 fix: Open() itself now resolves
// credentials and fails fast when none are configured, instead of booting
// green and only failing on the first real request (formerly asserted here
// via a subsequent Clusters() call - see git history for the pre-fix
// version of this test).
func TestS3Open_CredentialSurface(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("AWS_ACCESS_KEY", "")
	t.Setenv("AWS_SECRET_KEY", "")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", emptyCredsFile(t))
	t.Setenv("AWS_CONFIG_FILE", emptyCredsFile(t))
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	proxy := newFaultProxy(t, nil)
	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: Bucket, S3Endpoint: proxy.URL()})

	err := client.Open()
	if err == nil {
		t.Fatal("expected Open() to fail fast with no credentials configured, got nil")
	}
	var awsErr awserr.Error
	if !errors.As(err, &awsErr) || awsErr.Code() != "NoCredentialProviders" {
		t.Fatalf("expected NoCredentialProviders awserr, got %v", err)
	}
	if got, want := proxy.Count(opListObjectsV2), 0; got != want {
		t.Fatalf("Count(ListObjectsV2)=%d, want %d — credential failure must happen before any request is signed/sent", got, want)
	}
}
