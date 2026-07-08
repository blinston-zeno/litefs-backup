package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/getsentry/sentry-go"
	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
	"golang.org/x/sync/errgroup"
)

var _ store.StorageClient = (*StorageClient)(nil)

// StorageClient represents a client for long-term storage on the file system.
type StorageClient struct {
	endpoint string
	bucket   string // s3 bucket name
	svc      *s3.Client
	uploader *manager.Uploader
}

// NewStorageClient returns a new instance of StorageClient.
func NewStorageClient(config *lfsb.Config) *StorageClient {
	return &StorageClient{
		bucket:   config.S3Bucket,
		endpoint: config.S3Endpoint,
	}
}

// disableHTTPKeepAlivesForTesting, when true, disables HTTP keep-alives on
// every subsequently-Open()'d client's transport. Off by default: production
// wants connection reuse (compaction fans out concurrent GETs via errgroup,
// so a warm pool avoids paying a fresh TCP+TLS handshake per request).
//
// v1's test suite achieved the equivalent by mutating the process-global
// http.DefaultTransport (v1's session fell back to http.DefaultClient
// absent an explicit HTTPClient). v2's Open() always builds its own private
// http.Client/Transport (§2.3), so that global mutation no longer reaches
// it - this hook is the v2-shaped replacement, used only by
// store/s3/faultproxy_test.go so goroutine-leak assertions aren't tripped
// by ordinary idle-connection housekeeping.
var disableHTTPKeepAlivesForTesting bool

// SetDisableKeepAlivesForTesting is a test-only hook; see
// disableHTTPKeepAlivesForTesting.
func SetDisableKeepAlivesForTesting(v bool) { disableHTTPKeepAlivesForTesting = v }

// Open initializes the s3 client.
//
// See the AWS SDK for Go v2 config docs for details:
// https://aws.github.io/aws-sdk-go-v2/docs/configuring-sdk/
func (c *StorageClient) Open(ctx context.Context) (err error) {
	httpClient := awshttp.NewBuildableClient().
		WithDialerOptions(func(d *net.Dialer) { d.Timeout = 10 * time.Second }).
		WithTransportOptions(func(tr *http.Transport) {
			tr.TLSHandshakeTimeout = 10 * time.Second
			tr.ResponseHeaderTimeout = 30 * time.Second // kills blackholed requests; does NOT bound body streaming
			tr.IdleConnTimeout = 90 * time.Second
			tr.MaxIdleConnsPerHost = 32 // compaction fans out GETs via errgroup
			if disableHTTPKeepAlivesForTesting {
				tr.DisableKeepAlives = true
			}
		})

	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithHTTPClient(httpClient),
		awsconfig.WithRetryer(func() aws.Retryer {
			return retry.NewStandard(func(o *retry.StandardOptions) {
				o.MaxAttempts = 5               // v1 gave 1+3; we go 1+4 with full jitter
				o.MaxBackoff = 20 * time.Second // worst-case per-op retry tail ~= 1+2+4+8(+jitter) ~= 35s
				o.RateLimiter = ratelimit.None   // single-tenant backup path: no client-side quota starvation (R3)
			})
		}),
	}
	opts = append(opts, credentialOptions()...)

	cfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return err
	}

	// Fail fast if no AWS region is resolvable (env, shared config, etc.)
	// rather than deferring to the first S3 request: LoadDefaultConfig
	// never errors on a missing region by itself, so without this check a
	// server boots green and only fails minutes later as an opaque
	// "MissingRegion"-shaped error from inside a sentry.Recover'd background
	// compaction goroutine (C12/S6).
	if cfg.Region == "" {
		return lfsb.Errorf(lfsb.ErrorTypeValidation, "EMISSINGREGION", "AWS region not configured (set AWS_REGION)")
	}

	// Fail fast if no credentials are resolvable, rather than booting green
	// and failing on the first backup write (K7). Wrapped with %w (not
	// lfsb.Errorf, which would flatten it to a string) so callers can still
	// errors.As() out the underlying error.
	if _, err := cfg.Credentials.Retrieve(ctx); err != nil {
		return fmt.Errorf("resolve AWS credentials: %w", err)
	}

	c.svc = s3.NewFromConfig(cfg, func(o *s3.Options) {
		if c.endpoint != "" {
			o.BaseEndpoint = aws.String(c.endpoint)
			o.UsePathStyle = true // replaces v1 S3ForcePathStyle

			// G-14: a custom endpoint is commonly reached over a private/VPC
			// network, but a plaintext http:// endpoint still sends
			// SigV4-signed requests and all backup LTX data in cleartext.
			// This can't be rejected outright (some deployments legitimately
			// terminate TLS in front of an http-only backend on a trusted
			// private network), so warn loudly rather than failing open
			// silently.
			if u, err := url.Parse(c.endpoint); err != nil || u.Scheme != "https" {
				slog.Warn("AWS_ENDPOINT_URL_S3 is not https: backup data and signed requests will be sent in cleartext",
					slog.String("endpoint", c.endpoint))
			}

			// Jan-2025 SDK default flex-checksums (CRC32 on every PUT,
			// validation on GET) break older S3-compatible providers
			// (MinIO and others). Real AWS S3 (no custom endpoint) keeps
			// full integrity protection. NOTE: this checksum downgrade only
			// applies on this custom-endpoint path -- real AWS S3 (the
			// `if c.endpoint != ""` branch not taken) always keeps the SDK's
			// default full checksum validation.
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		}
	})
	c.uploader = manager.NewUploader(c.svc) // defaults: 5 MiB parts, concurrency 5 - same as v1 s3manager

	return nil
}

// credentialOptions returns the config.LoadOptions needed to bridge the
// README/legacy env-var names to v2's credential resolution.
//
// v1's env credential provider accepted AWS_ACCESS_KEY_ID/
// AWS_SECRET_ACCESS_KEY with a fallback to legacy AWS_ACCESS_KEY/
// AWS_SECRET_KEY (each field resolved independently). v2's EnvConfig reads
// ONLY the standard names - a naive port bricks every deployment configured
// per the README (F-17). Precedence: standard env pair > legacy env pair >
// shared-config/IMDS default chain (matches v1's effective behavior when
// both name-pairs are absent).
func credentialOptions() []func(*awsconfig.LoadOptions) error {
	// Standard names present (either half) -> default chain handles it
	// (env -> shared config -> IMDSv2 role). Matches v1: an empty string is
	// treated the same as unset by both the SDK env provider and envConfig,
	// so it must not mask the legacy fallback below.
	if os.Getenv("AWS_ACCESS_KEY_ID") != "" || os.Getenv("AWS_SECRET_ACCESS_KEY") != "" {
		return nil
	}

	// Legacy names (documented in the README pre-migration): honor with a
	// deprecation warning. A static provider deliberately bypasses the rest
	// of the chain - exactly what v1's env provider did once it found a
	// value.
	ak, sk := os.Getenv("AWS_ACCESS_KEY"), os.Getenv("AWS_SECRET_KEY")
	if ak != "" && sk != "" {
		slog.Warn("AWS_ACCESS_KEY/AWS_SECRET_KEY are deprecated; use AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY")
		return []func(*awsconfig.LoadOptions) error{
			awsconfig.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(ak, sk, os.Getenv("AWS_SESSION_TOKEN"))),
		}
	}

	return nil // no env creds -> default chain -> EC2 instance role via IMDSv2 (preferred in production)
}

// Close is a no-op.
func (c *StorageClient) Close() error { return nil }

func (c *StorageClient) Type() string { return "s3" }

// Clusters returns a list of clusters within an org.
func (c *StorageClient) Clusters(ctx context.Context) ([]string, error) {
	const prefix = ""

	var a []string
	p := s3.NewListObjectsV2Paginator(c.svc, &s3.ListObjectsV2Input{
		Bucket:    aws.String(c.bucket),
		Delimiter: aws.String("/"),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, cp := range page.CommonPrefixes {
			key := trimPathSegment(aws.ToString(cp.Prefix), prefix)
			if err := lfsb.ValidateClusterName(key); err != nil {
				continue // skip invalid names
			}
			a = append(a, key)
		}
	}
	return a, nil
}

// Databases returns a list of databases within a cluster.
func (c *StorageClient) Databases(ctx context.Context, cluster string) ([]string, error) {
	if err := lfsb.ValidateClusterName(cluster); err != nil {
		return nil, err
	}

	prefix := cluster + "/"
	var a []string
	p := s3.NewListObjectsV2Paginator(c.svc, &s3.ListObjectsV2Input{
		Bucket:    aws.String(c.bucket),
		Prefix:    aws.String(prefix),
		Delimiter: aws.String("/"),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, cp := range page.CommonPrefixes {
			// F-03: derive the segment by trimming the exact requested
			// prefix rather than path.Base. A foreign/malformed key such
			// as "cluster0//1/x.ltx" lists a CommonPrefix of "cluster0//";
			// path.Base collapses that down to "cluster0" (the cluster's
			// own name), fabricating a phantom database. Trimming yields
			// "" instead, which ValidateDatabase already rejects below.
			key := trimPathSegment(aws.ToString(cp.Prefix), prefix)
			if err := lfsb.ValidateDatabase(key); err != nil {
				continue // skip invalid/degenerate names
			}
			a = append(a, key)
		}
	}
	return a, nil
}

// Levels returns a list of levels within a cluster.
func (c *StorageClient) Levels(ctx context.Context, cluster, database string) ([]int, error) {
	if err := lfsb.ValidateClusterName(cluster); err != nil {
		return nil, err
	} else if err := lfsb.ValidateDatabase(database); err != nil {
		return nil, err
	}

	prefix := strings.Join([]string{cluster, database}, "/") + "/"
	var a []int
	p := s3.NewListObjectsV2Paginator(c.svc, &s3.ListObjectsV2Input{
		Bucket:    aws.String(c.bucket),
		Prefix:    aws.String(prefix),
		Delimiter: aws.String("/"),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, cp := range page.CommonPrefixes {
			key := trimPathSegment(aws.ToString(cp.Prefix), prefix)
			level, err := strconv.Atoi(key)
			if err != nil || level < 0 || level > lfsb.CompactionLevelSnapshot {
				continue // skip invalid levels
			}
			a = append(a, level)
		}
	}
	return a, nil
}

// trimPathSegment returns the path segment for a CommonPrefix result,
// stripping the exact prefix that was requested and any trailing
// delimiter. Unlike path.Base, this never collapses a degenerate (empty)
// segment into an outer path component - see Databases (F-03).
func trimPathSegment(full, prefix string) string {
	return strings.TrimSuffix(strings.TrimPrefix(full, prefix), "/")
}

// mapNotFound translates S3 "not found" errors (HeadObject's bodyless 404,
// GetObject's NoSuchKey) into os.ErrNotExist. v1 needed a status-text
// fallback for HeadObject because it never modeled its bodyless 404 (D1);
// v2 models it directly as types.NotFound.
func mapNotFound(err error) error {
	if err == nil {
		return nil
	}
	var nsk *types.NoSuchKey
	if errors.As(err, &nsk) {
		return os.ErrNotExist
	}
	var nf *types.NotFound
	if errors.As(err, &nf) {
		return os.ErrNotExist
	}
	// Any OTHER recognized S3/smithy API error (NoSuchBucket, AccessDenied,
	// etc.) must NOT be squashed into os.ErrNotExist - callers need to tell
	// "object missing" apart from "bucket missing/misconfigured" or other
	// distinguishable failures (B2b regression guard). Only fall through to
	// the raw-HTTP-status belt-and-braces check below when the error isn't
	// a modeled API error at all.
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return err
	}
	// Belt-and-braces for S3-compatible providers that report a 404 without
	// a modeled error type (e.g. a bare status code with no/foreign body).
	var re *awshttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() == http.StatusNotFound {
		return os.ErrNotExist
	}
	return err
}

// Metadata returns metadata for a specific file. Returns os.NotExist if not found.
func (c *StorageClient) Metadata(ctx context.Context, path store.StoragePath) (md store.StorageMetadata, err error) {
	key, err := store.FormatStoragePath(path, PathSeparator)
	if err != nil {
		return md, err
	}

	out, err := c.svc.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return md, mapNotFound(err)
	}
	return DecodeStorageMetadata(out.Metadata)
}

// OpenFile returns a reader for a specific file. Returns os.NotExist if not found.
func (c *StorageClient) OpenFile(ctx context.Context, path store.StoragePath) (io.ReadCloser, error) {
	key, err := store.FormatStoragePath(path, PathSeparator)
	if err != nil {
		return nil, err
	}

	out, err := c.svc.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, mapNotFound(err)
	}
	return out.Body, nil
}

// WriteFile writes the contents of r to a path in long-term storage.
func (c *StorageClient) WriteFile(ctx context.Context, path store.StoragePath, r io.Reader) error {
	if path.Metadata.IsZero() {
		return fmt.Errorf("storage path metadata required")
	}

	key, err := store.FormatStoragePath(path, PathSeparator)
	if err != nil {
		return err
	}

	if _, err := c.uploader.Upload(ctx, &s3.PutObjectInput{
		Bucket:   aws.String(c.bucket),
		Key:      aws.String(key),
		Metadata: EncodeStorageMetadata(path.Metadata),
		Body:     r,
	}); err != nil {
		return err
	}
	return nil
}

// Returns an iterator over a given database's compaction level.
func (c *StorageClient) Iterator(ctx context.Context, cluster, database string, level int) (store.StoragePathIterator, error) {
	return newStoragePathIterator(ctx, c, cluster, database, level)
}

// PutIfAbsent atomically creates an object at key with the given contents,
// succeeding only if no object currently exists there yet (S3's
// If-None-Match: "*" conditional-create, also supported by MinIO). Returns
// an *lfsb.Error (ErrorTypeConflict, lfsb.ELEASE) if an object already
// exists at key. key is an arbitrary raw path (e.g. the singleton lease
// key), NOT a StoragePath. On success, returns the new object's ETag.
func (c *StorageClient) PutIfAbsent(ctx context.Context, key string, data []byte) (string, error) {
	out, err := c.svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(c.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(data),
		IfNoneMatch: aws.String("*"),
	})
	if err != nil {
		if isPreconditionFailed(err) {
			return "", lfsb.Errorf(lfsb.ErrorTypeConflict, lfsb.ELEASE, "object already exists: %s", key)
		}
		return "", err
	}
	return aws.ToString(out.ETag), nil
}

// isPreconditionFailed reports whether err is S3's response to a failed
// If-None-Match/If-Match conditional request (HTTP 412).
func isPreconditionFailed(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "PreconditionFailed" {
		return true
	}
	// Belt-and-braces for S3-compatible providers that report a 412 without
	// a modeled error type (see mapNotFound's equivalent fallback for 404).
	var re *awshttp.ResponseError
	return errors.As(err, &re) && re.HTTPStatusCode() == http.StatusPreconditionFailed
}

// GetObjectWithETag reads the raw bytes of the object at key (an arbitrary
// raw path, NOT a StoragePath) along with its current ETag. Returns
// os.ErrNotExist if key doesn't exist.
func (c *StorageClient) GetObjectWithETag(ctx context.Context, key string) ([]byte, string, error) {
	out, err := c.svc.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, "", mapNotFound(err)
	}
	defer func() { _ = out.Body.Close() }()
	data, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, "", err
	}
	return data, aws.ToString(out.ETag), nil
}

// PutObjectIfMatch conditionally overwrites the object at key (an arbitrary
// raw path, NOT a StoragePath), succeeding only if the object's current
// ETag equals etag (S3's If-Match conditional-write semantics, also
// supported by MinIO). Returns an *lfsb.Error (ErrorTypeConflict,
// lfsb.ELEASE) if the ETag no longer matches. On success, returns the new
// object's ETag.
func (c *StorageClient) PutObjectIfMatch(ctx context.Context, key string, data []byte, etag string) (string, error) {
	out, err := c.svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket:  aws.String(c.bucket),
		Key:     aws.String(key),
		Body:    bytes.NewReader(data),
		IfMatch: aws.String(etag),
	})
	if err != nil {
		if isPreconditionFailed(err) {
			return "", lfsb.Errorf(lfsb.ErrorTypeConflict, lfsb.ELEASE, "object changed since last read: %s", key)
		}
		return "", err
	}
	return aws.ToString(out.ETag), nil
}

// DeleteObjectIfMatch conditionally removes the object at key (an arbitrary
// raw path, NOT a StoragePath): a no-op if the object is already gone OR its
// current ETag no longer equals etag (someone else already replaced it --
// nothing of "ours" left to remove).
//
// CAVEAT: unlike PutObjectIfMatch/PutIfAbsent (which real AWS S3 and
// current MinIO both enforce -- see store/s3/lease_integration_test.go),
// not every S3-compatible backend enforces If-Match on DeleteObject; some
// silently delete unconditionally instead of returning 412. On such a
// backend this degrades to the pre-fix "benign churn" (a wrongly-deleted
// lease simply re-creates via the always-enforced PutIfAbsent) rather than
// a correctness issue, since nothing destructive to actual backup data
// hangs off this primitive -- it is only ever used to release the
// singleton lease object itself.
func (c *StorageClient) DeleteObjectIfMatch(ctx context.Context, key string, etag string) error {
	_, err := c.svc.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket:  aws.String(c.bucket),
		Key:     aws.String(key),
		IfMatch: aws.String(etag),
	})
	if err != nil && !errors.Is(mapNotFound(err), os.ErrNotExist) && !isPreconditionFailed(err) {
		return err
	}
	return nil
}

// DeleteFiles removes a list of paths from the cluster.
func (c *StorageClient) DeleteFiles(ctx context.Context, paths []store.StoragePath) error {
	for len(paths) > 0 {
		// Build chunks of object IDs to send.
		var objIDs []types.ObjectIdentifier
		for i := 0; len(paths) != 0 && i < maxKeys; i++ {
			key, err := store.FormatStoragePath(paths[0], PathSeparator)
			if err != nil {
				return err
			}
			objIDs, paths = append(objIDs, types.ObjectIdentifier{Key: aws.String(key)}), paths[1:]
		}

		// Send the chunk for deletion.
		out, err := c.svc.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(c.bucket),
			Delete: &types.Delete{Objects: objIDs, Quiet: aws.Bool(true)},
		})
		if err != nil {
			return err
		}
		if err := deleteObjectsError(out); err != nil {
			return err
		}
	}

	return nil
}

// deleteObjectsError returns a non-nil error if a DeleteObjects response
// reports any per-key failures. DeleteObjects can return a 200 OK at the
// HTTP/request level while still failing to delete individual keys - in
// Quiet mode (used by DeleteFiles) the response body contains only those
// failures, so silently ignoring it would let retention/DropDB believe
// objects were removed when they were not.
func deleteObjectsError(out *s3.DeleteObjectsOutput) error {
	if out == nil || len(out.Errors) == 0 {
		return nil
	}

	msgs := make([]string, len(out.Errors))
	for i, e := range out.Errors {
		msgs[i] = fmt.Sprintf("%s: %s (%s)", aws.ToString(e.Key), aws.ToString(e.Message), aws.ToString(e.Code))
	}
	return fmt.Errorf("s3 delete objects: %d key(s) failed to delete: %s", len(out.Errors), strings.Join(msgs, "; "))
}

// DeleteAll removes all objects from the cluster. Returns number deleted. Used for testing.
func (c *StorageClient) DeleteAll(ctx context.Context) (int, error) {
	var objIDs []types.ObjectIdentifier
	p := s3.NewListObjectsV2Paginator(c.svc, &s3.ListObjectsV2Input{
		Bucket: aws.String(c.bucket),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return 0, err
		}
		for _, obj := range page.Contents {
			objIDs = append(objIDs, types.ObjectIdentifier{Key: obj.Key})
		}
	}
	cnt := len(objIDs)

	// Delete all files in batches.
	for len(objIDs) > 0 {
		n := maxKeys
		if len(objIDs) < n {
			n = len(objIDs)
		}

		if _, err := c.svc.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(c.bucket),
			Delete: &types.Delete{Objects: objIDs[:n], Quiet: aws.Bool(true)},
		}); err != nil {
			return 0, err
		}

		objIDs = objIDs[n:]
	}

	return cnt, nil
}

// StoragePathIterator returns an iterator over a given level.
type StoragePathIterator struct {
	client *StorageClient
	prefix string

	cluster  string
	database string
	level    int
	ch       chan storagePathResponse

	g      errgroup.Group
	ctx    context.Context
	cancel context.CancelCauseFunc
}

// newStoragePathIterator returns a new instance of StoragePathIterator and starts a background fetch goroutine.
func newStoragePathIterator(ctx context.Context, client *StorageClient, cluster, database string, level int) (*StoragePathIterator, error) {
	prefix, err := store.FormatStorageLevelDir(cluster, database, level, PathSeparator)
	if err != nil {
		return nil, err
	}

	itr := &StoragePathIterator{
		client: client,
		prefix: prefix + "/",
		ch:     make(chan storagePathResponse),

		cluster:  cluster,
		database: database,
		level:    level,
	}

	itr.ctx, itr.cancel = context.WithCancelCause(ctx)

	itr.g.Go(func() error {
		defer sentry.Recover()
		defer close(itr.ch)
		if err := itr.fetch(itr.ctx); err != nil {
			// Guard against Close() having already canceled itr.ctx with no
			// one left to receive on itr.ch - without this select, this send
			// blocks forever and Close()'s g.Wait() deadlocks, leaking this
			// goroutine.
			select {
			case itr.ch <- storagePathResponse{err: err}:
			case <-itr.ctx.Done():
			}
		}
		return nil
	})

	return itr, nil
}

// Close cancels the iterator and waits for the background goroutine to finish.
func (itr *StoragePathIterator) Close() error {
	itr.cancel(errors.New("iterator closed"))
	return itr.g.Wait()
}

// NextStoragePath returns the next available storage path.
// Returns io.EOF when no more paths are available.
func (itr *StoragePathIterator) NextStoragePath(ctx context.Context) (store.StoragePath, error) {
	select {
	case <-ctx.Done():
		return store.StoragePath{}, ctx.Err()
	case <-itr.ctx.Done():
		return store.StoragePath{}, itr.ctx.Err()
	case resp, ok := <-itr.ch:
		if !ok {
			return store.StoragePath{}, io.EOF
		}
		return resp.path, resp.err
	}
}

// fetch runs in the background and sends storage paths to ch.
func (itr *StoragePathIterator) fetch(ctx context.Context) error {
	p := s3.NewListObjectsV2Paginator(itr.client.svc, &s3.ListObjectsV2Input{
		Bucket:    aws.String(itr.client.bucket),
		Prefix:    aws.String(itr.prefix),
		Delimiter: aws.String("/"),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return err
		}
		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			minTXID, maxTXID, err := lfsb.ParseLTXFilename(trimPathSegment(key, itr.prefix))
			if err != nil {
				continue
			}

			path := store.StoragePath{
				Cluster:   itr.cluster,
				Database:  itr.database,
				Level:     itr.level,
				MinTXID:   minTXID,
				MaxTXID:   maxTXID,
				CreatedAt: aws.ToTime(obj.LastModified).UTC(),
				Size:      aws.ToInt64(obj.Size),
			}

			select {
			case <-ctx.Done():
				return nil
			case itr.ch <- storagePathResponse{path: path}:
			}
		}
	}
	return nil
}

type storagePathResponse struct {
	path store.StoragePath
	err  error
}

// storageMetadataKeys are the (lowercase) canonical S3 user-metadata keys
// used to encode/decode a store.StorageMetadata. v2 lowercases every
// user-metadata key it hands back (F-14) - S3 stores metadata as
// case-insensitive x-amz-meta-* HTTP headers, so an object written with
// these lowercase keys is byte-identical on the wire to one written by the
// v1 binary's "Page-Size" form, and both decode identically through the
// case-insensitive lookup in DecodeStorageMetadata.
const (
	metaPageSize          = "page-size"
	metaCommit            = "commit"
	metaTimestamp         = "timestamp"
	metaPreApplyChecksum  = "pre-apply-checksum"
	metaPostApplyChecksum = "post-apply-checksum"
)

// EncodeStorageMetadata encodes m into S3 object metadata.
func EncodeStorageMetadata(m store.StorageMetadata) map[string]string {
	return map[string]string{
		metaPageSize:          strconv.FormatUint(uint64(m.PageSize), 10),
		metaCommit:            strconv.FormatUint(uint64(m.Commit), 10),
		metaTimestamp:         ltx.FormatTimestamp(m.Timestamp),
		metaPreApplyChecksum:  fmt.Sprint(m.PreApplyChecksum),
		metaPostApplyChecksum: fmt.Sprint(m.PostApplyChecksum),
	}
}

// DecodeStorageMetadata decodes m into a metadata structure from S3 object
// metadata.
//
// CASE-INSENSITIVE (F-14, critical): aws-sdk-go v1 preserved the HTTP
// wire-canonicalized casing of user-metadata keys ("Page-Size"); v2
// lowercases every key it returns ("page-size"). A case-sensitive lookup
// here would silently return a zero-value StorageMetadata with a nil error
// for every v2-fetched object - compaction and restore planning
// (store.AttachMetadata, CalcSnapshotPlan) would poison silently, with no
// error surfacing anywhere. Canonicalizing every incoming key to lowercase
// before lookup fixes this for v2-written objects AND keeps decoding
// objects written by the old v1 binary (whose "Page-Size"-cased headers are
// the same bytes on the wire; case-insensitivity is what S3 metadata always
// was, apparently accidentally, since HTTP headers are case-insensitive).
func DecodeStorageMetadata(m map[string]string) (md store.StorageMetadata, retErr error) {
	lower := make(map[string]string, len(m))
	for k, v := range m {
		lower[strings.ToLower(k)] = v
	}

	if v, ok := lower[metaPageSize]; ok {
		out, err := strconv.ParseUint(v, 10, 32)
		if retErr == nil {
			retErr = err
		}
		md.PageSize = uint32(out)
	}

	if v, ok := lower[metaCommit]; ok {
		out, err := strconv.ParseUint(v, 10, 32)
		if retErr == nil {
			retErr = err
		}
		md.Commit = uint32(out)
	}

	if v, ok := lower[metaTimestamp]; ok {
		out, err := time.Parse(time.RFC3339, v)
		if retErr == nil {
			retErr = err
		}
		md.Timestamp = out.UTC()
	}

	if v, ok := lower[metaPreApplyChecksum]; ok {
		preApplyChecksum, err := strconv.ParseUint(v, 16, 64)
		if retErr == nil {
			retErr = err
		}
		md.PreApplyChecksum = ltx.Checksum(preApplyChecksum)
	}

	if v, ok := lower[metaPostApplyChecksum]; ok {
		postApplyChecksum, err := strconv.ParseUint(v, 16, 64)
		if retErr == nil {
			retErr = err
		}
		md.PostApplyChecksum = ltx.Checksum(postApplyChecksum)
	}

	return md, retErr
}

// PathSeparator is the character used to separate parts of an S3 path.
const PathSeparator = '/'

// maxKeys is the maximum number of keys that can be sent in a DELETE operation.
const maxKeys = 1000
