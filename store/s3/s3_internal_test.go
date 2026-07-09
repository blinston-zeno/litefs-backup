package s3

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	lfsb "github.com/stephen/litefs-backup"
)

// neutralizeAWSEnv clears every AWS credential/config-related env var so
// tests exercising SDK credential resolution are hermetic regardless of what
// the docker harness, a dev shell, or a real EC2 instance (IMDS) exports.
func neutralizeAWSEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
		"AWS_ACCESS_KEY", "AWS_SECRET_KEY",
		"AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_SDK_LOAD_CONFIG",
		"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN",
		"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_CREDENTIALS_FULL_URI",
		// Region too: the docker/MinIO test harness sets AWS_REGION
		// process-wide, so a test asserting "no region configured" must
		// clear it explicitly rather than relying on it being unset.
		// Subtests that need a region re-set it themselves right after
		// calling this helper.
		"AWS_REGION", "AWS_DEFAULT_REGION",
	} {
		t.Setenv(k, "")
	}
	// Point file-based providers at nonexistent files so ~/.aws can't leak in.
	dir := t.TempDir()
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "nonexistent-credentials"))
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "nonexistent-config"))
	// Kill the IMDS fallback (fast, deterministic offline & on EC2).
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

// TestStorageClient_Open_EndpointPathStyle pins the path-style toggle:
// iff Config.S3Endpoint is set, Open() forces path-style addressing and
// points the client's BaseEndpoint at it. LoadDefaultConfig + NewFromConfig
// make no network calls, so this is a pure offline unit test.
func TestStorageClient_Open_EndpointPathStyle(t *testing.T) {
	for _, tt := range []struct {
		name     string
		endpoint string
	}{
		{"CustomEndpoint_ForcesPathStyle", "http://minio.example:9000"},
		{"NoEndpoint_VirtualHostStyle", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			neutralizeAWSEnv(t)
			t.Setenv("AWS_REGION", "us-east-1")
			t.Setenv("AWS_ACCESS_KEY_ID", "id")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
			// Unlike neutralizeAWSEnv (which deliberately leaves
			// AWS_ENDPOINT_URL_S3 alone for other tests' benefit - see
			// s3_credentials_test.go), this subtest specifically wants a
			// hermetic "no endpoint configured anywhere" scenario, so it
			// must clear it explicitly: the docker/MinIO test harness sets
			// AWS_ENDPOINT_URL_S3 process-wide, which v2 (unlike v1) reads
			// natively even without our own explicit Config.S3Endpoint.
			t.Setenv("AWS_ENDPOINT_URL_S3", "")

			c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: tt.endpoint})
			if err := c.Open(context.Background()); err != nil {
				t.Fatalf("Open() error = %v", err)
			}

			opts := c.svc.Options()
			switch tt.endpoint {
			case "":
				if opts.UsePathStyle {
					t.Fatal("UsePathStyle=true, want false for default AWS endpoint")
				}
				if opts.BaseEndpoint != nil {
					t.Fatalf("BaseEndpoint=%v, want nil for default AWS endpoint", *opts.BaseEndpoint)
				}
			default:
				if !opts.UsePathStyle {
					t.Fatal("UsePathStyle=false, want true for custom endpoint")
				}
				if opts.BaseEndpoint == nil || *opts.BaseEndpoint != tt.endpoint {
					t.Fatalf("BaseEndpoint=%v, want %q", opts.BaseEndpoint, tt.endpoint)
				}
			}
		})
	}

	// EnvEndpointNotForcedToPathStyleWithoutExplicitConfig documents a
	// deliberate v1->v2 behavior change: v1's session never read
	// AWS_ENDPOINT_URL_S3 at all (the only path from that env var to the
	// client was config.go's explicit Config.S3Endpoint plumbing). v2's
	// config loader DOES natively resolve the service-specific
	// AWS_ENDPOINT_URL_S3 env var (verified empirically: it lands in
	// Options().BaseEndpoint even when our own code never sets it) - but
	// UsePathStyle stays false unless our Open() forces it, which it only
	// does when Config.S3Endpoint is explicitly non-empty. This is why that
	// explicit plumbing stays load-bearing in v2 too (§2.3 rationale):
	// path-style must travel WITH the endpoint override, and a bare env var
	// alone would silently produce a virtual-hosted-style request that many
	// S3-compatible endpoints (MinIO) 404 on. ConfigFromEnv (config.go)
	// always copies AWS_ENDPOINT_URL_S3 into Config.S3Endpoint, so
	// production is never exposed to this gap - only a caller that builds
	// Config by hand while leaving S3Endpoint blank would be.
	t.Run("EnvEndpointNotForcedToPathStyleWithoutExplicitConfig", func(t *testing.T) {
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY_ID", "id")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
		t.Setenv("AWS_ENDPOINT_URL_S3", "http://sneaky:9000")

		c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: ""})
		if err := c.Open(context.Background()); err != nil {
			t.Fatalf("Open() error = %v", err)
		}

		opts := c.svc.Options()
		if opts.UsePathStyle {
			t.Fatal("UsePathStyle=true, want false: only the explicit Config.S3Endpoint path forces it")
		}
	})

	// UploaderSharesClient pins that path-style (and any other client
	// config) applies to multipart uploads too, since the uploader is built
	// directly from the path-style-configured client.
	t.Run("UploaderSharesClient", func(t *testing.T) {
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY_ID", "id")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")

		c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: "http://minio.example:9000"})
		if err := c.Open(context.Background()); err != nil {
			t.Fatalf("Open() error = %v", err)
		}

		if c.uploader == nil {
			t.Fatal("uploader is nil")
		}
		if c.uploader.S3 != c.svc {
			t.Fatal("uploader.S3 != c.svc; uploader does not share the path-style-configured client")
		}
	})
}

// TestStorageClient_Open_CredentialResolution is the unit-level half of the
// credential-bug investigation (see specs/config-env.md §0.2). Each subtest
// is fully offline: env/static providers never hit the network, and IMDS is
// disabled by neutralizeAWSEnv. AWS_REGION is set on every subtest (a value
// Open() now requires per C12/S6/K7) so this test exercises credential
// resolution specifically, independent of the region check.
func TestStorageClient_Open_CredentialResolution(t *testing.T) {
	for _, tt := range []struct {
		name       string
		env        map[string]string
		wantErr    bool // if true, Open() itself must fail (K7)
		wantKeyID  string
		wantSecret string
	}{
		{
			name: "StandardNamesOnly",
			env: map[string]string{
				"AWS_ACCESS_KEY_ID":     "std-id",
				"AWS_SECRET_ACCESS_KEY": "std-secret",
			},
			wantKeyID:  "std-id",
			wantSecret: "std-secret",
		},
		{
			// F-17: the README-documented legacy names must keep working -
			// v2's own env provider does NOT fall back to them (unlike
			// v1), so credentialOptions() supplies a static provider.
			name: "LegacyNamesOnly_READMEStyle",
			env: map[string]string{
				"AWS_ACCESS_KEY": "leg-id",
				"AWS_SECRET_KEY": "leg-secret",
			},
			wantKeyID:  "leg-id",
			wantSecret: "leg-secret",
		},
		{
			// Precedence: standard names win over legacy when both
			// name-pairs are set - e.g. a stray AWS_ACCESS_KEY_ID in a
			// shell profile or EC2 user-data overrides the operator's
			// configured (legacy) AWS_ACCESS_KEY.
			name: "BothSet_StandardWins",
			env: map[string]string{
				"AWS_ACCESS_KEY_ID":     "std-id",
				"AWS_SECRET_ACCESS_KEY": "std-secret",
				"AWS_ACCESS_KEY":        "leg-id",
				"AWS_SECRET_KEY":        "leg-secret",
			},
			wantKeyID:  "std-id",
			wantSecret: "std-secret",
		},
		{
			// Empty string is skipped by credentialOptions' presence check,
			// not treated as "set" - it must not mask the legacy fallback.
			name: "EmptyStandardDoesNotMaskLegacy",
			env: map[string]string{
				"AWS_ACCESS_KEY_ID": "",
				"AWS_ACCESS_KEY":    "leg-id",
				"AWS_SECRET_KEY":    "leg-secret",
			},
			wantKeyID:  "leg-id",
			wantSecret: "leg-secret",
		},
		{
			// FINDING, empirically verified against the pinned
			// aws-sdk-go-v2/config version: unlike the design assumption
			// that v2's env credential resolution reads ONLY the standard
			// names, this version's EnvConfig already falls back to
			// AWS_ACCESS_KEY/AWS_SECRET_KEY per-field, independently -
			// i.e. it reproduces v1's exact (surprising) precedence
			// behavior on its own, before credentialOptions() ever runs.
			// A mismatched pair (id from the standard name, secret from
			// the legacy one) therefore still silently resolves. Pinned
			// here as a characterization test, not a desired behavior -
			// if a future SDK bump removes this native fallback,
			// credentialOptions()'s own explicit legacy-pair fallback
			// does NOT cover this specific mixed-name-pair case (it only
			// activates when NEITHER standard var is set), so this test
			// would need revisiting alongside that change.
			name: "MixedPair_IdStandard_SecretLegacy",
			env: map[string]string{
				"AWS_ACCESS_KEY_ID": "std-id",
				"AWS_SECRET_KEY":    "leg-secret",
			},
			wantKeyID:  "std-id",
			wantSecret: "leg-secret",
		},
		{
			name:    "NoCreds_ChainExhausted",
			env:     map[string]string{},
			wantErr: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			neutralizeAWSEnv(t)
			t.Setenv("AWS_REGION", "us-east-1")
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: "http://127.0.0.1:1"})
			err := c.Open(context.Background())

			if tt.wantErr {
				// K7: with no credentials resolvable at all, Open() itself
				// fails - there is no c.svc to inspect afterwards.
				if err == nil {
					t.Fatal("expected Open() error, got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("Open() error = %v", err)
			}

			v, err := c.svc.Options().Credentials.Retrieve(context.Background())
			if err != nil {
				t.Fatalf("Credentials.Retrieve() error = %v", err)
			}
			if v.AccessKeyID != tt.wantKeyID {
				t.Fatalf("AccessKeyID=%q, want %q", v.AccessKeyID, tt.wantKeyID)
			}
			if v.SecretAccessKey != tt.wantSecret {
				t.Fatalf("SecretAccessKey=%q, want %q", v.SecretAccessKey, tt.wantSecret)
			}
		})
	}
}

// TestStorageClient_Open_FailsFastWithoutCredentials pins the K7 fix.
//
// FIXED (K7): s3.StorageClient.Open() now resolves credentials itself after
// building the config, so a server with NO credentials configured fails
// immediately at Open() instead of booting green and only failing minutes
// later on the first S3 request (where it could be swallowed by
// sentry.Recover). Kept unguarded as a permanent regression guard.
func TestStorageClient_Open_FailsFastWithoutCredentials(t *testing.T) {
	neutralizeAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: "http://127.0.0.1:1"})
	if err := c.Open(context.Background()); err == nil {
		t.Fatal("expected Open() to return an error when no credentials are configured, got nil")
	}
}

// TestStorageClient_Open_FailsFastWithoutRegion pins the region half of
// C12/K7/S6: Open() fails immediately when no AWS region is resolvable,
// rather than booting green and failing on the first S3 request.
func TestStorageClient_Open_FailsFastWithoutRegion(t *testing.T) {
	neutralizeAWSEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "id")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")

	c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: "http://127.0.0.1:1"})
	if err := c.Open(context.Background()); err == nil {
		t.Fatal("expected Open() to return an error when no region is configured, got nil")
	} else if lfsb.ErrorCode(err) != "EMISSINGREGION" {
		t.Fatalf("ErrorCode(err)=%q, want EMISSINGREGION (err=%v)", lfsb.ErrorCode(err), err)
	}
}

// TestIsPreconditionFailed (G-10) pins isPreconditionFailed's two-branch
// mapping -- the modeled smithy.APIError case (what a real S3/MinIO 412
// normally deserializes to) and the belt-and-braces raw-HTTP-status
// fallback (some S3-compatible providers report a 412 without a modeled
// error type; see mapNotFound's equivalent fallback for 404) -- with
// synthetic errors, independent of any real backend. Previously only ever
// exercised indirectly by a single MinIO integration test.
func TestIsPreconditionFailed(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "ModeledAPIError_PreconditionFailed",
			err:  &smithy.GenericAPIError{Code: "PreconditionFailed", Message: "at least one of the pre-conditions you specified did not hold"},
			want: true,
		},
		{
			name: "ModeledAPIError_OtherCode",
			err:  &smithy.GenericAPIError{Code: "NoSuchKey", Message: "not found"},
			want: false,
		},
		{
			name: "RawResponseError_412",
			err: &awshttp.ResponseError{
				ResponseError: &smithyhttp.ResponseError{
					Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusPreconditionFailed}},
					Err:      errors.New("precondition failed"),
				},
			},
			want: true,
		},
		{
			name: "RawResponseError_OtherStatus",
			err: &awshttp.ResponseError{
				ResponseError: &smithyhttp.ResponseError{
					Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusForbidden}},
					Err:      errors.New("access denied"),
				},
			},
			want: false,
		},
		{
			name: "UnrelatedError",
			err:  errors.New("boom"),
			want: false,
		},
		{
			name: "Nil",
			err:  nil,
			want: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := isPreconditionFailed(tt.err); got != tt.want {
				t.Fatalf("isPreconditionFailed(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
