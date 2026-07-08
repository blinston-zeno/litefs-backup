package s3

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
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
	} {
		t.Setenv(k, "")
	}
	// Point file-based providers at nonexistent files so ~/.aws can't leak in.
	dir := t.TempDir()
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "nonexistent-credentials"))
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "nonexistent-config"))
	// Kill the IMDS fallback (fast, deterministic NoCredentialProviders offline & on EC2).
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

// TestStorageClient_Open_EndpointPathStyle pins the path-style toggle:
// iff Config.S3Endpoint is set, Open() forces path-style addressing and
// points the client at that custom endpoint on BOTH the raw service client
// and the multipart uploader. session.NewSession + s3.New make no network
// calls, so this is a pure offline unit test.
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

			c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: tt.endpoint})
			if err := c.Open(); err != nil {
				t.Fatalf("Open() error = %v", err)
			}

			pathStyle := aws.BoolValue(c.svc.Config.S3ForcePathStyle)
			switch tt.endpoint {
			case "":
				if pathStyle {
					t.Fatal("S3ForcePathStyle=true, want false for default AWS endpoint")
				}
				if !strings.Contains(c.svc.ClientInfo.Endpoint, "amazonaws.com") {
					t.Fatalf("ClientInfo.Endpoint=%q, want it to contain amazonaws.com", c.svc.ClientInfo.Endpoint)
				}
			default:
				if !pathStyle {
					t.Fatal("S3ForcePathStyle=false, want true for custom endpoint")
				}
				if c.svc.ClientInfo.Endpoint != tt.endpoint {
					t.Fatalf("ClientInfo.Endpoint=%q, want %q", c.svc.ClientInfo.Endpoint, tt.endpoint)
				}
			}
		})
	}

	// EnvEndpointIgnoredBySDK proves that aws-sdk-go v1's session does NOT
	// itself read AWS_ENDPOINT_URL_S3 - the only path from that env var to
	// the client is ConfigFromEnv -> Config.S3Endpoint. v1 predates the
	// SDK-native endpoint-env support that later SDKs have. This documents
	// why the config plumbing (not the env var alone) is load-bearing.
	t.Run("EnvEndpointIgnoredBySDK", func(t *testing.T) {
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY_ID", "id")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
		t.Setenv("AWS_ENDPOINT_URL_S3", "http://sneaky:9000")

		c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: ""})
		if err := c.Open(); err != nil {
			t.Fatalf("Open() error = %v", err)
		}

		if strings.Contains(c.svc.ClientInfo.Endpoint, "sneaky") {
			t.Fatalf("ClientInfo.Endpoint=%q leaked AWS_ENDPOINT_URL_S3; SDK v1 should ignore it", c.svc.ClientInfo.Endpoint)
		}
		if !strings.Contains(c.svc.ClientInfo.Endpoint, "amazonaws.com") {
			t.Fatalf("ClientInfo.Endpoint=%q, want it to contain amazonaws.com", c.svc.ClientInfo.Endpoint)
		}
	})

	// UploaderSharesClient pins that path-style (and any other client
	// config) applies to multipart uploads too, since the uploader shares
	// the same underlying *s3.S3 client.
	t.Run("UploaderSharesClient", func(t *testing.T) {
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY_ID", "id")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")

		c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: "http://minio.example:9000"})
		if err := c.Open(); err != nil {
			t.Fatalf("Open() error = %v", err)
		}

		if c.uploader == nil {
			t.Fatal("uploader is nil")
		}
		if c.uploader.S3 != c.svc {
			t.Fatalf("uploader.S3 != c.svc; uploader does not share the path-style-configured client")
		}
	})
}

// TestStorageClient_Open_CredentialResolution is the unit-level half of the
// credential-bug investigation (see spec §0.2). Each subtest is fully
// offline: env/static providers never hit the network, and IMDS is disabled
// by neutralizeAWSEnv. AWS_REGION is set on every subtest (a value Open()
// now requires per C12/S6) so this test exercises credential resolution
// specifically, independent of the region check.
func TestStorageClient_Open_CredentialResolution(t *testing.T) {
	for _, tt := range []struct {
		name       string
		env        map[string]string
		wantErr    bool
		wantErrTyp string // awserr code, if wantErr
		openErr    bool   // if true, wantErrTyp is asserted against Open()'s own error (K7), not a post-Open Credentials.Get() call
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
			// Empirically settles the suspected bug: the README-documented
			// names DO resolve under aws-sdk-go v1.55.5 via
			// EnvProvider/envConfig fallback (see spec §0.2). This is a
			// refutation, not a fix target - do not "fix" the names.
			name: "LegacyNamesOnly_READMEStyle",
			env: map[string]string{
				"AWS_ACCESS_KEY": "leg-id",
				"AWS_SECRET_KEY": "leg-secret",
			},
			wantKeyID:  "leg-id",
			wantSecret: "leg-secret",
		},
		{
			// FINDING: precedence foot-gun. When both name-pairs are set,
			// the standard names silently win over the documented ones -
			// e.g. a stray AWS_ACCESS_KEY_ID in a shell profile or EC2
			// user-data overrides the operator's configured
			// AWS_ACCESS_KEY. See S4 (s3_credentials_test.go) for the E2E
			// blast radius.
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
			// Surprising but pinned: each field (id/secret) resolves
			// independently, so a mismatched pair across the two naming
			// schemes is possible.
			name: "MixedPair_IdStandard_SecretLegacy",
			env: map[string]string{
				"AWS_ACCESS_KEY_ID": "std-id",
				"AWS_SECRET_KEY":    "leg-secret",
			},
			wantKeyID:  "std-id",
			wantSecret: "leg-secret",
		},
		{
			// Since K7, Open() itself calls Credentials.Get() and fails
			// fast, so this case is asserted inline below (openErrTyp)
			// rather than via the post-Open() Credentials.Get() call the
			// other cases use.
			name:       "NoCreds_ChainExhausted",
			env:        map[string]string{},
			wantErr:    true,
			wantErrTyp: "NoCredentialProviders",
			openErr:    true,
		},
		{
			// Empty string is skipped by both the SDK env provider and
			// envConfig, not treated as "set" - it must not mask the
			// legacy fallback.
			name: "EmptyStandardDoesNotMaskLegacy",
			env: map[string]string{
				"AWS_ACCESS_KEY_ID": "",
				"AWS_ACCESS_KEY":    "leg-id",
				"AWS_SECRET_KEY":    "leg-secret",
			},
			wantKeyID:  "leg-id",
			wantSecret: "leg-secret",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			neutralizeAWSEnv(t)
			t.Setenv("AWS_REGION", "us-east-1")
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: "http://127.0.0.1:1"})
			err := c.Open()

			if tt.openErr {
				// K7: with no credentials resolvable at all, Open() itself
				// now fails - there is no c.svc to call Credentials.Get()
				// on afterwards.
				if err == nil {
					t.Fatal("expected Open() error, got nil")
				}
				var awsErr awserr.Error
				if !errors.As(err, &awsErr) {
					t.Fatalf("error is not an awserr.Error: %v (%T)", err, err)
				}
				if awsErr.Code() != tt.wantErrTyp {
					t.Fatalf("Code()=%q, want %q", awsErr.Code(), tt.wantErrTyp)
				}
				return
			}

			if err != nil {
				t.Fatalf("Open() error = %v", err)
			}

			v, err := c.svc.Config.Credentials.Get()
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				var awsErr awserr.Error
				if !errors.As(err, &awsErr) {
					t.Fatalf("error is not an awserr.Error: %v (%T)", err, err)
				}
				if awsErr.Code() != tt.wantErrTyp {
					t.Fatalf("Code()=%q, want %q", awsErr.Code(), tt.wantErrTyp)
				}
				return
			}

			if err != nil {
				t.Fatalf("Credentials.Get() error = %v", err)
			}
			// Do NOT assert v.ProviderName: the session may wrap env creds
			// as EnvConfigCredentials vs EnvProvider depending on path.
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
// FIXED (K7): s3.StorageClient.Open() now calls Credentials.Get() itself
// after building the session, so a server with NO credentials configured
// fails immediately at Open() instead of booting green and only failing
// minutes later on the first S3 request, from inside a compaction goroutine
// (where it could be swallowed by sentry.Recover). Kept unguarded as a
// permanent regression guard.
func TestStorageClient_Open_FailsFastWithoutCredentials(t *testing.T) {
	neutralizeAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	c := NewStorageClient(&lfsb.Config{S3Bucket: "b", S3Endpoint: "http://127.0.0.1:1"})
	if err := c.Open(); err == nil {
		t.Fatal("expected Open() to return an error when no credentials are configured, got nil")
	}
}
