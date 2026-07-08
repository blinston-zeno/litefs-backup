package s3_test

// End-to-end credential/region tests against MinIO. Gated by the existing
// -integration flag declared in s3_test.go (same package).
//
// These prove the whole chain env -> SDK -> SigV4 -> MinIO accept/reject,
// complementing the offline unit-level matrix in
// store/s3/s3_internal_test.go (package s3, white-box).

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws/awserr"
	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/internal/testingutil"
	"github.com/stephen/litefs-backup/store"
	"github.com/stephen/litefs-backup/store/s3"
)

// neutralizeAWSEnv is a package-boundary copy of the helper in
// store/s3/s3_internal_test.go (package s3). Keep in sync.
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
	dir := t.TempDir()
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "nonexistent-credentials"))
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "nonexistent-config"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

// isAuthErrCode reports whether err is an awserr.Error with a code
// indicating an S3-implementation-agnostic auth failure (bad/absent
// signature or credentials).
func isAuthErrCode(err error) bool {
	var awsErr awserr.Error
	if !errors.As(err, &awsErr) {
		return false
	}
	switch awsErr.Code() {
	case "SignatureDoesNotMatch", "InvalidAccessKeyId", "AccessDenied", "InvalidTokenId":
		return true
	default:
		return false
	}
}

// cleanBucket builds a fresh StorageClient from WHATEVER env is current at
// call time and DeleteAlls the bucket. It must only ever be called with good
// (harness-default) credentials in effect - see registerCredCleanup.
func cleanBucket(t *testing.T, endpoint string) {
	t.Helper()
	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: Bucket, S3Endpoint: endpoint})
	if err := client.Open(); err != nil {
		t.Fatalf("cannot open cleanup client: %v", err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.DeleteAll(context.Background()); err != nil {
		t.Fatalf("cannot delete all objects from bucket: %s", err)
	}
}

// registerCredCleanup pre-cleans the bucket (using the good harness-default
// creds that are in effect before the caller starts poking at env), then
// registers a t.Cleanup that also cleans up afterwards.
//
// It MUST be called before any t.Setenv/neutralizeAWSEnv call in the
// subtest: t.Cleanup funcs run LIFO, and t.Setenv itself registers a
// cleanup to restore its prior value. Registering this cleanup FIRST means
// it fires LAST - i.e. only after every t.Setenv-installed restoration has
// already put the good harness creds back - so the post-test DeleteAll
// never runs under the deliberately-bad/mismatched credentials a given
// subtest is exercising.
func registerCredCleanup(t *testing.T, endpoint string) {
	t.Helper()
	cleanBucket(t, endpoint)
	t.Cleanup(func() { cleanBucket(t, endpoint) })
}

// TestStorageClient_CredentialEnvE2E round-trips a write through a client
// built directly from env vars (mirroring ConfigFromEnv -> NewStorageClient
// -> Open), against the real MinIO harness. MinIO harness creds are
// minioadmin/minioadmin (docker-compose.test.yml).
func TestStorageClient_CredentialEnvE2E(t *testing.T) {
	if !*integration {
		t.Skip("integration tests not enabled, skipping")
	}

	// Capture the endpoint BEFORE neutralizeAWSEnv clears anything -
	// today's helper doesn't clear AWS_ENDPOINT_URL_S3, and that must stay
	// true for these tests (the client needs it to reach MinIO).
	endpoint := os.Getenv("AWS_ENDPOINT_URL_S3")

	writeOnce := func(t *testing.T) error {
		t.Helper()
		client := s3.NewStorageClient(&lfsb.Config{S3Bucket: Bucket, S3Endpoint: endpoint})
		if err := client.Open(); err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		defer func() { _ = client.Close() }()

		p := store.NewStoragePath("cfgtest", "db", 1, 1000, 1000)
		p.Metadata = store.StorageMetadata{PageSize: 512}
		return client.WriteFile(context.Background(), p, strings.NewReader("x"))
	}

	t.Run("LegacyNamesOnly", func(t *testing.T) {
		registerCredCleanup(t, endpoint)
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY", "minioadmin")
		t.Setenv("AWS_SECRET_KEY", "minioadmin")

		if err := writeOnce(t); err != nil {
			t.Fatalf("WriteFile error = %v", err)
		}
	})

	t.Run("StandardNamesOnly", func(t *testing.T) {
		registerCredCleanup(t, endpoint)
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY_ID", "minioadmin")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "minioadmin")

		if err := writeOnce(t); err != nil {
			t.Fatalf("WriteFile error = %v", err)
		}
	})

	t.Run("WrongLegacyCreds_Rejected", func(t *testing.T) {
		// Negative control: proves the positive cases above aren't passing
		// vacuously.
		registerCredCleanup(t, endpoint)
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY", "minioadmin")
		t.Setenv("AWS_SECRET_KEY", "WRONG")

		err := writeOnce(t)
		if err == nil {
			t.Fatal("expected error with wrong secret, got nil")
		}
		if !isAuthErrCode(err) {
			t.Fatalf("error is not an auth-error code: %v", err)
		}
	})

	t.Run("PrecedenceFootGun_BadStandardOverridesGoodLegacy", func(t *testing.T) {
		// FINDING (E2E proof of K3): correct documented (legacy) creds are
		// silently ignored when standard-name vars exist with different
		// (here, wrong) values. This is the production incident shape: an
		// EC2 AMI/user-data exports AWS_ACCESS_KEY_ID for another tool,
		// silently breaking litefs-backup's configured credentials.
		registerCredCleanup(t, endpoint)
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY_ID", "minioadmin")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "WRONG")
		t.Setenv("AWS_ACCESS_KEY", "minioadmin")
		t.Setenv("AWS_SECRET_KEY", "minioadmin")

		err := writeOnce(t)
		if err == nil {
			t.Fatal("expected error: standard (wrong) creds should silently override the good legacy pair")
		}
		if !isAuthErrCode(err) {
			t.Fatalf("error is not an auth-error code: %v", err)
		}
	})

	t.Run("NoRegion_DeferredFailure", func(t *testing.T) {
		// FINDING (E2E twin of C12/K7): region omission is a *runtime*
		// failure, not a *startup* failure - Open() boots green.
		registerCredCleanup(t, endpoint)
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "")
		t.Setenv("AWS_ACCESS_KEY_ID", "minioadmin")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "minioadmin")

		client := s3.NewStorageClient(&lfsb.Config{S3Bucket: Bucket, S3Endpoint: endpoint})
		if err := client.Open(); err != nil {
			t.Fatalf("Open() error = %v, want nil (boots green even without a region)", err)
		}
		defer func() { _ = client.Close() }()

		p := store.NewStoragePath("cfgtest", "db", 1, 1000, 1000)
		p.Metadata = store.StorageMetadata{PageSize: 512}
		werr := client.WriteFile(context.Background(), p, strings.NewReader("x"))
		if werr == nil {
			t.Fatal("expected WriteFile to fail without a region, got nil")
		}
		if !strings.Contains(werr.Error(), "MissingRegion") {
			t.Fatalf("error %v does not mention MissingRegion", werr)
		}
	})

	t.Run("SessionTokenPassedThrough", func(t *testing.T) {
		// FINDING: a stale AWS_SESSION_TOKEN env var poisons otherwise-valid
		// static creds - another real EC2 foot-gun (a leftover STS token
		// from a previous role assumption breaks static long-lived creds).
		registerCredCleanup(t, endpoint)
		neutralizeAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_ACCESS_KEY_ID", "minioadmin")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
		t.Setenv("AWS_SESSION_TOKEN", "bogus-token")

		err := writeOnce(t)
		if err == nil {
			t.Fatal("expected error: bogus session token should poison otherwise-valid static creds")
		}
		if !isAuthErrCode(err) {
			t.Fatalf("error is not an auth-error code: %v", err)
		}
	})
}

// TestStorageClient_Open_NoRegion_OpenShouldFail is a RED/defect-exposing
// test - the E2E twin of C12/K7 at the s3-client layer (see also
// store/s3/s3_internal_test.go TestStorageClient_Open_FailsFastWithoutCredentials
// for the offline unit-level version).
//
// FINDING S6: Open() returns nil even with AWS_REGION unset; the real
// failure only appears on the first S3 request. Once the fix lands (validate
// region at startup), this test goes green and
// NoRegion_DeferredFailure above must be updated/removed.
func TestStorageClient_Open_NoRegion_OpenShouldFail(t *testing.T) {
	if !*integration {
		t.Skip("integration tests not enabled, skipping")
	}
	testingutil.SkipUntilFixed(t, "S6: s3.StorageClient.Open() succeeds even with AWS_REGION unset; MissingRegion only fails at first request")

	endpoint := os.Getenv("AWS_ENDPOINT_URL_S3")
	registerCredCleanup(t, endpoint)
	neutralizeAWSEnv(t)
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "minioadmin")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "minioadmin")

	client := s3.NewStorageClient(&lfsb.Config{S3Bucket: Bucket, S3Endpoint: endpoint})
	if err := client.Open(); err == nil {
		t.Fatal("expected Open() to return an error when AWS_REGION is unset, got nil")
	}
}
