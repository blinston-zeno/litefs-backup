package lfsb_test

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	lfsb "github.com/stephen/litefs-backup"
)

// clearLfsbEnv unsets every env var ConfigFromEnv reads, so each subtest
// starts from a clean slate regardless of what the harness (or a dev shell)
// happens to export.
func clearLfsbEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{"LFSB_DATA_PATH", "LFSB_BIND", "BUCKET_NAME",
		"AWS_ENDPOINT_URL_S3", "SENTRY_DSN", "AWS_REGION", "LFSB_AUTH_TOKEN",
		"LFSB_MAX_BODY_BYTES"} {
		t.Setenv(k, "")
	}
}

// TestConfigFromEnv pins ConfigFromEnv's current (mostly-undocumented)
// behavior: six env vars read, three required (blank == unset; AWS_REGION
// validated but not stored - see C12/TestConfigFromEnv_RequiresRegion), no
// trimming/validation of any other value, and a fixed validation order.
func TestConfigFromEnv(t *testing.T) {
	for _, tt := range []struct {
		name    string
		env     map[string]string
		want    *lfsb.Config
		wantErr *lfsb.Error
	}{
		{
			name: "AllSet",
			env: map[string]string{
				"LFSB_DATA_PATH":      "/tmp/lfsb",
				"LFSB_BIND":           "127.0.0.1:9999",
				"BUCKET_NAME":         "b",
				"AWS_ENDPOINT_URL_S3": "http://minio:9000",
				"SENTRY_DSN":          "https://k@sentry.example/1",
				"AWS_REGION":          "us-east-1",
			},
			want: &lfsb.Config{
				Path:       "/tmp/lfsb",
				Address:    "127.0.0.1:9999",
				S3Bucket:   "b",
				S3Endpoint: "http://minio:9000",
				SentryDSN:  "https://k@sentry.example/1",
			},
		},
		{
			name: "MinimalSet_Defaults",
			env: map[string]string{
				"LFSB_DATA_PATH": "/tmp/lfsb",
				"BUCKET_NAME":    "b",
				"AWS_REGION":     "us-east-1",
			},
			want: &lfsb.Config{
				Path:       "/tmp/lfsb",
				Address:    ":2200",
				S3Bucket:   "b",
				S3Endpoint: "",
				SentryDSN:  "",
			},
		},
		{
			name: "MissingDataPath",
			env: map[string]string{
				"BUCKET_NAME": "b",
			},
			wantErr: lfsb.Errorf(lfsb.ErrorTypeValidation, "EINVALIDCONFIG", "LFSB_DATA_PATH must be set"),
		},
		{
			name: "BlankDataPath",
			env: map[string]string{
				"LFSB_DATA_PATH": "",
				"BUCKET_NAME":    "b",
			},
			wantErr: lfsb.Errorf(lfsb.ErrorTypeValidation, "EINVALIDCONFIG", "LFSB_DATA_PATH must be set"),
		},
		{
			name: "MissingBucket",
			env: map[string]string{
				"LFSB_DATA_PATH": "/tmp/lfsb",
			},
			wantErr: lfsb.Errorf(lfsb.ErrorTypeValidation, "EINVALIDCONFIG", "BUCKET_NAME must be set"),
		},
		{
			name: "BlankBucket",
			env: map[string]string{
				"LFSB_DATA_PATH": "/tmp/lfsb",
				"BUCKET_NAME":    "",
			},
			wantErr: lfsb.Errorf(lfsb.ErrorTypeValidation, "EINVALIDCONFIG", "BUCKET_NAME must be set"),
		},
		{
			// C12: AWS_REGION is validated at config time, after
			// LFSB_DATA_PATH/BUCKET_NAME (see BothMissing_DataPathWinsOrder
			// for that ordering pin) but before anything else is read.
			name: "MissingRegion",
			env: map[string]string{
				"LFSB_DATA_PATH": "/tmp/lfsb",
				"BUCKET_NAME":    "b",
			},
			wantErr: lfsb.Errorf(lfsb.ErrorTypeValidation, "EINVALIDCONFIG", "AWS_REGION must be set"),
		},
		{
			// Pins the short-circuit validation order: LFSB_DATA_PATH is
			// checked before BUCKET_NAME, so when both are missing the
			// operator-visible error is about LFSB_DATA_PATH, not
			// BUCKET_NAME. Future refactors that reorder validation would
			// silently change the error operators see first.
			name:    "BothMissing_DataPathWinsOrder",
			env:     map[string]string{},
			wantErr: lfsb.Errorf(lfsb.ErrorTypeValidation, "EINVALIDCONFIG", "LFSB_DATA_PATH must be set"),
		},
		{
			name: "BlankBind_UsesDefault",
			env: map[string]string{
				"LFSB_DATA_PATH": "/tmp/lfsb",
				"BUCKET_NAME":    "b",
				"LFSB_BIND":      "",
				"AWS_REGION":     "us-east-1",
			},
			want: &lfsb.Config{
				Path:     "/tmp/lfsb",
				Address:  ":2200",
				S3Bucket: "b",
			},
		},
		{
			// FINDING (hardening gap, documented not fixed): whitespace
			// paths are accepted verbatim. This "works" until store.Open
			// creates garbage directories from it.
			name: "WhitespaceDataPath_AcceptedVerbatim",
			env: map[string]string{
				"LFSB_DATA_PATH": "   ",
				"BUCKET_NAME":    "b",
				"AWS_REGION":     "us-east-1",
			},
			want: &lfsb.Config{
				Path:     "   ",
				Address:  ":2200",
				S3Bucket: "b",
			},
		},
		{
			// FINDING (hardening gap, documented not fixed): garbage bucket
			// names are accepted verbatim; the SDK will fail much later.
			name: "WhitespaceBucket_AcceptedVerbatim",
			env: map[string]string{
				"LFSB_DATA_PATH": "/tmp/lfsb",
				"BUCKET_NAME":    " my bucket ",
				"AWS_REGION":     "us-east-1",
			},
			want: &lfsb.Config{
				Path:     "/tmp/lfsb",
				Address:  ":2200",
				S3Bucket: " my bucket ",
			},
		},
		{
			// FINDING (hardening gap, documented not fixed): endpoint URL
			// syntax is entirely unvalidated; a malformed value surfaces
			// only as an SDK request failure later.
			name: "EndpointPassThrough_NotValidated",
			env: map[string]string{
				"LFSB_DATA_PATH":      "/tmp/lfsb",
				"BUCKET_NAME":         "b",
				"AWS_ENDPOINT_URL_S3": "not a url",
				"AWS_REGION":          "us-east-1",
			},
			want: &lfsb.Config{
				Path:       "/tmp/lfsb",
				Address:    ":2200",
				S3Bucket:   "b",
				S3Endpoint: "not a url",
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clearLfsbEnv(t)
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			got, err := lfsb.ConfigFromEnv()

			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err=%v, want match for %v", err, tt.wantErr)
				}
				if got != nil {
					t.Fatalf("got=%#v, want nil config on error", got)
				}
				if code := lfsb.ErrorCode(err); code != "EINVALIDCONFIG" {
					t.Fatalf("ErrorCode=%q, want EINVALIDCONFIG", code)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			// Config has exactly five fields today; DeepEqual will catch
			// any future field silently gaining an env-derived default.
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got=%#v, want %#v", got, tt.want)
			}
		})
	}
}

// TestConfigFromEnv_RequiresRegion pins the C12 fix.
//
// FIXED (C12): the README documents AWS_REGION as "required" (README.md:199)
// and ConfigFromEnv now reads and validates it - a missing region is caught
// at config/startup time instead of surfacing later as a runtime
// "MissingRegion" failure on the first S3 request. Kept unguarded as a
// permanent regression guard.
func TestConfigFromEnv_RequiresRegion(t *testing.T) {
	clearLfsbEnv(t)
	t.Setenv("LFSB_DATA_PATH", "/tmp/lfsb")
	t.Setenv("BUCKET_NAME", "b")
	t.Setenv("AWS_REGION", "")

	_, err := lfsb.ConfigFromEnv()
	if err == nil {
		t.Fatal("expected error when AWS_REGION is unset, got nil")
	}
	if code := lfsb.ErrorCode(err); code != "EINVALIDCONFIG" {
		t.Fatalf("ErrorCode=%q, want EINVALIDCONFIG", code)
	}
	if got := err.Error(); !strings.Contains(strings.ToUpper(got), "AWS_REGION") {
		t.Fatalf("error %q does not mention AWS_REGION", got)
	}
}

// TestConfigFromEnv_AuthTokens exercises F-16's LFSB_AUTH_TOKEN parsing:
// unset -> disabled (nil slice); single/comma-list tokens trimmed and
// split; malformed entries (empty item, too short, contains a space or
// comma) fail fast at config time with EINVALIDCONFIG.
func TestConfigFromEnv_AuthTokens(t *testing.T) {
	const validA = "aaaaaaaaaaaaaaaa"       // 16 bytes, exactly the minimum
	const validB = "bbbbbbbbbbbbbbbbbbbbbb" // 22 bytes

	baseEnv := map[string]string{
		"LFSB_DATA_PATH": "/tmp/lfsb",
		"BUCKET_NAME":    "b",
		"AWS_REGION":     "us-east-1",
	}

	for _, tt := range []struct {
		name        string
		authToken   string // LFSB_AUTH_TOKEN value; "" means leave unset
		wantTokens  []string
		wantErrCode string
		wantErrSub  string // substring expected in the error message
	}{
		{
			name:       "Unset_DisablesAuth",
			authToken:  "",
			wantTokens: nil,
		},
		{
			name:       "SingleToken",
			authToken:  validA,
			wantTokens: []string{validA},
		},
		{
			name:       "CommaList_TrimsSurroundingSpace",
			authToken:  validA + " , " + validB,
			wantTokens: []string{validA, validB},
		},
		{
			name:        "EmptyItem_TrailingComma",
			authToken:   validA + ",",
			wantErrCode: "EINVALIDCONFIG",
			wantErrSub:  "empty token",
		},
		{
			name:        "TokenTooShort",
			authToken:   "short",
			wantErrCode: "EINVALIDCONFIG",
			wantErrSub:  "at least 16 bytes",
		},
		{
			name:        "TokenContainsSpace",
			authToken:   "has a space here",
			wantErrCode: "EINVALIDCONFIG",
			wantErrSub:  "must not contain spaces or commas",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clearLfsbEnv(t)
			for k, v := range baseEnv {
				t.Setenv(k, v)
			}
			if tt.authToken != "" {
				t.Setenv("LFSB_AUTH_TOKEN", tt.authToken)
			}

			got, err := lfsb.ConfigFromEnv()

			if tt.wantErrCode != "" {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}
				if code := lfsb.ErrorCode(err); code != tt.wantErrCode {
					t.Fatalf("ErrorCode=%q, want %q", code, tt.wantErrCode)
				}
				if !strings.Contains(err.Error(), tt.wantErrSub) {
					t.Fatalf("error %q does not contain %q", err.Error(), tt.wantErrSub)
				}
				if got != nil {
					t.Fatalf("got=%#v, want nil config on error", got)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got.AuthTokens, tt.wantTokens) {
				t.Fatalf("AuthTokens=%#v, want %#v", got.AuthTokens, tt.wantTokens)
			}
		})
	}
}

// TestConfigFromEnv_MaxBodyBytes exercises LFSB_MAX_BODY_BYTES parsing:
// unset/blank -> 0 (unlimited, the historical default so large database
// uploads/restores keep working); a valid non-negative integer is stored
// verbatim; a non-numeric or negative value fails fast at config time with
// EINVALIDCONFIG rather than surfacing later as a confusing runtime error.
func TestConfigFromEnv_MaxBodyBytes(t *testing.T) {
	baseEnv := map[string]string{
		"LFSB_DATA_PATH": "/tmp/lfsb",
		"BUCKET_NAME":    "b",
		"AWS_REGION":     "us-east-1",
	}

	for _, tt := range []struct {
		name        string
		val         string // LFSB_MAX_BODY_BYTES value; "" means leave unset
		want        int64
		wantErrCode string
	}{
		{name: "Unset_DefaultsToZero", val: "", want: 0},
		{name: "Zero_ExplicitlyUnlimited", val: "0", want: 0},
		{name: "PositiveValue", val: "10737418240", want: 10737418240},
		{name: "NonNumeric", val: "not-a-number", wantErrCode: "EINVALIDCONFIG"},
		{name: "Negative", val: "-1", wantErrCode: "EINVALIDCONFIG"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clearLfsbEnv(t)
			for k, v := range baseEnv {
				t.Setenv(k, v)
			}
			if tt.val != "" {
				t.Setenv("LFSB_MAX_BODY_BYTES", tt.val)
			}

			got, err := lfsb.ConfigFromEnv()

			if tt.wantErrCode != "" {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}
				if code := lfsb.ErrorCode(err); code != tt.wantErrCode {
					t.Fatalf("ErrorCode=%q, want %q", code, tt.wantErrCode)
				}
				if got != nil {
					t.Fatalf("got=%#v, want nil config on error", got)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.MaxBodyBytes != tt.want {
				t.Fatalf("MaxBodyBytes=%d, want %d", got.MaxBodyBytes, tt.want)
			}
		})
	}
}
