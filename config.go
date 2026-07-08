package lfsb

import (
	"os"
	"strconv"
	"strings"
)

type Config struct {
	// Path is the directory where litefs-backup should store its
	// local data.
	Path string

	// Address is the address to bind to.
	Address string

	// S3Bucket is the bucket to use for long term storage.
	S3Bucket string

	// S3Endpoint is the S3 api endpoint to use. Useful for using S3-compatible alternatives.
	S3Endpoint string

	// SentryDSN is the sentry DSN to use.
	// See: https://docs.sentry.io/concepts/key-terms/dsn-explainer/
	SentryDSN string

	// AuthTokens, when non-empty, enables shared-secret authentication.
	// Requests must carry "Authorization: cluster <name> <token>" where
	// <token> matches one of these. Multiple tokens allow zero-downtime
	// rotation. When empty, authentication is disabled and any request
	// naming a cluster is accepted (the historical, private-network-only
	// behavior).
	AuthTokens []string

	// MaxBodyBytes, when > 0, caps the size of request bodies accepted by
	// POST /db/tx and POST /db/upload (enforced via http.MaxBytesReader), so
	// a client can't fill the server's temp directory by streaming an
	// unbounded body. 0 (the default) preserves the historical unlimited
	// behavior, since legitimate database snapshot uploads can be
	// arbitrarily large.
	MaxBodyBytes int64
}

func ConfigFromEnv() (*Config, error) {
	c := &Config{
		Address: ":2200",
	}

	if env := os.Getenv("LFSB_DATA_PATH"); env != "" {
		c.Path = env
	} else {
		return nil, Errorf(ErrorTypeValidation, "EINVALIDCONFIG", "LFSB_DATA_PATH must be set")
	}

	if env := os.Getenv("LFSB_BIND"); env != "" {
		c.Address = env
	}

	if env := os.Getenv("BUCKET_NAME"); env != "" {
		c.S3Bucket = env
	} else {
		return nil, Errorf(ErrorTypeValidation, "EINVALIDCONFIG", "BUCKET_NAME must be set")
	}

	// G-08: AWS_REGION is intentionally NOT validated here. It's consumed
	// directly by the AWS SDK's session/config resolution when the S3
	// client opens - Config itself has no need to store it. README/
	// DEPLOYMENT.md document it as required UNLESS running on EC2 with a
	// region-bearing IMDS (or an equivalent shared-config/instance-role
	// source), so an env-only precheck here would boot-fail a deployment
	// that's actually configured exactly as documented. store/s3.go's
	// Open() is the single fail-fast point instead: it checks the SDK's
	// fully-resolved cfg.Region (env, shared config, AND IMDS) after
	// LoadDefaultConfig, so a truly unresolvable region still fails fast at
	// boot -- just not before IMDS/shared-config get a chance to supply it.
	c.S3Endpoint = os.Getenv("AWS_ENDPOINT_URL_S3")

	c.SentryDSN = os.Getenv("SENTRY_DSN")

	if env := os.Getenv("LFSB_AUTH_TOKEN"); env != "" {
		for _, tok := range strings.Split(env, ",") {
			tok = strings.TrimSpace(tok)
			if tok == "" {
				return nil, Errorf(ErrorTypeValidation, "EINVALIDCONFIG", "LFSB_AUTH_TOKEN contains an empty token")
			}
			if len(tok) < 16 {
				return nil, Errorf(ErrorTypeValidation, "EINVALIDCONFIG", "LFSB_AUTH_TOKEN tokens must be at least 16 bytes")
			}
			if strings.ContainsAny(tok, " ,") {
				return nil, Errorf(ErrorTypeValidation, "EINVALIDCONFIG", "LFSB_AUTH_TOKEN tokens must not contain spaces or commas")
			}
			c.AuthTokens = append(c.AuthTokens, tok)
		}
	}

	if env := os.Getenv("LFSB_MAX_BODY_BYTES"); env != "" {
		n, err := strconv.ParseInt(env, 10, 64)
		if err != nil {
			return nil, Errorf(ErrorTypeValidation, "EINVALIDCONFIG", "LFSB_MAX_BODY_BYTES must be an integer: %s", err)
		}
		if n < 0 {
			return nil, Errorf(ErrorTypeValidation, "EINVALIDCONFIG", "LFSB_MAX_BODY_BYTES must not be negative")
		}
		c.MaxBodyBytes = n
	}

	return c, nil
}
