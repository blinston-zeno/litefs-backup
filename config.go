package lfsb

import (
	"os"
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

	// AWS_REGION is documented as required (README.md) and is consumed
	// directly by the AWS SDK's session/config resolution when the S3
	// client opens - Config itself has no need to store it. Validate its
	// presence here so a missing region fails fast at boot instead of
	// surfacing minutes later as a "MissingRegion" error on the first S3
	// request from a background compaction goroutine (C12).
	if os.Getenv("AWS_REGION") == "" {
		return nil, Errorf(ErrorTypeValidation, "EINVALIDCONFIG", "AWS_REGION must be set")
	}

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

	return c, nil
}
