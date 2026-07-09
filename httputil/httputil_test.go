package httputil_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/httputil"
)

// TestError_500BodyIsGeneric pins the security-hardening fix: an
// *lfsb.Error's Message is developer-authored and safe to expose verbatim,
// so it survives Error() unchanged. Any other error (an untyped one - e.g.
// a raw *fs.PathError, an S3 SDK error, or anything else that isn't
// *lfsb.Error/*ltx.PosMismatchError) is NOT safe to expose - it may embed
// filesystem paths, bucket names, or other implementation details - so its
// message must not appear in the response body, even though the server
// still needs the detail (verified separately via the generic body check;
// slog output isn't asserted here since it's not part of the API contract).
func TestError_500BodyIsGeneric(t *testing.T) {
	t.Run("TypedLFSBErrorKeepsMessage", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/whatever", nil)

		err := lfsb.Errorf(lfsb.ErrorTypeValidation, "EBADTHING", "this message is intended for clients")
		httputil.Error(rec, req, err)

		resp := rec.Result()
		if got, want := resp.StatusCode, http.StatusBadRequest; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		var body httputil.ErrorResponse
		if decodeErr := json.NewDecoder(resp.Body).Decode(&body); decodeErr != nil {
			t.Fatalf("decode body: %v", decodeErr)
		}
		if got, want := body.Code, "EBADTHING"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if got, want := body.Error, "this message is intended for clients"; got != want {
			t.Fatalf("error=%q, want %q", got, want)
		}
	})

	t.Run("UntypedErrorGetsGenericMessage", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/whatever", nil)

		// Simulates a raw internal error (e.g. an S3/sqlite/temp-path error)
		// that leaks implementation detail if returned verbatim.
		sensitive := fmt.Errorf("open /var/lib/lfsb/data/secret-internal-path/db.sqlite: permission denied")
		httputil.Error(rec, req, sensitive)

		resp := rec.Result()
		if got, want := resp.StatusCode, http.StatusInternalServerError; got != want {
			t.Fatalf("status=%d, want %d", got, want)
		}
		var body httputil.ErrorResponse
		if decodeErr := json.NewDecoder(resp.Body).Decode(&body); decodeErr != nil {
			t.Fatalf("decode body: %v", decodeErr)
		}
		if got, want := body.Code, "EINTERNAL"; got != want {
			t.Fatalf("code=%q, want %q", got, want)
		}
		if got, want := body.Error, "internal error"; got != want {
			t.Fatalf("error=%q, want %q (must not leak raw error detail)", got, want)
		}
		if got := body.Error; got == sensitive.Error() {
			t.Fatalf("response body leaked the raw error message: %q", got)
		}
	})
}

// TestMapBodyTooLarge pins the request-body-cap fix: an *http.MaxBytesError
// (however deeply %w-wrapped by intermediate spooling code) is translated
// into a validation-typed *lfsb.Error with a stable EBODYTOOLARGE code, so
// handlers can return it and get a 4xx via httputil.Error instead of a 500.
// Any other error (including nil) passes through unchanged.
func TestMapBodyTooLarge(t *testing.T) {
	t.Run("Nil", func(t *testing.T) {
		if err := httputil.MapBodyTooLarge(nil); err != nil {
			t.Fatalf("got %v, want nil", err)
		}
	})

	t.Run("DirectMaxBytesError", func(t *testing.T) {
		mapped := httputil.MapBodyTooLarge(&http.MaxBytesError{Limit: 1024})
		assertBodyTooLarge(t, mapped)
	})

	t.Run("WrappedMaxBytesError", func(t *testing.T) {
		wrapped := fmt.Errorf("spool ltx: %w", fmt.Errorf("read page 3: %w", &http.MaxBytesError{Limit: 4096}))
		mapped := httputil.MapBodyTooLarge(wrapped)
		assertBodyTooLarge(t, mapped)
	})

	t.Run("UnrelatedErrorPassesThrough", func(t *testing.T) {
		orig := errors.New("some other failure")
		if got := httputil.MapBodyTooLarge(orig); got != orig {
			t.Fatalf("got %v, want unchanged %v", got, orig)
		}
	})
}

func assertBodyTooLarge(tb testing.TB, err error) {
	tb.Helper()
	var lfscErr *lfsb.Error
	if !errors.As(err, &lfscErr) {
		tb.Fatalf("expected *lfsb.Error, got %#v", err)
	}
	if got, want := lfscErr.Type, lfsb.ErrorTypeValidation; got != want {
		tb.Fatalf("Type=%q, want %q", got, want)
	}
	if got, want := lfscErr.Code, "EBODYTOOLARGE"; got != want {
		tb.Fatalf("Code=%q, want %q", got, want)
	}
	if got, want := httputil.ErrorTypeToHTTPCode(lfscErr.Type), http.StatusBadRequest; got != want {
		tb.Fatalf("HTTPCode=%d, want %d", got, want)
	}
}
