package httputil

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"

	lfsb "github.com/stephen/litefs-backup"
)

// CheckClusterAuth returns middleware that extracts the cluster name from
// "Authorization: cluster <name>[ <token>]" and, when tokens is non-empty,
// requires <token> to match one of them (constant-time, via a SHA-256
// digest comparison so neither length nor content of the supplied token
// leaks through timing).
//
// With no tokens configured, it behaves like the historical no-auth mode:
// any request naming a cluster is accepted, and a supplied token (the
// 3-part form) is accepted and ignored. This is what makes token rollout
// client-first and safe to roll back (see specs/design-auth.md §6).
func CheckClusterAuth(tokens []string) func(http.Handler) http.Handler {
	// Pre-hash configured tokens once; comparing SHA-256 digests gives a
	// constant-time, length-independent comparison via subtle.
	hashes := make([][sha256.Size]byte, len(tokens))
	for i, t := range tokens {
		hashes[i] = sha256.Sum256([]byte(t))
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h := strings.Split(r.Header.Get("Authorization"), " ")
			ok := len(h) == 2 || (len(h) == 3 && h[1] != "" && h[2] != "")
			if !ok || strings.ToLower(h[0]) != "cluster" {
				Error(w, r, lfsb.Errorf(lfsb.ErrorTypeAuth, "EINVALIDAUTH", "authorization header invalid format"))
				return
			}

			cluster := h[1]

			if err := lfsb.ValidateClusterName(cluster); err != nil {
				Error(w, r, err)
				return
			}

			if len(hashes) > 0 { // enforcement on
				if len(h) != 3 {
					Error(w, r, lfsb.ErrAuthTokenRequired)
					return
				}
				got := sha256.Sum256([]byte(h[2]))
				match := 0
				for i := range hashes { // scan all: no positional timing signal
					match |= subtle.ConstantTimeCompare(hashes[i][:], got[:])
				}
				if match != 1 {
					Error(w, r, lfsb.ErrAuthTokenInvalid)
					return
				}
			}

			ctx := ContextWithClusterName(r.Context(), cluster)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// CheckClusterNoAuth is CheckClusterAuth with authentication disabled: it
// pulls the cluster information out of the request, doing no auth{nz}
// checks. Retained (as a var, not a func) so existing callers/tests using
// it as middleware keep working unchanged.
var CheckClusterNoAuth = CheckClusterAuth(nil)
