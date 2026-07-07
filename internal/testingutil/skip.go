package testingutil

import (
	"os"
	"testing"
)

// SkipUntilFixed skips the current test unless LFSB_RUN_FINDINGS=1 is set in
// the environment. Use this to guard RED (defect-exposing) tests that assert
// the *desired* behavior for a known, cataloged bug: the test stays skipped
// (and the default suite stays GREEN) until the underlying defect is fixed,
// but setting LFSB_RUN_FINDINGS=1 reproduces it on demand.
//
// id should be the finding id from the relevant spec's defect ledger (e.g.
// "XF-1"), and is included in the skip message along with a one-line
// description passed by the caller via t.Skipf-style usage:
//
//	testingutil.SkipUntilFixed(t, "XF-1: malformed LTX body on POST /db/tx returns 500 instead of 4xx")
func SkipUntilFixed(tb testing.TB, id string) {
	tb.Helper()
	if os.Getenv("LFSB_RUN_FINDINGS") == "1" {
		return
	}
	tb.Skipf("known defect %s (set LFSB_RUN_FINDINGS=1 to reproduce)", id)
}
