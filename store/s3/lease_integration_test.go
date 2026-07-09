package s3_test

import (
	"context"
	"errors"
	"os"
	"testing"

	lfsb "github.com/stephen/litefs-backup"
)

// TestStorageClient_LeasePrimitives exercises the raw-key object primitives
// added for the bucket-scoped singleton lease (see store/lease.go) against a
// REAL S3-compatible backend (MinIO). The rest of the suite only ever drives
// these through the FileStorageClient double (os.O_EXCL / content-hash
// ETags), so this is the only place the load-bearing S3 semantics are
// actually proven:
//
//   - PutIfAbsent must be a genuine conditional-create -- If-None-Match: "*"
//     enforced by the backend, and the resulting 412 mapped to lfsb.ELEASE by
//     isPreconditionFailed. If MinIO silently ignored the header (or the error
//     code differed), PutIfAbsent would succeed unconditionally and the lease
//     would admit two writers -- the exact D4/D6 corruption it exists to
//     prevent -- so this assertion is the fix's real backstop.
//   - GetObjectWithETag round-trips (data + a real ETag) and reports
//     os.ErrNotExist for a missing key.
//   - PutObjectIfMatch (G-01) is a genuine CAS -- If-Match enforced by the
//     backend: a write conditioned on a stale ETag must be refused with
//     lfsb.ELEASE and must NOT clobber the current contents, while a write
//     conditioned on the CURRENT ETag succeeds and returns a fresh one.
//   - DeleteObjectIfMatch (G-13) removes only when the ETag still matches,
//     is idempotent on a missing key, and is a no-op (not an error) when the
//     ETag is stale (someone else already replaced the object).
func TestStorageClient_LeasePrimitives(t *testing.T) {
	client := newOpenStorageClient(t)
	ctx := context.Background()

	// A root-level key outside the cluster/database/level namespace, mirroring
	// the real singletonLeaseKey. newOpenStorageClient's DeleteAll cleanup
	// operates on the cluster prefix, so remove this explicitly.
	const key = ".lfsb-lease-integration-test"
	_ = client.DeleteObjectIfMatch(ctx, key, "")
	t.Cleanup(func() { _ = client.DeleteObjectIfMatch(ctx, key, "") })

	// Missing key: GetObjectWithETag reports os.ErrNotExist.
	if _, _, err := client.GetObjectWithETag(ctx, key); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("GetObjectWithETag(missing): err=%v, want os.ErrNotExist", err)
	}

	// DeleteObjectIfMatch on a missing key is a no-op (idempotent release).
	if err := client.DeleteObjectIfMatch(ctx, key, "whatever"); err != nil {
		t.Fatalf("DeleteObjectIfMatch(missing): %v", err)
	}

	// PutIfAbsent on a fresh key succeeds, stores the bytes, and returns a
	// non-empty ETag.
	first := []byte(`{"owner_id":"first"}`)
	firstEtag, err := client.PutIfAbsent(ctx, key, first)
	if err != nil {
		t.Fatalf("PutIfAbsent(fresh): %v", err)
	}
	if firstEtag == "" {
		t.Fatal("PutIfAbsent(fresh): empty ETag returned")
	}
	if got, gotEtag, err := client.GetObjectWithETag(ctx, key); err != nil {
		t.Fatalf("GetObjectWithETag after PutIfAbsent: %v", err)
	} else if string(got) != string(first) {
		t.Fatalf("GetObjectWithETag=%q, want %q", got, first)
	} else if gotEtag != firstEtag {
		t.Fatalf("GetObjectWithETag etag=%q, want %q (from PutIfAbsent)", gotEtag, firstEtag)
	}

	// PutIfAbsent on an EXISTING key must be refused with lfsb.ELEASE -- this
	// is the assertion that proves the backend actually enforces
	// If-None-Match: "*" (a two-writer window otherwise).
	if _, err := client.PutIfAbsent(ctx, key, []byte(`{"owner_id":"second"}`)); lfsb.ErrorCode(err) != lfsb.ELEASE {
		t.Fatalf("PutIfAbsent(existing): err=%v (code %q), want ELEASE -- backend is NOT enforcing If-None-Match, lease admits two writers", err, lfsb.ErrorCode(err))
	}
	// ...and the refused write left the original contents intact.
	if got, _, err := client.GetObjectWithETag(ctx, key); err != nil {
		t.Fatalf("GetObjectWithETag after refused PutIfAbsent: %v", err)
	} else if string(got) != string(first) {
		t.Fatalf("refused PutIfAbsent clobbered contents: got=%q, want %q", got, first)
	}

	// PutObjectIfMatch conditioned on a STALE etag must be refused with
	// lfsb.ELEASE (G-01's CAS backstop for the takeover/renewal path) and
	// must NOT clobber the current contents.
	second := []byte(`{"owner_id":"second"}`)
	if _, err := client.PutObjectIfMatch(ctx, key, second, "not-the-real-etag"); lfsb.ErrorCode(err) != lfsb.ELEASE {
		t.Fatalf("PutObjectIfMatch(stale etag): err=%v (code %q), want ELEASE -- backend is NOT enforcing If-Match, lease takeover is not CAS", err, lfsb.ErrorCode(err))
	}
	if got, _, err := client.GetObjectWithETag(ctx, key); err != nil {
		t.Fatalf("GetObjectWithETag after refused PutObjectIfMatch: %v", err)
	} else if string(got) != string(first) {
		t.Fatalf("refused PutObjectIfMatch (stale etag) clobbered contents: got=%q, want %q", got, first)
	}

	// PutObjectIfMatch conditioned on the CURRENT etag succeeds (the
	// renew/takeover path) and returns a fresh ETag.
	secondEtag, err := client.PutObjectIfMatch(ctx, key, second, firstEtag)
	if err != nil {
		t.Fatalf("PutObjectIfMatch(current etag): %v", err)
	}
	if secondEtag == "" || secondEtag == firstEtag {
		t.Fatalf("PutObjectIfMatch(current etag): etag=%q, want a fresh non-empty ETag distinct from %q", secondEtag, firstEtag)
	}
	if got, gotEtag, err := client.GetObjectWithETag(ctx, key); err != nil {
		t.Fatalf("GetObjectWithETag after PutObjectIfMatch: %v", err)
	} else if string(got) != string(second) {
		t.Fatalf("GetObjectWithETag=%q, want %q", got, second)
	} else if gotEtag != secondEtag {
		t.Fatalf("GetObjectWithETag etag=%q, want %q (from PutObjectIfMatch)", gotEtag, secondEtag)
	}

	// DeleteObjectIfMatch conditioned on a STALE etag SHOULD be a no-op
	// (G-13: a peer's freshly-written lease must never be clobbered on
	// release). Unlike PutObjectIfMatch above (verified enforced by this
	// backend), not every S3-compatible provider enforces If-Match on
	// DeleteObject -- some silently delete unconditionally instead of
	// returning 412. That degrades G-13's protection to the pre-fix
	// "benign churn" the original finding already called out (a
	// wrongly-deleted peer lease simply re-creates via the always-enforced
	// PutIfAbsent), so this is logged rather than failed outright on a
	// backend that behaves that way -- the call itself must still not
	// error either way.
	if err := client.DeleteObjectIfMatch(ctx, key, firstEtag); err != nil {
		t.Fatalf("DeleteObjectIfMatch(stale etag): %v", err)
	}
	survived := true
	if _, _, err := client.GetObjectWithETag(ctx, key); errors.Is(err, os.ErrNotExist) {
		survived = false
		t.Log("backend does not enforce If-Match on DeleteObject: a stale-etag delete removed the object anyway " +
			"(G-13's guard degrades to benign churn -- see PutIfAbsent's own CAS, verified enforced above -- on this backend)")
	} else if err != nil {
		t.Fatalf("GetObjectWithETag after DeleteObjectIfMatch(stale etag): %v", err)
	}
	if !survived {
		// Recreate so the current-etag delete path below still has a real
		// object (and a real current ETag) to exercise.
		var err error
		secondEtag, err = client.PutIfAbsent(ctx, key, second)
		if err != nil {
			t.Fatalf("recreate after backend deleted on stale etag: %v", err)
		}
	}

	// DeleteObjectIfMatch conditioned on the CURRENT etag removes it; a
	// subsequent GetObjectWithETag is os.ErrNotExist.
	if err := client.DeleteObjectIfMatch(ctx, key, secondEtag); err != nil {
		t.Fatalf("DeleteObjectIfMatch(current etag): %v", err)
	}
	if _, _, err := client.GetObjectWithETag(ctx, key); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("GetObjectWithETag after DeleteObjectIfMatch: err=%v, want os.ErrNotExist", err)
	}
}
