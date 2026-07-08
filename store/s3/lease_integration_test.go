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
// these through the FileStorageClient double (os.O_EXCL), so this is the only
// place the load-bearing S3 semantics are actually proven:
//
//   - PutIfAbsent must be a genuine conditional-create -- If-None-Match: "*"
//     enforced by the backend, and the resulting 412 mapped to lfsb.ELEASE by
//     isPreconditionFailed. If MinIO silently ignored the header (or the error
//     code differed), PutIfAbsent would succeed unconditionally and the lease
//     would admit two writers -- the exact D4/D6 corruption it exists to
//     prevent -- so this assertion is the fix's real backstop.
//   - GetObject round-trips and reports os.ErrNotExist for a missing key.
//   - PutObject overwrites unconditionally (the renew/takeover path).
//   - DeleteObject removes and is idempotent on a missing key (the release path).
func TestStorageClient_LeasePrimitives(t *testing.T) {
	client := newOpenStorageClient(t)
	ctx := context.Background()

	// A root-level key outside the cluster/database/level namespace, mirroring
	// the real singletonLeaseKey. newOpenStorageClient's DeleteAll cleanup
	// operates on the cluster prefix, so remove this explicitly.
	const key = ".lfsb-lease-integration-test"
	_ = client.DeleteObject(ctx, key)
	t.Cleanup(func() { _ = client.DeleteObject(ctx, key) })

	// Missing key: GetObject reports os.ErrNotExist.
	if _, err := client.GetObject(ctx, key); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("GetObject(missing): err=%v, want os.ErrNotExist", err)
	}

	// DeleteObject on a missing key is a no-op (idempotent release).
	if err := client.DeleteObject(ctx, key); err != nil {
		t.Fatalf("DeleteObject(missing): %v", err)
	}

	// PutIfAbsent on a fresh key succeeds and stores the bytes.
	first := []byte(`{"owner_id":"first"}`)
	if err := client.PutIfAbsent(ctx, key, first); err != nil {
		t.Fatalf("PutIfAbsent(fresh): %v", err)
	}
	if got, err := client.GetObject(ctx, key); err != nil {
		t.Fatalf("GetObject after PutIfAbsent: %v", err)
	} else if string(got) != string(first) {
		t.Fatalf("GetObject=%q, want %q", got, first)
	}

	// PutIfAbsent on an EXISTING key must be refused with lfsb.ELEASE -- this
	// is the assertion that proves the backend actually enforces
	// If-None-Match: "*" (a two-writer window otherwise).
	if err := client.PutIfAbsent(ctx, key, []byte(`{"owner_id":"second"}`)); lfsb.ErrorCode(err) != lfsb.ELEASE {
		t.Fatalf("PutIfAbsent(existing): err=%v (code %q), want ELEASE -- backend is NOT enforcing If-None-Match, lease admits two writers", err, lfsb.ErrorCode(err))
	}
	// ...and the refused write left the original contents intact.
	if got, err := client.GetObject(ctx, key); err != nil {
		t.Fatalf("GetObject after refused PutIfAbsent: %v", err)
	} else if string(got) != string(first) {
		t.Fatalf("refused PutIfAbsent clobbered contents: got=%q, want %q", got, first)
	}

	// PutObject overwrites unconditionally (renew/takeover).
	second := []byte(`{"owner_id":"second"}`)
	if err := client.PutObject(ctx, key, second); err != nil {
		t.Fatalf("PutObject(overwrite): %v", err)
	}
	if got, err := client.GetObject(ctx, key); err != nil {
		t.Fatalf("GetObject after PutObject: %v", err)
	} else if string(got) != string(second) {
		t.Fatalf("GetObject=%q, want %q", got, second)
	}

	// DeleteObject removes it; a subsequent GetObject is os.ErrNotExist.
	if err := client.DeleteObject(ctx, key); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	if _, err := client.GetObject(ctx, key); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("GetObject after DeleteObject: err=%v, want os.ErrNotExist", err)
	}
}
