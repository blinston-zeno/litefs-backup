package store_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/stephen/litefs-backup/store"
	"github.com/superfly/ltx"
)

// pageChk pairs a page number with its data so xorChk can compute the
// checksum delta ltx.ChecksumPage would contribute for that page.
type pageChk struct {
	pgno uint32
	data []byte
}

// xorChk computes the checksum that results from removing then adding the
// given pages from/to a running checksum, mirroring insertPages' rolling XOR
// math (page.go). Used so expected checksums in tests are computed at
// runtime instead of hardcoded hex, per the spec.
func xorChk(base ltx.Checksum, remove, add []pageChk) ltx.Checksum {
	c := base
	for _, p := range remove {
		c = ltx.ChecksumFlag | (c ^ ltx.ChecksumPage(p.pgno, p.data))
	}
	for _, p := range add {
		c = ltx.ChecksumFlag | (c ^ ltx.ChecksumPage(p.pgno, p.data))
	}
	return c
}

// mustWriteTx is a thin wrapper around s.WriteTx that fatals on error, to
// keep test tables readable.
func mustWriteTx(tb testing.TB, s *store.Store, cluster, database string, spec *ltx.FileSpec) ltx.Pos {
	tb.Helper()
	pos, err := s.WriteTx(context.Background(), cluster, database, ltxSpecReader(tb, spec), nil)
	if err != nil {
		tb.Fatalf("write tx: %v", err)
	}
	return pos
}

// snapshotSpec runs WriteSnapshotTo into a buffer, decodes the result as a
// FileSpec, and independently verifies it with ltx.Decoder.Verify(). This is
// the primary end-state oracle used throughout the store-engine spec.
func snapshotSpec(tb testing.TB, s *store.Store, cluster, database string, txID ltx.TXID) *ltx.FileSpec {
	tb.Helper()

	var buf bytes.Buffer
	if err := s.WriteSnapshotTo(context.Background(), cluster, database, txID, &buf); err != nil {
		tb.Fatalf("write snapshot to: %v", err)
	}
	data := buf.Bytes()

	if err := ltx.NewDecoder(bytes.NewReader(data)).Verify(); err != nil {
		tb.Fatalf("verify snapshot: %v", err)
	}

	var spec ltx.FileSpec
	if _, err := spec.ReadFrom(bytes.NewReader(data)); err != nil {
		tb.Fatalf("decode snapshot: %v", err)
	}
	return &spec
}

// assertSnapshotPageModel fails the test unless spec's pages exactly match
// model (keyed by pgno).
func assertSnapshotPageModel(tb testing.TB, spec *ltx.FileSpec, model map[uint32][]byte) {
	tb.Helper()

	if got, want := len(spec.Pages), len(model); got != want {
		tb.Fatalf("page count = %d, want %d", got, want)
	}
	for _, p := range spec.Pages {
		want, ok := model[p.Header.Pgno]
		if !ok {
			tb.Fatalf("unexpected pgno %d present in snapshot", p.Header.Pgno)
		}
		if !bytes.Equal(p.Data, want) {
			tb.Fatalf("pgno %d data mismatch:\ngot:  %x\nwant: %x", p.Header.Pgno, p.Data, want)
		}
	}
}

// writeRawLTX encodes an LTX file byte-for-byte WITHOUT ltx.Encoder's
// validation (allows duplicate/out-of-order/beyond-commit pgnos, MinTXID==0)
// while still producing a correct file checksum so Decoder.Close passes.
//
// This bypasses ltx.Encoder.EncodePage's ordering/bounds checks so tests can
// craft malformed-but-checksum-valid LTX files to probe WriteTx's own
// (in)ability to detect such corruption.
func writeRawLTX(tb testing.TB, hdr ltx.Header, pages []ltx.PageSpec, postApply ltx.Checksum) []byte {
	tb.Helper()
	return rawLTXBytes(tb, hdr, pages, postApply)
}

// writeRawLTXChecked is writeRawLTX but additionally self-verifies the
// output with ltx.NewDecoder(...).Verify(). Only valid for well-formed
// inputs -- guards against the raw byte-level recipe drifting from the
// pinned ltx module version's wire format.
func writeRawLTXChecked(tb testing.TB, hdr ltx.Header, pages []ltx.PageSpec, postApply ltx.Checksum) []byte {
	tb.Helper()
	b := rawLTXBytes(tb, hdr, pages, postApply)
	if err := ltx.NewDecoder(bytes.NewReader(b)).Verify(); err != nil {
		tb.Fatalf("writeRawLTXChecked: self-check failed (ltx version drift?): %v", err)
	}
	return b
}

func rawLTXBytes(tb testing.TB, hdr ltx.Header, pages []ltx.PageSpec, postApply ltx.Checksum) []byte {
	tb.Helper()

	hdr.Version = 1 // DO NOT set HeaderFlagCompressLZ4; keeps framing trivial.

	h := ltx.NewHasher() // same crc64-ISO hasher ltx's own encoder/decoder use
	var buf bytes.Buffer

	hb, err := hdr.MarshalBinary()
	if err != nil {
		tb.Fatalf("marshal header: %v", err)
	}
	_, _ = h.Write(hb)
	buf.Write(hb)

	for _, p := range pages {
		phb, err := p.Header.MarshalBinary()
		if err != nil {
			tb.Fatalf("marshal page header: %v", err)
		}
		_, _ = h.Write(phb)
		buf.Write(phb)

		_, _ = h.Write(p.Data)
		buf.Write(p.Data)
	}

	// End-of-pages marker: a zero page header.
	zero := ltx.PageHeader{}
	zb, err := zero.MarshalBinary()
	if err != nil {
		tb.Fatalf("marshal end-of-pages marker: %v", err)
	}
	_, _ = h.Write(zb)
	buf.Write(zb)

	tr := ltx.Trailer{PostApplyChecksum: postApply}
	trb, err := tr.MarshalBinary()
	if err != nil {
		tb.Fatalf("marshal trailer: %v", err)
	}
	_, _ = h.Write(trb[:ltx.TrailerChecksumOffset])
	tr.FileChecksum = ltx.ChecksumFlag | ltx.Checksum(h.Sum64())

	trb, err = tr.MarshalBinary()
	if err != nil {
		tb.Fatalf("remarshal trailer: %v", err)
	}
	buf.Write(trb)

	return buf.Bytes()
}

// TestStoreEngine_RawLTXHelper_MatchesEncoder is a sanity check (not one of
// the spec's enumerated cases) that the byte-level writeRawLTX recipe
// produces output byte-identical to ltx.Encoder for well-formed input. This
// guards against the pinned ltx module's wire format drifting under us.
func TestStoreEngine_RawLTXHelper_MatchesEncoder(t *testing.T) {
	data1 := bytes.Repeat([]byte("1"), 512)
	hdr := ltx.Header{Version: 1, PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 1}
	pages := []ltx.PageSpec{{Header: ltx.PageHeader{Pgno: 1}, Data: data1}}
	postApply := xorChk(0, nil, []pageChk{{1, data1}})

	want := ltxSpecBytes(t, &ltx.FileSpec{
		Header:  hdr,
		Pages:   pages,
		Trailer: ltx.Trailer{PostApplyChecksum: postApply},
	})
	got := writeRawLTXChecked(t, hdr, pages, postApply)

	if !bytes.Equal(got, want) {
		t.Fatalf("writeRawLTX output diverges from ltx.Encoder:\ngot:  %x\nwant: %x", got, want)
	}
}
