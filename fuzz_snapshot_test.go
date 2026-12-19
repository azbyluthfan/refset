package refset

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"go/version"
	"hash/crc64"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

// fixedSource serves a fixed snapshot: enough to open a dataset and save a
// real snapshot file from it.
type fixedSource[K comparable, V any] struct {
	name    string
	entries map[K]V
}

func (s *fixedSource[K, V]) Name() string { return s.name }
func (s *fixedSource[K, V]) LoadSnapshot(_ context.Context, add func(K, V)) (uint64, error) {
	for k, v := range s.entries {
		add(k, v)
	}
	return 7, nil
}
func (s *fixedSource[K, V]) Changes(context.Context, uint64) (uint64, []Delta[K, V], error) {
	return 7, nil, nil
}
func (s *fixedSource[K, V]) Watch(context.Context) (<-chan uint64, error) {
	return nil, errors.New("no watch")
}

// savedBody saves a real snapshot file of entries and returns its body: the
// bytes after the magic, checksum and length. Bodies that decode are what
// the snapshot fuzzers start from, so their mutations reach the entry
// decoder instead of stopping at the header checks.
func savedBody[K comparable, V any](tb testing.TB, name string, entries map[K]V) []byte {
	tb.Helper()
	src := &fixedSource[K, V]{name: name, entries: entries}
	d, err := Open[K, V](context.Background(), src, Options{PollInterval: time.Hour})
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	path := filepath.Join(tb.TempDir(), "seed.snap")
	f := &SnapshotFile[K, V]{Source: src, Path: path}
	if err := f.Save(d.Snapshot()); err != nil {
		tb.Fatal(err)
	}
	file, err := os.ReadFile(path)
	if err != nil {
		tb.Fatal(err)
	}
	return file[snapshotPrefixLen:]
}

// writeSnapshot writes body as a snapshot file with a valid checksum and
// length, so it reaches the decoder: CRC-64 detects damage, not tampering.
func writeSnapshot(tb testing.TB, body []byte) string {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "f.snap")
	file := make([]byte, 0, snapshotPrefixLen+len(body))
	file = append(file, snapshotMagic...)
	file = binary.BigEndian.AppendUint64(file, crc64.Checksum(body, crcTable))
	file = binary.BigEndian.AppendUint64(file, uint64(len(body)))
	file = append(file, body...)
	if err := os.WriteFile(path, file, 0o600); err != nil {
		tb.Fatal(err)
	}
	return path
}

// allocatedBy returns the bytes fn allocated on the heap.
func allocatedBy(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// Decoding a snapshot file may allocate at most this much: a fixed amount
// plus a multiple of the file's size for the entries it holds. A length
// field that made the decoder allocate for the length it claims, not the
// bytes present, exceeds it. The fixed amount covers the decoder's state
// and buffers, and gob's preallocation for a map's claimed length, which it
// caps at about 10 MB of map values (internal/saferio): with keys and map
// overhead, 56 MB for a map[string]int. Go before 1.27 has no such cap.
const (
	decodeAllocBase   = 64 << 20
	decodeAllocFactor = 64
)

func checkDecodeAlloc(t *testing.T, bodyLen int, allocated uint64) {
	t.Helper()
	if limit := uint64(decodeAllocBase + decodeAllocFactor*bodyLen); allocated > limit {
		t.Fatalf("decoding a %d-byte body allocated %d bytes, over the limit of %d", bodyLen, allocated, limit)
	}
}

// fuzzRecord has a field of each kind gob decodes with a length: a string, a
// slice, a map and bytes.
type fuzzRecord struct {
	Name  string
	Tags  []string
	Attrs map[string]int
	Blob  []byte
}

// FuzzSnapshotFileDecode feeds arbitrary bodies to the snapshot file reader,
// starting from real saved files. The reader must return an error or valid
// data, never panic, and never allocate far more than the file's size.
func FuzzSnapshotFileDecode(f *testing.F) {
	f.Add([]byte("not gob"))
	f.Add([]byte{0x0c, 0xff, 0x81, 0x03, 0x01, 0x01})
	f.Add(savedBody(f, "fuzz", map[int]int{}))
	f.Add(savedBody(f, "fuzz", map[int]int{1: 1, -2: 1 << 30, 3: 0}))
	f.Fuzz(func(t *testing.T, body []byte) {
		path := writeSnapshot(t, body)
		sf := &SnapshotFile[int, int]{Source: &scripted{}, Path: path}
		checkDecodeAlloc(t, len(body), allocatedBy(func() {
			_, _ = sf.loadCached(context.Background(), func(int, int) {})
		}))
	})
}

// FuzzSnapshotFileDecodeRecords is FuzzSnapshotFileDecode for values with
// strings, slices, maps and bytes, whose lengths come from the file.
func FuzzSnapshotFileDecodeRecords(f *testing.F) {
	f.Add(savedBody(f, "records", map[string]fuzzRecord{}))
	f.Add(savedBody(f, "records", map[string]fuzzRecord{
		"a": {Name: "alpha", Tags: []string{"x", "y"}, Attrs: map[string]int{"n": 1, "m": 2}, Blob: []byte{0, 1, 2}},
		"b": {},
		"c": {Tags: []string{""}, Attrs: map[string]int{}, Blob: bytes.Repeat([]byte{7}, 300)},
	}))
	src := &fixedSource[string, fuzzRecord]{name: "records"}
	f.Fuzz(func(t *testing.T, body []byte) {
		path := writeSnapshot(t, body)
		sf := &SnapshotFile[string, fuzzRecord]{Source: src, Path: path}
		checkDecodeAlloc(t, len(body), allocatedBy(func() {
			_, _ = sf.loadCached(context.Background(), func(string, fuzzRecord) {})
		}))
	})
}

// gobUint encodes u as gob does: one byte below 0x80, otherwise the negated
// byte count followed by the big-endian bytes.
func gobUint(u uint64) []byte {
	if u < 0x80 {
		return []byte{byte(u)}
	}
	b := binary.BigEndian.AppendUint64(nil, u)
	b = bytes.TrimLeft(b, "\x00")
	return append([]byte{byte(-len(b))}, b...)
}

// readGobUint decodes a gob uint at b[i:], returning it and its length.
func readGobUint(b []byte, i int) (uint64, int) {
	if b[i] < 0x80 {
		return uint64(b[i]), 1
	}
	n := int(-int8(b[i]))
	var u uint64
	for _, c := range b[i+1 : i+1+n] {
		u = u<<8 | uint64(c)
	}
	return u, 1 + n
}

// patchLength replaces the one-byte gob length at offset off of body with
// claim, and fixes the length prefix of the gob message holding it, so the
// stream stays well formed and only the length lies.
func patchLength(t *testing.T, body []byte, off int, claim uint64) []byte {
	t.Helper()
	for i := 0; i < len(body); {
		msgLen, n := readGobUint(body, i)
		start, end := i+n, i+n+int(msgLen)
		if off >= start && off < end {
			if body[off] >= 0x80 {
				t.Fatalf("byte at %d is %#x, not a one-byte length", off, body[off])
			}
			repl := gobUint(claim)
			var out []byte
			out = append(out, body[:i]...)
			out = append(out, gobUint(msgLen+uint64(len(repl)-1))...)
			out = append(out, body[start:off]...)
			out = append(out, repl...)
			out = append(out, body[off+1:]...)
			return out
		}
		i = end
	}
	t.Fatalf("offset %d is in no gob message", off)
	return nil
}

// A crafted snapshot file whose string, byte, slice or map length claims far
// more than the file holds must fail to load without allocating for the
// claim. Covers a string, bytes, a slice and a map with non-empty values.
func TestSnapshotFileHostileLengths(t *testing.T) {
	const marker = "MARKER-MARKER"
	cases := []struct {
		name  string
		value fuzzRecord
		back  int // the length byte's distance before the marker
		want  byte
		limit uint64
	}{
		// gob checks string and slice lengths against the bytes present.
		{"string length", fuzzRecord{Name: marker}, 1, byte(len(marker)), 1 << 20},
		{"byte slice length", fuzzRecord{Blob: []byte(marker)}, 1, byte(len(marker)), 1 << 20},
		{"slice count", fuzzRecord{Tags: []string{marker}}, 2, 1, 1 << 20},
		// For a map it preallocates up to its cap (see decodeAllocBase).
		{"map count", fuzzRecord{Attrs: map[string]int{marker: 1}}, 2, 1, decodeAllocBase},
	}
	// Go before 1.27 preallocates a map for the full length claimed, so a
	// crafted file can exhaust memory; docs/security.md says so.
	noMapCap := version.IsValid(runtime.Version()) && version.Compare(runtime.Version(), "go1.27") < 0
	src := &fixedSource[string, fuzzRecord]{name: "records"}
	// A claim that overflows a size computation, and a plausible one (1 GiB)
	// that would be allocated if the decoder trusted it.
	for _, claim := range []uint64{1 << 62, 1 << 30} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s %d", tc.name, claim), func(t *testing.T) {
				if tc.name == "map count" && noMapCap {
					t.Skipf("%s's gob doesn't cap map preallocation", runtime.Version())
				}
				testHostileLength(t, src, marker, tc.value, tc.back, tc.want, claim, tc.limit)
			})
		}
	}
}

func testHostileLength(t *testing.T, src Source[string, fuzzRecord], marker string, value fuzzRecord, back int, want byte, claim, limit uint64) {
	t.Helper()
	body := savedBody(t, "records", map[string]fuzzRecord{"k": value})
	at := bytes.Index(body, []byte(marker))
	if at < back || body[at-back] != want {
		t.Fatalf("encoding changed: no length %d at %d bytes before the marker", want, back)
	}
	hostile := patchLength(t, body, at-back, claim)

	sf := &SnapshotFile[string, fuzzRecord]{Source: src, Path: writeSnapshot(t, hostile)}
	var err error
	n := 0
	allocated := allocatedBy(func() {
		_, err = sf.loadCached(context.Background(), func(string, fuzzRecord) { n++ })
	})
	if err == nil || n != 0 {
		t.Fatalf("loaded %d entries, err %v; want an error and no entries", n, err)
	}
	if allocated > limit {
		t.Fatalf("a %d-byte file claiming length %d allocated %d bytes, over %d", len(hostile), claim, allocated, limit)
	}
	t.Logf("%v; allocated %d bytes", err, allocated)
}
