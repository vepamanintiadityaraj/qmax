package wal

import (
	"fmt"
	"os"
	"sync"
	"testing"
)

func TestAppendScanRoundtrip(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, 1, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 100; i++ {
		lsn, err := w.Append([]byte(fmt.Sprintf("record-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		if lsn != uint64(i) {
			t.Fatalf("lsn = %d, want %d", lsn, i)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	entries, last, err := Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if last != 100 || len(entries) != 100 {
		t.Fatalf("got %d entries, last=%d; want 100/100", len(entries), last)
	}
	for i, e := range entries {
		want := fmt.Sprintf("record-%d", i+1)
		if string(e.Data) != want {
			t.Fatalf("entry %d: got %q, want %q", i, e.Data, want)
		}
	}
}

func TestConcurrentAppends(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, 1, Options{})
	if err != nil {
		t.Fatal(err)
	}
	const goroutines, per = 16, 50
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if _, err := w.Append([]byte(fmt.Sprintf("g%d-%d", g, i))); err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	entries, last, err := Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != goroutines*per || last != goroutines*per {
		t.Fatalf("got %d entries, last=%d", len(entries), last)
	}
}

// A torn write at the tail (simulated crash mid-append) must not lose the
// records before it.
func TestTornTailIsIgnored(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, 1, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, err := w.Append([]byte("good")); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	segs, err := listSegments(dir)
	if err != nil || len(segs) == 0 {
		t.Fatalf("segments: %v %v", segs, err)
	}
	f, err := os.OpenFile(segs[len(segs)-1].path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Half a header: looks like the start of a record but is truncated.
	if _, err := f.Write([]byte{0x10, 0x00, 0x00, 0x00, 0xde, 0xad}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	entries, last, err := Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 10 || last != 10 {
		t.Fatalf("torn tail corrupted scan: %d entries, last=%d", len(entries), last)
	}
}

// A bit flip in a record's payload must be detected by the CRC.
func TestCorruptionDetected(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, 1, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := w.Append([]byte("payload-payload")); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	segs, _ := listSegments(dir)
	path := segs[len(segs)-1].path
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside the third record's payload.
	frame := headerSize + len("payload-payload")
	raw[2*frame+headerSize+3] ^= 0xFF
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	entries, last, err := Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Records 1-2 survive; scanning stops at the corrupt record.
	if len(entries) != 2 || last != 2 {
		t.Fatalf("got %d entries, last=%d; want scan to stop at corruption", len(entries), last)
	}
}

func TestRotationAndDeleteUpTo(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, 1, Options{SegmentMaxBytes: 256}) // tiny segments to force rotation
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 100)
	for i := 0; i < 20; i++ {
		if _, err := w.Append(payload); err != nil {
			t.Fatal(err)
		}
	}
	segs, _ := listSegments(dir)
	if len(segs) < 3 {
		t.Fatalf("expected rotation to create multiple segments, got %d", len(segs))
	}

	// Snapshot at LSN 10: only segments fully covered may be deleted, and
	// every record > 10 must survive.
	if err := w.DeleteUpTo(10); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	entries, last, err := Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if last != 20 {
		t.Fatalf("last=%d, want 20", last)
	}
	seen := map[uint64]bool{}
	for _, e := range entries {
		seen[e.LSN] = true
	}
	for lsn := uint64(11); lsn <= 20; lsn++ {
		if !seen[lsn] {
			t.Fatalf("record %d was deleted but is newer than the snapshot", lsn)
		}
	}
}

func TestOpenAfterCrashReusesDirCleanly(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, 1, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := w.Append([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate crash: no Close. Reopen based on what Scan reports.
	_, last, err := Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	w2, err := Open(dir, last+1, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w2.Append([]byte("y")); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	entries, last2, err := Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if last2 != 4 || len(entries) != 4 {
		t.Fatalf("got %d entries, last=%d; want 4/4", len(entries), last2)
	}
}
