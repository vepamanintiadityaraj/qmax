// Package wal implements a segmented, checksummed, append-only write-ahead
// log. It knows nothing about queue semantics: it durably stores opaque
// payloads, each stamped with a monotonically increasing LSN (log sequence
// number).
//
// On-disk frame format (little endian):
//
//	+----------------+----------------+----------------+---------...--+
//	| length  u32    | crc32   u32    | lsn     u64    | payload      |
//	+----------------+----------------+----------------+---------...--+
//
// length is the payload size; crc32 (IEEE) covers lsn+payload. A torn write
// at the tail of a segment (crash mid-append) fails the length/CRC check and
// scanning stops there — a torn record was never acknowledged as durable, so
// dropping it is safe.
//
// Durability uses group commit: concurrent Append calls are batched behind a
// single fsync, so throughput scales with concurrency while every Append
// only returns after its record is on stable storage.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	headerSize = 16
	// MaxRecordSize bounds a single payload; larger lengths in a header are
	// treated as corruption.
	MaxRecordSize = 32 << 20

	segPrefix = "wal-"
	segSuffix = ".log"
)

// Entry is a single durable record read back from the log.
type Entry struct {
	LSN  uint64
	Data []byte
}

type segment struct {
	firstLSN uint64
	path     string
	size     int64
}

func segName(firstLSN uint64) string {
	return fmt.Sprintf("%s%020d%s", segPrefix, firstLSN, segSuffix)
}

func listSegments(dir string) ([]segment, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var segs []segment
	for _, e := range ents {
		name := e.Name()
		if e.IsDir() || !strings.HasPrefix(name, segPrefix) || !strings.HasSuffix(name, segSuffix) {
			continue
		}
		numStr := strings.TrimSuffix(strings.TrimPrefix(name, segPrefix), segSuffix)
		first, err := strconv.ParseUint(numStr, 10, 64)
		if err != nil {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return nil, err
		}
		segs = append(segs, segment{firstLSN: first, path: filepath.Join(dir, name), size: info.Size()})
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].firstLSN < segs[j].firstLSN })
	return segs, nil
}

// Scan reads every intact record from every segment in dir, in LSN order.
// It returns the entries and the highest LSN seen. Corrupt or torn tails are
// skipped (see package doc for why that is safe).
func Scan(dir string) ([]Entry, uint64, error) {
	segs, err := listSegments(dir)
	if err != nil {
		return nil, 0, err
	}
	var entries []Entry
	var last uint64
	for _, s := range segs {
		f, err := os.Open(s.path)
		if err != nil {
			return nil, 0, err
		}
		br := bufio.NewReaderSize(f, 1<<20)
		for {
			var hdr [headerSize]byte
			if _, err := io.ReadFull(br, hdr[:]); err != nil {
				break
			}
			length := binary.LittleEndian.Uint32(hdr[0:4])
			crc := binary.LittleEndian.Uint32(hdr[4:8])
			lsn := binary.LittleEndian.Uint64(hdr[8:16])
			if length > MaxRecordSize {
				break
			}
			data := make([]byte, length)
			if _, err := io.ReadFull(br, data); err != nil {
				break
			}
			h := crc32.NewIEEE()
			h.Write(hdr[8:16])
			h.Write(data)
			if h.Sum32() != crc {
				break
			}
			if lsn <= last {
				break
			}
			last = lsn
			entries = append(entries, Entry{LSN: lsn, Data: data})
		}
		f.Close()
	}
	return entries, last, nil
}

// Options tunes a WAL.
type Options struct {
	// SegmentMaxBytes is the rotation threshold (default 8 MiB).
	SegmentMaxBytes int64
	// NoFsync relaxes durability: records are flushed to the OS on every
	// append (surviving a process crash) but fsynced only on segment
	// rotation and close (so an OS crash / power loss can lose the tail).
	// Default false: every append is fsynced before it is acknowledged.
	NoFsync bool
}

// WAL is an open, appendable log. Safe for concurrent use.
type WAL struct {
	dir     string
	segMax  int64
	noFsync bool

	mu      sync.Mutex
	f       *os.File
	bw      *bufio.Writer
	segs    []segment // all live segments; last one is the active segment
	nextLSN uint64
	curSize int64
	pending []chan error
	closed  bool
	failed  error // sticky: set on fsync/rotation failure; poisons the WAL

	syncReq chan struct{}
	done    chan struct{}
	wg      sync.WaitGroup
}

// Open creates a WAL that appends starting at nextLSN. Existing segments in
// dir are tracked (for size accounting and later cleanup) but never written
// to again; a fresh segment is always started.
func Open(dir string, nextLSN uint64, opts Options) (*WAL, error) {
	segMax := opts.SegmentMaxBytes
	if segMax <= 0 {
		segMax = 8 << 20
	}
	if nextLSN == 0 {
		nextLSN = 1
	}
	segs, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	w := &WAL{
		dir:     dir,
		segMax:  segMax,
		noFsync: opts.NoFsync,
		segs:    segs,
		nextLSN: nextLSN,
		syncReq: make(chan struct{}, 1),
		done:    make(chan struct{}),
	}
	if err := w.openSegmentLocked(nextLSN); err != nil {
		return nil, err
	}
	w.wg.Add(1)
	go w.syncLoop()
	return w, nil
}

func (w *WAL) openSegmentLocked(firstLSN uint64) error {
	path := filepath.Join(w.dir, segName(firstLSN))
	// O_TRUNC: a file with this name can only pre-exist if a crash left a
	// segment whose records were never durably acknowledged (Scan would have
	// advanced nextLSN past them otherwise), so discarding it is safe.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if err := syncDir(w.dir); err != nil {
		f.Close()
		return err
	}
	w.f = f
	w.bw = bufio.NewWriterSize(f, 1<<20)
	w.curSize = 0
	// Drop a stale entry for the same path (crash-reopen case) before adding.
	for i, s := range w.segs {
		if s.path == path {
			w.segs = append(w.segs[:i], w.segs[i+1:]...)
			break
		}
	}
	w.segs = append(w.segs, segment{firstLSN: firstLSN, path: path})
	return nil
}

// Append durably writes one record and returns its LSN. It blocks until the
// record has been fsynced (possibly as part of a batch with other appends).
func (w *WAL) Append(data []byte) (uint64, error) {
	if len(data) > MaxRecordSize {
		return 0, fmt.Errorf("record of %d bytes exceeds max %d", len(data), MaxRecordSize)
	}
	ch := make(chan error, 1)

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return 0, errors.New("wal is closed")
	}
	if w.failed != nil {
		err := w.failed
		w.mu.Unlock()
		return 0, err
	}
	lsn := w.nextLSN
	w.nextLSN++
	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(data)))
	binary.LittleEndian.PutUint64(hdr[8:16], lsn)
	h := crc32.NewIEEE()
	h.Write(hdr[8:16])
	h.Write(data)
	binary.LittleEndian.PutUint32(hdr[4:8], h.Sum32())
	if _, err := w.bw.Write(hdr[:]); err != nil {
		w.mu.Unlock()
		return 0, err
	}
	if _, err := w.bw.Write(data); err != nil {
		w.mu.Unlock()
		return 0, err
	}
	n := int64(headerSize + len(data))
	w.curSize += n
	w.segs[len(w.segs)-1].size += n
	w.pending = append(w.pending, ch)
	w.mu.Unlock()

	select {
	case w.syncReq <- struct{}{}:
	default:
	}
	return lsn, <-ch
}

// syncLoop is the group-commit heart of the WAL. It takes the batch of
// records buffered since the last fsync and makes them durable with a single
// fsync, issued OUTSIDE the mutex — so new appends keep accumulating into
// the next batch while the disk works. Throughput therefore scales with
// producer concurrency even though every Append individually blocks until
// its record is on stable storage.
//
// Segment rotation also lives here: only this goroutine ever fsyncs or
// closes segment files, so an unlocked Sync can never race with a Close.
func (w *WAL) syncLoop() {
	defer w.wg.Done()
	for {
		select {
		case <-w.done:
			return
		case <-w.syncReq:
		}
		w.mu.Lock()
		if w.closed || len(w.pending) == 0 {
			w.mu.Unlock()
			continue
		}
		p := w.pending
		w.pending = nil
		err := w.bw.Flush()
		f := w.f
		if err == nil && w.curSize >= w.segMax {
			// Rotate: sync and retire the full segment while still holding
			// the lock. This stalls appends briefly but happens only once
			// per segment.
			if err = f.Sync(); err == nil {
				if cerr := f.Close(); cerr != nil {
					err = cerr
				} else if oerr := w.openSegmentLocked(w.nextLSN); oerr != nil {
					w.failed = oerr
				}
			}
			w.mu.Unlock()
		} else {
			w.mu.Unlock()
			if err == nil && !w.noFsync {
				err = f.Sync()
			}
		}
		if err != nil {
			// A failed flush/fsync poisons the log permanently: after a
			// failed fsync the kernel may have dropped the dirty pages, so a
			// later "successful" fsync would not cover this data (the
			// PostgreSQL "fsyncgate" lesson). Refuse all further appends.
			w.setFailed(err)
		}
		for _, ch := range p {
			ch <- err
		}
	}
}

func (w *WAL) setFailed(err error) {
	w.mu.Lock()
	if w.failed == nil {
		w.failed = err
	}
	w.mu.Unlock()
}

// LastLSN returns the LSN of the most recently appended record.
func (w *WAL) LastLSN() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.nextLSN - 1
}

// TotalSize returns the combined size of all live segments.
func (w *WAL) TotalSize() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	var n int64
	for _, s := range w.segs {
		n += s.size
	}
	return n
}

// DeleteUpTo removes segments whose records are all covered by a snapshot at
// snapLSN. The active segment is never removed.
func (w *WAL) DeleteUpTo(snapLSN uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	kept := w.segs[:0]
	for i, s := range w.segs {
		// Segment i is fully covered iff the next segment starts at or below
		// snapLSN+1 (every record in i then has LSN <= snapLSN).
		if i+1 < len(w.segs) && w.segs[i+1].firstLSN <= snapLSN+1 {
			if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			continue
		}
		kept = append(kept, s)
	}
	w.segs = kept
	return syncDir(w.dir)
}

// Close flushes, fsyncs and closes the log. Pending appends are released.
func (w *WAL) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.mu.Unlock()

	// Stop the syncer before touching the file so no unlocked fsync can
	// race with the final close.
	close(w.done)
	w.wg.Wait()

	w.mu.Lock()
	defer w.mu.Unlock()
	err := w.bw.Flush()
	if err == nil {
		err = w.f.Sync()
	}
	for _, ch := range w.pending {
		ch <- err
	}
	w.pending = nil
	cerr := w.f.Close()
	if err != nil {
		return err
	}
	return cerr
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
