package broker

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"qmax/internal/queue"
)

// Snapshots compact the WAL: a snapshot is the full broker state as of a
// particular LSN. On recovery we load the snapshot and replay only WAL
// records with LSN > snapshot.LSN. The file is written to a temp path,
// fsynced, then atomically renamed, so a crash mid-checkpoint leaves the
// previous snapshot intact.

const snapshotFile = "snapshot.db"

var snapshotMagic = []byte("QMAXSNP1")

type snapshotState struct {
	LSN    uint64      `json:"lsn"`
	LastID uint64      `json:"last_id"`
	Queues []snapQueue `json:"queues"`
}

type snapQueue struct {
	Config   queue.Config    `json:"config"`
	Messages []queue.Message `json:"messages"`
	Stats    queue.Stats     `json:"stats"`
}

func loadSnapshot(dir string) (*snapshotState, error) {
	raw, err := os.ReadFile(filepath.Join(dir, snapshotFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	if len(raw) < len(snapshotMagic)+8 || string(raw[:len(snapshotMagic)]) != string(snapshotMagic) {
		return nil, errors.New("snapshot: bad magic")
	}
	rest := raw[len(snapshotMagic):]
	length := binary.LittleEndian.Uint32(rest[0:4])
	crc := binary.LittleEndian.Uint32(rest[4:8])
	if int(length) != len(rest)-8 {
		return nil, fmt.Errorf("snapshot: length mismatch (header %d, actual %d)", length, len(rest)-8)
	}
	payload := rest[8:]
	if crc32.ChecksumIEEE(payload) != crc {
		return nil, errors.New("snapshot: checksum mismatch")
	}
	var st snapshotState
	if err := json.Unmarshal(payload, &st); err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	return &st, nil
}

func saveSnapshot(dir string, st *snapshotState) error {
	payload, err := json.Marshal(st)
	if err != nil {
		return err
	}
	buf := make([]byte, 0, len(snapshotMagic)+8+len(payload))
	buf = append(buf, snapshotMagic...)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
	buf = binary.LittleEndian.AppendUint32(buf, crc32.ChecksumIEEE(payload))
	buf = append(buf, payload...)

	tmp := filepath.Join(dir, snapshotFile+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, snapshotFile)); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
