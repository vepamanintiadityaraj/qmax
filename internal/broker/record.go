package broker

import (
	"encoding/json"
	"time"

	"qmax/internal/queue"
)

// recordType enumerates the WAL record kinds. Every state mutation of the
// broker is expressed as one of these; recovery is a pure fold over them.
type recordType string

const (
	recCreateQueue recordType = "create_queue"
	recDeleteQueue recordType = "delete_queue"
	recEnqueue     recordType = "enqueue"
	recDequeue     recordType = "dequeue" // increments delivery count on replay
	recAck         recordType = "ack"
	recNack        recordType = "nack"
)

type record struct {
	Type      recordType     `json:"t"`
	Queue     string         `json:"q,omitempty"`
	Config    *queue.Config  `json:"cfg,omitempty"`
	Msg       *queue.Message `json:"m,omitempty"`
	ID        uint64         `json:"id,omitempty"`
	VisibleAt *time.Time     `json:"vis,omitempty"`
}

func encodeRecord(r record) ([]byte, error) {
	return json.Marshal(r)
}

func decodeRecord(data []byte) (record, error) {
	var r record
	err := json.Unmarshal(data, &r)
	return r, err
}
