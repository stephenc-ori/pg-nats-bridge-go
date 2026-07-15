package publish

import (
	"fmt"
	"time"
)

// Event is the thin change event published to JetStream. Consumers re-read
// the row from PostgreSQL; the event intentionally carries only the identity
// of what changed.
type Event struct {
	Op     string `json:"op"` // insert | update | delete | truncate
	Schema string `json:"schema"`
	Table  string `json:"table"`
	// Key maps key column names to their text-form values as sent on the
	// wire. nil means no usable key (truncate, or a keyless relation).
	// A nil map value means the column value was SQL NULL.
	Key      map[string]*string `json:"key"`
	LSN      string             `json:"lsn"` // commit LSN of the transaction
	CommitTS time.Time          `json:"commit_ts"`
	Xid      uint32             `json:"xid"`
	// TxnIndex is the index of this change within its transaction. Not
	// serialized; used for the Nats-Msg-Id.
	TxnIndex int `json:"-"`
}

// Subject returns the JetStream subject for the event under prefix.
func (e *Event) Subject(prefix string) string {
	return fmt.Sprintf("%s.%s.%s", prefix, e.Schema, e.Table)
}

// MsgID returns the deduplication ID: {lsn}-{schema}-{table}-{n}. It is
// stable across redelivery of the same WAL, so JetStream's dedupe window
// suppresses duplicates from slot re-reads where possible.
func (e *Event) MsgID() string {
	return fmt.Sprintf("%s-%s-%s-%d", e.LSN, e.Schema, e.Table, e.TxnIndex)
}
