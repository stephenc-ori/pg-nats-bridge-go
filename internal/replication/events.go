package replication

import (
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/stephenc-ori/pg-nats-bridge-go/internal/publish"
)

// relationCache maps relation OID to the latest Relation message seen on the
// stream. pgoutput re-sends Relation messages after DDL; the newest always
// wins, so key-column flags stay correct across schema changes.
type relationCache map[uint32]*pglogrepl.RelationMessage

// txnState carries per-transaction context from the Begin message: every
// event in the transaction is stamped with the commit LSN and commit
// timestamp, and numbered for the Nats-Msg-Id.
type txnState struct {
	commitLSN pglogrepl.LSN
	commitTS  time.Time
	xid       uint32
	nextIndex int
}

func (t *txnState) stamp(ev *publish.Event) *publish.Event {
	ev.LSN = t.commitLSN.String()
	ev.CommitTS = t.commitTS.UTC()
	ev.Xid = t.xid
	ev.TxnIndex = t.nextIndex
	t.nextIndex++
	return ev
}

// extractKey builds the key map from the relation's key-flagged columns.
// Values are taken from tuple; for unchanged-TOAST columns ('u') fallback
// (the old/key tuple of an update, may be nil) is consulted. Returns
// (nil, false) when the relation has no key-flagged columns at all, OR when
// any key column's value is unavailable (unchanged TOAST with no old tuple):
// a partial key indistinguishable from SQL NULL would silently point
// consumers at the wrong row, so the whole key degrades to null and is
// counted — never crashes, never lies.
func extractKey(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData, fallback *pglogrepl.TupleData) (map[string]*string, bool) {
	key := make(map[string]*string)
	for i, col := range rel.Columns {
		if col.Flags&1 == 0 {
			continue
		}
		v, ok := columnText(tuple, fallback, i)
		if !ok {
			return nil, false
		}
		key[col.Name] = v
	}
	if len(key) == 0 {
		return nil, false
	}
	return key, true
}

// columnText returns the text-form value of column i (nil meaning SQL NULL)
// and whether the value could be resolved at all. This is deliberately the
// raw wire text — no type decoding.
func columnText(tuple *pglogrepl.TupleData, fallback *pglogrepl.TupleData, i int) (*string, bool) {
	v := tupleColumn(tuple, i)
	if v != nil && v.DataType == pglogrepl.TupleDataTypeToast {
		v = tupleColumn(fallback, i)
	}
	if v == nil {
		return nil, false
	}
	switch v.DataType {
	case pglogrepl.TupleDataTypeText, pglogrepl.TupleDataTypeBinary:
		s := string(v.Data)
		return &s, true
	case pglogrepl.TupleDataTypeNull:
		return nil, true
	default: // unchanged TOAST even in the fallback tuple
		return nil, false
	}
}

func tupleColumn(tuple *pglogrepl.TupleData, i int) *pglogrepl.TupleDataColumn {
	if tuple == nil || i >= len(tuple.Columns) {
		return nil
	}
	return tuple.Columns[i]
}

// buildDML constructs the thin event for an insert, update, or delete.
// hasKey=false means the event carries key=null because no usable key
// columns exist (or, for delete, no old/key tuple was sent).
func buildDML(op string, rel *pglogrepl.RelationMessage, tuple, fallback *pglogrepl.TupleData, txn *txnState) (ev *publish.Event, hasKey bool) {
	var key map[string]*string
	if tuple != nil {
		key, hasKey = extractKey(rel, tuple, fallback)
	}
	return txn.stamp(&publish.Event{
		Op:     op,
		Schema: rel.Namespace,
		Table:  rel.RelationName,
		Key:    key,
	}), hasKey
}

// buildTruncate constructs one truncate event per truncated relation.
func buildTruncate(rel *pglogrepl.RelationMessage, txn *txnState) *publish.Event {
	return txn.stamp(&publish.Event{
		Op:     "truncate",
		Schema: rel.Namespace,
		Table:  rel.RelationName,
	})
}

// eventsForMessage translates one parsed pgoutput DML message into events
// using the relation cache. It returns the events plus how many of them
// lack a usable key (for the error-class metric). Unknown relation OIDs are
// an error: pgoutput guarantees a Relation message precedes first use.
func eventsForMessage(msg pglogrepl.Message, rels relationCache, txn *txnState, emitTruncate bool) (events []*publish.Event, withoutKey int, err error) {
	rel := func(id uint32) (*pglogrepl.RelationMessage, error) {
		r, ok := rels[id]
		if !ok {
			return nil, fmt.Errorf("no relation message seen for OID %d", id)
		}
		return r, nil
	}

	switch m := msg.(type) {
	case *pglogrepl.InsertMessage:
		r, err := rel(m.RelationID)
		if err != nil {
			return nil, 0, err
		}
		// A keyless insert still publishes key=null but is not an
		// error-class event: only updates/deletes need a key to be useful.
		ev, _ := buildDML("insert", r, m.Tuple, nil, txn)
		return []*publish.Event{ev}, 0, nil

	case *pglogrepl.UpdateMessage:
		r, err := rel(m.RelationID)
		if err != nil {
			return nil, 0, err
		}
		// Key comes from the new tuple; the old/key tuple (if present) only
		// serves as fallback for unchanged-TOAST key columns.
		ev, hasKey := buildDML("update", r, m.NewTuple, m.OldTuple, txn)
		if !hasKey {
			withoutKey++
		}
		return []*publish.Event{ev}, withoutKey, nil

	case *pglogrepl.DeleteMessage:
		r, err := rel(m.RelationID)
		if err != nil {
			return nil, 0, err
		}
		// With REPLICA IDENTITY DEFAULT the old tuple is the primary key
		// ('K'); with FULL it is the whole row ('O') and all columns are
		// key-flagged. With REPLICA IDENTITY NOTHING there is no tuple at
		// all — key=null.
		ev, hasKey := buildDML("delete", r, m.OldTuple, nil, txn)
		if !hasKey {
			withoutKey++
		}
		return []*publish.Event{ev}, withoutKey, nil

	case *pglogrepl.TruncateMessage:
		if !emitTruncate {
			return nil, 0, nil
		}
		for _, id := range m.RelationIDs {
			r, err := rel(id)
			if err != nil {
				return nil, 0, err
			}
			events = append(events, buildTruncate(r, txn))
		}
		return events, 0, nil
	}
	return nil, 0, nil
}
