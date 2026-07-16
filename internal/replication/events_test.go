package replication

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/stephenc-ori/pg-nats-bridge-go/internal/publish"
)

// Fixtures mirror what pglogrepl.Parse produces for a table
//
//	CREATE TABLE public.orders (id bigint PRIMARY KEY, customer text, total numeric);
//
// with REPLICA IDENTITY DEFAULT: only "id" carries the key flag.

const ordersOID = 51234

func ordersRelation() *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{
		RelationID:      ordersOID,
		Namespace:       "public",
		RelationName:    "orders",
		ReplicaIdentity: 'd',
		ColumnNum:       3,
		Columns: []*pglogrepl.RelationMessageColumn{
			{Flags: 1, Name: "id", DataType: 20},
			{Flags: 0, Name: "customer", DataType: 25},
			{Flags: 0, Name: "total", DataType: 1700},
		},
	}
}

func textCol(s string) *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeText, Length: uint32(len(s)), Data: []byte(s)}
}

func nullCol() *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull}
}

func toastCol() *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeToast}
}

func tuple(cols ...*pglogrepl.TupleDataColumn) *pglogrepl.TupleData {
	return &pglogrepl.TupleData{ColumnNum: uint16(len(cols)), Columns: cols}
}

func testTxn() *txnState {
	lsn, _ := pglogrepl.ParseLSN("0/1A2B3C4D")
	return &txnState{
		commitLSN: lsn,
		commitTS:  time.Date(2026, 7, 15, 10, 0, 0, 123456000, time.UTC),
		xid:       7712,
	}
}

func cacheWith(rels ...*pglogrepl.RelationMessage) relationCache {
	c := make(relationCache)
	for _, r := range rels {
		c[r.RelationID] = r
	}
	return c
}

func oneEvent(t *testing.T, msg pglogrepl.Message, rels relationCache, txn *txnState) (*publish.Event, int) {
	t.Helper()
	events, withoutKey, err := eventsForMessage(msg, rels, txn, true)
	if err != nil {
		t.Fatalf("eventsForMessage: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1", len(events))
	}
	return events[0], withoutKey
}

func TestInsertEvent(t *testing.T) {
	txn := testTxn()
	ev, withoutKey := oneEvent(t, &pglogrepl.InsertMessage{
		RelationID: ordersOID,
		Tuple:      tuple(textCol("12345"), textCol("alice"), textCol("9.99")),
	}, cacheWith(ordersRelation()), txn)

	if withoutKey != 0 {
		t.Fatalf("withoutKey = %d", withoutKey)
	}
	if ev.Op != "insert" || ev.Schema != "public" || ev.Table != "orders" {
		t.Fatalf("bad envelope: %+v", ev)
	}
	if ev.Key == nil || ev.Key["id"] == nil || *ev.Key["id"] != "12345" {
		t.Fatalf("key = %v, want id=12345", ev.Key)
	}
	if _, ok := ev.Key["customer"]; ok {
		t.Fatal("non-key column leaked into key map")
	}
	if ev.LSN != "0/1A2B3C4D" || ev.Xid != 7712 {
		t.Fatalf("lsn/xid = %s/%d", ev.LSN, ev.Xid)
	}

	// Wire format check, including RFC3339Nano UTC commit_ts.
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"op":"insert","schema":"public","table":"orders","key":{"id":"12345"},"lsn":"0/1A2B3C4D","commit_ts":"2026-07-15T10:00:00.123456Z","xid":7712}`
	if string(raw) != want {
		t.Fatalf("json:\n got %s\nwant %s", raw, want)
	}
}

func TestUpdateKeyFromNewTuple(t *testing.T) {
	// Key value changed 1 -> 2: pgoutput sends old key tuple 'K' and the new
	// tuple; the event key must come from the NEW tuple.
	ev, withoutKey := oneEvent(t, &pglogrepl.UpdateMessage{
		RelationID:   ordersOID,
		OldTupleType: pglogrepl.UpdateMessageTupleTypeKey,
		OldTuple:     tuple(textCol("1"), nullCol(), nullCol()),
		NewTuple:     tuple(textCol("2"), textCol("bob"), textCol("1.00")),
	}, cacheWith(ordersRelation()), testTxn())

	if withoutKey != 0 {
		t.Fatalf("withoutKey = %d", withoutKey)
	}
	if ev.Op != "update" || *ev.Key["id"] != "2" {
		t.Fatalf("op=%s key=%v, want update with id=2", ev.Op, ev.Key)
	}
}

func TestUpdateUnchangedToastKeyFallsBackToOldTuple(t *testing.T) {
	// A TOASTed replica-identity column that did not change arrives as 'u'
	// in the new tuple; the value must be taken from the old tuple.
	rel := ordersRelation()
	rel.Columns[1].Flags = 1 // pretend (id, customer) form the identity
	ev, withoutKey := oneEvent(t, &pglogrepl.UpdateMessage{
		RelationID:   ordersOID,
		OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
		OldTuple:     tuple(textCol("7"), textCol("bigvalue"), textCol("1.00")),
		NewTuple:     tuple(textCol("7"), toastCol(), textCol("2.00")),
	}, cacheWith(rel), testTxn())

	if withoutKey != 0 {
		t.Fatalf("withoutKey = %d", withoutKey)
	}
	if ev.Key["customer"] == nil || *ev.Key["customer"] != "bigvalue" {
		t.Fatalf("key = %v, want customer=bigvalue from old tuple", ev.Key)
	}
}

func TestUpdateUnchangedToastKeyWithNoOldTupleDegradesToNullKey(t *testing.T) {
	// REPLICA IDENTITY USING INDEX on a TOASTable column, update that does
	// not touch the identity: pgoutput sends NO old tuple and marks the
	// identity column 'u'. A partial key would silently point consumers at
	// the wrong row, so the key degrades to null and is counted.
	rel := ordersRelation()
	rel.Columns[0].Flags = 0
	rel.Columns[1].Flags = 1 // identity = customer (text, TOASTable)
	ev, withoutKey := oneEvent(t, &pglogrepl.UpdateMessage{
		RelationID:   ordersOID,
		OldTupleType: pglogrepl.UpdateMessageTupleTypeNone,
		OldTuple:     nil,
		NewTuple:     tuple(textCol("7"), toastCol(), textCol("2.00")),
	}, cacheWith(rel), testTxn())

	if ev.Key != nil {
		t.Fatalf("key = %v, want nil (unresolvable identity column)", ev.Key)
	}
	if withoutKey != 1 {
		t.Fatalf("withoutKey = %d, want 1", withoutKey)
	}
}

func TestInsertWithoutKeyIsNotCounted(t *testing.T) {
	// Keyless inserts publish key=null but are not error-class events;
	// only updates/deletes need a key to be useful.
	rel := ordersRelation()
	for _, c := range rel.Columns {
		c.Flags = 0
	}
	ev, withoutKey := oneEvent(t, &pglogrepl.InsertMessage{
		RelationID: ordersOID,
		Tuple:      tuple(textCol("1"), textCol("x"), textCol("0")),
	}, cacheWith(rel), testTxn())
	if ev.Key != nil {
		t.Fatalf("key = %v, want nil", ev.Key)
	}
	if withoutKey != 0 {
		t.Fatalf("withoutKey = %d, want 0 for insert", withoutKey)
	}
}

func TestDeleteKeyFromOldTuple(t *testing.T) {
	// REPLICA IDENTITY DEFAULT: delete carries a 'K' tuple holding exactly
	// the primary key (non-key columns are null).
	ev, withoutKey := oneEvent(t, &pglogrepl.DeleteMessage{
		RelationID:   ordersOID,
		OldTupleType: pglogrepl.DeleteMessageTupleTypeKey,
		OldTuple:     tuple(textCol("12345"), nullCol(), nullCol()),
	}, cacheWith(ordersRelation()), testTxn())

	if withoutKey != 0 {
		t.Fatalf("withoutKey = %d", withoutKey)
	}
	if ev.Op != "delete" || *ev.Key["id"] != "12345" {
		t.Fatalf("op=%s key=%v", ev.Op, ev.Key)
	}
}

func TestDeleteWithoutUsableKey(t *testing.T) {
	// No key-flagged columns (e.g. REPLICA IDENTITY NOTHING): key=null,
	// counted, no crash.
	rel := ordersRelation()
	rel.ReplicaIdentity = 'n'
	for _, c := range rel.Columns {
		c.Flags = 0
	}
	ev, withoutKey := oneEvent(t, &pglogrepl.DeleteMessage{
		RelationID: ordersOID,
		OldTuple:   nil,
	}, cacheWith(rel), testTxn())

	if withoutKey != 1 {
		t.Fatalf("withoutKey = %d, want 1", withoutKey)
	}
	if ev.Key != nil {
		t.Fatalf("key = %v, want nil", ev.Key)
	}
	raw, _ := json.Marshal(ev)
	if want := `"key":null`; !strings.Contains(string(raw), want) {
		t.Fatalf("json %s does not contain %s", raw, want)
	}
}

func TestNullKeyColumnValue(t *testing.T) {
	ev, _ := oneEvent(t, &pglogrepl.InsertMessage{
		RelationID: ordersOID,
		Tuple:      tuple(nullCol(), textCol("x"), textCol("0")),
	}, cacheWith(ordersRelation()), testTxn())
	v, ok := ev.Key["id"]
	if !ok || v != nil {
		t.Fatalf("key = %v, want id present and null", ev.Key)
	}
	raw, _ := json.Marshal(ev)
	if want := `"key":{"id":null}`; !strings.Contains(string(raw), want) {
		t.Fatalf("json %s does not contain %s", raw, want)
	}
}

func TestTruncateEvents(t *testing.T) {
	other := &pglogrepl.RelationMessage{
		RelationID: 999, Namespace: "public", RelationName: "items",
		Columns: []*pglogrepl.RelationMessageColumn{{Flags: 1, Name: "id"}},
	}
	txn := testTxn()
	events, withoutKey, err := eventsForMessage(&pglogrepl.TruncateMessage{
		RelationNum: 2,
		RelationIDs: []uint32{ordersOID, 999},
	}, cacheWith(ordersRelation(), other), txn, true)
	if err != nil {
		t.Fatal(err)
	}
	if withoutKey != 0 {
		t.Fatalf("withoutKey = %d (truncate must not count as key error)", withoutKey)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2", len(events))
	}
	for i, ev := range events {
		if ev.Op != "truncate" || ev.Key != nil {
			t.Fatalf("event %d: %+v", i, ev)
		}
		if ev.TxnIndex != i {
			t.Fatalf("event %d: TxnIndex = %d", i, ev.TxnIndex)
		}
	}
	if events[1].Table != "items" {
		t.Fatalf("second truncate table = %s", events[1].Table)
	}
}

func TestTruncateSuppressed(t *testing.T) {
	events, _, err := eventsForMessage(&pglogrepl.TruncateMessage{
		RelationIDs: []uint32{ordersOID},
	}, cacheWith(ordersRelation()), testTxn(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 0 {
		t.Fatalf("emit_truncate=false produced %d events", len(events))
	}
}

func TestUnknownRelationIsError(t *testing.T) {
	_, _, err := eventsForMessage(&pglogrepl.InsertMessage{RelationID: 424242},
		cacheWith(), testTxn(), true)
	if err == nil {
		t.Fatal("expected error for unknown relation OID")
	}
}

func TestRelationCacheLatestWins(t *testing.T) {
	// After DDL a fresh Relation message arrives; key flags must follow it.
	rels := cacheWith(ordersRelation())
	updated := ordersRelation()
	updated.Columns = []*pglogrepl.RelationMessageColumn{
		{Flags: 0, Name: "id", DataType: 20},
		{Flags: 1, Name: "customer", DataType: 25}, // identity moved
		{Flags: 0, Name: "total", DataType: 1700},
	}
	rels[updated.RelationID] = updated

	ev, _ := oneEvent(t, &pglogrepl.InsertMessage{
		RelationID: ordersOID,
		Tuple:      tuple(textCol("1"), textCol("carol"), textCol("5")),
	}, rels, testTxn())
	if _, ok := ev.Key["id"]; ok {
		t.Fatal("stale key flags used after relation refresh")
	}
	if *ev.Key["customer"] != "carol" {
		t.Fatalf("key = %v", ev.Key)
	}
}

func TestMsgIDAndTxnIndex(t *testing.T) {
	txn := testTxn()
	rels := cacheWith(ordersRelation())
	ins := &pglogrepl.InsertMessage{RelationID: ordersOID, Tuple: tuple(textCol("1"), nullCol(), nullCol())}

	ev1, _ := oneEvent(t, ins, rels, txn)
	ev2, _ := oneEvent(t, ins, rels, txn)
	if ev1.TxnIndex != 0 || ev2.TxnIndex != 1 {
		t.Fatalf("txn indexes = %d, %d", ev1.TxnIndex, ev2.TxnIndex)
	}
	if got, want := ev1.MsgID(), "0/1A2B3C4D-public-orders-0"; got != want {
		t.Fatalf("MsgID = %q, want %q", got, want)
	}
	if got, want := ev2.Subject("pgcdc"), "pgcdc.public.orders"; got != want {
		t.Fatalf("Subject = %q, want %q", got, want)
	}
}
