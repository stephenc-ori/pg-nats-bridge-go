// Package frontier tracks the acknowledgement frontier for replicated events.
//
// The single invariant of the whole bridge lives here: the frontier — the LSN
// reported to PostgreSQL as flushed in StandbyStatusUpdate — must never move
// past an event that JetStream has not acknowledged. If it did, a restart
// would resume the slot beyond an unpublished change and lose it.
//
// The tracker models the replication stream as an ordered queue. Every
// published event is Track()ed in stream order; JetStream acks arrive out of
// order via Ack(). A transaction boundary (EndTxn) enqueues a marker carrying
// the commit LSN. The frontier only ever advances when a marker is reached by
// the contiguous acked prefix of the queue — i.e. when every event of that
// transaction and of all earlier transactions has been acked.
package frontier

import "sync"

type item struct {
	seq    uint64
	acked  bool
	marker bool
	lsn    uint64 // commit LSN; markers only
}

// Tracker is safe for concurrent use.
type Tracker struct {
	mu       sync.Mutex
	frontier uint64
	nextSeq  uint64
	queue    []*item
	bySeq    map[uint64]*item
	inTxn    bool
	unacked  int // events (not markers) awaiting ack
}

// New returns a Tracker whose frontier starts at start (typically the slot's
// confirmed_flush_lsn at connect time).
func New(start uint64) *Tracker {
	return &Tracker{frontier: start, nextSeq: 1, bySeq: make(map[uint64]*item)}
}

// BeginTxn marks the start of a transaction. While a transaction is open,
// idle advancement is forbidden: a keepalive's wal_end can lie beyond the
// open transaction's commit record, and flushing it would skip that
// transaction's remaining events on restart.
func (t *Tracker) BeginTxn() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.inTxn = true
}

// Track enqueues one published-but-unacked event and returns its sequence
// token, to be passed to Ack when JetStream acknowledges it.
func (t *Tracker) Track() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	seq := t.nextSeq
	t.nextSeq++
	it := &item{seq: seq}
	t.queue = append(t.queue, it)
	t.bySeq[seq] = it
	t.unacked++
	return seq
}

// Ack marks the event with the given sequence token as acknowledged and
// advances the frontier across any transaction markers that the contiguous
// acked prefix now covers. Unknown or duplicate tokens are ignored.
func (t *Tracker) Ack(seq uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	it, ok := t.bySeq[seq]
	if !ok || it.acked {
		return
	}
	it.acked = true
	t.unacked--
	t.advance()
}

// EndTxn records a transaction boundary at commitLSN and closes the open
// transaction. If everything before it is already acked the frontier
// advances immediately (this is how empty transactions advance the slot).
func (t *Tracker) EndTxn(commitLSN uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.inTxn = false
	t.queue = append(t.queue, &item{marker: true, acked: true, lsn: commitLSN})
	t.advance()
}

// IdleAdvance moves the frontier forward to lsn (a keepalive's wal_end) and
// reports whether it did. It is only legal when nothing is pending: no
// queued events or markers, and no open transaction. Without this, the slot
// would pin WAL forever on an idle database. With anything pending, the
// keepalive must not advance past the frontier — that is the invariant.
func (t *Tracker) IdleAdvance(lsn uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.queue) != 0 || t.inTxn || lsn <= t.frontier {
		return false
	}
	t.frontier = lsn
	return true
}

// Frontier returns the highest LSN safe to report as flushed to PostgreSQL.
func (t *Tracker) Frontier() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.frontier
}

// Pending returns the number of tracked events not yet acknowledged.
func (t *Tracker) Pending() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.unacked
}

// advance pops the contiguous acked prefix of the queue. Only markers move
// the frontier: an acked prefix ending mid-transaction must not advance,
// because flushing that transaction's commit LSN before all of its events
// are acked would drop the unacked ones on restart. Callers hold t.mu.
func (t *Tracker) advance() {
	i := 0
	for ; i < len(t.queue) && t.queue[i].acked; i++ {
		it := t.queue[i]
		if it.marker {
			if it.lsn > t.frontier {
				t.frontier = it.lsn
			}
		} else {
			delete(t.bySeq, it.seq)
		}
	}
	if i > 0 {
		t.queue = append(t.queue[:0], t.queue[i:]...)
	}
}
