package frontier

import (
	"sync"
	"testing"
)

func TestEmptyTransactionAdvances(t *testing.T) {
	tr := New(100)
	tr.BeginTxn()
	tr.EndTxn(200)
	if got := tr.Frontier(); got != 200 {
		t.Fatalf("frontier = %d, want 200", got)
	}
}

func TestInOrderAcks(t *testing.T) {
	tr := New(0)
	tr.BeginTxn()
	a := tr.Track()
	b := tr.Track()
	tr.EndTxn(500)

	if got := tr.Frontier(); got != 0 {
		t.Fatalf("frontier advanced before acks: %d", got)
	}
	tr.Ack(a)
	if got := tr.Frontier(); got != 0 {
		t.Fatalf("frontier advanced mid-transaction: %d", got)
	}
	tr.Ack(b)
	if got := tr.Frontier(); got != 500 {
		t.Fatalf("frontier = %d, want 500", got)
	}
	if got := tr.Pending(); got != 0 {
		t.Fatalf("pending = %d, want 0", got)
	}
}

func TestOutOfOrderAcks(t *testing.T) {
	tr := New(0)
	tr.BeginTxn()
	a := tr.Track()
	b := tr.Track()
	tr.EndTxn(300)
	tr.BeginTxn()
	c := tr.Track()
	tr.EndTxn(400)

	// Ack the later transaction first: frontier must not move.
	tr.Ack(c)
	if got := tr.Frontier(); got != 0 {
		t.Fatalf("frontier advanced past unacked earlier events: %d", got)
	}
	tr.Ack(b)
	if got := tr.Frontier(); got != 0 {
		t.Fatalf("frontier advanced with first event unacked: %d", got)
	}
	// Acking the first event completes both transactions at once.
	tr.Ack(a)
	if got := tr.Frontier(); got != 400 {
		t.Fatalf("frontier = %d, want 400", got)
	}
}

func TestStallHoldsFrontier(t *testing.T) {
	tr := New(1000)
	tr.BeginTxn()
	a := tr.Track()
	b := tr.Track()
	tr.EndTxn(2000)
	tr.Ack(b) // a stays unacked — simulated stuck publish

	if got := tr.Frontier(); got != 1000 {
		t.Fatalf("frontier = %d, want stalled at 1000", got)
	}
	// Keepalives during the stall must not advance either.
	if tr.IdleAdvance(9000) {
		t.Fatal("IdleAdvance succeeded with pending events")
	}
	if got := tr.Frontier(); got != 1000 {
		t.Fatalf("frontier = %d after keepalive, want 1000", got)
	}
	tr.Ack(a)
	if got := tr.Frontier(); got != 2000 {
		t.Fatalf("frontier = %d after recovery, want 2000", got)
	}
}

func TestIdleAdvance(t *testing.T) {
	tr := New(100)
	if !tr.IdleAdvance(150) {
		t.Fatal("IdleAdvance refused with empty queue")
	}
	if got := tr.Frontier(); got != 150 {
		t.Fatalf("frontier = %d, want 150", got)
	}
	// Never backwards.
	if tr.IdleAdvance(120) {
		t.Fatal("IdleAdvance moved backwards")
	}
	if got := tr.Frontier(); got != 150 {
		t.Fatalf("frontier = %d, want 150", got)
	}
}

func TestIdleAdvanceBlockedByOpenTxn(t *testing.T) {
	tr := New(100)
	tr.BeginTxn()
	// Even with no tracked events yet, an open transaction blocks idle
	// advancement: the keepalive wal_end may lie beyond this transaction's
	// commit record.
	if tr.IdleAdvance(500) {
		t.Fatal("IdleAdvance succeeded inside open transaction")
	}
	tr.EndTxn(200)
	if !tr.IdleAdvance(500) {
		t.Fatal("IdleAdvance refused after transaction closed")
	}
}

func TestIdleAdvanceBlockedMidTxnWithAckedEvents(t *testing.T) {
	tr := New(100)
	tr.BeginTxn()
	a := tr.Track()
	tr.Ack(a) // event acked but txn still open, queue drained of events
	if tr.IdleAdvance(500) {
		t.Fatal("IdleAdvance succeeded mid-transaction")
	}
}

func TestDuplicateAndUnknownAcks(t *testing.T) {
	tr := New(0)
	tr.BeginTxn()
	a := tr.Track()
	tr.EndTxn(100)
	tr.Ack(a)
	tr.Ack(a)     // duplicate
	tr.Ack(99999) // unknown
	if got := tr.Frontier(); got != 100 {
		t.Fatalf("frontier = %d, want 100", got)
	}
	if got := tr.Pending(); got != 0 {
		t.Fatalf("pending = %d, want 0", got)
	}
}

func TestFrontierNeverExceedsAckedPrefix(t *testing.T) {
	// Many interleaved transactions, acked in reverse: frontier must stay at
	// the initial value until the very first event is acked.
	tr := New(0)
	var seqs []uint64
	for i := range 10 {
		tr.BeginTxn()
		seqs = append(seqs, tr.Track(), tr.Track())
		tr.EndTxn(uint64((i + 1) * 100))
	}
	for i := len(seqs) - 1; i > 0; i-- {
		tr.Ack(seqs[i])
		if got := tr.Frontier(); got != 0 {
			t.Fatalf("frontier = %d with seqs[0] unacked", got)
		}
	}
	tr.Ack(seqs[0])
	if got := tr.Frontier(); got != 1000 {
		t.Fatalf("frontier = %d, want 1000", got)
	}
}

func TestConcurrentAcks(t *testing.T) {
	tr := New(0)
	var seqs []uint64
	for i := range 100 {
		tr.BeginTxn()
		for range 10 {
			seqs = append(seqs, tr.Track())
		}
		tr.EndTxn(uint64((i + 1) * 10))
	}
	var wg sync.WaitGroup
	for _, s := range seqs {
		wg.Go(func() { tr.Ack(s) })
	}
	wg.Wait()
	if got := tr.Frontier(); got != 1000 {
		t.Fatalf("frontier = %d, want 1000", got)
	}
	if got := tr.Pending(); got != 0 {
		t.Fatalf("pending = %d, want 0", got)
	}
}
