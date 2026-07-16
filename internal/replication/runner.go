// Package replication owns the PostgreSQL logical replication connection:
// startup checks, slot management, the pgoutput streaming loop, and standby
// status reporting. The LSN it reports as flushed always comes from the
// frontier tracker — never from what has merely been received.
package replication

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/stephenc-ori/pg-nats-bridge-go/internal/config"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/frontier"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/metrics"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/publish"
)

// permanentError aborts the reconnect loop: retrying cannot help (e.g. the
// slot is missing and create_slot is false).
type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Runner drives replication with reconnect-and-resume semantics.
type Runner struct {
	cfg       *config.Config
	tracker   *frontier.Tracker
	pub       *publish.Publisher
	m         *metrics.Metrics
	log       *slog.Logger
	streaming atomic.Bool
}

func NewRunner(cfg *config.Config, tracker *frontier.Tracker, pub *publish.Publisher, m *metrics.Metrics, log *slog.Logger) *Runner {
	return &Runner{cfg: cfg, tracker: tracker, pub: pub, m: m, log: log}
}

// Streaming reports whether the replication stream is currently live (feeds
// /readyz).
func (r *Runner) Streaming() bool { return r.streaming.Load() }

// Run streams until ctx is canceled, reconnecting with capped backoff when
// the replication connection drops. Redelivery from the slot after a
// reconnect is expected: semantics are at-least-once and the frontier
// guarantees nothing is skipped.
func (r *Runner) Run(ctx context.Context) error {
	backoff := time.Second
	const maxBackoff = 30 * time.Second
	for {
		started := time.Now()
		err := r.streamOnce(ctx)
		if ctx.Err() != nil || err == nil {
			return nil
		}
		if _, ok := errors.AsType[permanentError](err); ok {
			return err
		}
		if time.Since(started) > time.Minute {
			backoff = time.Second
		}
		r.m.PGReconnects.Inc()
		r.log.Warn("replication stream failed, reconnecting", "error", err, "backoff", backoff)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return nil
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// slotStartLSN ensures the slot exists (creating it only when allowed) and
// returns the LSN to request streaming from.
func (r *Runner) slotStartLSN(ctx context.Context, replConn *pgconn.PgConn) (pglogrepl.LSN, error) {
	pg := r.cfg.Postgres
	adminConn, err := pgx.Connect(ctx, pg.DSN)
	if err != nil {
		return 0, fmt.Errorf("connect for slot check: %w", err)
	}
	defer adminConn.Close(context.Background())

	var plugin string
	var confirmed *string
	err = adminConn.QueryRow(ctx, `
		SELECT plugin, confirmed_flush_lsn::text FROM pg_replication_slots
		WHERE slot_name = $1 AND database = current_database()`, pg.Slot).Scan(&plugin, &confirmed)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if !r.cfg.CreateSlot() {
			return 0, permanentError{fmt.Errorf("replication slot %q does not exist and create_slot is false: create it manually with pg_create_logical_replication_slot('%s', 'pgoutput')", pg.Slot, pg.Slot)}
		}
		res, err := pglogrepl.CreateReplicationSlot(ctx, replConn, pg.Slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{})
		if err != nil {
			return 0, fmt.Errorf("create replication slot %q: %w", pg.Slot, err)
		}
		lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint)
		if err != nil {
			return 0, fmt.Errorf("parse consistent point %q: %w", res.ConsistentPoint, err)
		}
		r.log.Info("replication slot created", "slot", pg.Slot, "consistent_point", res.ConsistentPoint)
		return lsn, nil
	case err != nil:
		return 0, fmt.Errorf("check replication slot %q: %w", pg.Slot, err)
	}
	if plugin != "pgoutput" {
		return 0, permanentError{fmt.Errorf("replication slot %q uses plugin %q, need pgoutput; refusing to touch it (this bridge never drops slots)", pg.Slot, plugin)}
	}
	if confirmed == nil {
		return 0, fmt.Errorf("replication slot %q has no confirmed_flush_lsn", pg.Slot)
	}
	lsn, err := pglogrepl.ParseLSN(*confirmed)
	if err != nil {
		return 0, fmt.Errorf("parse confirmed_flush_lsn %q: %w", *confirmed, err)
	}
	return lsn, nil
}

// streamOnce runs one replication session: connect, resume from the slot,
// stream until error or shutdown. On shutdown it drains outstanding acks and
// sends a final standby status carrying the frontier, so a subsequent start
// (this is what makes running exactly one instance at a time safe: the slot
// itself is exclusive, and all restart state lives in the slot).
func (r *Runner) streamOnce(ctx context.Context) error {
	pg := r.cfg.Postgres

	connCfg, err := pgconn.ParseConfig(pg.DSN)
	if err != nil {
		return permanentError{fmt.Errorf("parse postgres.dsn: %w", err)}
	}
	connCfg.RuntimeParams["replication"] = "database"
	conn, err := pgconn.ConnectConfig(ctx, connCfg)
	if err != nil {
		return fmt.Errorf("connect replication: %w", err)
	}
	defer conn.Close(context.Background())

	startLSN, err := r.slotStartLSN(ctx, conn)
	if err != nil {
		return err
	}

	// The publication name is validated against a strict identifier regex at
	// config load, so splicing it into the plugin args is safe. Protocol
	// version 1 is the common denominator for PostgreSQL 13+; truncate
	// messages are part of v1 (delivery is governed by the publication's
	// publish option), and we request no 'messages'/'streaming' options.
	pluginArgs := []string{
		"proto_version '1'",
		fmt.Sprintf("publication_names '%s'", pg.Publication),
	}
	if err := pglogrepl.StartReplication(ctx, conn, pg.Slot, startLSN, pglogrepl.StartReplicationOptions{PluginArgs: pluginArgs}); err != nil {
		return fmt.Errorf("START_REPLICATION slot %q from %s: %w", pg.Slot, startLSN, err)
	}
	r.log.Info("streaming started", "slot", pg.Slot, "publication", pg.Publication, "start_lsn", startLSN.String())

	// Initialize the frontier to the resume point. The queue is empty here
	// (or holds carried-over unacked events after a PG-side reconnect, in
	// which case this is a no-op and the frontier stays stalled — correct).
	if r.tracker.IdleAdvance(uint64(startLSN)) {
		r.m.FrontierLSN.Set(float64(startLSN))
	}

	r.streaming.Store(true)
	defer r.streaming.Store(false)

	err = r.receiveLoop(ctx, conn)
	if ctx.Err() != nil {
		r.shutdown(conn)
		return nil
	}
	return err
}

// sendStatus reports the frontier — and only the frontier — as the
// written/flushed/applied position. This is the enforcement point of the
// invariant: no LSN above the acked frontier is ever reported to PostgreSQL.
func (r *Runner) sendStatus(conn *pgconn.PgConn) error {
	f := pglogrepl.LSN(r.tracker.Frontier())
	err := pglogrepl.SendStandbyStatusUpdate(context.Background(), conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: f, // flush and apply default to the write position
	})
	if err != nil {
		return fmt.Errorf("send standby status: %w", err)
	}
	r.m.StatusSent(time.Now())
	r.m.FrontierLSN.Set(float64(f))
	r.log.Debug("standby status sent", "frontier", f.String())
	return nil
}

// receiveLoop is the single goroutine that owns the replication connection.
// It alternates between receiving messages (with a deadline so status
// updates go out on time) and publishing events with backpressure.
func (r *Runner) receiveLoop(ctx context.Context, conn *pgconn.PgConn) error {
	interval := r.cfg.StatusInterval.Std()

	// statusTicker is consumed while blocked on a full publish window: the
	// loop keeps answering keepalives with the stalled frontier so the
	// connection stays alive while the slot intentionally retains WAL.
	statusTicker := time.NewTicker(interval)
	defer statusTicker.Stop()
	onTick := func() {
		if err := r.sendStatus(conn); err != nil {
			r.log.Warn("standby status during backpressure failed", "error", err)
		}
	}

	rels := make(relationCache)
	var txn *txnState
	nextStatus := time.Now().Add(interval)

	for ctx.Err() == nil {
		if time.Now().After(nextStatus) {
			if err := r.sendStatus(conn); err != nil {
				return err
			}
			nextStatus = time.Now().Add(interval)
		}

		// Receive with a deadline capped at 1s so shutdown is noticed
		// promptly. The deadline context is deliberately not derived from
		// ctx: a fired deadline is a clean timeout the connection survives,
		// whereas cancellation mid-read can wedge the connection and we
		// still need it for the final status update.
		deadline := nextStatus
		if cap := time.Now().Add(time.Second); deadline.After(cap) {
			deadline = cap
		}
		rctx, cancel := context.WithDeadline(context.Background(), deadline)
		rawMsg, err := conn.ReceiveMessage(rctx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) {
				continue
			}
			return fmt.Errorf("receive replication message: %w", err)
		}

		switch msg := rawMsg.(type) {
		case *pgproto3.CopyData:
			switch msg.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				ka, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
				if err != nil {
					return fmt.Errorf("parse keepalive: %w", err)
				}
				// Idle advancement: with zero pending events the frontier
				// follows wal_end, otherwise the slot would pin WAL forever
				// on a quiet database. With events pending the tracker
				// refuses, keeping the frontier at the acked position.
				if r.tracker.IdleAdvance(uint64(ka.ServerWALEnd)) {
					r.m.FrontierLSN.Set(float64(ka.ServerWALEnd))
				}
				if ka.ReplyRequested {
					if err := r.sendStatus(conn); err != nil {
						return err
					}
					nextStatus = time.Now().Add(interval)
				}

			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
				if err != nil {
					return fmt.Errorf("parse xlog data: %w", err)
				}
				txn, err = r.handleWALData(ctx, xld.WALData, rels, txn, statusTicker.C, onTick)
				if err != nil {
					return err
				}
			}
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("postgres error on replication stream: %s (%s)", msg.Message, msg.Code)
		default:
			// NoticeResponse, ParameterStatus, etc. — ignore.
		}
	}
	return nil
}

// handleWALData parses one pgoutput message and publishes any resulting
// events. It returns the updated transaction state.
func (r *Runner) handleWALData(ctx context.Context, walData []byte, rels relationCache, txn *txnState, waitTick <-chan time.Time, onTick func()) (*txnState, error) {
	logical, err := pglogrepl.Parse(walData)
	if err != nil {
		return txn, fmt.Errorf("parse pgoutput message: %w", err)
	}

	switch m := logical.(type) {
	case *pglogrepl.RelationMessage:
		// Relation messages re-arrive after DDL; the latest always wins.
		rels[m.RelationID] = m
		return txn, nil

	case *pglogrepl.BeginMessage:
		r.tracker.BeginTxn()
		return &txnState{commitLSN: m.FinalLSN, commitTS: m.CommitTime, xid: m.Xid}, nil

	case *pglogrepl.CommitMessage:
		// The transaction boundary enters the tracker queue; the frontier
		// reaches this LSN only once every event before it is acked. We
		// confirm TransactionEndLSN (end of the commit record), not
		// CommitLSN: confirming the start of the commit record makes the
		// server replay the whole transaction on every restart.
		r.tracker.EndTxn(uint64(m.TransactionEndLSN))
		return nil, nil

	case *pglogrepl.InsertMessage, *pglogrepl.UpdateMessage, *pglogrepl.DeleteMessage, *pglogrepl.TruncateMessage:
		if txn == nil {
			return nil, fmt.Errorf("pgoutput %T outside of a transaction", logical)
		}
		events, withoutKey, err := eventsForMessage(logical, rels, txn, r.cfg.EmitTrunc())
		if err != nil {
			return txn, err
		}
		if withoutKey > 0 {
			r.m.EventsWithoutKey.Add(float64(withoutKey))
			r.log.Warn("event published with key=null: relation has no usable key columns",
				"count", withoutKey)
		}
		for _, ev := range events {
			// Track before publish: from this moment the frontier cannot
			// pass this event until JetStream acks it. (The inflight gauge
			// has a single writer — the publisher — to avoid two racing
			// definitions of "in flight".)
			seq := r.tracker.Track()
			if err := r.pub.Publish(ctx, ev, seq, waitTick, onTick); err != nil {
				return txn, fmt.Errorf("publish event: %w", err)
			}
		}
		return txn, nil
	}
	// TypeMessage, OriginMessage, LogicalDecodingMessage — not relevant.
	return txn, nil
}

// shutdown performs the graceful exit: reading has stopped, so drain
// outstanding JetStream acks with a deadline, then send one final standby
// status carrying the (possibly advanced) frontier before closing.
func (r *Runner) shutdown(conn *pgconn.PgConn) {
	timeout := r.cfg.ShutdownTimeout.Std()
	if err := r.pub.Drain(timeout); err != nil {
		// Unacked events stay excluded from the frontier; the slot will
		// redeliver them on next start. At-least-once, nothing lost.
		r.log.Warn("shutdown drain incomplete", "error", err)
	}
	// The final status is best-effort: the frontier was reported on every
	// status tick, so at worst a restart redelivers a little. Bound the
	// socket write so a hung PostgreSQL peer cannot block shutdown forever.
	sent := make(chan error, 1)
	go func() { sent <- r.sendStatus(conn) }()
	select {
	case err := <-sent:
		if err != nil {
			r.log.Warn("final standby status failed", "error", err)
		} else {
			r.log.Info("final standby status sent", "frontier", pglogrepl.LSN(r.tracker.Frontier()).String())
		}
	case <-time.After(5 * time.Second):
		r.log.Warn("final standby status timed out")
	}
}
