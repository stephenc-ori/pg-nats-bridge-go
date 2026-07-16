// Package publish sends thin change events to NATS JetStream with a bounded
// asynchronous in-flight window and reports acknowledgements to the frontier
// tracker.
package publish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/stephenc-ori/pg-nats-bridge-go/internal/config"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/frontier"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/metrics"
)

// Publisher owns the NATS connection and the publish window.
type Publisher struct {
	nc      *nats.Conn
	js      jetstream.JetStream
	tracker *frontier.Tracker
	m       *metrics.Metrics
	log     *slog.Logger

	prefix string
	dedupe bool

	// sem bounds the number of in-flight (published, unacked) events. A held
	// slot is released only when the event is acked or the publisher shuts
	// down. When the window is full the replication loop stops reading WAL —
	// that is the designed backpressure.
	sem chan struct{}
	wg  sync.WaitGroup

	// lifeCtx outlives the caller's context during drain so in-flight
	// retries can still complete; canceled by Close.
	lifeCtx  context.Context
	lifeStop context.CancelFunc
}

// Table identifies one published relation, used to verify the target stream
// actually covers the subjects the bridge will publish to.
type Table struct {
	Schema string
	Name   string
}

// Connect dials NATS, sets up JetStream, and optionally verifies or creates
// the target stream. tables is the list of relations the publication covers
// (from preflight); stream verification checks the real subject of each.
func Connect(ctx context.Context, cfg *config.Config, tables []Table, tracker *frontier.Tracker, m *metrics.Metrics, log *slog.Logger) (*Publisher, error) {
	opts := []nats.Option{
		nats.Name("pg-nats-bridge"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			m.NATSReconnects.Inc()
			log.Info("nats reconnected", "url", nc.ConnectedUrlRedacted())
		}),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				log.Warn("nats disconnected", "error", err)
			}
		}),
	}
	n := cfg.NATS
	if n.Username != "" {
		opts = append(opts, nats.UserInfo(n.Username, n.Password))
	}
	if n.CredsFile != "" {
		opts = append(opts, nats.UserCredentials(n.CredsFile))
	}
	if n.NKeySeedFile != "" {
		o, err := nats.NkeyOptionFromSeed(n.NKeySeedFile)
		if err != nil {
			return nil, fmt.Errorf("load nkey seed: %w", err)
		}
		opts = append(opts, o)
	}
	if n.TLS.CAFile != "" {
		opts = append(opts, nats.RootCAs(n.TLS.CAFile))
	}
	if n.TLS.CertFile != "" {
		opts = append(opts, nats.ClientCert(n.TLS.CertFile, n.TLS.KeyFile))
	}

	nc, err := nats.Connect(strings.Join(n.URLs, ","), opts...)
	if err != nil {
		return nil, fmt.Errorf("connect to nats: %w", err)
	}
	// The async-pending cap must not be smaller than our publish window,
	// otherwise first-attempt publishes stall/fail once the client default
	// (4000) is exceeded and events leave the wire out of order in normal
	// operation. The ack timeout turns a silently lost ack (no disconnect,
	// no 503) into an error the retry path handles — without it a lost ack
	// leaks a window slot and stalls the frontier forever.
	js, err := jetstream.New(nc,
		jetstream.WithPublishAsyncMaxPending(n.PublishWindow),
		jetstream.WithPublishAsyncTimeout(30*time.Second),
	)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("init jetstream: %w", err)
	}

	if err := ensureStream(ctx, js, cfg, tables, log); err != nil {
		nc.Close()
		return nil, err
	}

	lifeCtx, lifeStop := context.WithCancel(context.Background())
	p := &Publisher{
		nc:       nc,
		js:       js,
		tracker:  tracker,
		m:        m,
		log:      log,
		prefix:   n.SubjectPrefix,
		dedupe:   cfg.MsgIDDedupe(),
		sem:      make(chan struct{}, n.PublishWindow),
		lifeCtx:  lifeCtx,
		lifeStop: lifeStop,
	}
	m.InflightLimit.Set(float64(n.PublishWindow))
	log.Info("nats connected", "url", nc.ConnectedUrlRedacted(), "stream", n.Stream, "publish_window", n.PublishWindow)
	return p, nil
}

// ensureStream verifies (default) or creates the target stream.
func ensureStream(ctx context.Context, js jetstream.JetStream, cfg *config.Config, tables []Table, log *slog.Logger) error {
	n := cfg.NATS
	if !cfg.VerifyStream() && !n.CreateStream {
		return nil
	}
	s, err := js.Stream(ctx, n.Stream)
	switch {
	case err == nil:
		subjects := s.CachedInfo().Config.Subjects
		if err := subjectsCover(subjects, n.SubjectPrefix, tables); err != nil {
			return fmt.Errorf("stream %q does not cover the bridge's subjects: %w (stream subjects: %v)",
				n.Stream, err, subjects)
		}
		log.Info("stream verified", "stream", n.Stream, "subjects", subjects)
		return nil
	case errors.Is(err, jetstream.ErrStreamNotFound):
		if !n.CreateStream {
			return fmt.Errorf("stream %q does not exist and create_stream is false: create it manually or set nats.create_stream: true", n.Stream)
		}
		_, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     n.Stream,
			Subjects: []string{n.SubjectPrefix + ".>"},
			Storage:  jetstream.FileStorage,
		})
		if err != nil {
			return fmt.Errorf("create stream %q: %w", n.Stream, err)
		}
		log.Warn("CREATED JETSTREAM STREAM — review its limits and retention for production use",
			"stream", n.Stream, "subjects", n.SubjectPrefix+".>", "storage", "file")
		return nil
	default:
		return fmt.Errorf("look up stream %q: %w", n.Stream, err)
	}
}

// subjectsCover verifies the stream's subject filters against the REAL
// subject of every published table, so a stream scoped like
// "{prefix}.public.*" passes when all published tables live in public, and a
// stream that misses a published table fails fast at startup instead of
// wedging on the first change to it. With no published tables, it falls back
// to a representative subject under the prefix.
func subjectsCover(patterns []string, prefix string, tables []Table) error {
	matches := func(subject string) bool {
		toks := strings.Split(subject, ".")
		for _, p := range patterns {
			if tokensMatch(strings.Split(p, "."), toks) {
				return true
			}
		}
		return false
	}
	if len(tables) == 0 {
		if !matches(prefix + ".someschema.sometable") {
			return fmt.Errorf("no subject filter covers %q", prefix+".>")
		}
		return nil
	}
	for _, t := range tables {
		ev := Event{Schema: t.Schema, Table: t.Name}
		if subj := ev.Subject(prefix); !matches(subj) {
			return fmt.Errorf("no subject filter matches %q (table %s.%s)", subj, t.Schema, t.Name)
		}
	}
	return nil
}

func tokensMatch(pattern, subject []string) bool {
	for i, tok := range pattern {
		if tok == ">" {
			return true
		}
		if i >= len(subject) {
			return false
		}
		if tok != "*" && tok != subject[i] {
			return false
		}
	}
	return len(pattern) == len(subject)
}

// Publish sends one event. It blocks until a window slot is free; while
// waiting it relays waitTick to onTick so the replication loop can keep
// sending standby status updates (with the stalled frontier) and the
// replication connection stays alive during a NATS outage.
//
// The event MUST already be tracked (seq from tracker.Track()): the frontier
// cannot advance past it until the ack arrives, which is the invariant.
func (p *Publisher) Publish(ctx context.Context, ev *Event, seq uint64, waitTick <-chan time.Time, onTick func()) error {
	for {
		select {
		case p.sem <- struct{}{}:
			p.m.Inflight.Set(float64(len(p.sem)))
			p.publishSlotted(ev, seq)
			return nil
		case <-waitTick:
			if onTick != nil {
				onTick()
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// publishSlotted publishes asynchronously and hands ack handling to a
// goroutine. The window slot is held until ack or shutdown.
func (p *Publisher) publishSlotted(ev *Event, seq uint64) {
	payload, err := json.Marshal(ev)
	if err != nil {
		// Cannot happen for this struct; treat as fatal for the event but
		// never wedge the pipeline: without an ack the frontier would stall
		// forever, and an unserializable event was never going anywhere.
		p.log.Error("marshal event", "error", err)
		p.tracker.Ack(seq)
		<-p.sem
		return
	}
	msg := &nats.Msg{Subject: ev.Subject(p.prefix), Data: payload}
	var opts []jetstream.PublishOpt
	if p.dedupe {
		opts = append(opts, jetstream.WithMsgID(ev.MsgID()))
	}

	// The first publish attempt happens HERE, on the replication loop
	// goroutine: async publishes issued in stream order leave on the wire in
	// stream order, so JetStream stores them in order on the happy path.
	// Only the ack wait (and any retries, which may reorder — documented,
	// at-least-once) moves to a goroutine.
	start := time.Now()
	fut, pubErr := p.js.PublishMsgAsync(msg, opts...)

	p.wg.Go(func() {
		defer func() {
			<-p.sem
			p.m.Inflight.Set(float64(len(p.sem)))
		}()
		p.awaitAck(fut, pubErr, msg, opts, ev, seq, start)
	})
}

// awaitAck waits for the JetStream ack of an issued publish, retrying with
// capped exponential backoff until success or shutdown. The frontier tracker
// is only Ack()ed on a real JetStream acknowledgement — never on error, never
// on shutdown — so a failed publish stalls the frontier instead of losing
// the event.
func (p *Publisher) awaitAck(fut jetstream.PubAckFuture, pubErr error, msg *nats.Msg, opts []jetstream.PublishOpt, ev *Event, seq uint64, start time.Time) {
	backoff := 100 * time.Millisecond
	const maxBackoff = 5 * time.Second

	await := func() error {
		if fut == nil {
			return pubErr
		}
		select {
		case <-fut.Ok():
			return nil
		case err := <-fut.Err():
			return err
		case <-p.lifeCtx.Done():
			return p.lifeCtx.Err()
		}
	}

	for {
		err := await()
		if err == nil {
			p.m.AckLatency.Observe(time.Since(start).Seconds())
			p.m.EventsPublished.WithLabelValues(ev.Op, ev.Schema, ev.Table).Inc()
			p.tracker.Ack(seq)
			return
		}
		if p.lifeCtx.Err() != nil {
			// Shutting down: leave the event unacked; the frontier stays put
			// and the slot will redeliver it on the next start.
			return
		}
		p.m.PublishErrors.Inc()
		p.log.Warn("jetstream publish failed, retrying",
			"subject", msg.Subject, "error", err, "backoff", backoff)
		select {
		case <-time.After(backoff):
		case <-p.lifeCtx.Done():
			return
		}
		p.m.PublishRetries.Inc()
		backoff = min(backoff*2, maxBackoff)
		fut, pubErr = p.js.PublishMsgAsync(msg, opts...)
	}
}

// Healthy reports whether the NATS connection is currently up.
func (p *Publisher) Healthy() bool {
	return p.nc != nil && p.nc.Status() == nats.CONNECTED
}

// Drain waits up to timeout for all in-flight publishes to be acknowledged.
// It returns nil if everything drained, or an error describing what is still
// pending (those events remain unacked, the frontier excludes them, and the
// slot redelivers them after restart — at-least-once, nothing lost).
func (p *Publisher) Drain(timeout time.Duration) error {
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("drain timed out with %d events unacked", p.tracker.Pending())
	}
}

// Close aborts any remaining retries and closes the NATS connection.
func (p *Publisher) Close() {
	p.lifeStop()
	p.wg.Wait()
	p.nc.Close()
}
