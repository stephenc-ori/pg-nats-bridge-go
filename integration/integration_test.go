//go:build integration

// Package integration spins up real PostgreSQL and NATS JetStream containers
// and runs the whole bridge in-process against them.
//
// Run with: go test -race -tags integration -count=1 ./integration/ -timeout 10m
package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	dockercontainer "github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/stephenc-ori/pg-nats-bridge-go/internal/bridge"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/config"
)

type env struct {
	pgDSN   string
	natsURL string
	natsC   testcontainers.Container
}

func startContainers(t *testing.T) env {
	t.Helper()
	ctx := context.Background()

	pgReq := testcontainers.ContainerRequest{
		Image:        "postgres:16-alpine",
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_USER":     "bridge",
			"POSTGRES_PASSWORD": "secret",
			"POSTGRES_DB":       "app",
		},
		Cmd: []string{"postgres", "-c", "wal_level=logical", "-c", "max_replication_slots=8", "-c", "max_wal_senders=8"},
		WaitingFor: wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(2 * time.Minute),
	}
	pg, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: pgReq, Started: true,
	})
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	testcontainers.CleanupContainer(t, pg)

	// NATS gets an explicitly bound host port: a container stop/start (the
	// outage test) must come back on the SAME address, which random port
	// mapping does not guarantee.
	natsHostPort := freeTCPPort(t)
	natsReq := testcontainers.ContainerRequest{
		Image:        "nats:2.11-alpine",
		ExposedPorts: []string{"4222/tcp"},
		Cmd:          []string{"-js"},
		WaitingFor:   wait.ForLog("Server is ready").WithStartupTimeout(time.Minute),
		HostConfigModifier: func(hc *dockercontainer.HostConfig) {
			hc.PortBindings = network.PortMap{
				network.MustParsePort("4222/tcp"): []network.PortBinding{{HostPort: strconv.Itoa(natsHostPort)}},
			}
		},
	}
	nc, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: natsReq, Started: true,
	})
	if err != nil {
		t.Fatalf("start nats: %v", err)
	}
	testcontainers.CleanupContainer(t, nc)

	pgHost, err := pg.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pgPort, err := pg.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatal(err)
	}
	natsHost, err := nc.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	natsPort, err := nc.MappedPort(ctx, "4222/tcp")
	if err != nil {
		t.Fatal(err)
	}

	return env{
		pgDSN:   fmt.Sprintf("postgres://bridge:secret@%s:%s/app", pgHost, pgPort.Port()),
		natsURL: fmt.Sprintf("nats://%s:%s", natsHost, natsPort.Port()),
		natsC:   nc,
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	return port
}

func bridgeConfig(e env, httpAddr string) config.Config {
	cfg := config.Defaults()
	cfg.Postgres.DSN = e.pgDSN
	cfg.Postgres.Publication = "app_events"
	cfg.NATS.URLs = []string{e.natsURL}
	cfg.NATS.CreateStream = true
	cfg.StatusInterval = config.Duration(500 * time.Millisecond)
	cfg.HTTPAddr = httpAddr
	cfg.ShutdownTimeout = config.Duration(5 * time.Second)
	return cfg
}

// runBridge starts the bridge in-process and returns a stop function that
// triggers graceful shutdown and waits for exit.
func runBridge(t *testing.T, cfg config.Config) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	go func() { done <- bridge.Run(ctx, cfg, log) }()

	waitReady(t, cfg.HTTPAddr, done)
	return func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("bridge exited with error: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("bridge did not shut down within 30s")
		}
	}
}

func waitReady(t *testing.T, httpAddr string, done <-chan error) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("bridge exited during startup: %v", err)
		default:
		}
		resp, err := http.Get("http://" + httpAddr + "/readyz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("bridge did not become ready within 30s")
}

type thinEvent struct {
	Op       string             `json:"op"`
	Schema   string             `json:"schema"`
	Table    string             `json:"table"`
	Key      map[string]*string `json:"key"`
	LSN      string             `json:"lsn"`
	CommitTS time.Time          `json:"commit_ts"`
	Xid      uint32             `json:"xid"`
}

// collectEvents reads the whole PGCDC stream and returns events deduplicated
// by Nats-Msg-Id (duplicates are allowed by the delivery contract).
func collectEvents(t *testing.T, natsURL string, want int, timeout time.Duration) []thinEvent {
	t.Helper()
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(timeout)
	for {
		events, err := readAll(js)
		if err == nil && len(events) >= want {
			return events
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out with %d/%d events (err=%v): %+v", len(events), want, err, events)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func readAll(js jetstream.JetStream) ([]thinEvent, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Ephemeral pull consumer reading the stream from the start. (An ordered
	// consumer is unsuitable here: its FetchNoWait resets to the beginning
	// on every call.)
	cons, err := js.CreateOrUpdateConsumer(ctx, "PGCDC", jetstream.ConsumerConfig{
		AckPolicy:         jetstream.AckNonePolicy,
		DeliverPolicy:     jetstream.DeliverAllPolicy,
		InactiveThreshold: time.Minute,
	})
	if err != nil {
		return nil, err
	}
	var events []thinEvent
	seen := map[string]bool{}
	for {
		batch, err := cons.FetchNoWait(100)
		if err != nil {
			return events, err
		}
		n := 0
		for msg := range batch.Messages() {
			n++
			id := msg.Headers().Get("Nats-Msg-Id")
			if id != "" && seen[id] {
				continue
			}
			seen[id] = true
			var ev thinEvent
			if err := json.Unmarshal(msg.Data(), &ev); err != nil {
				return events, fmt.Errorf("bad event payload %q: %w", msg.Data(), err)
			}
			events = append(events, ev)
		}
		if batch.Error() != nil {
			return events, batch.Error()
		}
		if n == 0 {
			return events, nil
		}
	}
}

func mustExec(t *testing.T, conn *pgx.Conn, sql string, args ...any) {
	t.Helper()
	if _, err := conn.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func keyID(ev thinEvent) string {
	if ev.Key == nil || ev.Key["id"] == nil {
		return "<null>"
	}
	return *ev.Key["id"]
}

func TestBridgeEndToEnd(t *testing.T) {
	e := startContainers(t)
	ctx := context.Background()

	conn, err := pgx.Connect(ctx, e.pgDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	mustExec(t, conn, `CREATE TABLE public.orders (id bigint PRIMARY KEY, customer text, total numeric)`)
	mustExec(t, conn, `CREATE PUBLICATION app_events FOR TABLE public.orders`)

	cfg := bridgeConfig(e, freePort(t))
	stop := runBridge(t, cfg)

	// --- Phase 1: exact thin events for insert/update/delete ---
	mustExec(t, conn, `INSERT INTO public.orders VALUES (1, 'alice', 10.00), (2, 'bob', 20.00)`)
	mustExec(t, conn, `UPDATE public.orders SET total = 25.00 WHERE id = 2`)
	mustExec(t, conn, `DELETE FROM public.orders WHERE id = 1`)

	events := collectEvents(t, e.natsURL, 4, 30*time.Second)
	if len(events) != 4 {
		t.Fatalf("got %d events, want exactly 4: %+v", len(events), events)
	}
	type expect struct{ op, id string }
	wants := []expect{{"insert", "1"}, {"insert", "2"}, {"update", "2"}, {"delete", "1"}}
	for i, w := range wants {
		ev := events[i]
		if ev.Op != w.op || keyID(ev) != w.id {
			t.Errorf("event %d = %s id=%s, want %s id=%s", i, ev.Op, keyID(ev), w.op, w.id)
		}
		if ev.Schema != "public" || ev.Table != "orders" {
			t.Errorf("event %d envelope: %+v", i, ev)
		}
		if ev.LSN == "" || ev.Xid == 0 || ev.CommitTS.IsZero() {
			t.Errorf("event %d missing lsn/xid/commit_ts: %+v", i, ev)
		}
		if len(ev.Key) != 1 {
			t.Errorf("event %d key has extra columns: %v", i, ev.Key)
		}
	}
	// Same transaction shares one commit LSN and timestamp.
	if events[0].LSN != events[1].LSN || events[0].Xid != events[1].Xid {
		t.Errorf("multi-row transaction split: %+v vs %+v", events[0], events[1])
	}

	// --- Phase 2: kill the bridge, write while it is down, restart: no loss ---
	stop()
	mustExec(t, conn, `INSERT INTO public.orders VALUES (3, 'carol', 30.00)`)
	mustExec(t, conn, `UPDATE public.orders SET total = 35.00 WHERE id = 3`)
	mustExec(t, conn, `DELETE FROM public.orders WHERE id = 3`)

	cfg2 := bridgeConfig(e, freePort(t))
	stop2 := runBridge(t, cfg2)

	events = collectEvents(t, e.natsURL, 7, 30*time.Second)
	if len(events) != 7 {
		t.Fatalf("after restart got %d deduplicated events, want 7: %+v", len(events), events)
	}
	wants = append(wants, expect{"insert", "3"}, expect{"update", "3"}, expect{"delete", "3"})
	for i, w := range wants {
		if events[i].Op != w.op || keyID(events[i]) != w.id {
			t.Errorf("event %d = %s id=%s, want %s id=%s", i, events[i].Op, keyID(events[i]), w.op, w.id)
		}
	}

	// --- Phase 3: truncate event ---
	mustExec(t, conn, `INSERT INTO public.orders VALUES (9, 'dave', 1.00)`)
	mustExec(t, conn, `TRUNCATE public.orders`)
	events = collectEvents(t, e.natsURL, 9, 30*time.Second)
	last := events[len(events)-1]
	if last.Op != "truncate" || last.Key != nil || last.Table != "orders" {
		t.Fatalf("last event = %+v, want truncate with key=null", last)
	}

	// --- Phase 4: confirmed_flush_lsn advances while the database is idle ---
	// (idle for the publication: WAL still moves via an unpublished table).
	var before string
	err = conn.QueryRow(ctx, `SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = 'pg_nats_bridge'`).Scan(&before)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, conn, `CREATE TABLE public.unpublished (id int)`)
	deadline := time.Now().Add(30 * time.Second)
	advanced := false
	for time.Now().Before(deadline) {
		mustExec(t, conn, `INSERT INTO public.unpublished SELECT generate_series(1, 100)`)
		time.Sleep(time.Second)
		var after string
		var lag float64
		err = conn.QueryRow(ctx, `
			SELECT confirmed_flush_lsn::text,
			       (pg_current_wal_lsn() - confirmed_flush_lsn)::float8
			FROM pg_replication_slots WHERE slot_name = 'pg_nats_bridge'`).Scan(&after, &lag)
		if err != nil {
			t.Fatal(err)
		}
		// Advanced past the pre-idle position and caught up close to the head.
		if after != before && lag < 64*1024 {
			advanced = true
			break
		}
	}
	if !advanced {
		t.Fatal("confirmed_flush_lsn did not advance on an idle (unpublished-only) workload")
	}

	stop2()
}

// TestNATSOutageStallsFrontier exercises the core invariant under failure:
// with NATS down, confirmed_flush_lsn must NOT advance past unpublished
// events (the slot intentionally retains WAL), and once NATS returns every
// event must be delivered.
func TestNATSOutageStallsFrontier(t *testing.T) {
	e := startContainers(t)
	ctx := context.Background()

	conn, err := pgx.Connect(ctx, e.pgDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	mustExec(t, conn, `CREATE TABLE public.orders (id bigint PRIMARY KEY, customer text, total numeric)`)
	mustExec(t, conn, `CREATE PUBLICATION app_events FOR TABLE public.orders`)

	cfg := bridgeConfig(e, freePort(t))
	stop := runBridge(t, cfg)
	defer stop()

	mustExec(t, conn, `INSERT INTO public.orders VALUES (1, 'alice', 10.00)`)
	collectEvents(t, e.natsURL, 1, 30*time.Second)

	// Take NATS down, then commit changes the bridge cannot publish.
	if err := e.natsC.Stop(ctx, nil); err != nil {
		t.Fatalf("stop nats: %v", err)
	}
	mustExec(t, conn, `INSERT INTO public.orders VALUES (2, 'bob', 20.00)`)
	mustExec(t, conn, `INSERT INTO public.orders VALUES (3, 'carol', 30.00)`)
	var walAfterInserts string
	if err := conn.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&walAfterInserts); err != nil {
		t.Fatal(err)
	}

	// Give the bridge several status intervals; the frontier must stay
	// below the WAL position of the unpublishable transactions.
	time.Sleep(3 * time.Second)
	var flushed string
	var stalled bool
	err = conn.QueryRow(ctx, `
		SELECT confirmed_flush_lsn::text, confirmed_flush_lsn < $1::pg_lsn
		FROM pg_replication_slots WHERE slot_name = 'pg_nats_bridge'`, walAfterInserts).Scan(&flushed, &stalled)
	if err != nil {
		t.Fatal(err)
	}
	if !stalled {
		t.Fatalf("confirmed_flush_lsn %s advanced past unacked events (wal after inserts %s)", flushed, walAfterInserts)
	}

	// Bring NATS back (same container, same mapped port): everything must
	// arrive and the frontier must catch up past the outage transactions.
	if err := e.natsC.Start(ctx); err != nil {
		t.Fatalf("restart nats: %v", err)
	}
	events := collectEvents(t, e.natsURL, 3, 60*time.Second)
	ids := map[string]bool{}
	for _, ev := range events {
		if ev.Op == "insert" {
			ids[keyID(ev)] = true
		}
	}
	for _, id := range []string{"1", "2", "3"} {
		if !ids[id] {
			t.Fatalf("insert id=%s lost across the outage; got %+v", id, events)
		}
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var caughtUp bool
		err = conn.QueryRow(ctx, `
			SELECT confirmed_flush_lsn >= $1::pg_lsn
			FROM pg_replication_slots WHERE slot_name = 'pg_nats_bridge'`, walAfterInserts).Scan(&caughtUp)
		if err != nil {
			t.Fatal(err)
		}
		if caughtUp {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("confirmed_flush_lsn did not catch up after NATS recovery")
		}
		time.Sleep(500 * time.Millisecond)
	}
}
