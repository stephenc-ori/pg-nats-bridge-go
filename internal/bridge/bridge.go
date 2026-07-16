// Package bridge wires config, metrics, frontier, publisher, and replication
// into a runnable service. It exists so the integration tests can run the
// whole bridge in-process; cmd/pg-nats-bridge is a thin shell around Run.
package bridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/stephenc-ori/pg-nats-bridge-go/internal/config"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/frontier"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/metrics"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/publish"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/replication"
)

// Run starts the bridge and blocks until ctx is canceled or a fatal error
// occurs. On cancellation it shuts down gracefully: stop reading WAL, drain
// outstanding JetStream acks, send a final standby status, close.
func Run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	m := metrics.New()

	pre, err := replication.Preflight(ctx, cfg.Postgres.DSN, cfg.Postgres.Publication, cfg.Postgres.Slot, log)
	if err != nil {
		return err
	}
	if pre.SlotExists {
		log.Info("replication slot found", "slot", cfg.Postgres.Slot, "confirmed_flush_lsn", pre.ConfirmedLSN)
	} else if !cfg.CreateSlot() {
		return fmt.Errorf("replication slot %q does not exist and create_slot is false", cfg.Postgres.Slot)
	}

	// The tracker starts at 0; the runner initializes it to the slot's
	// resume LSN once streaming starts.
	tracker := frontier.New(0)

	pub, err := publish.Connect(ctx, &cfg, pre.Tables, tracker, m, log)
	if err != nil {
		return err
	}
	defer pub.Close()

	runner := replication.NewRunner(&cfg, tracker, pub, m, log)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if runner.Streaming() && pub.Healthy() {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Error(w, fmt.Sprintf("streaming=%v nats=%v", runner.Streaming(), pub.Healthy()), http.StatusServiceUnavailable)
	})
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on http_addr %q: %w", cfg.HTTPAddr, err)
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	httpErr := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			httpErr <- err
		}
	}()
	log.Info("http listening", "addr", ln.Addr().String())

	lagCtx, lagStop := context.WithCancel(ctx)
	defer lagStop()
	lagDone := make(chan struct{})
	go func() {
		defer close(lagDone)
		replication.MonitorSlotLag(lagCtx, cfg.Postgres.DSN, cfg.Postgres.Slot, 15*time.Second, m, log)
	}()

	runErr := make(chan error, 1)
	go func() { runErr <- runner.Run(ctx) }()

	select {
	case err = <-runErr:
	case err = <-httpErr:
		err = fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
		// Graceful path: the runner notices cancellation itself, drains the
		// publisher, and sends the final standby status before returning.
		err = <-runErr
	}

	lagStop()
	<-lagDone
	shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if serr := srv.Shutdown(shCtx); serr != nil {
		log.Warn("http shutdown", "error", serr)
	}
	log.Info("shutdown complete", "frontier_pending_events", tracker.Pending())
	return err
}
