// pg-nats-bridge streams PostgreSQL logical replication (pgoutput) row
// change events to NATS JetStream as thin events. See README.md.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/stephenc-ori/pg-nats-bridge-go/internal/bridge"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/config"
)

func main() {
	configPath := flag.String("config", "", "path to YAML config file (optional; PGNB_* env vars override)")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pg-nats-bridge: invalid configuration:\n%v\n", err)
		os.Exit(2)
	}

	log := newLogger(cfg.Log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go func() {
		// After the first signal starts the graceful path, restore default
		// signal handling so a second SIGTERM/SIGINT terminates immediately.
		<-ctx.Done()
		stop()
	}()

	if err := bridge.Run(ctx, cfg, log); err != nil {
		log.Error("bridge exited with error", "error", err)
		os.Exit(1)
	}
}

func newLogger(cfg config.Log) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(cfg.Level) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: level}
	var h slog.Handler
	if strings.ToLower(cfg.Format) == "text" {
		h = slog.NewTextHandler(os.Stderr, opts)
	} else {
		h = slog.NewJSONHandler(os.Stderr, opts)
	}
	return slog.New(h)
}
