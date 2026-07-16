package replication

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/stephenc-ori/pg-nats-bridge-go/internal/metrics"
	"github.com/stephenc-ori/pg-nats-bridge-go/internal/publish"
)

// Preflight validates the PostgreSQL side before streaming starts, over a
// regular (non-replication) connection:
//
//   - the publication must already exist — this bridge NEVER creates one;
//   - logs the tables the publication covers;
//   - warns loudly about published tables whose replica identity yields no
//     key columns (their update/delete events will carry key=null).
//
// It also reports whether the replication slot exists and, if so, its
// confirmed_flush_lsn.
type PreflightResult struct {
	SlotExists   bool
	ConfirmedLSN string
	// Tables the publication covers, used to verify the JetStream stream's
	// subject space against the real subjects the bridge will publish.
	Tables []publish.Table
}

func Preflight(ctx context.Context, dsn, publication, slot string, log *slog.Logger) (PreflightResult, error) {
	var res PreflightResult
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return res, fmt.Errorf("connect for preflight checks: %w", err)
	}
	defer conn.Close(context.Background())

	var exists bool
	err = conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`, publication).Scan(&exists)
	if err != nil {
		return res, fmt.Errorf("check publication %q: %w", publication, err)
	}
	if !exists {
		return res, fmt.Errorf("publication %q does not exist; create it manually with CREATE PUBLICATION %s FOR TABLE ... (this bridge never creates publications)", publication, publication)
	}

	rows, err := conn.Query(ctx, `SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = $1 ORDER BY 1, 2`, publication)
	if err != nil {
		return res, fmt.Errorf("list tables of publication %q: %w", publication, err)
	}
	var tableNames []string
	for rows.Next() {
		var s, t string
		if err := rows.Scan(&s, &t); err != nil {
			return res, fmt.Errorf("scan publication tables: %w", err)
		}
		res.Tables = append(res.Tables, publish.Table{Schema: s, Name: t})
		tableNames = append(tableNames, s+"."+t)
	}
	if rows.Err() != nil {
		return res, fmt.Errorf("list tables of publication %q: %w", publication, rows.Err())
	}
	log.Info("publication verified", "publication", publication, "tables", tableNames)
	if len(res.Tables) == 0 {
		log.Warn("publication covers no tables", "publication", publication)
	}
	for _, t := range res.Tables {
		if publish.SubjectToken(t.Schema) != t.Schema || publish.SubjectToken(t.Name) != t.Name {
			log.Warn("table name contains characters invalid in a NATS subject token; its subject will be percent-encoded",
				"table", t.Schema+"."+t.Name,
				"subject_tokens", publish.SubjectToken(t.Schema)+"."+publish.SubjectToken(t.Name))
		}
	}

	// Published tables whose replica identity yields no key columns: replica
	// identity NOTHING, DEFAULT without a primary key, or USING INDEX with
	// the index gone.
	rows, err = conn.Query(ctx, `
		SELECT pt.schemaname, pt.tablename, c.relreplident
		FROM pg_publication_tables pt
		JOIN pg_namespace n ON n.nspname = pt.schemaname
		JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename
		WHERE pt.pubname = $1
		  AND (c.relreplident = 'n'
		       OR (c.relreplident = 'd' AND NOT EXISTS (
		             SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary))
		       OR (c.relreplident = 'i' AND NOT EXISTS (
		             SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisreplident)))
		ORDER BY 1, 2`, publication)
	if err != nil {
		return res, fmt.Errorf("check replica identities for publication %q: %w", publication, err)
	}
	for rows.Next() {
		var s, t, ident string
		if err := rows.Scan(&s, &t, &ident); err != nil {
			return res, fmt.Errorf("scan replica identity check: %w", err)
		}
		log.Warn("PUBLISHED TABLE HAS NO USABLE KEY COLUMNS — its update/delete events will carry key=null",
			"table", s+"."+t, "replica_identity", ident,
			"fix", "add a primary key or set REPLICA IDENTITY, or drop the table from the publication")
	}
	if rows.Err() != nil {
		return res, fmt.Errorf("check replica identities: %w", rows.Err())
	}

	var confirmed *string
	err = conn.QueryRow(ctx, `
		SELECT confirmed_flush_lsn::text FROM pg_replication_slots
		WHERE slot_name = $1 AND database = current_database()`, slot).Scan(&confirmed)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		res.SlotExists = false
	case err != nil:
		return res, fmt.Errorf("check replication slot %q: %w", slot, err)
	default:
		res.SlotExists = true
		if confirmed != nil {
			res.ConfirmedLSN = *confirmed
		}
	}
	return res, nil
}

// MonitorSlotLag periodically measures pg_current_wal_lsn() -
// confirmed_flush_lsn for the slot and exports it as a gauge. This is the
// number that pages someone before retained WAL fills the primary's disk. A
// fresh connection per sample keeps the loop trivially resilient.
func MonitorSlotLag(ctx context.Context, dsn, slot string, interval time.Duration, m *metrics.Metrics, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		func() {
			qctx, cancel := context.WithTimeout(ctx, interval)
			defer cancel()
			conn, err := pgx.Connect(qctx, dsn)
			if err != nil {
				log.Warn("slot lag probe: connect failed", "error", err)
				return
			}
			defer conn.Close(context.Background())
			var lag float64
			err = conn.QueryRow(qctx, `
				SELECT (pg_current_wal_lsn() - confirmed_flush_lsn)::float8
				FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&lag)
			if err != nil {
				log.Warn("slot lag probe: query failed", "slot", slot, "error", err)
				return
			}
			m.SlotLagBytes.Set(lag)
		}()
	}
}
