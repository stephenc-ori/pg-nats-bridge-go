# pg-nats-bridge

A single-binary service that streams PostgreSQL row-level change events to
NATS JetStream using built-in logical replication (`pgoutput`). It emits
**thin events** — operation, table, and row identifier only. Consumers
re-read the row from PostgreSQL themselves.

```
PostgreSQL ── logical replication (pgoutput) ──> pg-nats-bridge ──> JetStream
                     ▲                                             subjects:
        replication slot advances only after            {prefix}.{schema}.{table}
        JetStream has acked every event
```

## Event contract

One JSON message per row change, on subject `{prefix}.{schema}.{table}`
(prefix default `pgcdc`):

```json
{
  "op": "insert",
  "schema": "public",
  "table": "orders",
  "key": { "id": "12345" },
  "lsn": "0/1A2B3C4D",
  "commit_ts": "2026-07-15T10:00:00.123456Z",
  "xid": 7712
}
```

- `op` is `insert`, `update`, `delete`, or `truncate`.
- `key` maps each key column (primary key / replica identity) to its
  **text-form** wire value. No rich type decoding — this is deliberate; the
  key is only for re-reading the row. A SQL NULL key column appears as JSON
  `null`. Update/delete events get `"key": null` (plus a
  `..._events_without_key_total` increment) when no usable key exists: the
  table has no key columns, or a replica-identity column's value was an
  unchanged TOASTed value that PostgreSQL did not send — a partial key would
  point at the wrong row, so the bridge refuses to guess. `truncate` always
  has `"key": null`.
- `lsn` and `commit_ts` are the commit position and timestamp of the
  transaction; `xid` its transaction ID.
- Header `Nats-Msg-Id: {lsn}-{schema}-{table}-{n}` (n = index within the
  transaction) lets JetStream's dedupe window suppress redelivery duplicates.
- Schema/table names containing characters that are invalid in a NATS
  subject token (`.`, `*`, `>`, `%`, whitespace — think quoted identifiers
  like `"order items"`) are percent-encoded **in the subject only**
  (`pgcdc.public.order%20items`); the JSON payload always carries the exact
  names. Preflight logs a warning for every such table.

### Delivery semantics

**At-least-once.** Consumers MUST tolerate duplicates (dedupe by
`Nats-Msg-Id` if needed — JetStream only deduplicates inside its dedupe
window, default 2 minutes) and MUST NOT assume ordering across tables or
subjects. Within a subject, events are in commit order during normal
operation, but retries after NATS failures can reorder; treat the event as a
"row X changed, go look" signal, not as a state carrier. There is no initial
snapshot: the stream starts at slot creation time.

## Required PostgreSQL setup

1. **`wal_level=logical`** in `postgresql.conf` — requires a restart:

   ```
   wal_level = logical
   max_replication_slots = 8   # >= number of slots in use + headroom
   max_wal_senders = 8
   ```

2. **A role with REPLICATION** (plus read access for the bridge's startup
   checks):

   ```sql
   CREATE ROLE bridge WITH LOGIN REPLICATION PASSWORD '...';
   ```

3. **`pg_hba.conf`** must allow both a normal and a replication connection
   for that role:

   ```
   host  app          bridge  10.0.0.0/8  scram-sha-256
   host  replication  bridge  10.0.0.0/8  scram-sha-256
   ```

4. **A publication, created by you.** The bridge verifies it exists and
   *never* creates one:

   ```sql
   CREATE PUBLICATION app_events FOR TABLE public.orders, public.customers;
   ```

   ⚠️ **Do not use `FOR ALL TABLES`.** It silently includes every future
   table, ships changes you never meant to expose, and breaks the moment a
   PK-less table gets traffic. Scope the publication to the exact tables
   consumers need.

   ⚠️ **Do not publish tables without a primary key.** With
   `REPLICA IDENTITY DEFAULT` (the supported configuration) a PK-less table
   yields update/delete events with `"key": null` — useless to consumers.
   The bridge warns about every such table at startup and increments
   `pg_nats_bridge_events_without_key_total` at runtime, but the fix is a
   primary key or dropping the table from the publication.

5. **Bound WAL retention** so a stuck consumer cannot fill the disk:

   ```
   max_slot_wal_keep_size = 10GB   # size to survive your longest tolerated outage
   ```

   When the limit is hit PostgreSQL invalidates the slot instead of dying —
   see the runbook below.

## Running

```
pg-nats-bridge -config config.yaml
```

See [config.yaml](config.yaml) for the annotated example. Every key has a
`PGNB_*` environment override (env wins), e.g. `PGNB_POSTGRES_DSN`,
`PGNB_NATS_URLS` (comma-separated), `PGNB_LOG_LEVEL`. Unknown YAML keys are
rejected at startup. `docker compose up` brings up a full local stack.

On startup the bridge:

1. verifies the publication exists and logs its tables, warning loudly about
   any table whose replica identity yields no key columns;
2. creates the replication slot only if absent and `create_slot: true`
   (never drops slots);
3. verifies the JetStream stream exists and that its subject filters cover
   the real subject of **every published table** (or creates a file-storage
   default covering `{prefix}.>` if `create_stream: true` — dev convenience
   only);
4. starts streaming from the slot's `confirmed_flush_lsn`.

**Single instance.** Run exactly one bridge per slot. The slot itself is
exclusive — a second instance fails to attach and retries in a loop — and
all restart state lives in the slot, so a restart (crash or graceful) simply
resumes from `confirmed_flush_lsn`.

## The correctness contract

The bridge never reports an LSN as flushed to PostgreSQL until every event
at or below it has been acknowledged by JetStream:

- Events are published asynchronously with a bounded in-flight window
  (`publish_window`, default 512). When the window is full, the bridge stops
  reading WAL — backpressure, not buffering.
- The *frontier* — the highest commit LSN with everything before it acked —
  is the only value ever sent in standby status updates (every
  `status_interval`, and immediately when the server requests a reply).
- If NATS is down, publishes retry with capped exponential backoff, the
  frontier stalls, and the bridge keeps answering keepalives so the
  replication connection stays alive while the slot intentionally retains
  WAL. Nothing is skipped, nothing is buffered unboundedly.
- On an idle database the frontier follows keepalive positions (only when
  zero events are pending), so the slot does not pin WAL forever.
- SIGTERM: stop reading, drain outstanding acks (up to `shutdown_timeout`),
  send a final standby status, exit. Unacked events are simply redelivered
  by the slot on next start.

## Observability

HTTP endpoints on `http_addr`:

- `/healthz` — process up.
- `/readyz` — replication streaming **and** NATS connected.
- `/metrics` — Prometheus. Highlights:

| Metric | Meaning |
|---|---|
| `pg_nats_bridge_slot_lag_bytes` | `pg_current_wal_lsn() - confirmed_flush_lsn`. **Alert on this** — it grows before the primary's disk fills. |
| `pg_nats_bridge_events_published_total{op,schema,table}` | Acked events. |
| `pg_nats_bridge_publish_errors_total` / `..._retries_total` | JetStream failures. |
| `pg_nats_bridge_ack_latency_seconds` | Publish→ack histogram. |
| `pg_nats_bridge_frontier_lsn` | Current frontier (decimal LSN). |
| `pg_nats_bridge_inflight` / `..._inflight_limit` | Window occupancy. |
| `pg_nats_bridge_pg_reconnects_total` / `..._nats_reconnects_total` | Reconnects. |
| `pg_nats_bridge_last_status_age_seconds` | Seconds since last standby status. |
| `pg_nats_bridge_events_without_key_total` | key=null update/delete events. |

Logs are structured (`log/slog`), one line per state transition. Row keys
are never logged at info level.

## Runbook: lagging or orphaned slot

Symptom: `pg_nats_bridge_slot_lag_bytes` growing, or on the server:

```sql
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_current_wal_lsn() - confirmed_flush_lsn) AS lag
FROM pg_replication_slots;
```

- **Slot active, lag growing** → the bridge cannot keep up or cannot
  publish. Check `/readyz`, `pg_nats_bridge_publish_errors_total`, and NATS
  health. The frontier is intentionally stalled; fixing NATS drains the
  backlog automatically. If `pg_nats_bridge_inflight` is pinned at the
  limit, the bottleneck is JetStream.
- **Slot inactive, bridge down** → WAL is retained until the bridge
  returns. Restart it; it resumes from `confirmed_flush_lsn`. If it
  crash-loops, its logs name the failing config key or check.
- **Slot orphaned** (bridge decommissioned, slot left behind) → the bridge
  never drops slots; you must:

  ```sql
  SELECT pg_drop_replication_slot('pg_nats_bridge');
  ```

  Dropping the slot discards the consumer's position permanently — a new
  slot starts from "now" and changes in between are never emitted.
- **`wal_status = 'lost'`** — `max_slot_wal_keep_size` was exceeded and the
  slot is invalidated. The bridge cannot resume from it. Drop the slot, let
  the bridge recreate it, and expect a gap: consumers must re-read affected
  tables (the thin-event model makes this a full re-scan of the tables they
  care about, not a replay).

## Development

```
go test ./... -race                                   # unit tests
go test -race -tags integration ./integration/ -timeout 10m   # needs Docker
go build ./cmd/pg-nats-bridge
```

Layout: `internal/frontier` (the pure ack/LSN invariant, fully unit-tested),
`internal/replication` (pgoutput streaming, slot management, preflight
checks), `internal/publish` (JetStream publisher with bounded async window),
`internal/config`, `internal/metrics`, `internal/bridge` (wiring, also used
by the integration tests to run the bridge in-process).

## License

Apache License 2.0 — see [LICENSE](LICENSE).
