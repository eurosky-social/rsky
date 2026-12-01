`wintermute`: AT Protocol indexer for bsky app-view
========================================

Wintermute is a monolithic indexer that subscribes to AT Protocol relays, processes the firehose, backfills historical data, and writes to a PostgreSQL database compatible with the bsky app-view dataplane.

Wintermute combines three logical components (ingester, backfiller, indexer) into a single binary for simplified deployment. It uses segmented append-only logs on local disk for its internal queues, avoiding external dependencies like Redis or an embedded database.

Features and design decisions:

- full-network indexing: processes all repos on the AT Protocol network
- automatic backfill: fetches historical data from PDSs via `com.atproto.sync.listRepos`
- label subscription: connects to labeler services to index labels
- parallel processing: independent queues for live events, backfill, and labels
- durable queues: log-backed on-disk queues survive restarts
- dataplane compatible: writes to PostgreSQL schema expected by bsky app-view
- Prometheus metrics: exposes `/metrics` endpoint for monitoring
- graceful shutdown: drains in-flight work on SIGTERM/SIGINT

This tool is designed for operating a bsky app-view that needs to index the entire AT Protocol network (40M+ users, 15B+ records).

## Architecture

```
                    AT Protocol Relay
       (Firehose WebSocket + listRepos + Labels endpoint)
                            |
           +----------------+----------------+
           |                |                |
           v                v                v
    +-----------+    +-----------+    +-----------+
    | Firehose  |    | listRepos |    |  Labels   |
    +-----------+    +-----------+    +-----------+
           |                |                |
           |                v                |
           |         +-------------+         |
           |         |repo_backfill|         |
           |         |   (queue log)|         |
           |         +------+------+         |
           |                |                |
           |                v                |
           |         +-----------+           |
           |         | Backfiller|           |
           |         +-----------+           |
           |                |                |
           |                v                |
           |        +--------------+         |
           |        |firehose_     |         |
           |        |backfill(log) |         |
           |        +------+-------+         |
           |               |                 |
           |    +----------+                 |
           |    |                            |
           v    v                            v
    +------------------+            +------------------+
    | Inline Indexing  |            | Inline Indexing  |
    | (firehose+backfill)          |    (labels)      |
    +--------+---------+            +--------+---------+
             |                               |
             v                               v
            +---------------------------+
            |        PostgreSQL         |
            |   (bsky dataplane schema) |
            +---------------------------+
```

**Data flow:**
- **Firehose (live)**: Events are parsed and indexed inline (directly to PostgreSQL, no queue)
- **Labels (live)**: Events are parsed and indexed inline (directly to PostgreSQL, no queue)
- **Backfill**: DIDs queued to `repo_backfill`, backfiller fetches CARs, records queued to `firehose_backfill`, then indexed

## Quick Start

```bash
# Build wintermute
cargo build --release --package rsky-wintermute

# Run wintermute (requires PostgreSQL with bsky schema)
RELAY_HOSTS=bsky.network \
DATABASE_URL=postgresql://user:pass@localhost:5432/bsky \
RUST_LOG=info \
./target/release/wintermute
```

## Configuration

### Required Environment Variables

| Variable | Description                                                                                                     |
|----------|-----------------------------------------------------------------------------------------------------------------|
| `RELAY_HOSTS` | Comma-separated relay hosts (e.g., `bsky.network` or `relay1.us-east.bsky.network,relay1.us-west.bsky.network`); a host written with `ws://` is reached without TLS |
| `DATABASE_URL` | PostgreSQL connection string                                                                                    |

### Optional Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `LABELER_HOSTS` | (empty) | Comma-separated labeler hosts for label subscription |
| `METRICS_PORT` | `9090` | Port for Prometheus metrics endpoint |
| `PLC_URL` | `https://plc.directory` | PLC directory used to resolve DID documents |
| `RUST_LOG` | (none) | Log level (`error`, `warn`, `info`, `debug`, `trace`) |
| `INDEXER_WORKERS` | `16` | Concurrent index workers per queue |
| `INDEXER_BATCH_SIZE` | `1000` | Records per batch (test only) |
| `BACKFILLER_WORKERS` | `32` | Concurrent repo fetch workers |
| `BACKFILLER_BATCH_SIZE` | `1000` | Repos to dequeue per batch |
| `BACKFILLER_OUTPUT_HIGH_WATER_MARK` | `100000` | Max records in firehose_backfill before backpressure |
| `BACKFILLER_TIMEOUT_SECS` | `120` | Timeout for fetching repo CAR from PDS |
| `INLINE_CONCURRENCY` | `100` | Concurrent inline indexing tasks for firehose events |
| `DB_POOL_SIZE` | `20` | Connections per pool (4 pools: firehose, labels, indexer, backfiller) |
| `DB_CONN_MAX_AGE_SECS` | `21600` | Retire pooled indexer connections after this age (up to 10% earlier, jittered); their `_bulk_*` temp tables otherwise pin XID wraparound. `0` disables |
| `HANDLE_RESOLUTION_BATCH_SIZE` | `500` | Actors the handle sweep selects per top-up of its queue |
| `HANDLE_RESOLUTION_CONCURRENCY` | `50` | Concurrent handle resolutions within a batch |
| `HANDLE_STALE_VALID_SHARE` | `50` | Percent of each handle-resolution batch reserved for re-verifying stale non-NULL handles (0-100) |
| `FETCH_ALLOW_PRIVATE` | (unset) | Let repository and status fetches reach private or plain-http hosts (local development only); otherwise only public https hosts are reachable |
| `RECORD_SKIP_BOILERPLATE` | `false` | Write likes, reposts, follows and blocks to their typed tables only, not to `record`. The appview must rebuild those records from the typed tables (`getLikeRecords` and the others synthesized) and keep their takedowns there. `fill_repo_gaps`, `reindex_did` and `car_loader` read both, so they work with either setting. Deletes of these four reach their typed tables whatever the setting, unless `record` holds a newer copy, so turning it off again is safe |
| `RECONCILE_PDS_URL` | (none) | The PDS `reindex_did` reads frontiers and exports from, as a fixed address |
| `RECONCILE_PDS_ADMIN_PASSWORD` | (none) | Admin password for the frontier read on that PDS |

## Utilities

### queue_backfill

Manually queue DIDs for backfill from various sources:

```bash
# Queue DIDs from a CSV file
./target/release/queue_backfill csv --file dids.csv

# Queue all repos from a specific PDS
./target/release/queue_backfill pds --host blacksky.app

# Queue specific DIDs
./target/release/queue_backfill dids --did did:plc:abc123 --did did:plc:def456

# Show queue status
./target/release/queue_backfill status
```

### reverify_handles

Re-verifies the handles of specific actors now, bypassing the sweep's
cooldowns and queue order: each DID goes through the same DID document ->
handle -> bidirectional check as the sweep, and the actor row is updated
(or the failure recorded). Use it for a reported stale handle instead of
nudging the account's PDS, which writes a PLC operation per DID.

```bash
# one DID per line; blank lines and # comments are ignored; `-` (default) reads stdin
DATABASE_URL=... reverify_handles dids.txt --concurrency 20
```

Prints `did<TAB>verified|unverified|error: ...` per DID and a summary on stderr.

### firehose_catchup

Replays ranges of relay sequence numbers straight into the indexer, to fill
gaps the live subscription missed. It leaves the live cursor and the queues
alone and every write is rev-guarded, so it can run beside the live instance.

```bash
# START:END are both exclusive: the last seq received before the gap and the
# first one received after it. Sequence numbers must be --relay-host's own.
DATABASE_URL=... firehose_catchup --relay-host relay.example \
  --range 34100000:34160000 --range 34300000:34310000
```

A gap can also be given by time, for a relay that numbers its events
differently from the one the gap was seen on:

```bash
# SINCE/UNTIL in RFC 3339; the cursors are found by probing --relay-host.
# Each window is widened by --window-padding-secs (default 300) on both sides.
DATABASE_URL=... firehose_catchup --relay-host bsky.network \
  --window 2026-10-05T15:45:00Z/2026-10-05T15:55:00Z
```

`--resolve-only` prints the `--range` of each window and exits without
touching the database.

Replayed records are stamped with the time of their event, not the time of
the replay. Commits are indexed, account events are applied (guarded by their time), and
identity and sync events re-resolve the actor's current handle. A dropped
connection resumes from the last event received. The exit status is non-zero
when a write failed or a range was not fully replayed; a range that starts
before the relay's replay window fails unless `--allow-partial` is passed, and a
range the relay delivers nothing for counts as not replayed.

### repair_missing_posts

Fetches and indexes posts the appview is missing although other posts
reference them: the reply parents, reply roots and quoted posts of the posts
sorted in a window that are not in `post`. Clients show such a post as
deleted. Each one is read from its author's PDS with
`com.atproto.sync.getRecord`, so this works for gaps older than any relay's
replay window, but it only finds posts something else references.

```bash
# --window is on the referencing posts' sortAt; it is scanned in
# --chunk-minutes (default 10) slices. --dry-run fetches without indexing.
DATABASE_URL=... repair_missing_posts --dry-run \
  --window 2026-10-02T14:00:00Z/2026-10-03T02:00:00Z
```

Prints `uri<TAB>outcome<TAB>detail` per post on stdout: `repaired` (or
`would-repair`), `deleted` when the PDS proves the record absent,
`unavailable` for a deactivated or taken-down repository, `unresolvable`,
`fetch-failed` or `write-failed`. A summary goes to stderr, and the exit status
is non-zero only when an indexing write failed. Repaired posts are stamped
with their `createdAt` (capped at now) as `indexedAt`.

### fill_repo_gaps

Fills gaps in accounts' indexed history: posts, likes, follows and reposts
the AppView missed while it was down or behind. For each account it reads
the whole repository with `com.atproto.sync.getRepo` and compares it with
what the AppView holds, by URI and CID: `record`, plus the typed tables of
likes, reposts, follows and blocks (with `RECORD_SKIP_BOILERPLATE` they are
only there). It then indexes only the records that are missing or held in an
older version, so a complete account costs a download and a few indexed
queries, and no writes.

The typed tables keep one like (repost, follow, block) per subject. A second
one of the same subject is a `duplicate`: counted, not written. A like with a
`record` row but none in its table counts as missing, so a run puts it back.
Deletes run before writes: when an unlike and a like again of the same post
were both missed, the old like goes first and the new one then fits.

Each written record is stamped with its own `createdAt` (capped at now) as
`indexedAt`. Its notifications then carry the old time: they are listed in
the past, not as new. The AppView's push bridge doesn't push them only if it
has `BSKY_NOTIFICATION_PUSH_MAX_AGE_MINUTES`, so check that before you run
this.

Records `record` holds that the repository no longer has are deletes the
AppView missed (`extra`). With `--delete-extra` they are removed through the
indexer, as a live delete would remove them. Only records indexed from the
downloaded revision or an older one count: a record written after the
download, or one without a revision, stays (`kept`), and the indexer checks
the revision again when it deletes. A record held only in its typed table has
no revision: it counts only if it was indexed more than a minute before the
download started. Don't run two fills over the same account at once. When an
account's deletes are more than 100 and more than `--max-delete-percent`
(default 25) of its repository,
they are refused (`deletes_refused` = 1): that looks more like a broken
download than missed deletes. Review those accounts and run them again with
a higher limit if the deletes are real.

```bash
# Run with the service's environment (PLC_URL). Dry run first.
DATABASE_URL=... PLC_URL=https://plc.example \
  fill_repo_gaps --pds https://pds.example --dry-run [--delete-extra] [--limit N] [--concurrency 4]
DATABASE_URL=... fill_repo_gaps --did did:plc:... [--dids-file dids.txt] [--delete-extra]
```

Prints `did, in_repo, missing, changed, extra, kept, duplicate, written,
deleted, failed, car_bytes, deletes_refused, error` per account on stdout,
tab-separated. A
summary with the missing and the extra records by collection goes to
stderr. `--max-car-mb` (default 512) skips larger repositories.

To read from a full-network mirror such as Hubble instead of each account's
PDS:

- `--repo-host URL` fetches every repository from that host. No DID is
  resolved then.
- `--pds URL` lists the accounts of any host that serves
  `com.atproto.sync.listRepos`, and `--committed-since YYYY-MM-DD` keeps
  only those whose latest commit is on or after that day. An account with no
  commit since a gap began has nothing missing from it.
- `--max-rps N` spaces the requests to those hosts evenly. A 429 or 5xx
  answer is tried again after its `Retry-After`, or after a doubling pause,
  up to 5 tries.
- `--list-only` prints the accounts it would read, one per line, and stops.
  With `--limit` the listing stops as soon as it has that many.

```bash
# The accounts with a commit since 20 June, as a file to run in chunks.
DATABASE_URL=... fill_repo_gaps --pds https://hubble.microcosm.blue \
  --committed-since 2026-06-20 --max-rps 20 --list-only > accounts.txt
DATABASE_URL=... fill_repo_gaps --dids-file accounts.txt \
  --repo-host https://hubble.microcosm.blue --max-rps 20 --delete-extra --dry-run
```

### reindex_did

Reconciles one actor's downstream state against its repository under a
fence, or verifies that a recovery commit was acknowledged:

```bash
DATABASE_URL=... RECONCILE_PDS_URL=https://pds.example RECONCILE_PDS_ADMIN_PASSWORD=... \
  reindex_did --did did:plc:... --reconcile [--dry-run] [--reset-to-repo] [--break-glass]
reindex_did --did did:plc:... --verify-recovery <commit cid>
```

The report is JSON. Exit code 1 means the run was refused and nothing
changed: the PDS reported an incomplete history (`--break-glass` proceeds
but records an obligation that never converges), the export did not match
the frontier's current commit after three attempts, or the downstream
state holds records newer than the repository (`--reset-to-repo` deletes
or overwrites them). See Reconciliation under Operations.

### recheck_deactivated

Clears `upstreamStatus = 'deactivated'` for actors whose account is active.
These are mostly accounts that moved to another PDS. The old PDS
deactivates the account about a second after the move, before wintermute
can see the move. The live ingester asks the PDS again two minutes after
each deactivation; this tool repairs rows left from before that recheck.

It walks `actor` in primary-key pages (`upstreamStatus` has no index). It
first asks the relay with `com.atproto.sync.getRepoStatus` and asks the
account's PDS only when the relay reports the account active, so the
accounts deactivated on Bluesky's PDSes cost no requests there. A row is
cleared only if it hasn't changed since it was read. Its `accountEventAt`
stays, so a replay of the old deactivation changes nothing.

```bash
# Run with the service's environment (PLC_URL, RELAY_HOSTS). Dry run first.
DATABASE_URL=... RELAY_HOSTS=relay.example PLC_URL=https://plc.example \
  recheck_deactivated --dry-run [--limit N] [--concurrency 8]
```

Logs each `cleared` (or `would clear`) DID and a summary of the counts.

### rewrite_table

Rewrites a big table into another tablespace while wintermute keeps writing
to it. For `record` it drops the exact duplicates of likes, reposts, follows
and blocks that their own tables already hold: rows with the standard JSON
shape, no takedown or tags, and an own-table row with the same URI and the
same CID, looked up in the same snapshot as the row (the indexer updates
`record` in place but never the own tables, so an updated record stays).
Every other row stays. A dropped row's `via` is saved into `record_rw_via` (to be
moved into the own tables later), and the row itself goes into a zstd CSV
archive that loads back with `COPY ... (FORMAT csv)`. Other tables keyed by
one text column can be moved as they are (`--mode keep-all`, optionally
with a new `--fillfactor`).

Triggers log every change to the table from `prepare` on; the copy skips
logged keys and the catch-up applies them, so no write is lost. A rewrite
of the table during the copy (VACUUM FULL, CLUSTER, `pg_repack`) stops it,
and swap and drop-old refuse unless the archive accounts for every dropped
row. After the swap, triggers keep the original table (`<table>_old`) in
sync, so `swap-back` takes seconds and loses nothing; `drop-old` needs
`--confirm` and refuses during the safety window. The module docs
(`src/rewrite/mod.rs`) explain each stage.

```bash
# As the postgres role, with search_path=bsky in the URL. Read-only first:
rewrite_table dry-run --every 100
rewrite_table prepare --tablespace appview_32k
rewrite_table copy --archive-dir /path/to/archive --workers 4 --stop-file /var/tmp/rewrite.stop
rewrite_table build-indexes
rewrite_table freeze
rewrite_table catch-up
rewrite_table verify --sample-ranges 20
rewrite_table swap
rewrite_table status
```

## Queues

Wintermute uses segmented append-only logs (`src/queue_log.rs`) for durable queues:

| Queue | Purpose |
|-------|---------|
| `repo_backfill` | DIDs awaiting full repo fetch |
| `firehose_backfill` | Records extracted from backfilled repos |

**Inline processing (no queue):**
- **Firehose live events**: Parsed and indexed directly to PostgreSQL with concurrent tasks
- **Label live events**: Parsed and indexed directly to PostgreSQL with concurrent tasks

**Cursor state:** Stored in PostgreSQL `sub_state` table, with a local `cursors.cbor` fallback

Backfill uses semaphore-controlled concurrency with backpressure. Live events are never blocked by backfill processing.

## Indexed Record Types

Wintermute indexes all standard bsky record types:

- `app.bsky.feed.post` - Posts
- `app.bsky.feed.like` - Likes
- `app.bsky.feed.repost` - Reposts
- `app.bsky.graph.follow` - Follows
- `app.bsky.graph.block` - Blocks
- `app.bsky.actor.profile` - Profiles
- `app.bsky.feed.generator` - Feed generators
- `app.bsky.graph.list` - Lists
- `app.bsky.graph.listitem` - List items
- `app.bsky.graph.listblock` - List blocks
- `app.bsky.graph.starterpack` - Starter packs
- `app.bsky.labeler.service` - Labeler services
- `app.bsky.feed.threadgate` - Thread gates
- `app.bsky.feed.postgate` - Post gates
- `app.bsky.verification.proof` - Verification proofs
- `chat.bsky.actor.declaration` - Chat declarations
- `app.bsky.notification.declaration` - Notification declarations
- `app.bsky.actor.status` - Actor status
- `community.lexicon.calendar.event` - Calendar events (needs `community.lexicon.calendar.` in `RECORD_COLLECTION_ALLOWLIST` when the allowlist is set)
- `community.lexicon.calendar.rsvp` - Calendar RSVPs; one row per actor and event, the latest write wins

All records are also stored in the generic `record` table with full JSON.

## Metrics

Prometheus metrics are exposed at `http://localhost:9090/metrics`:

- `ingester_firehose_events_total` - Events received by stream type
- `ingester_firehose_live_length` - Current firehose_live queue size
- `ingester_firehose_backfill_length` - Current firehose_backfill queue size
- `ingester_label_live_length` - Current label_live queue size
- `ingester_websocket_connections` - Active WebSocket connections
- `ingester_errors_total` - Ingestion errors by type
- `indexer_records_processed_total` - Total records processed
- `indexer_records_failed_total` - Failed record indexing
- `indexer_stale_writes_skipped_total` - Skipped stale writes (older rev)
- `indexer_post_events_total` - Posts indexed
- `indexer_like_events_total` - Likes indexed
- `indexer_follow_events_total` - Follows indexed
- `indexer_repost_events_total` - Reposts indexed
- `indexer_block_events_total` - Blocks indexed
- `indexer_profile_events_total` - Profiles indexed
- `backfiller_repos_processed_total` - Repos backfilled
- `backfiller_repos_failed_total` - Failed repo backfills
- `backfiller_records_extracted_total` - Records extracted from repos

## Operations

### Cursor Management

Firehose and label cursors are stored in the PostgreSQL `sub_state` table. On restart, wintermute resumes from the last saved cursor position. Cursors are saved every 20 events.

### Backpressure

The backfiller implements backpressure via `BACKFILLER_OUTPUT_HIGH_WATER_MARK`. When the `firehose_backfill` queue exceeds this threshold, the backfiller pauses repo fetching until the indexer drains the queue. Live events are never affected by backpressure.

### Handle Resolution

Handles are resolved asynchronously after initial indexing. Each batch
reserves `HANDLE_STALE_VALID_SHARE` percent of its slots for handles due for
re-verification (valid handles every 24 hours, oldest first, so handles
imported by `plc_import` but never verified, stamped
`1970-01-01T00:00:01Z`, go first). The rest goes to actors with NULL handles
in `handleResolveTries` buckets: a never-tried actor is resolved immediately,
and each failure doubles the wait (1h, 2h, 4h ... capped at 7 days), so DIDs
that never resolve cannot hold up the queue.

Only a definitive answer changes a stored handle: NXDOMAIN or no `_atproto`
record together with a well-known 404/410 (or a response that is not a DID)
clears it. A transient failure (resolver timeout, well-known 429 or 5xx,
unreachable host) only records a try, so an upstream rate limit or outage
cannot erase handles in bulk. Each resolution holds a database connection only
around its reads and writes, so throughput scales with
`HANDLE_RESOLUTION_CONCURRENCY`; point `PLC_URL` at a nearby PLC mirror to keep
the DID-document lookups fast.

The sweep keeps `HANDLE_RESOLUTION_CONCURRENCY` resolutions in flight and tops
its queue up as slots free, so a slow lookup (DNS or HTTP timeout) holds one
slot, not a whole batch. Progress is logged every 30s as
`handle resolution: <resolved>/<finished> resolved in <n>s (<rate>/s; ...)`.

The sweep needs the partial indexes in
`migrations/add_actor_handle_sweep_indexes.sql` (built `CONCURRENTLY`; apply
with plain `psql -f`, not in a transaction). Without them each batch selection
scans past every epoch-stamped NULL row.

### Graceful Shutdown

On SIGTERM or SIGINT, wintermute:
1. Stops accepting new events
2. Drains all in-flight work
3. Saves cursor positions
4. Exits cleanly

### Reconciliation

Every writer takes a shared per-actor advisory lock (`hashtext(did)`) and
reads the actor's fence, boundary, and generation from the `wintermute`
schema before it writes; `reindex_did` takes the exclusive lock, so a
writer cannot check "no fence", pause, and commit after the fence is
installed. Work for a fenced actor is deferred and retried; work at or
below the persisted boundary is dropped, deletes included; work stamped
with an older generation (or none, once the actor has one) is dropped and
the actor's repository is fetched again under the current generation.
Every job carries the generation captured before its data was obtained
(relay sequence for firehose jobs; host and fetch time for backfill jobs).

`wintermute.did_progress` records each actor's highest applied revision
and the last commit applied, including commits that changed no record. A
reconciliation fetches the export and a fresh, complete frontier from the
PDS, persists the boundary (the greatest of the previous boundary, the
frontier, the export's revision, and the PDS's exposed maximum) with a new
generation before any change, then deletes phantoms, overwrites differing
records, and inserts missing ones. When the boundary exceeds the export's
revision the run ends in the recovery branch: the application fence is
released so the PDS's recovery commit can be applied, and
`--verify-recovery` checks that `did_progress.last_commit_cid` names it
before the PDS mutation fence is released. Otherwise the fence is
released at once. The `indexer_admission_total{outcome}` metric counts
gate outcomes.

### Recovery

Queue logs are durable and survive crashes. On restart, wintermute:
1. Resumes firehose from saved cursor
2. Continues processing queued backfill work
3. Reprocesses any in-flight records that weren't acknowledged

## Requirements

### System Requirements

- **Memory**: 8GB minimum, 32GB+ recommended for full network indexing
- **Storage**: 100GB+ for queue logs during backfill
- **CPU**: 8+ cores recommended for parallel processing

### PostgreSQL

Requires a PostgreSQL database with the bsky dataplane schema. Tables include:
- `actor`, `profile`, `profile_agg`
- `post`, `post_agg`
- `like`, `repost`, `follow`
- `actor_block`, `list`, `list_item`, `list_block`
- `feed_generator`, `labeler`, `starter_pack`
- `thread_gate`, `post_gate`
- `notification`, `label`
- `record`, `sub_state`
- `verification`
- `calendar_event`, `calendar_rsvp`
- `post_media_time` (Eurosky: replies that name a second of a video, from the
  `network.eurosky.mediaTime` field; created by the AppView's dataplane
  migration, so deploy that AppView before a wintermute that writes it)

## Running the database-backed tests

`indexer::tests` and `ingester::tests` write to a real PostgreSQL that carries the
appview dataplane schema. They read `DATABASE_URL` and default to
`postgresql://postgres:postgres@localhost:5432/bsky_test`. A snapshot of that schema
lives in [`tests/schema/appview.sql`](tests/schema/appview.sql); CI applies it to a
stock `postgres:17` container before `cargo test`, and you can do the same locally:

```bash
docker run -d --name wintermute-pg -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=bsky_test -p 5432:5432 postgres:17
until docker exec wintermute-pg pg_isready -U postgres -d bsky_test; do sleep 1; done
docker exec -i wintermute-pg psql -U postgres -d bsky_test -v ON_ERROR_STOP=1 \
  < rsky-wintermute/tests/schema/appview.sql

DATABASE_URL=postgresql://postgres:postgres@localhost:5432/bsky_test \
  cargo test -p rsky-wintermute
```

The snapshot creates every object in `public` (the `bsky.` qualifiers from the dump
are stripped) so the tests' default URL works without a `search_path` option.
Production runs the same tables in schema `bsky` with `search_path=bsky` set on the
connection string; wintermute's queries are unqualified, so both layouts behave the
same. A few tests (`test_live_label_stream`, the hubble `getRepo` fetch) hit the
network and are `#[ignore]`d.

### Regenerating the schema snapshot

The file is a cleaned `pg_dump` of a database migrated with the
[blacksky-algorithms/atproto](https://github.com/blacksky-algorithms/atproto) fork's
`packages/bsky` kysely migrations (currently `_20260816T120000000Z`). When those
migrations change, redump from any database at the new migration head:

```bash
pg_dump --schema-only --no-owner --no-privileges --no-comments -n bsky appview_db \
  > appview-bsky.sql
```

Then, to produce `tests/schema/appview.sql`: drop the `\restrict`/`\unrestrict`
lines, the `SET ...`/`SELECT pg_catalog.set_config(...)` preamble and
`CREATE SCHEMA bsky;`; strip the `bsky.` schema qualifier from every identifier
(including the `nextval('bsky....')` defaults); prepend
`CREATE EXTENSION IF NOT EXISTS pg_trgm;` for the trigram indexes; keep the
provenance header up to date; and do not include any rows (in particular the
`kysely_migration` rows). Verify with the docker commands above before committing.

## License

rsky-wintermute is released under the [Apache License 2.0](../LICENSE).
