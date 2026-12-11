pub(crate) mod bulk;
mod calendar;
mod duplicates;
mod media_time;
mod tests;

use crate::SHUTDOWN;
use crate::config::{
    DB_POOL_SIZE, HANDLE_MAX_TRIES, HANDLE_REINDEX_INTERVAL_INVALID, HANDLE_REINDEX_INTERVAL_VALID,
    HANDLE_RESOLUTION_BATCH_SIZE, HANDLE_RESOLUTION_CONCURRENCY, HANDLE_STALE_VALID_SHARE,
    IDENTITY_RESOLVER_TIMEOUT, INLINE_CONCURRENCY, WORKERS_INDEXER, handle_retry_cooldown,
    stale_valid_quota,
};
use crate::config::{
    FIREHOSE_LIVE_DRAIN_BATCH, FIREHOSE_LIVE_SHARDS, INDEXER_BATCH_SIZE, INDEXER_BATCH_WORKERS,
    LIVE_LIKE_SERIALIZE,
};
use crate::reconcile::{Admission, Gate, GateMode};
use crate::storage::Storage;
#[cfg(test)]
use crate::types::LabelEvent;
use crate::types::{IndexJob, WintermuteError, WriteAction};
use dashmap::DashMap;
use deadpool_postgres::Pool;
use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use rsky_identity::IdResolver;
use rsky_identity::handle::HandleResolution;
use rsky_identity::types::IdentityResolverOpts;
use rsky_syntax::aturi::AtUri;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::Semaphore;

// Global semaphore to serialize like inserts across all workers.
// The like table has a 133GB index that causes severe contention when
// multiple workers hit it simultaneously. Serializing like access prevents
// 10+ second delays from index cache misses.
static LIKE_INSERT_SEMAPHORE: std::sync::LazyLock<Semaphore> =
    std::sync::LazyLock::new(|| Semaphore::new(1));

// Cache of actor DIDs known to exist in the DB, avoiding redundant INSERT ON CONFLICT DO NOTHING.
// Bounded to 2M entries to prevent unbounded memory growth.
static ACTOR_CACHE: std::sync::LazyLock<DashMap<String, ()>> =
    std::sync::LazyLock::new(DashMap::new);
const ACTOR_CACHE_MAX_SIZE: usize = 2_000_000;
/// How long a loop waits before retrying work deferred by a fence.
const FENCE_RETRY_DELAY: Duration = Duration::from_millis(100);
const EMBED_IMAGES: &str = "app.bsky.embed.images";
const EMBED_GALLERY: &str = "app.bsky.embed.gallery";
const EMBED_GALLERY_IMAGE: &str = "app.bsky.embed.gallery#image";
const EMBED_IMAGE_TABLE: &str = "post_embed_image";
const EMBED_GALLERY_IMAGE_TABLE: &str = "post_embed_gallery_image";

#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
pub enum QueueSource {
    FirehoseLive,
    FirehoseBackfill,
    LabelLive, // Future use for label stream processing
}

// Type aliases to reduce complexity
#[cfg(test)]
type IndexJobWithMetadata = (Vec<u8>, IndexJob, QueueSource);
#[cfg(test)]
type LabelJobWithMetadata = (Vec<u8>, LabelEvent);
#[cfg(test)]
type JobTaskResult = (Vec<u8>, QueueSource, Result<(), WintermuteError>);
type LabelTaskResult = (Vec<u8>, Result<(), WintermuteError>);
type LabelTaskHandle = tokio::task::JoinHandle<LabelTaskResult>;

fn sanitize_text(s: &str) -> String {
    s.replace('\0', "")
}

fn sanitize_opt(s: Option<&str>) -> Option<String> {
    s.map(|v| v.replace('\0', ""))
}

pub struct IndexerManager {
    workers: usize,
    storage: Arc<Storage>,
    pool_live: Pool,
    pool_backfill: Pool,
    pool_labels: Pool,
    #[cfg_attr(not(test), allow(dead_code))]
    semaphore_backfill: Arc<Semaphore>,
    id_resolver: Arc<IdResolver>,
}

/// Parsed job data for batch processing
struct ParsedJob<'a> {
    key: &'a Vec<u8>,
    job: &'a IndexJob,
    uri: AtUri,
    did: String,
    collection: String,
    rkey: String,
}

impl IndexerManager {
    pub fn new(storage: Arc<Storage>, database_url: &str) -> Result<Self, WintermuteError> {
        let pool_size = *DB_POOL_SIZE;
        // Create separate pools for each stream to prevent starvation
        // Backfill gets 50% of connections since it's the main bottleneck
        let backfill_pool_size = pool_size / 2;
        // Each live shard can hold up to 8 connections at once and deadpool has
        // no acquire timeout, so the pool must always cover every shard fully.
        let live_shards = *FIREHOSE_LIVE_SHARDS;
        let live_pool_size = if live_shards > 1 {
            (pool_size / 4).max(live_shards * 8)
        } else {
            pool_size / 4
        };
        let labels_pool_size = pool_size / 4;

        tracing::info!(
            "indexer DB pools: live={} (shards={}), backfill={}, labels={}",
            live_pool_size,
            live_shards,
            backfill_pool_size,
            labels_pool_size
        );

        let pool_live = Self::create_pool(database_url, live_pool_size.max(5))?;
        let pool_backfill = Self::create_pool(database_url, backfill_pool_size.max(10))?;
        let pool_labels = Self::create_pool(database_url, labels_pool_size.max(5))?;

        crate::metrics::register_pool("indexer_live", &pool_live);
        crate::metrics::register_pool("indexer_backfill", &pool_backfill);
        crate::metrics::register_pool("indexer_labels", &pool_labels);

        let id_resolver = IdResolver::new(IdentityResolverOpts {
            timeout: Some(IDENTITY_RESOLVER_TIMEOUT),
            // Same PLC directory as the ingester (a local mirror is much faster
            // than plc.directory and spares it the sweep's load).
            plc_url: std::env::var("PLC_URL").ok(),
            did_cache: None,
            backup_nameservers: None,
        });

        let workers = *WORKERS_INDEXER;
        Ok(Self {
            workers,
            storage,
            pool_live,
            pool_backfill,
            pool_labels,
            // Only backfill gets semaphore; firehose_live and label_live are unbounded
            semaphore_backfill: Arc::new(Semaphore::new(workers)),
            id_resolver: Arc::new(id_resolver),
        })
    }

    fn create_pool(database_url: &str, size: usize) -> Result<Pool, WintermuteError> {
        crate::config::create_pg_pool(database_url, crate::config::pg_pool_config(size))
    }

    pub fn run(self) -> Result<(), WintermuteError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(self.workers)
            .enable_all()
            .build()
            .map_err(|e| WintermuteError::Other(format!("failed to create runtime: {e}")))?;

        // Wrap self in Arc for sharing across spawned tasks
        let manager = Arc::new(self);

        rt.block_on(async {
            tracing::info!("indexer starting 4 parallel processors");

            // Spawn each processor as independent task for true parallelism
            let live_handle = {
                let mgr = manager.clone();
                tokio::spawn(async move { Box::pin(mgr.process_firehose_live_loop()).await })
            };

            let backfill_handle = {
                let mgr = manager.clone();
                tokio::spawn(async move { mgr.process_firehose_backfill_loop().await })
            };

            let labels_handle = {
                let mgr = manager.clone();
                tokio::spawn(async move { mgr.process_labels_loop().await })
            };

            let handles_handle = {
                let mgr = manager.clone();
                tokio::spawn(async move { mgr.process_handle_resolution_loop().await })
            };

            // Wait for all to complete (they run until shutdown)
            let _results =
                tokio::join!(live_handle, backfill_handle, labels_handle, handles_handle);
        });

        Ok(())
    }

    /// Keeps `HANDLE_RESOLUTION_CONCURRENCY` resolutions in flight, refilling
    /// from the database as slots free up. The previous batch-at-a-time loop
    /// waited for every lookup in a batch, so each batch cost its slowest
    /// lookup (DNS/HTTP timeouts): throughput stopped scaling with concurrency.
    async fn process_handle_resolution_loop(&self) {
        type HandleFuture =
            std::pin::Pin<Box<dyn std::future::Future<Output = (String, Option<bool>)> + Send>>;

        let max_concurrent = (*HANDLE_RESOLUTION_CONCURRENCY).max(1);
        tracing::info!(
            "handle resolution processor started (concurrency={max_concurrent}, batch={})",
            *HANDLE_RESOLUTION_BATCH_SIZE
        );
        let id_resolver = Arc::clone(&self.id_resolver);
        let pool = self.pool_labels.clone();
        // Each resolution runs as its own task. Kept as plain futures in the
        // FuturesUnordered they only advanced while the loop awaited that set,
        // so a refill query froze every in-flight resolution, including those
        // holding pool connections mid-write, and the refill then timed out
        // waiting for a connection they held.
        let make_future = |did: String| -> HandleFuture {
            let pool = pool.clone();
            let id_resolver = Arc::clone(&id_resolver);
            let task_did = did.clone();
            let task = tokio::spawn(async move {
                let timestamp = chrono::Utc::now()
                    .format("%Y-%m-%dT%H:%M:%S%.3fZ")
                    .to_string();
                Self::index_handle(&pool, &id_resolver, &task_did, &timestamp, false)
                    .await
                    .ok()
            });
            Box::pin(async move {
                let outcome = match task.await {
                    Ok(outcome) => outcome,
                    Err(e) => {
                        tracing::warn!("handle resolution task for {did} failed: {e}");
                        None
                    }
                };
                (did, outcome)
            })
        };

        let mut queue = SweepQueue::default();
        let mut in_flight: FuturesUnordered<HandleFuture> = FuturesUnordered::new();
        let mut next_fetch = tokio::time::Instant::now();
        let mut window = SweepWindow::new();
        let mut total_resolved = 0u64;

        loop {
            if SHUTDOWN.load(Ordering::Relaxed) {
                tracing::info!("shutdown requested for handle resolution processor");
                break;
            }

            // Top up the queue once it runs low. Rows still queued or in flight
            // come back from the query (their indexedAt only moves when they
            // finish) and are skipped; a fetch that brings little new work
            // backs off for a second rather than re-querying per completion.
            if queue.len() < max_concurrent && tokio::time::Instant::now() >= next_fetch {
                match self.get_actors_needing_handle_resolution().await {
                    Ok((dids, stale_count)) => {
                        let added = queue.add(dids, stale_count);
                        if added < max_concurrent / 2 {
                            next_fetch = tokio::time::Instant::now() + Duration::from_secs(1);
                        }
                    }
                    Err(e) => {
                        tracing::warn!("failed to get actors needing handle resolution: {e}");
                        next_fetch = tokio::time::Instant::now() + Duration::from_secs(5);
                    }
                }
            }

            while in_flight.len() < max_concurrent {
                let Some((did, stale)) = queue.next() else {
                    break;
                };
                window.started(stale);
                in_flight.push(make_future(did));
            }

            if in_flight.is_empty() {
                // Nothing to do: wait for the next fetch (10s when idle).
                let idle = if queue.is_empty() {
                    next_fetch =
                        next_fetch.max(tokio::time::Instant::now() + Duration::from_secs(10));
                    next_fetch
                } else {
                    tokio::time::Instant::now()
                };
                tokio::time::sleep_until(idle).await;
                continue;
            }

            if let Some((did, outcome)) = in_flight.next().await {
                queue.done(&did);
                let resolved = outcome == Some(true);
                total_resolved += u64::from(resolved);
                window.finished(resolved);
            }

            if let Some(line) = window.report(in_flight.len(), total_resolved) {
                tracing::info!("{line}");
            }
        }
    }

    /// Picks the next batch of actors to (re)resolve. Returns the DIDs and how
    /// many of them came from the stale non-NULL sweep (they come first).
    async fn get_actors_needing_handle_resolution(
        &self,
    ) -> Result<(Vec<String>, usize), WintermuteError> {
        let client = self.pool_labels.get().await?;
        let batch_size = *HANDLE_RESOLUTION_BATCH_SIZE;
        let now = chrono::Utc::now();
        let mut dids: Vec<String> = Vec::with_capacity(batch_size);

        // Query A: stale non-NULL handles, oldest first, capped at a fixed share
        // of the batch (HANDLE_STALE_VALID_SHARE) so they progress however large
        // the NULL backlog is. Oldest first puts plc_import's never-verified
        // handles (1970-01-01T00:00:01Z) ahead of routine 24h revalidation.
        // Served by actor_handle_indexed_at_idx (partial, WHERE handle IS NOT
        // NULL; migrations/add_actor_handle_sweep_indexes.sql). Without it the
        // planner walks actor_indexed_at_idx past every NULL row stamped at the
        // epoch before reaching the first non-NULL one.
        let stale_quota = stale_valid_quota(batch_size, *HANDLE_STALE_VALID_SHARE);
        if stale_quota > 0 {
            let stale_threshold_valid = (now
                - chrono::Duration::from_std(HANDLE_REINDEX_INTERVAL_VALID).unwrap_or_default())
            .to_rfc3339();
            let limit = i64::try_from(stale_quota).unwrap_or(i64::MAX);
            let stale_rows = client
                .query(
                    "SELECT did FROM actor \
                     WHERE handle IS NOT NULL AND \"indexedAt\" < $1 \
                     ORDER BY \"indexedAt\" ASC \
                     LIMIT $2",
                    &[&stale_threshold_valid, &limit],
                )
                .await?;
            dids.extend(stale_rows.iter().map(|row| row.get::<_, String>("did")));
        }
        let stale_count = dids.len();

        // Query B: NULL handles fill the rest of the batch. Per-tries bucketed scan. Lower-tries buckets drain first so brand-new
        // actors (tries=0) always get fastest service. Each bucket's predicate
        // matches `actor_handle_retry_idx (handleResolveTries, indexedAt)
        // WHERE handle IS NULL`, so the scan is index-only.
        //
        // Crucially, every failure path bumps `handleResolveTries` and
        // `indexedAt`, so a row that just failed exits the tries=N bucket and
        // re-enters bucket N+1 with a longer cooldown. This is what prevents the
        // head-of-line blocking pattern where 28k+ permanently-broken DIDs
        // (e.g. deleted accounts) starve the queue indefinitely.
        for tries in 0..=HANDLE_MAX_TRIES {
            let need = batch_size.saturating_sub(dids.len());
            if need == 0 {
                break;
            }
            let cooldown = handle_retry_cooldown(tries);
            let threshold =
                (now - chrono::Duration::from_std(cooldown).unwrap_or_default()).to_rfc3339();
            let limit = i64::try_from(need).unwrap_or(i64::MAX);
            let rows = client
                .query(
                    "SELECT did FROM actor \
                     WHERE handle IS NULL \
                       AND \"handleResolveTries\" = $1 \
                       AND \"indexedAt\" < $2 \
                     ORDER BY \"indexedAt\" ASC LIMIT $3",
                    &[&tries, &threshold, &limit],
                )
                .await?;
            dids.extend(rows.iter().map(|row| row.get::<_, String>("did")));
        }

        Ok((dids, stale_count))
    }

    /// Bump `handleResolveTries` (capped at `HANDLE_MAX_TRIES`) and refresh
    /// `indexedAt` so the row is excluded from the resolver until its cooldown
    /// elapses. Used on every failure path in `index_handle` and
    /// `process_identity_event` to prevent retry storms on broken DIDs.
    pub(crate) async fn bump_handle_failure(
        client: &deadpool_postgres::Client,
        did: &str,
        timestamp: &str,
    ) -> Result<(), WintermuteError> {
        client
            .execute(
                "UPDATE actor \
                 SET \"indexedAt\" = $2, \
                     \"handleResolveTries\" = LEAST(\"handleResolveTries\" + 1, $3::smallint) \
                 WHERE did = $1",
                &[&did, &timestamp, &HANDLE_MAX_TRIES],
            )
            .await?;
        Ok(())
    }

    async fn process_firehose_live_loop(&self) {
        let batch_size = *FIREHOSE_LIVE_DRAIN_BATCH;

        tracing::info!(batch_size, "firehose_live processor started (batch drain)");
        let mut processed_count = 0u64;
        let mut last_processed_count = 0u64;
        let mut last_log = std::time::Instant::now();

        // Seed queue gauges once off the hot path: recomputing them per
        // iteration is an O(n) partition scan that dominated the drain cycle.
        // The gauges stay current via inc/sub in enqueue/dequeue.
        let metrics_storage = Arc::clone(&self.storage);
        drop(tokio::task::spawn_blocking(move || {
            Self::update_queue_metrics_for(&metrics_storage);
        }));

        // The dequeue walks and removes thousands of Fjall entries per batch;
        // it runs on a blocking thread and is prefetched while the previous
        // batch's database work is in flight, so neither cost serializes
        // behind the other.
        let dequeue = |storage: Arc<Storage>| {
            tokio::task::spawn_blocking(move || {
                storage
                    .dequeue_firehose_live_batch(batch_size)
                    .map_err(|e| {
                        tracing::error!("failed to dequeue firehose_live batch: {e}");
                    })
            })
        };
        let mut prefetched: Option<Vec<(Vec<u8>, IndexJob)>> = None;

        loop {
            if SHUTDOWN.load(Ordering::Relaxed) {
                tracing::info!("shutdown requested for firehose_live processor");
                break;
            }

            let batch: Vec<(Vec<u8>, IndexJob)> = match prefetched.take() {
                Some(jobs) => jobs,
                None => dequeue(Arc::clone(&self.storage))
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .unwrap_or_default(),
            };

            if batch.is_empty() {
                self.storage
                    .wait_for_live_enqueue(Duration::from_millis(50))
                    .await;
                continue;
            }

            let prefetch = dequeue(Arc::clone(&self.storage));
            let bulk_mode = !*crate::config::LIVE_AGGREGATES;
            let shard_batches = Self::shard_live_jobs(batch, *FIREHOSE_LIVE_SHARDS);
            let results =
                Self::process_live_shards(&self.pool_live, &shard_batches, bulk_mode).await;
            prefetched = prefetch.await.ok().and_then(Result::ok);
            let jobs_by_key: std::collections::HashMap<&[u8], &IndexJob> = shard_batches
                .iter()
                .flatten()
                .map(|(k, j)| (k.as_slice(), j))
                .collect();
            let mut deferred = 0usize;
            for (key, result) in results {
                processed_count += 1;
                if let Err(e) = result {
                    crate::metrics::INDEXER_RECORDS_FAILED_TOTAL.inc();
                    let msg = e.to_string();
                    // Dequeue already removed the entry, so a failed job must be
                    // re-enqueued or the event is lost; only unparseable jobs
                    // can never succeed and are dropped.
                    if msg.contains("invalid uri") {
                        tracing::error!("dropping unprocessable firehose_live job: {msg}");
                    } else if let WintermuteError::StaleGeneration(did) = &e {
                        self.refetch_stale(did);
                    } else if let Some(job) = jobs_by_key.get(key.as_slice()) {
                        if matches!(e, WintermuteError::Fenced(_)) {
                            deferred += 1;
                        } else {
                            tracing::warn!(
                                "requeueing failed firehose_live job {}: {msg}",
                                job.uri
                            );
                        }
                        if let Err(e2) = self.storage.enqueue_firehose_live(job) {
                            tracing::error!("failed to requeue firehose_live job: {e2}");
                        }
                    }
                }
            }
            if deferred > 0 {
                tokio::time::sleep(FENCE_RETRY_DELAY).await;
            }

            if last_log.elapsed() > Duration::from_secs(5) {
                let elapsed_secs = last_log.elapsed().as_secs_f64();
                #[allow(clippy::cast_precision_loss)]
                let rate = (processed_count - last_processed_count) as f64 / elapsed_secs;
                if processed_count > last_processed_count {
                    tracing::info!(
                        "firehose_live: {} indexed ({:.1}/s), queue draining in batches",
                        processed_count,
                        rate
                    );
                }
                last_processed_count = processed_count;
                last_log = std::time::Instant::now();
            }
        }
    }

    /// Partition a live batch by repo DID so each shard owns every job for its
    /// repos: per-repo ordering and same-URI pairing survive concurrent shards.
    fn shard_live_jobs(
        batch: Vec<(Vec<u8>, IndexJob)>,
        shards: usize,
    ) -> Vec<Vec<(Vec<u8>, IndexJob)>> {
        if shards <= 1 {
            return vec![batch];
        }
        let mut out: Vec<Vec<(Vec<u8>, IndexJob)>> = (0..shards).map(|_| Vec::new()).collect();
        let shard_count = shards as u64;
        for entry in batch {
            let shard = {
                let did = entry.1.uri.split('/').nth(2).unwrap_or(&entry.1.uri);
                let mut hasher = std::hash::DefaultHasher::new();
                std::hash::Hash::hash(did, &mut hasher);
                usize::try_from(std::hash::Hasher::finish(&hasher) % shard_count).unwrap_or(0)
            };
            out[shard].push(entry);
        }
        out
    }

    /// Run `process_jobs_batch` for every non-empty shard concurrently and
    /// merge the per-job results. Awaiting all shards before the next dequeue
    /// keeps per-repo ordering intact across batches.
    async fn process_live_shards(
        pool: &Pool,
        shard_batches: &[Vec<(Vec<u8>, IndexJob)>],
        bulk_mode: bool,
    ) -> Vec<(Vec<u8>, Result<(), WintermuteError>)> {
        let skip_boilerplate = *crate::config::RECORD_SKIP_BOILERPLATE;
        futures::future::join_all(shard_batches.iter().filter(|shard| !shard.is_empty()).map(
            |shard| {
                Box::pin(Self::process_jobs_batch(
                    pool,
                    shard,
                    bulk_mode,
                    skip_boilerplate,
                ))
            },
        ))
        .await
        .into_iter()
        .flat_map(|(results, _batch_failed)| results)
        .collect()
    }

    async fn process_firehose_backfill_loop(&self) {
        use std::sync::atomic::AtomicU64;

        let batch_size = *INDEXER_BATCH_SIZE;
        let num_workers = *INDEXER_BATCH_WORKERS;

        tracing::info!(
            "firehose_backfill processor started (workers: {}, batch size: {})",
            num_workers,
            batch_size
        );

        // Shared counter for aggregate statistics across all workers
        let processed_total = Arc::new(AtomicU64::new(0));

        // Spawn worker tasks
        let mut worker_handles = Vec::with_capacity(num_workers);
        for worker_id in 0..num_workers {
            let storage = Arc::clone(&self.storage);
            let pool = self.pool_backfill.clone();
            let processed = Arc::clone(&processed_total);

            let handle = tokio::spawn(async move {
                Box::pin(Self::backfill_worker_loop(
                    worker_id, storage, pool, batch_size, processed,
                ))
                .await;
            });
            worker_handles.push(handle);
        }

        // Logging task - reports aggregate progress
        let storage_for_logging = Arc::clone(&self.storage);
        let processed_for_logging = Arc::clone(&processed_total);
        let logging_handle = tokio::spawn(async move {
            let mut last_count = 0u64;
            let mut last_log = std::time::Instant::now();

            loop {
                if SHUTDOWN.load(Ordering::Relaxed) {
                    break;
                }

                tokio::time::sleep(Duration::from_secs(5)).await;

                let current = processed_for_logging.load(Ordering::Relaxed);
                let elapsed_secs = last_log.elapsed().as_secs_f64();
                #[allow(clippy::cast_precision_loss)]
                let rate = (current - last_count) as f64 / elapsed_secs;
                let queue_len = storage_for_logging.firehose_backfill_len().unwrap_or(0);

                tracing::info!(
                    "firehose_backfill: {} indexed ({:.1}/s), {} queued",
                    current - last_count,
                    rate,
                    queue_len
                );

                last_count = current;
                last_log = std::time::Instant::now();
            }
        });

        // Wait for shutdown
        for handle in worker_handles {
            let _result = handle.await;
        }
        logging_handle.abort();

        tracing::info!(
            "firehose_backfill processor stopped, total processed: {}",
            processed_total.load(Ordering::Relaxed)
        );
    }

    async fn backfill_worker_loop(
        worker_id: usize,
        storage: Arc<Storage>,
        pool: Pool,
        batch_size: usize,
        processed_count: Arc<std::sync::atomic::AtomicU64>,
    ) {
        use std::time::Instant;

        tracing::debug!("firehose_backfill worker {} started", worker_id);

        loop {
            if SHUTDOWN.load(Ordering::Relaxed) {
                tracing::debug!("firehose_backfill worker {} shutting down", worker_id);
                break;
            }

            // Dequeue a batch of jobs using partitioned dequeue for faster access
            let dequeue_start = Instant::now();
            let num_workers = *INDEXER_BATCH_WORKERS;
            let jobs = match storage.dequeue_firehose_backfill_partitioned(
                worker_id,
                num_workers,
                batch_size,
            ) {
                Ok(jobs) => jobs,
                Err(e) => {
                    // Check if Fjall is poisoned - trigger shutdown for recovery
                    if e.is_storage_corrupted() {
                        tracing::error!(
                            "worker {}: Fjall storage corrupted, triggering shutdown for recovery: {e}",
                            worker_id
                        );
                        SHUTDOWN.store(true, Ordering::Relaxed);
                        break;
                    }
                    tracing::error!(
                        "worker {}: failed to dequeue firehose_backfill jobs: {e}",
                        worker_id
                    );
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            let dequeue_ms = dequeue_start.elapsed().as_millis();

            if jobs.is_empty() {
                // No jobs available, wait briefly before retrying
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }

            let batch_len = jobs.len();

            // Process the entire batch with batch INSERT statements
            let process_start = Instant::now();
            let bulk_mode = !*crate::config::LIVE_AGGREGATES;
            let (results, _batch_failed) = Self::process_jobs_batch(
                &pool,
                &jobs,
                bulk_mode,
                *crate::config::RECORD_SKIP_BOILERPLATE,
            )
            .await;
            let process_ms = process_start.elapsed().as_millis();

            // Handle results - remove jobs from queue
            let remove_start = Instant::now();
            let mut deferred = 0usize;
            for (key, result) in results {
                match &result {
                    Err(WintermuteError::Fenced(_)) => {
                        deferred += 1;
                        if let Some((_, job)) = jobs.iter().find(|(k, _)| *k == key) {
                            if let Err(e) = storage.enqueue_firehose_backfill(job) {
                                tracing::error!(
                                    "worker {}: failed to requeue fenced job: {e}",
                                    worker_id
                                );
                            }
                        }
                    }
                    Err(WintermuteError::StaleGeneration(did)) => {
                        Self::refetch_stale_with(&storage, did);
                    }
                    Err(e) => {
                        tracing::error!("worker {}: firehose_backfill job failed: {e}", worker_id);
                    }
                    Ok(()) => {}
                }
                if let Err(e) = storage.remove_firehose_backfill(&key) {
                    if e.is_storage_corrupted() {
                        tracing::error!(
                            "worker {}: Fjall storage corrupted during remove, triggering shutdown: {e}",
                            worker_id
                        );
                        SHUTDOWN.store(true, Ordering::Relaxed);
                        return;
                    }
                    tracing::error!(
                        "worker {}: failed to remove firehose_backfill job: {e}",
                        worker_id
                    );
                }
            }
            let remove_ms = remove_start.elapsed().as_millis();
            if deferred > 0 {
                tokio::time::sleep(FENCE_RETRY_DELAY).await;
            }

            tracing::info!(
                "worker {}: dequeue={}ms, process={}ms, remove={}ms, batch={}",
                worker_id,
                dequeue_ms,
                process_ms,
                remove_ms,
                batch_len
            );

            processed_count.fetch_add(batch_len as u64, Ordering::Relaxed);
        }
    }

    async fn process_labels_loop(&self) {
        let max_concurrent = *INLINE_CONCURRENCY;

        tracing::info!(max_concurrent, "label_live processor started");
        let mut in_flight: FuturesUnordered<LabelTaskHandle> = FuturesUnordered::new();
        let mut processed_count = 0u64;
        let mut last_processed_count = 0u64;
        let mut last_log = std::time::Instant::now();

        loop {
            if SHUTDOWN.load(Ordering::Relaxed) {
                tracing::info!(
                    "shutdown requested for label_live processor, draining {} in-flight tasks",
                    in_flight.len()
                );
                // Drain with timeout to avoid hanging forever
                let drain_start = std::time::Instant::now();
                while !in_flight.is_empty() && drain_start.elapsed() < Duration::from_secs(5) {
                    tokio::select! {
                        Some(result) = in_flight.next() => {
                            self.handle_single_label_result(result);
                        }
                        () = tokio::time::sleep(Duration::from_millis(100)) => {}
                    }
                }
                if !in_flight.is_empty() {
                    tracing::warn!(
                        "label_live: {} tasks still in-flight after drain timeout",
                        in_flight.len()
                    );
                }
                break;
            }

            // First, drain all completed tasks (non-blocking)
            while let Some(result) = in_flight.next().now_or_never().flatten() {
                self.handle_single_label_result(result);
                processed_count += 1;
            }

            // Dequeue jobs up to max concurrent limit (matches pool capacity)
            while in_flight.len() < max_concurrent {
                if SHUTDOWN.load(Ordering::Relaxed) {
                    break;
                }
                match self.storage.dequeue_label_live() {
                    Ok(Some((key, label_event))) => {
                        let pool = self.pool_labels.clone();
                        let task = tokio::spawn(async move {
                            let result = Self::process_label_event(&pool, &label_event).await;
                            (key, result)
                        });
                        in_flight.push(task);
                    }
                    Ok(None) => break,
                    Err(e) => {
                        tracing::error!("failed to dequeue label_live job: {e}");
                        break;
                    }
                }
            }

            // Wait for at least one task to complete before next iteration
            if in_flight.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            } else if in_flight.len() >= max_concurrent {
                // At capacity - wait for one to complete
                if let Some(result) = in_flight.next().await {
                    self.handle_single_label_result(result);
                    processed_count += 1;
                }
            } else {
                tokio::task::yield_now().await;
            }

            // Log progress periodically - only if work was done
            if last_log.elapsed() > Duration::from_secs(5) {
                let elapsed_secs = last_log.elapsed().as_secs_f64();
                #[allow(clippy::cast_precision_loss)]
                let rate = (processed_count - last_processed_count) as f64 / elapsed_secs;
                if processed_count > last_processed_count {
                    tracing::info!(
                        "label_live: {} indexed ({:.1}/s), {} in_flight",
                        processed_count - last_processed_count,
                        rate,
                        in_flight.len()
                    );
                }
                last_processed_count = processed_count;
                last_log = std::time::Instant::now();
            }
        }
    }

    fn handle_single_label_result(&self, result: Result<LabelTaskResult, tokio::task::JoinError>) {
        match result {
            Ok((key, Ok(()))) => {
                if let Err(e) = self.storage.remove_label_live(&key) {
                    tracing::error!("failed to remove label from queue: {e}");
                }
            }
            Ok((_, Err(e))) => {
                crate::metrics::INDEXER_RECORDS_FAILED_TOTAL.inc();
                tracing::error!("label job failed: {e}");
            }
            Err(e) => {
                tracing::error!("label task panicked: {e}");
            }
        }
    }

    #[cfg(test)]
    fn update_queue_metrics(&self) {
        Self::update_queue_metrics_for(&self.storage);
    }

    fn update_queue_metrics_for(storage: &Storage) {
        // Approximate counts only: fjall's exact len() walks the whole
        // partition through the MVCC merge iterator. On a multi-GB backlog
        // that scan pinned a core for the process's whole lifetime, filled
        // the block cache, and starved the drain (seen in production at
        // 130GB RSS). The gauges stay exact via inc/sub on the hot paths;
        // this seed only corrects post-restart drift.
        let live_len = storage.firehose_live_approx_len();
        crate::metrics::INGESTER_FIREHOSE_LIVE_LENGTH
            .set(i64::try_from(live_len).unwrap_or(i64::MAX));
        if let Ok(backfill_len) = storage.firehose_backfill_len() {
            crate::metrics::INGESTER_FIREHOSE_BACKFILL_LENGTH
                .set(i64::try_from(backfill_len).unwrap_or(i64::MAX));
        }
        let label_len = storage.label_live_approx_len();
        crate::metrics::INGESTER_LABEL_LIVE_LENGTH
            .set(i64::try_from(label_len).unwrap_or(i64::MAX));
    }

    #[cfg(test)]
    fn dequeue_firehose_live_jobs(&self) -> Vec<IndexJobWithMetadata> {
        let mut jobs = Vec::new();
        for _ in 0..*INDEXER_BATCH_SIZE {
            match self.storage.dequeue_firehose_live() {
                Ok(Some((key, job))) => jobs.push((key, job, QueueSource::FirehoseLive)),
                Ok(None) => break,
                Err(e) => {
                    tracing::error!("failed to dequeue firehose_live job: {e}");
                    break;
                }
            }
        }
        jobs
    }

    #[cfg(test)]
    fn dequeue_firehose_backfill_jobs(&self) -> Vec<IndexJobWithMetadata> {
        let mut jobs = Vec::new();
        for _ in 0..*INDEXER_BATCH_SIZE {
            match self.storage.dequeue_firehose_backfill() {
                Ok(Some((key, job))) => jobs.push((key, job, QueueSource::FirehoseBackfill)),
                Ok(None) => break,
                Err(e) => {
                    tracing::error!("failed to dequeue firehose_backfill job: {e}");
                    break;
                }
            }
        }
        jobs
    }

    #[cfg(test)]
    fn dequeue_label_jobs(&self) -> Vec<LabelJobWithMetadata> {
        let mut label_jobs = Vec::new();
        for _ in 0..*INDEXER_BATCH_SIZE {
            match self.storage.dequeue_label_live() {
                Ok(Some((key, label_event))) => {
                    label_jobs.push((key, label_event));
                }
                Ok(None) => break,
                Err(e) => {
                    tracing::error!("failed to dequeue label_live: {e}");
                    break;
                }
            }
        }
        label_jobs
    }

    #[cfg(test)]
    fn dequeue_prioritized_jobs(&self) -> (Vec<IndexJobWithMetadata>, Vec<LabelJobWithMetadata>) {
        let mut jobs = self.dequeue_firehose_live_jobs();
        if jobs.len() < *INDEXER_BATCH_SIZE {
            jobs.extend(self.dequeue_firehose_backfill_jobs());
        }
        let label_jobs = self.dequeue_label_jobs();
        (jobs, label_jobs)
    }

    #[cfg(test)]
    async fn spawn_index_job_tasks(
        &self,
        jobs: Vec<(Vec<u8>, IndexJob, QueueSource)>,
    ) -> Vec<tokio::task::JoinHandle<(Vec<u8>, QueueSource, Result<(), WintermuteError>)>> {
        let mut tasks = Vec::new();
        for (key, job, source) in jobs {
            // Use backfill semaphore for tests (most tests use backfill queue)
            let Ok(permit) = self.semaphore_backfill.clone().acquire_owned().await else {
                break;
            };

            let pool = self.pool_backfill.clone();

            let task = tokio::spawn(async move {
                let result =
                    Self::process_job(&pool, &job, *crate::config::RECORD_SKIP_BOILERPLATE).await;
                drop(permit);
                (key, source, result)
            });

            tasks.push(task);
        }
        tasks
    }

    #[cfg(test)]
    async fn handle_job_results(&self, tasks: Vec<tokio::task::JoinHandle<JobTaskResult>>) {
        for task in tasks {
            match task.await {
                Ok((key, source, Ok(()))) => {
                    let remove_result = match source {
                        QueueSource::FirehoseLive => self.storage.remove_firehose_live(&key),
                        QueueSource::FirehoseBackfill => {
                            self.storage.remove_firehose_backfill(&key)
                        }
                        QueueSource::LabelLive => self.storage.remove_label_live(&key),
                    };
                    if let Err(e) = remove_result {
                        tracing::error!("failed to remove index job from {:?}: {e}", source);
                    }
                }
                Ok((_, _, Err(WintermuteError::StaleGeneration(did)))) => {
                    self.refetch_stale(&did);
                }
                Ok((_, _, Err(e))) => {
                    crate::metrics::INDEXER_RECORDS_FAILED_TOTAL.inc();
                    tracing::error!("index job failed: {e}");
                }
                Err(e) => {
                    tracing::error!("task panicked: {e}");
                }
            }
        }
    }

    /// Asks for the actor's repository again under its current generation
    /// after a job from an older one was refused.
    fn refetch_stale(&self, did: &str) {
        Self::refetch_stale_with(&self.storage, did);
    }

    fn refetch_stale_with(storage: &Storage, did: &str) {
        tracing::warn!("refetching {did}: job from a superseded generation");
        if let Err(e) = storage.enqueue_backfill_priority(&crate::types::BackfillJob {
            did: did.to_owned(),
            retry_count: 0,
            priority: true,
        }) {
            tracing::error!("failed to enqueue refetch for {did}: {e}");
        }
    }

    async fn ensure_actor_exists(
        client: &deadpool_postgres::Client,
        did: &str,
        _indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        // Use epoch as indexedAt for new actors so they get picked up for handle resolution immediately
        // The handle resolution loop will update indexedAt after attempting resolution
        let epoch = "1970-01-01T00:00:00Z";
        client
            .execute(
                "INSERT INTO actor (did, \"indexedAt\")
                 VALUES ($1, $2)
                 ON CONFLICT (did) DO NOTHING",
                &[&did, &epoch],
            )
            .await?;
        Ok(())
    }

    /// Resolve and verify a handle for a DID, updating the actor table.
    /// Returns true if handle was successfully resolved and stored.
    ///
    /// Takes the pool rather than a connection: a connection is held only for
    /// the reads and writes, never across the network lookups (DID document,
    /// DNS, well-known), so the sweep's concurrency is not capped by its pool.
    ///
    /// Only a definitive answer changes the stored handle. A transient failure
    /// (resolver timeout, well-known 429/5xx, unreachable host) records a try
    /// and keeps the handle, so a rate limit or an outage upstream can never
    /// erase handles in bulk.
    pub async fn index_handle(
        pool: &Pool,
        id_resolver: &Arc<IdResolver>,
        did: &str,
        timestamp: &str,
        force: bool,
    ) -> Result<bool, WintermuteError> {
        if !force {
            // Skip actors resolved recently enough.
            let actor_row = pool
                .get()
                .await?
                .query_opt(
                    "SELECT handle, \"indexedAt\" FROM actor WHERE did = $1",
                    &[&did],
                )
                .await?;
            if let Some(row) = &actor_row {
                let current_handle: Option<String> = row.get("handle");
                let indexed_at: String = row.get("indexedAt");

                if let Ok(last_indexed) = chrono::DateTime::parse_from_rfc3339(&indexed_at) {
                    let now = chrono::Utc::now();
                    let age = now.signed_duration_since(last_indexed);

                    let reindex_threshold = if current_handle.is_some() {
                        HANDLE_REINDEX_INTERVAL_VALID
                    } else {
                        HANDLE_REINDEX_INTERVAL_INVALID
                    };

                    if age < chrono::Duration::from_std(reindex_threshold).unwrap_or_default() {
                        return Ok(false);
                    }
                }
            }
        }

        // Resolve DID document to get handle
        // Clone the resolver so each task gets its own instance without mutex contention
        let did_doc = {
            let resolver = id_resolver.as_ref().clone();
            match resolver.did.resolve(did.to_owned(), Some(true)).await {
                Ok(Some(doc)) => doc,
                Ok(None) => {
                    tracing::debug!("DID not found: {did}");
                    Self::bump_handle_failure(&pool.get().await?, did, timestamp).await?;
                    return Ok(false);
                }
                Err(e) => {
                    tracing::debug!("failed to resolve DID {did}: {e}");
                    Self::bump_handle_failure(&pool.get().await?, did, timestamp).await?;
                    return Ok(false);
                }
            }
        };

        // Extract handle from alsoKnownAs (format: "at://<handle>")
        let handle = did_doc.also_known_as.as_ref().and_then(|aka| {
            aka.iter()
                .find(|s| s.starts_with("at://"))
                .map(|s| s.trim_start_matches("at://").to_lowercase())
        });

        let handle = match handle {
            Some(h) if !h.is_empty() => h,
            _ => {
                tracing::debug!("no handle found in DID document for {did}");
                // No alsoKnownAs is a definitive negative -- treat as a failed try.
                Self::bump_handle_failure(&pool.get().await?, did, timestamp).await?;
                return Ok(false);
            }
        };

        // Verify bidirectional binding: handle -> DID
        let handle_did = {
            let mut resolver = id_resolver.as_ref().clone();
            match resolver.handle.resolve_outcome(&handle).await {
                HandleResolution::Found(resolved_did) => resolved_did,
                HandleResolution::NotFound => {
                    tracing::debug!("handle {handle} does not resolve to a DID");
                    // Handle does not exist -- null it out and record the failure.
                    pool.get()
                        .await?
                        .execute(
                            "UPDATE actor \
                             SET handle = NULL, \
                                 \"indexedAt\" = $2, \
                                 \"handleResolveTries\" = LEAST(\"handleResolveTries\" + 1, $3::smallint) \
                             WHERE did = $1",
                            &[&did, &timestamp, &HANDLE_MAX_TRIES],
                        )
                        .await?;
                    return Ok(false);
                }
                HandleResolution::Unavailable(reason) => {
                    tracing::debug!("could not check handle {handle} now: {reason}");
                    Self::bump_handle_failure(&pool.get().await?, did, timestamp).await?;
                    return Ok(false);
                }
            }
        };

        // Handle is only valid if it resolves back to this DID
        let verified_handle = if handle_did == did {
            Some(handle)
        } else {
            tracing::debug!("handle {handle} resolves to {handle_did}, expected {did}");
            None
        };

        let mut client = pool.get().await?;

        // Update actor with handle. On success, write through the shared
        // helper: it takes the per-handle advisory lock, releases the handle
        // from any other actor and resets tries. Bump tries on bidirectional
        // mismatch (verified_handle = None) so we don't keep hammering a DID
        // whose handle was hijacked by someone else; a NULL handle cannot
        // collide on the handle index, so that write needs no lock.
        if verified_handle.is_some() {
            crate::actor_handle::upsert_actor_handle(
                &mut client,
                did,
                verified_handle.as_deref(),
                timestamp,
            )
            .await?;
        } else {
            client
                .execute(
                    "INSERT INTO actor (did, handle, \"indexedAt\", \"handleResolveTries\") \
                     VALUES ($1, NULL, $2, 1) \
                     ON CONFLICT (did) DO UPDATE SET \
                       handle = NULL, \
                       \"indexedAt\" = EXCLUDED.\"indexedAt\", \
                       \"handleResolveTries\" = LEAST(actor.\"handleResolveTries\" + 1, $3::smallint)",
                    &[&did, &timestamp, &HANDLE_MAX_TRIES],
                )
                .await?;
        }

        Ok(verified_handle.is_some())
    }

    async fn insert_generic_record(
        client: &deadpool_postgres::Client,
        uri: &str,
        cid: &str,
        did: &str,
        json: &serde_json::Value,
        rev: &str,
        indexed_at: &str,
    ) -> Result<bool, WintermuteError> {
        let json_str = serde_json::to_string(json)
            .map_err(|e| WintermuteError::Serialization(format!("json stringify failed: {e}")))?;

        // Strip null bytes (\u0000) which are valid JSON per RFC 8259 but Node.js's
        // JSON.parse() rejects them, causing dataplane rowToRecord parse errors.
        let json_str = json_str.replace('\0', "").replace("\\u0000", "");

        // Validate JSON round-trips correctly to prevent corrupted records in the DB.
        // The record.json column is type text (not jsonb), so PostgreSQL won't reject invalid JSON.
        if serde_json::from_str::<serde_json::Value>(&json_str).is_err() {
            tracing::error!(
                "json validation failed for {uri}: serialized JSON does not round-trip"
            );
            return Err(WintermuteError::Serialization(format!(
                "json validation failed for {uri}: produced invalid JSON"
            )));
        }

        tracing::debug!("inserting generic record: uri={uri}, rev={rev}, did={did}");

        let result = client
            .query_opt(
                "INSERT INTO record (uri, cid, did, json, rev, \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (uri) DO UPDATE SET
                   rev = EXCLUDED.rev,
                   cid = EXCLUDED.cid,
                   json = EXCLUDED.json,
                   \"indexedAt\" = EXCLUDED.\"indexedAt\"
                 WHERE record.rev <= EXCLUDED.rev
                 RETURNING uri",
                &[&uri, &cid, &did, &json_str, &rev, &indexed_at],
            )
            .await?;

        let applied = result.is_some();
        tracing::debug!(
            "generic record insert result for {uri}: applied={applied}, result={:?}",
            result
        );
        if !applied {
            tracing::trace!("stale write rejected for {uri} with rev {rev}");
        }
        Ok(applied)
    }

    /// Deletes the record's copy in `record` when it is not newer than the
    /// delete, and says whether the delete applies to the record's own table.
    ///
    /// Without `own_table` (posts and the rest) the delete applies only when
    /// it removed the copy, as in the TypeScript dataplane. With `own_table`
    /// (likes, reposts, follows and blocks, see
    /// [`crate::config::boilerplate_collection`]) it applies unless `record`
    /// holds a newer copy: most of them have no copy at all since
    /// `RECORD_SKIP_BOILERPLATE`, whatever that switch says now (INF-138).
    async fn delete_generic_record(
        client: &deadpool_postgres::Client,
        uri: &str,
        rev: &str,
        own_table: bool,
    ) -> Result<bool, WintermuteError> {
        // `newer` reads the table as it was before the DELETE.
        let row = client
            .query_one(
                "WITH d AS (DELETE FROM record WHERE uri = $1 AND rev <= $2 RETURNING uri)
                 SELECT EXISTS (SELECT 1 FROM d),
                        EXISTS (SELECT 1 FROM record WHERE uri = $1 AND rev > $2)",
                &[&uri, &rev],
            )
            .await?;
        let deleted: bool = row.get(0);
        let newer: bool = row.get(1);

        // Also delete from duplicate_record table
        client
            .execute("DELETE FROM duplicate_record WHERE uri = $1", &[&uri])
            .await?;

        Ok(deleted || (own_table && !newer))
    }

    pub async fn process_job(
        pool: &Pool,
        job: &IndexJob,
        skip_boilerplate: bool,
    ) -> Result<(), WintermuteError> {
        Self::process_job_with(pool, job, skip_boilerplate, GateMode::Normal).await
    }

    /// Applies one job under the actor's write gate: fenced actors defer,
    /// work at or below the boundary or from an older generation is refused,
    /// and progress is recorded after an applied job.
    pub async fn process_job_with(
        pool: &Pool,
        job: &IndexJob,
        skip_boilerplate: bool,
        mode: GateMode,
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        tracing::debug!(
            "process_job called: uri={}, action={:?}, has_record={}",
            job.uri,
            job.action,
            job.record.is_some()
        );

        metrics::INDEXER_RECORDS_PROCESSED_TOTAL.inc();

        let (did, collection, rkey) = if matches!(job.action, WriteAction::Commit) {
            (
                job.uri.trim_start_matches("at://").to_owned(),
                String::new(),
                String::new(),
            )
        } else {
            let uri = AtUri::new(job.uri.clone(), None)
                .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
            (
                uri.get_hostname().clone(),
                uri.get_collection(),
                uri.get_rkey(),
            )
        };

        tracing::debug!("parsed uri: did={did}, collection={collection}, rkey={rkey}");

        if !matches!(job.action, WriteAction::Commit)
            && !crate::config::record_collection_allowed(&collection)
        {
            metrics::INDEXER_RECORDS_FILTERED_TOTAL.inc();
            tracing::debug!("skipping non-allowlisted collection: {collection}");
            return Ok(());
        }

        let client = pool.get().await?;
        tracing::debug!("got database client");

        let gate = Gate::open(&client, &[did.as_str()], mode).await?;
        let admission = gate.admit(&did, &job.rev, job.provenance.as_ref());
        metrics::INDEXER_ADMISSION_TOTAL
            .with_label_values(&[admission.label()])
            .inc();
        let outcome = match admission {
            Admission::Apply => {
                let applied = if matches!(job.action, WriteAction::Commit) {
                    crate::reconcile::record_commit_progress(&client, &did, &job.rev, &job.cid)
                        .await
                } else {
                    Self::apply_job(&client, job, skip_boilerplate, &did, &collection, &rkey).await
                };
                match applied {
                    Ok(()) => {
                        crate::reconcile::record_progress(
                            &client,
                            &[(did.clone(), job.rev.clone())],
                        )
                        .await
                    }
                    Err(e) => Err(e),
                }
            }
            Admission::Deferred => Err(WintermuteError::Fenced(did.clone())),
            Admission::BelowBoundary => Ok(()),
            Admission::StaleGeneration => Err(WintermuteError::StaleGeneration(did.clone())),
        };
        gate.close(&client).await?;
        outcome
    }

    async fn apply_job(
        client: &deadpool_postgres::Client,
        job: &IndexJob,
        skip_boilerplate: bool,
        did: &str,
        collection: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        use crate::metrics;
        let did = did.to_owned();
        let collection = collection.to_owned();
        let rkey = rkey.to_owned();

        match job.action {
            WriteAction::Commit => {}
            WriteAction::Create | WriteAction::Update => {
                tracing::debug!("processing create/update action");

                // Ensure actor row exists for this DID (cached to avoid redundant DB calls)
                if !ACTOR_CACHE.contains_key(did.as_str()) {
                    Self::ensure_actor_exists(client, did.as_str(), &job.indexed_at).await?;
                    if ACTOR_CACHE.len() < ACTOR_CACHE_MAX_SIZE {
                        ACTOR_CACHE.insert(did.clone(), ());
                    }
                }

                let record_json = job.record.as_ref().ok_or_else(|| {
                    WintermuteError::Other("missing record for create/update".into())
                })?;

                // Boilerplate collections skip the record table once the
                // dataplane synthesizes them; typed ON CONFLICT absorbs replays.
                let applied =
                    if skip_boilerplate && crate::config::boilerplate_collection(&collection) {
                        true
                    } else {
                        Self::insert_generic_record(
                            client,
                            &job.uri,
                            &job.cid,
                            did.as_str(),
                            record_json,
                            &job.rev,
                            &job.indexed_at,
                        )
                        .await?
                    };

                if !applied {
                    metrics::INDEXER_STALE_WRITES_SKIPPED_TOTAL.inc();
                    tracing::debug!("skipping stale write for {}", job.uri);
                    return Ok(());
                }
                tracing::debug!(
                    "proceeding to collection-specific indexing for {}",
                    collection
                );

                match collection.as_str() {
                    "app.bsky.feed.post" => {
                        metrics::INDEXER_POST_EVENTS_TOTAL.inc();
                        Self::index_post(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.feed.like" => {
                        metrics::INDEXER_LIKE_EVENTS_TOTAL.inc();
                        Self::index_like(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.graph.follow" => {
                        metrics::INDEXER_FOLLOW_EVENTS_TOTAL.inc();
                        Self::index_follow(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                            &job.rev,
                        )
                        .await?;
                    }
                    "app.bsky.feed.repost" => {
                        metrics::INDEXER_REPOST_EVENTS_TOTAL.inc();
                        Self::index_repost(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                            &job.rev,
                        )
                        .await?;
                    }
                    "app.bsky.graph.block" => {
                        metrics::INDEXER_BLOCK_EVENTS_TOTAL.inc();
                        Self::index_block(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                            &job.rev,
                        )
                        .await?;
                    }
                    "app.bsky.actor.profile" => {
                        metrics::INDEXER_PROFILE_EVENTS_TOTAL.inc();
                        Self::index_profile(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.feed.generator" => {
                        Self::index_feed_generator(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.graph.list" => {
                        Self::index_list(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.graph.listitem" => {
                        Self::index_list_item(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.graph.listblock" => {
                        Self::index_list_block(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.graph.starterpack" => {
                        Self::index_starter_pack(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.labeler.service" => {
                        Self::index_labeler(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.feed.threadgate" => {
                        Self::index_threadgate(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.feed.postgate" => {
                        Self::index_postgate(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "chat.bsky.actor.declaration" => {
                        Self::index_chat_declaration(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.notification.declaration" => {
                        Self::index_notif_declaration(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.actor.status" => {
                        Self::index_status(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "app.bsky.graph.verification" => {
                        Self::index_verification(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    "community.blacksky.feed.post" => {
                        Self::index_community_post_stub(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    calendar::EVENT_COLLECTION => {
                        calendar::index_event(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    calendar::RSVP_COLLECTION => {
                        calendar::index_rsvp(
                            client,
                            did.as_str(),
                            rkey.as_str(),
                            record_json,
                            &job.cid,
                            &job.indexed_at,
                        )
                        .await?;
                    }
                    _ => {}
                }
            }
            WriteAction::Delete => {
                // Likes, reposts, follows and blocks reach their own table
                // unless `record` holds a newer copy, whatever
                // `RECORD_SKIP_BOILERPLATE` says (INF-138). The own-table
                // delete is idempotent when the row is already absent.
                let applied = Self::delete_generic_record(
                    client,
                    &job.uri,
                    &job.rev,
                    crate::config::boilerplate_collection(&collection),
                )
                .await?;

                if !applied {
                    return Ok(());
                }

                match collection.as_str() {
                    "app.bsky.feed.post" => {
                        Self::delete_post(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.feed.like" => {
                        Self::delete_like(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.graph.follow" => {
                        Self::delete_follow(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.feed.repost" => {
                        Self::delete_repost(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.graph.block" => {
                        Self::delete_block(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.actor.profile" => {
                        Self::delete_profile(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.feed.generator" => {
                        Self::delete_feed_generator(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.graph.list" => {
                        Self::delete_list(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.graph.listitem" => {
                        Self::delete_list_item(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.graph.listblock" => {
                        Self::delete_list_block(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.graph.starterpack" => {
                        Self::delete_starter_pack(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.labeler.service" => {
                        Self::delete_labeler(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.feed.threadgate" => {
                        Self::delete_threadgate(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.feed.postgate" => {
                        Self::delete_postgate(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "chat.bsky.actor.declaration" => {
                        Self::delete_chat_declaration(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.notification.declaration" => {
                        Self::delete_notif_declaration(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.actor.status" => {
                        Self::delete_status(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "app.bsky.graph.verification" => {
                        Self::delete_verification(client, did.as_str(), rkey.as_str()).await?;
                    }
                    "community.blacksky.feed.post" => {
                        Self::delete_community_post(client, did.as_str(), rkey.as_str()).await?;
                    }
                    calendar::EVENT_COLLECTION => {
                        calendar::delete_event(client, did.as_str(), rkey.as_str()).await?;
                    }
                    calendar::RSVP_COLLECTION => {
                        calendar::delete_rsvp(client, did.as_str(), rkey.as_str()).await?;
                    }
                    _ => {}
                }

                // A deleted follow, repost or block: forget it if it was kept
                // as a duplicate, and put the oldest duplicate kept for it in
                // its place (INF-154).
                if duplicates::pair_table(&collection).is_some() {
                    let uri = AtUri::new(format!("at://{did}/{collection}/{rkey}"), None)
                        .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?
                        .to_string();
                    let uris = [uri];
                    duplicates::forget(client, &uris, std::slice::from_ref(&job.rev)).await?;
                    Self::promote_duplicates(client, &collection, &uris).await?;
                }
            }
        }

        Ok(())
    }

    /// Process a batch of jobs efficiently using batch INSERT statements.
    /// This dramatically improves throughput by reducing database round-trips.
    /// Uses parallel COPY operations for different collection types.
    pub async fn process_jobs_batch(
        pool: &Pool,
        jobs: &[(Vec<u8>, IndexJob)],
        bulk_load: bool,
        skip_boilerplate: bool,
    ) -> (Vec<(Vec<u8>, Result<(), WintermuteError>)>, bool) {
        Self::process_jobs_batch_with(pool, jobs, bulk_load, skip_boilerplate, GateMode::Normal)
            .await
    }

    /// The actor of a job's URI, for the write gate.
    fn job_did(job: &IndexJob) -> &str {
        let rest = job.uri.trim_start_matches("at://");
        rest.split('/').next().unwrap_or(rest)
    }

    /// Runs a batch under the write gate of every actor in it: fenced or
    /// stale work is answered without touching the appview, and progress
    /// is recorded for every actor whose jobs were applied.
    pub async fn process_jobs_batch_with(
        pool: &Pool,
        jobs: &[(Vec<u8>, IndexJob)],
        bulk_load: bool,
        skip_boilerplate: bool,
        mode: GateMode,
    ) -> (Vec<(Vec<u8>, Result<(), WintermuteError>)>, bool) {
        if jobs.is_empty() {
            return (Vec::new(), false);
        }

        let all_dids: Vec<&str> = jobs.iter().map(|(_, job)| Self::job_did(job)).collect();
        let gate_client = match pool.get().await {
            Ok(client) => client,
            Err(e) => {
                let err_msg = format!("pool error: {e}");
                let results = jobs
                    .iter()
                    .map(|(key, _)| (key.clone(), Err(WintermuteError::Other(err_msg.clone()))))
                    .collect();
                return (results, true);
            }
        };
        let gate_mode = mode.clone();
        let gate = match Gate::open(&gate_client, &all_dids, mode).await {
            Ok(gate) => gate,
            Err(e) => {
                let err_msg = format!("write gate failed: {e}");
                let results = jobs
                    .iter()
                    .map(|(key, _)| (key.clone(), Err(WintermuteError::Other(err_msg.clone()))))
                    .collect();
                return (results, true);
            }
        };
        let mut results: Vec<(Vec<u8>, Result<(), WintermuteError>)> =
            Vec::with_capacity(jobs.len());
        let mut admitted: Vec<(Vec<u8>, IndexJob)> = Vec::with_capacity(jobs.len());
        let mut commits: Vec<(&Vec<u8>, &IndexJob)> = Vec::new();
        for (key, job) in jobs {
            let did = Self::job_did(job);
            let admission = gate.admit(did, &job.rev, job.provenance.as_ref());
            crate::metrics::INDEXER_ADMISSION_TOTAL
                .with_label_values(&[admission.label()])
                .inc();
            match admission {
                Admission::Apply if matches!(job.action, WriteAction::Commit) => {
                    commits.push((key, job));
                }
                Admission::Apply => admitted.push((key.clone(), job.clone())),
                Admission::Deferred => {
                    results.push((key.clone(), Err(WintermuteError::Fenced(did.to_owned()))));
                }
                Admission::BelowBoundary => results.push((key.clone(), Ok(()))),
                Admission::StaleGeneration => results.push((
                    key.clone(),
                    Err(WintermuteError::StaleGeneration(did.to_owned())),
                )),
            }
        }
        let (applied, batch_failed) =
            Self::apply_jobs_batch(pool, &admitted, bulk_load, skip_boilerplate, &gate_mode).await;
        let mut progress: std::collections::HashMap<&str, &str> = std::collections::HashMap::new();
        for (key, result) in &applied {
            if result.is_ok() {
                if let Some((_, job)) = admitted.iter().find(|(k, _)| k == key) {
                    let did = Self::job_did(job);
                    let entry = progress.entry(did).or_insert(job.rev.as_str());
                    if job.rev.as_str() > *entry {
                        *entry = job.rev.as_str();
                    }
                }
            }
        }
        let progress: Vec<(String, String)> = progress
            .iter()
            .map(|(did, rev)| ((*did).to_owned(), (*rev).to_owned()))
            .collect();
        // a commit is acknowledged only once every write of its event
        // landed and the acknowledgement itself is durable; anything short
        // of that hands the commit job back to the queue
        let failed_dids: std::collections::HashSet<&str> = applied
            .iter()
            .filter(|(_, result)| result.is_err())
            .filter_map(|(key, _)| admitted.iter().find(|(k, _)| k == key))
            .map(|(_, job)| Self::job_did(job))
            .collect();
        results.extend(applied);
        let mut batch_failed = batch_failed;
        if let Err(e) = crate::reconcile::record_progress(&gate_client, &progress).await {
            tracing::error!("progress record failed: {e}");
            batch_failed = true;
        }
        for (key, job) in commits {
            let did = Self::job_did(job);
            if failed_dids.contains(did) {
                results.push((
                    key.clone(),
                    Err(WintermuteError::Other(format!(
                        "writes of the event failed before the commit {} could be acknowledged",
                        job.cid
                    ))),
                ));
                continue;
            }
            match crate::reconcile::record_commit_progress(&gate_client, did, &job.rev, &job.cid)
                .await
            {
                Ok(()) => results.push((key.clone(), Ok(()))),
                Err(e) => {
                    tracing::error!("commit progress record failed for {did}: {e}");
                    batch_failed = true;
                    results.push((
                        key.clone(),
                        Err(WintermuteError::Other(format!(
                            "commit acknowledgement for {} was not recorded: {e}",
                            job.cid
                        ))),
                    ));
                }
            }
        }
        if let Err(e) = gate.close(&gate_client).await {
            tracing::error!("write gate release failed: {e}");
            batch_failed = true;
        }
        (results, batch_failed)
    }

    async fn apply_jobs_batch(
        pool: &Pool,
        jobs: &[(Vec<u8>, IndexJob)],
        bulk_load: bool,
        skip_boilerplate: bool,
        mode: &GateMode,
    ) -> (Vec<(Vec<u8>, Result<(), WintermuteError>)>, bool) {
        if jobs.is_empty() {
            return (Vec::new(), false);
        }

        let mut batch_failed = false;
        let mut results: Vec<(Vec<u8>, Result<(), WintermuteError>)> =
            Vec::with_capacity(jobs.len());

        // A record created AND deleted within one drain batch cannot be
        // phase-split at all; those rare same-uri pairs process per-record in
        // queue order first.
        let mut create_uris: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let mut delete_uris: std::collections::HashSet<&str> = std::collections::HashSet::new();
        for (_, job) in jobs {
            match job.action {
                WriteAction::Create | WriteAction::Update => {
                    create_uris.insert(job.uri.as_str());
                }
                WriteAction::Delete => {
                    delete_uris.insert(job.uri.as_str());
                }
                WriteAction::Commit => {}
            }
        }
        let conflicted: std::collections::HashSet<&str> =
            create_uris.intersection(&delete_uris).copied().collect();

        let mut creates: Vec<&(Vec<u8>, IndexJob)> = Vec::new();
        let mut deletes: Vec<&(Vec<u8>, IndexJob)> = Vec::new();
        let mut sequential: Vec<&(Vec<u8>, IndexJob)> = Vec::new();

        for job_tuple in jobs {
            if !bulk_load && conflicted.contains(job_tuple.1.uri.as_str()) {
                sequential.push(job_tuple);
                continue;
            }
            match job_tuple.1.action {
                WriteAction::Create | WriteAction::Update => creates.push(job_tuple),
                WriteAction::Delete => deletes.push(job_tuple),
                WriteAction::Commit => results.push((job_tuple.0.clone(), Ok(()))),
            }
        }

        // Distinct conflicted uris are independent rows, so their groups run
        // concurrently; jobs within one uri keep strict queue order.
        if !sequential.is_empty() {
            let prepass_start = std::time::Instant::now();
            let mut uri_groups: Vec<Vec<&(Vec<u8>, IndexJob)>> = Vec::new();
            let mut group_index: std::collections::HashMap<&str, usize> =
                std::collections::HashMap::new();
            for job_tuple in sequential {
                let uri = job_tuple.1.uri.as_str();
                if let Some(&idx) = group_index.get(uri) {
                    uri_groups[idx].push(job_tuple);
                } else {
                    group_index.insert(uri, uri_groups.len());
                    uri_groups.push(vec![job_tuple]);
                }
            }
            let group_count = uri_groups.len();
            let group_futures: Vec<_> = uri_groups
                .into_iter()
                .map(|group| {
                    Box::pin(async move {
                        let mut out = Vec::with_capacity(group.len());
                        for (key, job) in group {
                            out.push((
                                key.clone(),
                                Box::pin(Self::process_job_with(
                                    pool,
                                    job,
                                    skip_boilerplate,
                                    mode.clone(),
                                ))
                                .await,
                            ));
                        }
                        out
                    })
                })
                .collect();
            let group_results: Vec<_> = futures::stream::iter(group_futures)
                .buffer_unordered(4)
                .collect()
                .await;
            for group in group_results {
                for (key, result) in group {
                    if result.is_err() {
                        batch_failed = true;
                    }
                    results.push((key, result));
                }
            }
            let prepass_ms = prepass_start.elapsed().as_millis();
            if prepass_ms > 500 {
                tracing::warn!("SLOW conflicted pre-pass: {prepass_ms}ms for {group_count} uris");
            }
        }

        // Deletes run before creates: a user's unlike-then-relike spanning the
        // phase split must clear the old row first, or the new record is
        // silently dropped on its (subject, creator)-style unique conflict.
        if !deletes.is_empty() {
            let (delete_results, bf) =
                Box::pin(Self::batch_delete_records(pool, &deletes, bulk_load)).await;
            batch_failed |= bf;
            results.extend(delete_results);
        }

        // Process creates in batch (uses parallel COPY for different collection types)
        if !creates.is_empty() {
            let (batch_results, bf) = Box::pin(Self::batch_insert_records(
                pool,
                &creates,
                bulk_load,
                skip_boilerplate,
            ))
            .await;
            batch_failed |= bf;
            results.extend(batch_results);
        }

        (results, batch_failed)
    }

    /// Batch delete records using set-based statements (uri = ANY) instead of
    /// per-record round-trips, preserving the rev gate and aggregate decrements.
    async fn batch_delete_records(
        pool: &Pool,
        jobs: &[&(Vec<u8>, IndexJob)],
        bulk_load: bool,
    ) -> (Vec<(Vec<u8>, Result<(), WintermuteError>)>, bool) {
        use crate::metrics;
        use std::collections::{BTreeMap, HashSet};
        use std::time::Instant;

        struct ParsedDelete<'a> {
            key: &'a Vec<u8>,
            job: &'a IndexJob,
            uri: String,
            collection: String,
            did: String,
            rkey: String,
        }

        let start = Instant::now();
        let mut results: Vec<(Vec<u8>, Result<(), WintermuteError>)> =
            Vec::with_capacity(jobs.len());

        let mut parsed: Vec<ParsedDelete<'_>> = Vec::with_capacity(jobs.len());
        for (key, job) in jobs {
            match AtUri::new(job.uri.clone(), None) {
                Ok(uri) => {
                    let collection = uri.get_collection();
                    if crate::config::record_collection_allowed(&collection) {
                        parsed.push(ParsedDelete {
                            key,
                            job,
                            uri: uri.to_string(),
                            did: uri.get_hostname().clone(),
                            rkey: uri.get_rkey().clone(),
                            collection,
                        });
                    } else {
                        metrics::INDEXER_RECORDS_FILTERED_TOTAL.inc();
                        results.push(((*key).clone(), Ok(())));
                    }
                }
                Err(e) => {
                    results.push((
                        (*key).clone(),
                        Err(WintermuteError::Other(format!("invalid uri: {e}"))),
                    ));
                }
            }
        }
        metrics::INDEXER_RECORDS_PROCESSED_TOTAL.inc_by(parsed.len() as u64);

        if parsed.is_empty() {
            return (results, false);
        }

        let client = match pool.get().await {
            Ok(c) => c,
            Err(e) => {
                let err_msg = format!("pool error: {e}");
                for p in &parsed {
                    results.push((p.key.clone(), Err(WintermuteError::Other(err_msg.clone()))));
                }
                return (results, true);
            }
        };

        let uris: Vec<String> = parsed.iter().map(|p| p.uri.clone()).collect();
        let revs: Vec<String> = parsed.iter().map(|p| p.job.rev.clone()).collect();

        // Rev-gated generic record delete; only applied uris get collection
        // cleanup. A delete applies when it removed the copy in `record`; for
        // likes, reposts, follows and blocks also when `record` holds no newer
        // copy, whatever `RECORD_SKIP_BOILERPLATE` says (INF-138): most of
        // them have no copy there at all. `newer` reads the table as it was
        // before the DELETE.
        let applied: HashSet<String> = match client
            .query(
                "WITH x AS (SELECT * FROM unnest($1::text[], $2::text[]) AS x(uri, rev)),
                      d AS (DELETE FROM record r USING x
                            WHERE r.uri = x.uri AND r.rev <= x.rev
                            RETURNING r.uri)
                 SELECT x.uri,
                        EXISTS (SELECT 1 FROM d WHERE d.uri = x.uri),
                        EXISTS (SELECT 1 FROM record r WHERE r.uri = x.uri AND r.rev > x.rev)
                 FROM x",
                &[&uris, &revs],
            )
            .await
        {
            Ok(rows) => {
                let own_table: HashSet<&str> = parsed
                    .iter()
                    .filter(|p| crate::config::boilerplate_collection(&p.collection))
                    .map(|p| p.uri.as_str())
                    .collect();
                rows.iter()
                    .filter_map(|r| {
                        let uri: String = r.get(0);
                        let deleted: bool = r.get(1);
                        let newer: bool = r.get(2);
                        (deleted || (own_table.contains(uri.as_str()) && !newer)).then_some(uri)
                    })
                    .collect()
            }
            Err(e) => {
                let err_msg = format!("batch record delete failed: {e}");
                tracing::error!("{err_msg}");
                for p in &parsed {
                    results.push((p.key.clone(), Err(WintermuteError::Other(err_msg.clone()))));
                }
                return (results, false);
            }
        };

        if let Err(e) = client
            .execute("DELETE FROM duplicate_record WHERE uri = ANY($1)", &[&uris])
            .await
        {
            tracing::warn!("batch duplicate_record delete failed: {e}");
        }

        let mut by_collection: BTreeMap<&str, Vec<&ParsedDelete<'_>>> = BTreeMap::new();
        for p in &parsed {
            if applied.contains(&p.uri) {
                by_collection
                    .entry(p.collection.as_str())
                    .or_default()
                    .push(p);
            } else {
                results.push((p.key.clone(), Ok(())));
            }
        }

        for (collection, group) in by_collection {
            let group_uris: Vec<String> = group.iter().map(|p| p.uri.clone()).collect();
            let group_result: Result<(), WintermuteError> = async {
                match collection {
                    "app.bsky.feed.like" => {
                        let mut subjects: std::collections::HashMap<String, i64> =
                            std::collections::HashMap::new();
                        for r in client
                            .query(
                                "DELETE FROM \"like\" WHERE uri = ANY($1) RETURNING subject",
                                &[&group_uris],
                            )
                            .await?
                        {
                            if let Some(subject) = r.get::<_, Option<String>>(0) {
                                *subjects.entry(subject).or_insert(0) += 1;
                            }
                        }
                        if !bulk_load {
                            bulk::decrement_post_agg(&client, "likeCount", subjects).await?;
                        }
                    }
                    "app.bsky.graph.block" => {
                        client
                            .execute(
                                "DELETE FROM actor_block WHERE uri = ANY($1)",
                                &[&group_uris],
                            )
                            .await?;
                    }
                    "app.bsky.feed.repost" => {
                        let mut subjects: std::collections::HashMap<String, i64> =
                            std::collections::HashMap::new();
                        for r in client
                            .query(
                                "DELETE FROM repost WHERE uri = ANY($1) RETURNING subject",
                                &[&group_uris],
                            )
                            .await?
                        {
                            if let Some(subject) = r.get::<_, Option<String>>(0) {
                                *subjects.entry(subject).or_insert(0) += 1;
                            }
                        }
                        client
                            .execute("DELETE FROM feed_item WHERE uri = ANY($1)", &[&group_uris])
                            .await?;
                        if !bulk_load {
                            bulk::decrement_post_agg(&client, "repostCount", subjects).await?;
                        }
                    }
                    "app.bsky.feed.post" => {
                        let deleted = client
                            .query(
                                "DELETE FROM post WHERE uri = ANY($1) RETURNING creator, \"replyParent\"",
                                &[&group_uris],
                            )
                            .await?;
                        let mut creators: std::collections::HashMap<String, i64> =
                            std::collections::HashMap::new();
                        let mut parents: std::collections::HashMap<String, i64> =
                            std::collections::HashMap::new();
                        for r in &deleted {
                            if let Some(creator) = r.get::<_, Option<String>>(0) {
                                *creators.entry(creator).or_insert(0) += 1;
                            }
                            if let Some(parent) = r.get::<_, Option<String>>(1) {
                                *parents.entry(parent).or_insert(0) += 1;
                            }
                        }
                        client
                            .execute("DELETE FROM feed_item WHERE uri = ANY($1)", &[&group_uris])
                            .await?;
                        client
                            .execute(
                                "DELETE FROM post_media_time WHERE \"postUri\" = ANY($1)",
                                &[&group_uris],
                            )
                            .await?;
                        if !bulk_load {
                            bulk::decrement_profile_agg(&client, "postsCount", creators).await?;
                            bulk::decrement_post_agg(&client, "replyCount", parents).await?;
                        }
                    }
                    "app.bsky.graph.follow" => {
                        let pairs: Vec<(String, String)> = client
                            .query(
                                "DELETE FROM follow WHERE uri = ANY($1)
                                 RETURNING creator, \"subjectDid\"",
                                &[&group_uris],
                            )
                            .await?
                            .iter()
                            .map(|r| (r.get(0), r.get(1)))
                            .collect();
                        if !bulk_load && !pairs.is_empty() {
                            let mut creators: std::collections::HashMap<String, i64> =
                                std::collections::HashMap::new();
                            let mut subjects: std::collections::HashMap<String, i64> =
                                std::collections::HashMap::new();
                            for (c, s) in &pairs {
                                *creators.entry(c.clone()).or_insert(0) += 1;
                                *subjects.entry(s.clone()).or_insert(0) += 1;
                            }
                            bulk::decrement_profile_agg(&client, "followsCount", creators).await?;
                            bulk::decrement_profile_agg(&client, "followersCount", subjects)
                                .await?;
                        }
                    }
                    _ => {
                        for p in &group {
                            Self::delete_collection_record(
                                &client,
                                collection,
                                p.did.as_str(),
                                p.rkey.as_str(),
                            )
                            .await?;
                        }
                    }
                }
                // Deleted follows, reposts and blocks: forget those kept as
                // duplicates, and put the oldest duplicate kept for each
                // deleted one in its place (INF-154).
                if duplicates::pair_table(collection).is_some() {
                    let group_revs: Vec<String> = group.iter().map(|p| p.job.rev.clone()).collect();
                    duplicates::forget(&client, &group_uris, &group_revs).await?;
                    Self::promote_duplicates(&client, collection, &group_uris).await?;
                }
                Ok(())
            }
            .await;

            match group_result {
                Ok(()) => {
                    for p in &group {
                        results.push((p.key.clone(), Ok(())));
                    }
                }
                Err(e) => {
                    let err_msg = format!("batch delete for {collection} failed: {e}");
                    tracing::error!("{err_msg}");
                    for p in &group {
                        results.push((p.key.clone(), Err(WintermuteError::Other(err_msg.clone()))));
                    }
                }
            }
        }

        // Per-batch, same as the timing line above: DEBUG, not INFO.
        tracing::debug!(
            "batch deletes: total={}ms, n={}, applied={}",
            start.elapsed().as_millis(),
            parsed.len(),
            applied.len()
        );

        (results, false)
    }

    /// Route a low-volume collection delete to its existing per-record helper.
    async fn delete_collection_record(
        client: &deadpool_postgres::Client,
        collection: &str,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        match collection {
            "app.bsky.actor.profile" => Self::delete_profile(client, did, rkey).await,
            "app.bsky.feed.generator" => Self::delete_feed_generator(client, did, rkey).await,
            "app.bsky.graph.list" => Self::delete_list(client, did, rkey).await,
            "app.bsky.graph.listitem" => Self::delete_list_item(client, did, rkey).await,
            "app.bsky.graph.listblock" => Self::delete_list_block(client, did, rkey).await,
            "app.bsky.graph.starterpack" => Self::delete_starter_pack(client, did, rkey).await,
            "app.bsky.labeler.service" => Self::delete_labeler(client, did, rkey).await,
            "app.bsky.feed.threadgate" => Self::delete_threadgate(client, did, rkey).await,
            "app.bsky.feed.postgate" => Self::delete_postgate(client, did, rkey).await,
            "chat.bsky.actor.declaration" => Self::delete_chat_declaration(client, did, rkey).await,
            "app.bsky.notification.declaration" => {
                Self::delete_notif_declaration(client, did, rkey).await
            }
            "app.bsky.actor.status" => Self::delete_status(client, did, rkey).await,
            "app.bsky.graph.verification" => Self::delete_verification(client, did, rkey).await,
            "community.blacksky.feed.post" => Self::delete_community_post(client, did, rkey).await,
            calendar::EVENT_COLLECTION => calendar::delete_event(client, did, rkey).await,
            calendar::RSVP_COLLECTION => calendar::delete_rsvp(client, did, rkey).await,
            _ => Ok(()),
        }
    }

    /// Batch insert records using `PostgreSQL` `COPY` protocol for high throughput.
    /// Uses parallel COPY operations for different collection types to maximize throughput.
    async fn batch_insert_records(
        pool: &Pool,
        jobs: &[&(Vec<u8>, IndexJob)],
        bulk_load: bool,
        skip_boilerplate: bool,
    ) -> (Vec<(Vec<u8>, Result<(), WintermuteError>)>, bool) {
        use crate::metrics;
        use std::time::Instant;

        let batch_start = Instant::now();
        // Set on any COPY/connection failure so callers don't treat the batch as persisted.
        let mut batch_failed = false;
        let mut results: Vec<(Vec<u8>, Result<(), WintermuteError>)> =
            Vec::with_capacity(jobs.len());

        // Get a client for the initial actor/record operations
        let client = match pool.get().await {
            Ok(c) => c,
            Err(e) => {
                let err_msg = format!("pool error: {e}");
                for (key, _) in jobs {
                    results.push(((*key).clone(), Err(WintermuteError::Other(err_msg.clone()))));
                }
                return (results, true);
            }
        };

        // Parse all URIs and collect data
        let parse_start = Instant::now();
        let mut parsed_jobs: Vec<ParsedJob<'_>> = Vec::with_capacity(jobs.len());

        for (key, job) in jobs {
            match AtUri::new(job.uri.clone(), None) {
                Ok(uri) => {
                    let did = uri.get_hostname().clone();
                    let collection = uri.get_collection().clone();
                    let rkey = uri.get_rkey().clone();
                    parsed_jobs.push(ParsedJob {
                        key,
                        job,
                        uri,
                        did,
                        collection,
                        rkey,
                    });
                }
                Err(e) => {
                    results.push((
                        (*key).clone(),
                        Err(WintermuteError::Other(format!("invalid uri: {e}"))),
                    ));
                }
            }
        }
        let parse_ms = parse_start.elapsed().as_millis();

        parsed_jobs.retain(|p| {
            if crate::config::record_collection_allowed(&p.collection) {
                true
            } else {
                metrics::INDEXER_RECORDS_FILTERED_TOTAL.inc();
                results.push(((*p.key).clone(), Ok(())));
                false
            }
        });

        if parsed_jobs.is_empty() {
            return (results, batch_failed);
        }

        // Batch 1: Ensure all actors exist using COPY
        let actors_start = Instant::now();
        let unique_dids: Vec<&str> = parsed_jobs
            .iter()
            .map(|p| p.did.as_str())
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();

        if let Err(e) = bulk::copy_ensure_actors(&client, &unique_dids).await {
            tracing::error!("COPY actor insert failed: {e}");
            batch_failed = true;
        }
        let actors_ms = actors_start.elapsed().as_millis();

        // Batch 2: Insert records into the record table using COPY. When the
        // boilerplate skip is on, like/follow/repost/block jobs bypass the
        // record table entirely: their typed inserts' ON CONFLICT DO NOTHING
        // absorbs replays, so they count as applied unconditionally.
        let records_start = Instant::now();
        let record_gated: Vec<bool> = parsed_jobs
            .iter()
            .map(|pj| !(skip_boilerplate && crate::config::boilerplate_collection(&pj.collection)))
            .collect();
        let record_data: Vec<_> = parsed_jobs
            .iter()
            .zip(&record_gated)
            .filter(|(_, gated)| **gated)
            .map(|(pj, _)| {
                (
                    pj.job.uri.clone(),
                    pj.job.cid.clone(),
                    pj.did.clone(),
                    pj.job
                        .record
                        .as_ref()
                        .map(|r| serde_json::to_string(r).unwrap_or_default())
                        .unwrap_or_default(),
                    pj.job.rev.clone(),
                    pj.job.indexed_at.clone(),
                )
            })
            .collect();

        let record_results = match bulk::copy_insert_records(&client, &record_data).await {
            Ok(results) => results,
            Err(e) => {
                tracing::error!("COPY record insert failed: {e}");
                // Fail every job in the batch so callers can requeue; treating
                // them as stale-skips would silently drop the events.
                let err_msg = format!("record COPY failed: {e}");
                for pj in &parsed_jobs {
                    results.push((
                        (*pj.key).clone(),
                        Err(WintermuteError::Other(err_msg.clone())),
                    ));
                }
                return (results, true);
            }
        };
        let records_ms = records_start.elapsed().as_millis();

        // Track which jobs were applied (not stale); gated jobs consume the
        // record results in order, ungated boilerplate is always applied.
        let mut applied_jobs: Vec<&ParsedJob<'_>> = Vec::new();
        let mut gated_results = record_results.iter();
        for (i, pj) in parsed_jobs.iter().enumerate() {
            let applied = if record_gated[i] {
                *gated_results.next().unwrap_or(&false)
            } else {
                true
            };
            if applied {
                applied_jobs.push(pj);
            } else {
                metrics::INDEXER_STALE_WRITES_SKIPPED_TOTAL.inc();
            }
        }

        // Batch 3: Insert collection-specific records using PARALLEL COPY
        // Pre-separate jobs by collection type for parallel processing
        let collections_start = Instant::now();
        let mut posts: Vec<&ParsedJob<'_>> = Vec::new();
        let mut likes: Vec<&ParsedJob<'_>> = Vec::new();
        let mut follows: Vec<&ParsedJob<'_>> = Vec::new();
        let mut reposts: Vec<&ParsedJob<'_>> = Vec::new();
        let mut blocks: Vec<&ParsedJob<'_>> = Vec::new();
        let mut profiles: Vec<&ParsedJob<'_>> = Vec::new();
        let mut others: Vec<&ParsedJob<'_>> = Vec::new();

        for job in &applied_jobs {
            match job.collection.as_str() {
                "app.bsky.feed.post" => posts.push(job),
                "app.bsky.feed.like" => likes.push(job),
                "app.bsky.graph.follow" => follows.push(job),
                "app.bsky.feed.repost" => reposts.push(job),
                "app.bsky.graph.block" => blocks.push(job),
                "app.bsky.actor.profile" => profiles.push(job),
                _ => others.push(job),
            }
        }

        // Run COPY operations in PARALLEL using separate connections
        // Each collection type writes to different tables, so no lock contention
        let (
            posts_result,
            likes_result,
            follows_result,
            reposts_result,
            blocks_result,
            profiles_result,
        ) = tokio::join!(
            Self::parallel_copy_posts(pool, &posts, bulk_load),
            Self::parallel_copy_likes(pool, &likes, bulk_load),
            Self::parallel_copy_follows(pool, &follows, bulk_load),
            Self::parallel_copy_reposts(pool, &reposts, bulk_load),
            Self::parallel_copy_blocks(pool, &blocks),
            Self::parallel_copy_profiles(pool, &profiles),
        );

        // Collect timing results (only include non-empty collections)
        let mut collection_timings: Vec<(String, u128, usize)> = Vec::new();
        // Jobs from a failed collection copy must surface as per-job errors so
        // the caller can requeue them; a dropped error here loses the events.
        let mut failed_jobs: std::collections::HashMap<&[u8], String> =
            std::collections::HashMap::new();

        let (ms, count, err) = posts_result;
        if count > 0 {
            collection_timings.push(("post".to_owned(), ms, count));
        }
        if let Some(e) = err {
            tracing::error!("COPY batch insert for posts failed: {e}");
            batch_failed = true;
            for pj in &posts {
                failed_jobs.insert(pj.key.as_slice(), e.to_string());
            }
        }

        let (ms, count, err) = likes_result;
        if count > 0 {
            collection_timings.push(("like".to_owned(), ms, count));
        }
        if let Some(e) = err {
            tracing::error!("COPY batch insert for likes failed: {e}");
            batch_failed = true;
            for pj in &likes {
                failed_jobs.insert(pj.key.as_slice(), e.to_string());
            }
        }

        let (ms, count, err) = follows_result;
        if count > 0 {
            collection_timings.push(("follow".to_owned(), ms, count));
        }
        if let Some(e) = err {
            tracing::error!("COPY batch insert for follows failed: {e}");
            batch_failed = true;
            for pj in &follows {
                failed_jobs.insert(pj.key.as_slice(), e.to_string());
            }
        }

        let (ms, count, err) = reposts_result;
        if count > 0 {
            collection_timings.push(("repost".to_owned(), ms, count));
        }
        if let Some(e) = err {
            tracing::error!("COPY batch insert for reposts failed: {e}");
            batch_failed = true;
            for pj in &reposts {
                failed_jobs.insert(pj.key.as_slice(), e.to_string());
            }
        }

        let (ms, count, err) = blocks_result;
        if count > 0 {
            collection_timings.push(("block".to_owned(), ms, count));
        }
        if let Some(e) = err {
            tracing::error!("COPY batch insert for blocks failed: {e}");
            batch_failed = true;
            for pj in &blocks {
                failed_jobs.insert(pj.key.as_slice(), e.to_string());
            }
        }

        let (ms, count, err) = profiles_result;
        if count > 0 {
            collection_timings.push(("profile".to_owned(), ms, count));
        }
        if let Some(e) = err {
            tracing::error!("COPY batch insert for profiles failed: {e}");
            batch_failed = true;
            for pj in &profiles {
                failed_jobs.insert(pj.key.as_slice(), e.to_string());
            }
        }

        // Process "other" collection types sequentially (less common)
        if !others.is_empty() {
            let other_start = Instant::now();
            for pj in &others {
                if let Some(record) = &pj.job.record {
                    if let Err(e) = Self::process_collection_specific(
                        &client,
                        &pj.collection,
                        &pj.did,
                        &pj.rkey,
                        record,
                        &pj.job.cid,
                        &pj.job.indexed_at,
                    )
                    .await
                    {
                        tracing::warn!(
                            "process_collection_specific failed for {}: {e}",
                            pj.job.uri
                        );
                    }
                }
            }
            collection_timings.push((
                "other".to_owned(),
                other_start.elapsed().as_millis(),
                others.len(),
            ));
        }
        let collections_ms = collections_start.elapsed().as_millis();

        for pj in &parsed_jobs {
            metrics::INDEXER_RECORDS_PROCESSED_TOTAL.inc();
            let result = failed_jobs.get(pj.key.as_slice()).map_or_else(
                || Ok(()),
                |msg| Err(WintermuteError::Other(format!("batch copy failed: {msg}"))),
            );
            results.push(((*pj.key).clone(), result));
        }

        let total_ms = batch_start.elapsed().as_millis();
        let applied_count = applied_jobs.len();

        // Log timing breakdown. One line per batch, so it is DEBUG rather than INFO: a
        // sharded drain with no sleep floor emits these at the batch rate, which crowds
        // out every other line and shortens how far back the journal reaches.
        // `col_breakdown` allocates per collection, so build it inside the level check
        // rather than before it — otherwise the formatting cost is paid on every batch
        // whether or not anything records the event.
        if tracing::enabled!(tracing::Level::DEBUG) {
            let col_breakdown: String = collection_timings
                .iter()
                .map(|(c, ms, n)| format!("{}={}ms({})", c.rsplit('.').next().unwrap_or(c), ms, n))
                .collect::<Vec<_>>()
                .join(", ");

            tracing::debug!(
                "batch timing: total={}ms, parse={}ms, actors={}ms, records={}ms, collections={}ms [{}] | jobs={}, applied={}",
                total_ms,
                parse_ms,
                actors_ms,
                records_ms,
                collections_ms,
                col_breakdown,
                jobs.len(),
                applied_count
            );
        }

        (results, batch_failed)
    }

    // Legacy batch functions - kept as fallbacks (now using COPY protocol)
    #[allow(dead_code)]
    async fn batch_ensure_actors(
        client: &deadpool_postgres::Client,
        dids: &[&str],
    ) -> Result<(), WintermuteError> {
        if dids.is_empty() {
            return Ok(());
        }

        let epoch = "1970-01-01T00:00:00Z";
        let dids_vec: Vec<String> = dids.iter().map(|s| (*s).to_owned()).collect();

        client
            .execute(
                "INSERT INTO actor (did, \"indexedAt\")
                 SELECT unnest($1::text[]), $2
                 ON CONFLICT (did) DO NOTHING",
                &[&dids_vec, &epoch],
            )
            .await?;

        Ok(())
    }

    #[allow(dead_code)]
    async fn batch_insert_record_table(
        client: &deadpool_postgres::Client,
        jobs: &[ParsedJob<'_>],
    ) -> Vec<bool> {
        if jobs.is_empty() {
            return Vec::new();
        }

        // Build arrays for unnest
        let mut uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut dids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut jsons: Vec<String> = Vec::with_capacity(jobs.len());
        let mut revs: Vec<String> = Vec::with_capacity(jobs.len());
        let mut indexed_ats: Vec<String> = Vec::with_capacity(jobs.len());

        for pj in jobs {
            uris.push(pj.job.uri.clone());
            cids.push(pj.job.cid.clone());
            dids.push(pj.did.clone());
            jsons.push(
                pj.job
                    .record
                    .as_ref()
                    .map(|r| serde_json::to_string(r).unwrap_or_default())
                    .unwrap_or_default(),
            );
            revs.push(pj.job.rev.clone());
            indexed_ats.push(pj.job.indexed_at.clone());
        }

        // Use INSERT with ON CONFLICT and track which rows were applied
        // We return the uri of rows that were actually inserted/updated
        let result = client
            .query(
                "INSERT INTO record (uri, cid, did, json, rev, \"indexedAt\")
                 SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
                 ON CONFLICT (uri) DO UPDATE SET
                   rev = EXCLUDED.rev,
                   cid = EXCLUDED.cid,
                   json = EXCLUDED.json,
                   \"indexedAt\" = EXCLUDED.\"indexedAt\"
                 WHERE record.rev <= EXCLUDED.rev
                 RETURNING uri",
                &[&uris, &cids, &dids, &jsons, &revs, &indexed_ats],
            )
            .await;

        match result {
            Ok(rows) => {
                let applied_uris: std::collections::HashSet<String> =
                    rows.iter().map(|r| r.get::<_, String>(0)).collect();
                jobs.iter()
                    .map(|pj| applied_uris.contains(&pj.job.uri))
                    .collect()
            }
            Err(e) => {
                tracing::error!("batch record insert failed: {e}");
                // Assume all failed
                vec![false; jobs.len()]
            }
        }
    }

    async fn process_collection_specific(
        client: &deadpool_postgres::Client,
        collection: &str,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        match collection {
            "app.bsky.feed.generator" => {
                Self::index_feed_generator(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.graph.list" => {
                Self::index_list(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.graph.listitem" => {
                Self::index_list_item(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.graph.listblock" => {
                Self::index_list_block(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.graph.starterpack" => {
                Self::index_starter_pack(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.labeler.service" => {
                Self::index_labeler(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.feed.threadgate" => {
                Self::index_threadgate(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.feed.postgate" => {
                Self::index_postgate(client, did, rkey, record, cid, indexed_at).await
            }
            "chat.bsky.actor.declaration" => {
                Self::index_chat_declaration(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.notification.declaration" => {
                Self::index_notif_declaration(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.actor.status" => {
                Self::index_status(client, did, rkey, record, cid, indexed_at).await
            }
            "app.bsky.graph.verification" => {
                Self::index_verification(client, did, rkey, record, cid, indexed_at).await
            }
            "community.blacksky.feed.post" => {
                Self::index_community_post_stub(client, did, rkey, cid, indexed_at).await
            }
            calendar::EVENT_COLLECTION => {
                calendar::index_event(client, did, rkey, record, cid, indexed_at).await
            }
            calendar::RSVP_COLLECTION => {
                calendar::index_rsvp(client, did, rkey, record, cid, indexed_at).await
            }
            _ => Ok(()),
        }
    }

    #[allow(dead_code)]
    async fn batch_insert_posts(
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut creators: Vec<String> = Vec::with_capacity(jobs.len());
        let mut texts: Vec<String> = Vec::with_capacity(jobs.len());
        let mut created_ats: Vec<String> = Vec::with_capacity(jobs.len());
        let mut indexed_ats: Vec<String> = Vec::with_capacity(jobs.len());

        // For feed_item table
        let mut item_post_uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut item_cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut item_originator_dids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut sort_ats: Vec<String> = Vec::with_capacity(jobs.len());

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let text = sanitize_text(record.get("text").and_then(|v| v.as_str()).unwrap_or(""));
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at)
                    .to_owned();
                let sort_at = if pj.job.indexed_at < created_at {
                    pj.job.indexed_at.clone()
                } else {
                    created_at.clone()
                };

                uris.push(uri.clone());
                cids.push(pj.job.cid.clone());
                creators.push(pj.did.clone());
                texts.push(text);
                created_ats.push(created_at);
                indexed_ats.push(pj.job.indexed_at.clone());

                item_post_uris.push(uri);
                item_cids.push(pj.job.cid.clone());
                item_originator_dids.push(pj.did.clone());
                sort_ats.push(sort_at);

                metrics::INDEXER_POST_EVENTS_TOTAL.inc();
            }
        }

        // Batch insert posts
        client
            .execute(
                "INSERT INTO post (uri, cid, creator, text, \"createdAt\", \"indexedAt\")
                 SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
                 ON CONFLICT DO NOTHING",
                &[&uris, &cids, &creators, &texts, &created_ats, &indexed_ats],
            )
            .await?;

        // Batch insert feed_items
        client
            .execute(
                "INSERT INTO feed_item (type, uri, cid, \"postUri\", \"originatorDid\", \"sortAt\")
                 SELECT 'post', uri, cid, uri, did, sort_at
                 FROM unnest($1::text[], $2::text[], $3::text[], $4::text[]) AS t(uri, cid, did, sort_at)
                 ON CONFLICT DO NOTHING",
                &[&item_post_uris, &item_cids, &item_originator_dids, &sort_ats],
            )
            .await?;

        Ok(())
    }

    #[allow(dead_code)]
    async fn batch_insert_likes(
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut creators: Vec<String> = Vec::with_capacity(jobs.len());
        let mut subjects: Vec<String> = Vec::with_capacity(jobs.len());
        let mut subject_cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut created_ats: Vec<String> = Vec::with_capacity(jobs.len());
        let mut indexed_ats: Vec<String> = Vec::with_capacity(jobs.len());

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let Some((subject_uri, subject_cid)) = subject_strong_ref(record) else {
                    tracing::warn!("dropping {uri}: subject strongRef lacks a uri or cid");
                    continue;
                };
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at);

                uris.push(uri);
                cids.push(pj.job.cid.clone());
                creators.push(pj.did.clone());
                subjects.push(subject_uri.to_owned());
                subject_cids.push(subject_cid.to_owned());
                created_ats.push(created_at.to_owned());
                indexed_ats.push(pj.job.indexed_at.clone());

                metrics::INDEXER_LIKE_EVENTS_TOTAL.inc();
            }
        }

        client
            .execute(
                "INSERT INTO \"like\" (uri, cid, creator, subject, \"subjectCid\", \"createdAt\", \"indexedAt\")
                 SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[])
                 ON CONFLICT DO NOTHING",
                &[&uris, &cids, &creators, &subjects, &subject_cids, &created_ats, &indexed_ats],
            )
            .await?;

        Ok(())
    }

    #[allow(dead_code)]
    async fn batch_insert_follows(
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut creators: Vec<String> = Vec::with_capacity(jobs.len());
        let mut subjects: Vec<String> = Vec::with_capacity(jobs.len());
        let mut created_ats: Vec<String> = Vec::with_capacity(jobs.len());
        let mut indexed_ats: Vec<String> = Vec::with_capacity(jobs.len());

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let subject = record.get("subject").and_then(|v| v.as_str()).unwrap_or("");
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at);

                uris.push(uri);
                cids.push(pj.job.cid.clone());
                creators.push(pj.did.clone());
                subjects.push(subject.to_owned());
                created_ats.push(created_at.to_owned());
                indexed_ats.push(pj.job.indexed_at.clone());

                metrics::INDEXER_FOLLOW_EVENTS_TOTAL.inc();
            }
        }

        client
            .execute(
                "INSERT INTO follow (uri, cid, creator, \"subjectDid\", \"createdAt\", \"indexedAt\")
                 SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
                 ON CONFLICT DO NOTHING",
                &[&uris, &cids, &creators, &subjects, &created_ats, &indexed_ats],
            )
            .await?;

        Ok(())
    }

    #[allow(dead_code)]
    async fn batch_insert_reposts(
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut creators: Vec<String> = Vec::with_capacity(jobs.len());
        let mut subjects: Vec<String> = Vec::with_capacity(jobs.len());
        let mut subject_cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut created_ats: Vec<String> = Vec::with_capacity(jobs.len());
        let mut indexed_ats: Vec<String> = Vec::with_capacity(jobs.len());

        // For feed_item table
        let mut item_uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut item_cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut item_post_uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut item_originator_dids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut sort_ats: Vec<String> = Vec::with_capacity(jobs.len());

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let Some((subject_uri, subject_cid)) = subject_strong_ref(record) else {
                    tracing::warn!("dropping {uri}: subject strongRef lacks a uri or cid");
                    continue;
                };
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at)
                    .to_owned();
                let sort_at = if pj.job.indexed_at < created_at {
                    pj.job.indexed_at.clone()
                } else {
                    created_at.clone()
                };

                uris.push(uri.clone());
                cids.push(pj.job.cid.clone());
                creators.push(pj.did.clone());
                subjects.push(subject_uri.to_owned());
                subject_cids.push(subject_cid.to_owned());
                created_ats.push(created_at.clone());
                indexed_ats.push(pj.job.indexed_at.clone());

                item_uris.push(uri);
                item_cids.push(pj.job.cid.clone());
                item_post_uris.push(subject_uri.to_owned());
                item_originator_dids.push(pj.did.clone());
                sort_ats.push(sort_at);

                metrics::INDEXER_REPOST_EVENTS_TOTAL.inc();
            }
        }

        // Batch insert reposts
        client
            .execute(
                "INSERT INTO repost (uri, cid, creator, subject, \"subjectCid\", \"createdAt\", \"indexedAt\")
                 SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[])
                 ON CONFLICT DO NOTHING",
                &[&uris, &cids, &creators, &subjects, &subject_cids, &created_ats, &indexed_ats],
            )
            .await?;

        // Batch insert feed_items
        client
            .execute(
                "INSERT INTO feed_item (type, uri, cid, \"postUri\", \"originatorDid\", \"sortAt\")
                 SELECT 'repost', uri, cid, post_uri, did, sort_at
                 FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[]) AS t(uri, cid, post_uri, did, sort_at)
                 ON CONFLICT DO NOTHING",
                &[&item_uris, &item_cids, &item_post_uris, &item_originator_dids, &sort_ats],
            )
            .await?;

        Ok(())
    }

    #[allow(dead_code)]
    async fn batch_insert_blocks(
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut creators: Vec<String> = Vec::with_capacity(jobs.len());
        let mut subjects: Vec<String> = Vec::with_capacity(jobs.len());
        let mut created_ats: Vec<String> = Vec::with_capacity(jobs.len());
        let mut indexed_ats: Vec<String> = Vec::with_capacity(jobs.len());

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let subject = record.get("subject").and_then(|v| v.as_str()).unwrap_or("");
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at);

                uris.push(uri);
                cids.push(pj.job.cid.clone());
                creators.push(pj.did.clone());
                subjects.push(subject.to_owned());
                created_ats.push(created_at.to_owned());
                indexed_ats.push(pj.job.indexed_at.clone());

                metrics::INDEXER_BLOCK_EVENTS_TOTAL.inc();
            }
        }

        client
            .execute(
                "INSERT INTO actor_block (uri, cid, creator, \"subjectDid\", \"createdAt\", \"indexedAt\")
                 SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
                 ON CONFLICT DO NOTHING",
                &[&uris, &cids, &creators, &subjects, &created_ats, &indexed_ats],
            )
            .await?;

        Ok(())
    }

    async fn batch_insert_profiles(
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        // Keep only the last event per uri: duplicates in one batch would make
        // the single-statement upsert illegal.
        let mut seen = std::collections::HashSet::new();
        let mut jobs: Vec<&&ParsedJob<'_>> = jobs
            .iter()
            .rev()
            .filter(|pj| seen.insert(pj.uri.to_string()))
            .collect();
        jobs.reverse();

        let mut uris: Vec<String> = Vec::with_capacity(jobs.len());
        let mut cids: Vec<String> = Vec::with_capacity(jobs.len());
        let mut creators: Vec<String> = Vec::with_capacity(jobs.len());
        let mut display_names: Vec<Option<String>> = Vec::with_capacity(jobs.len());
        let mut descriptions: Vec<Option<String>> = Vec::with_capacity(jobs.len());
        let mut avatar_cids: Vec<Option<String>> = Vec::with_capacity(jobs.len());
        let mut banner_cids: Vec<Option<String>> = Vec::with_capacity(jobs.len());
        let mut created_ats: Vec<String> = Vec::with_capacity(jobs.len());
        let mut indexed_ats: Vec<String> = Vec::with_capacity(jobs.len());

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let display_name = sanitize_opt(record.get("displayName").and_then(|v| v.as_str()));
                let description = sanitize_opt(record.get("description").and_then(|v| v.as_str()));
                let avatar_cid = record
                    .get("avatar")
                    .and_then(|v| v.get("ref"))
                    .and_then(|v| v.get("$link"))
                    .and_then(|v| v.as_str())
                    .map(String::from);
                let banner_cid = record
                    .get("banner")
                    .and_then(|v| v.get("ref"))
                    .and_then(|v| v.get("$link"))
                    .and_then(|v| v.as_str())
                    .map(String::from);
                // profile.createdAt is NOT NULL; records often omit it, so fall back to indexedAt.
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at)
                    .to_owned();

                uris.push(uri);
                cids.push(pj.job.cid.clone());
                creators.push(pj.did.clone());
                display_names.push(display_name);
                descriptions.push(description);
                avatar_cids.push(avatar_cid);
                banner_cids.push(banner_cid);
                created_ats.push(created_at);
                indexed_ats.push(pj.job.indexed_at.clone());

                metrics::INDEXER_PROFILE_EVENTS_TOTAL.inc();
            }
        }

        client
            .execute(
                "INSERT INTO profile (uri, cid, creator, \"displayName\", description, \"avatarCid\", \"bannerCid\", \"createdAt\", \"indexedAt\")
                 SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[])
                 ON CONFLICT (uri) DO UPDATE SET
                   cid = EXCLUDED.cid,
                   \"displayName\" = EXCLUDED.\"displayName\",
                   description = EXCLUDED.description,
                   \"avatarCid\" = EXCLUDED.\"avatarCid\",
                   \"bannerCid\" = EXCLUDED.\"bannerCid\",
                   \"indexedAt\" = EXCLUDED.\"indexedAt\"",
                &[&uris, &cids, &creators, &display_names, &descriptions, &avatar_cids, &banner_cids, &created_ats, &indexed_ats],
            )
            .await?;

        Ok(())
    }

    // Parallel COPY helper functions - each gets its own connection from pool
    // Returns (timing_ms, count, Option<error>) for logging

    async fn parallel_copy_posts(
        pool: &Pool,
        jobs: &[&ParsedJob<'_>],
        bulk_load: bool,
    ) -> (u128, usize, Option<WintermuteError>) {
        let count = jobs.len();
        if count == 0 {
            return (0, 0, None);
        }
        let start = std::time::Instant::now();
        let client = match pool.get().await {
            Ok(c) => c,
            Err(e) => return (0, count, Some(WintermuteError::Pool(e))),
        };
        let err = Self::copy_batch_insert_posts(pool, &client, jobs, !bulk_load)
            .await
            .err();
        (start.elapsed().as_millis(), count, err)
    }

    async fn parallel_copy_likes(
        pool: &Pool,
        jobs: &[&ParsedJob<'_>],
        bulk_load: bool,
    ) -> (u128, usize, Option<WintermuteError>) {
        let count = jobs.len();
        if count == 0 {
            return (0, 0, None);
        }
        let start = std::time::Instant::now();

        // Serialize live like inserts across workers (the like index causes contention).
        // The bulk CAR load runs with indexes dropped, so the semaphore would only throttle it.
        let _permit = if bulk_load || !*LIVE_LIKE_SERIALIZE {
            None
        } else {
            Some(LIKE_INSERT_SEMAPHORE.acquire().await)
        };

        let client = match pool.get().await {
            Ok(c) => c,
            Err(e) => return (0, count, Some(WintermuteError::Pool(e))),
        };
        let err = Self::copy_batch_insert_likes(pool, &client, jobs, !bulk_load)
            .await
            .err();
        (start.elapsed().as_millis(), count, err)
    }

    async fn parallel_copy_follows(
        pool: &Pool,
        jobs: &[&ParsedJob<'_>],
        bulk_load: bool,
    ) -> (u128, usize, Option<WintermuteError>) {
        let count = jobs.len();
        if count == 0 {
            return (0, 0, None);
        }
        let start = std::time::Instant::now();
        let client = match pool.get().await {
            Ok(c) => c,
            Err(e) => return (0, count, Some(WintermuteError::Pool(e))),
        };
        let err = Self::copy_batch_insert_follows(pool, &client, jobs, !bulk_load)
            .await
            .err();
        (start.elapsed().as_millis(), count, err)
    }

    async fn parallel_copy_reposts(
        pool: &Pool,
        jobs: &[&ParsedJob<'_>],
        bulk_load: bool,
    ) -> (u128, usize, Option<WintermuteError>) {
        let count = jobs.len();
        if count == 0 {
            return (0, 0, None);
        }
        let start = std::time::Instant::now();
        let client = match pool.get().await {
            Ok(c) => c,
            Err(e) => return (0, count, Some(WintermuteError::Pool(e))),
        };
        let err = Self::copy_batch_insert_reposts(pool, &client, jobs, !bulk_load)
            .await
            .err();
        (start.elapsed().as_millis(), count, err)
    }

    async fn parallel_copy_blocks(
        pool: &Pool,
        jobs: &[&ParsedJob<'_>],
    ) -> (u128, usize, Option<WintermuteError>) {
        let count = jobs.len();
        if count == 0 {
            return (0, 0, None);
        }
        let start = std::time::Instant::now();
        let client = match pool.get().await {
            Ok(c) => c,
            Err(e) => return (0, count, Some(WintermuteError::Pool(e))),
        };
        let err = Self::copy_batch_insert_blocks(&client, jobs).await.err();
        (start.elapsed().as_millis(), count, err)
    }

    async fn parallel_copy_profiles(
        pool: &Pool,
        jobs: &[&ParsedJob<'_>],
    ) -> (u128, usize, Option<WintermuteError>) {
        let count = jobs.len();
        if count == 0 {
            return (0, 0, None);
        }
        let start = std::time::Instant::now();
        let client = match pool.get().await {
            Ok(c) => c,
            Err(e) => return (0, count, Some(WintermuteError::Pool(e))),
        };
        let err = Self::batch_insert_profiles(&client, jobs).await.err();
        (start.elapsed().as_millis(), count, err)
    }

    // COPY-based batch insert wrappers that extract data and call bulk functions

    async fn copy_batch_insert_posts(
        pool: &Pool,
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
        compute_agg: bool,
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut post_data: Vec<bulk::PostCopyRow> = Vec::with_capacity(jobs.len());
        let mut feed_item_data: Vec<(String, String, String, String, String, String)> =
            Vec::with_capacity(jobs.len());
        let mut embed_image_data: Vec<(String, String, String, String)> = Vec::new();
        let mut embed_gallery_data: Vec<(String, String, String, String)> = Vec::new();
        let mut embed_video_data: Vec<(String, String, Option<String>)> = Vec::new();
        let mut media_time_data: Vec<media_time::MediaTimeRow> = Vec::new();
        let mut quote_data: Vec<(String, String, String, String, String, String)> = Vec::new();
        let mut notif_rows: Vec<bulk::NotificationRow> = Vec::new();
        // (did, uri, cid, sort_at) for reply posts; ancestor notifications need queries
        let mut reply_posts: Vec<(String, String, String, String)> = Vec::new();

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let text = sanitize_text(record.get("text").and_then(|v| v.as_str()).unwrap_or(""));
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at)
                    .to_owned();
                let sort_at = if pj.job.indexed_at < created_at {
                    pj.job.indexed_at.clone()
                } else {
                    created_at.clone()
                };

                // Reply linkage and langs/tags (omitted by the bulk path before; index_post has reply).
                let reply = record.get("reply");
                let reply_root = reply
                    .and_then(|r| r.get("root"))
                    .and_then(|r| r.get("uri"))
                    .and_then(|v| v.as_str())
                    .map(str::to_owned);
                let reply_root_cid = reply
                    .and_then(|r| r.get("root"))
                    .and_then(|r| r.get("cid"))
                    .and_then(|v| v.as_str())
                    .map(str::to_owned);
                let reply_parent = reply
                    .and_then(|r| r.get("parent"))
                    .and_then(|r| r.get("uri"))
                    .and_then(|v| v.as_str())
                    .map(str::to_owned);
                let reply_parent_cid = reply
                    .and_then(|r| r.get("parent"))
                    .and_then(|r| r.get("cid"))
                    .and_then(|v| v.as_str())
                    .map(str::to_owned);
                let langs = record
                    .get("langs")
                    .and_then(serde_json::Value::as_array)
                    .map(|items| bulk::pg_text_array_literal(items));
                let tags = record
                    .get("tags")
                    .and_then(serde_json::Value::as_array)
                    .map(|items| bulk::pg_text_array_literal(items));

                let is_reply = reply_parent.is_some();
                // Eurosky: a reply that names a second of the video it answers
                if let (Some(parent), Some(seconds)) =
                    (&reply_parent, media_time::media_time_seconds(record))
                {
                    media_time_data.push((uri.clone(), parent.clone(), seconds));
                }
                post_data.push(bulk::PostCopyRow {
                    uri: uri.clone(),
                    cid: pj.job.cid.clone(),
                    creator: pj.did.clone(),
                    text,
                    reply_root,
                    reply_root_cid,
                    reply_parent,
                    reply_parent_cid,
                    created_at: created_at.clone(),
                    indexed_at: pj.job.indexed_at.clone(),
                    langs,
                    tags,
                });

                feed_item_data.push((
                    "post".to_owned(),
                    uri.clone(),
                    pj.job.cid.clone(),
                    uri.clone(),
                    pj.did.clone(),
                    sort_at.clone(),
                ));

                // Mention notifications from facets
                if let Some(facets) = record.get("facets").and_then(|f| f.as_array()) {
                    for facet in facets {
                        let features = facet.get("features").and_then(|f| f.as_array());
                        for feature in features.into_iter().flatten() {
                            let feature_type =
                                feature.get("$type").and_then(|t| t.as_str()).unwrap_or("");
                            if feature_type != "app.bsky.richtext.facet#mention" {
                                continue;
                            }
                            if let Some(mention_did) = feature.get("did").and_then(|d| d.as_str()) {
                                if mention_did != pj.did {
                                    notif_rows.push(bulk::NotificationRow {
                                        did: mention_did.to_owned(),
                                        author: pj.did.clone(),
                                        record_uri: uri.clone(),
                                        record_cid: pj.job.cid.clone(),
                                        reason: "mention",
                                        reason_subject: None,
                                        sort_at: sort_at.clone(),
                                    });
                                }
                            }
                        }
                    }
                }

                if is_reply {
                    reply_posts.push((
                        pj.did.clone(),
                        uri.clone(),
                        pj.job.cid.clone(),
                        sort_at.clone(),
                    ));
                }

                // Extract embed data for images and videos
                if let Some(embed) = record.get("embed") {
                    Self::extract_embed_data(
                        embed,
                        &uri,
                        &mut embed_image_data,
                        &mut embed_gallery_data,
                        &mut embed_video_data,
                    );
                    let quotes_before = quote_data.len();
                    Self::extract_quote(
                        embed,
                        &uri,
                        &pj.job.cid,
                        &created_at,
                        &pj.job.indexed_at,
                        &mut quote_data,
                    );
                    // Quote notifications for freshly extracted quote subjects
                    for (_, _, subject, _, _, _) in &quote_data[quotes_before..] {
                        if let Ok(subject_uri) = AtUri::new(subject.clone(), None) {
                            let quoted_author = subject_uri.get_hostname();
                            if quoted_author != pj.did.as_str() {
                                notif_rows.push(bulk::NotificationRow {
                                    did: quoted_author.to_owned(),
                                    author: pj.did.clone(),
                                    record_uri: uri.clone(),
                                    record_cid: pj.job.cid.clone(),
                                    reason: "quote",
                                    reason_subject: Some(subject.clone()),
                                    sort_at: sort_at.clone(),
                                });
                            }
                        }
                    }
                }

                metrics::INDEXER_POST_EVENTS_TOTAL.inc();
            }
        }

        bulk::copy_insert_posts(client, &post_data, compute_agg).await?;
        bulk::copy_insert_feed_items(client, &feed_item_data).await?;

        // Notifications are deliberately not limited to newly applied rows:
        // gap-heal replays must generate them for rows indexed by older code,
        // and the (did, recordUri, reason) dedupe keeps replays exact. The
        // notification work runs on its own connection concurrently with the
        // embed/quote inserts.
        let (embed_result, notif_result) = futures::join!(
            async {
                bulk::copy_insert_post_embed_images(client, EMBED_IMAGE_TABLE, &embed_image_data)
                    .await?;
                bulk::copy_insert_post_embed_images(
                    client,
                    EMBED_GALLERY_IMAGE_TABLE,
                    &embed_gallery_data,
                )
                .await?;
                bulk::copy_insert_post_embed_videos(client, &embed_video_data).await?;
                media_time::insert_media_times(client, &media_time_data).await?;
                bulk::copy_insert_quotes(client, &quote_data, compute_agg).await
            },
            async {
                if !compute_agg || (notif_rows.is_empty() && reply_posts.is_empty()) {
                    return Ok(());
                }
                let conn = pool.get().await.map_err(WintermuteError::Pool)?;
                bulk::copy_insert_notifications(&conn, &notif_rows).await?;
                bulk::write_reply_notifications_bulk(&conn, &reply_posts).await
            }
        );
        embed_result?;
        notif_result
    }

    /// Extract a quote subject (uri, cid) from a post's embed, mirroring the live path.
    fn extract_quote(
        embed: &serde_json::Value,
        post_uri: &str,
        post_cid: &str,
        created_at: &str,
        indexed_at: &str,
        quote_data: &mut Vec<(String, String, String, String, String, String)>,
    ) {
        let embed_type = embed.get("$type").and_then(|t| t.as_str()).unwrap_or("");
        let quoted = if embed_type == "app.bsky.embed.record" {
            embed.get("record")
        } else if embed_type == "app.bsky.embed.recordWithMedia" {
            embed.get("record").and_then(|r| r.get("record"))
        } else {
            None
        };
        if let Some(quoted) = quoted {
            let subject = quoted.get("uri").and_then(|v| v.as_str());
            let subject_cid = quoted.get("cid").and_then(|v| v.as_str());
            if let (Some(subject), Some(subject_cid)) = (subject, subject_cid) {
                if subject.contains("/app.bsky.feed.post/") {
                    quote_data.push((
                        post_uri.to_owned(),
                        post_cid.to_owned(),
                        subject.to_owned(),
                        subject_cid.to_owned(),
                        created_at.to_owned(),
                        indexed_at.to_owned(),
                    ));
                }
            }
        }
    }

    /// Extract embed data (images, gallery images and videos) from a post's embed field
    fn extract_embed_data(
        embed: &serde_json::Value,
        post_uri: &str,
        embed_image_data: &mut Vec<(String, String, String, String)>,
        embed_gallery_data: &mut Vec<(String, String, String, String)>,
        embed_video_data: &mut Vec<(String, String, Option<String>)>,
    ) {
        let embed_type = embed.get("$type").and_then(|t| t.as_str()).unwrap_or("");
        let media = if embed_type == "app.bsky.embed.recordWithMedia" {
            embed.get("media")
        } else {
            Some(embed)
        };
        let Some(media) = media else { return };
        match media.get("$type").and_then(|t| t.as_str()).unwrap_or("") {
            EMBED_IMAGES => Self::extract_images(media, post_uri, embed_image_data),
            EMBED_GALLERY => Self::extract_images(media, post_uri, embed_gallery_data),
            "app.bsky.embed.video" => Self::extract_video(media, post_uri, embed_video_data),
            _ => {}
        }
    }

    /// `(position, image cid, alt)` for each image of an images or gallery
    /// embed. Gallery items are a union, so only its image items are kept,
    /// at their position among all items.
    fn embed_images(embed: &serde_json::Value) -> Vec<(String, &str, &str)> {
        let is_gallery = embed.get("$type").and_then(|t| t.as_str()) == Some(EMBED_GALLERY);
        let items = embed
            .get(if is_gallery { "items" } else { "images" })
            .and_then(|i| i.as_array());
        items
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, item)| {
                !is_gallery
                    || item.get("$type").and_then(|t| t.as_str()) == Some(EMBED_GALLERY_IMAGE)
            })
            .filter_map(|(position, item)| {
                // The image CID can be in image.ref.$link (CBOR decoded) or image.ref (string)
                let image_cid = item.get("image").and_then(|img| {
                    img.get("ref")
                        .and_then(|r| r.get("$link").and_then(|l| l.as_str()))
                        .or_else(|| img.get("ref").and_then(|r| r.as_str()))
                })?;
                let alt = item.get("alt").and_then(|a| a.as_str()).unwrap_or("");
                Some((position.to_string(), image_cid, alt))
            })
            .collect()
    }

    fn extract_images(
        embed: &serde_json::Value,
        post_uri: &str,
        embed_image_data: &mut Vec<(String, String, String, String)>,
    ) {
        for (position, image_cid, alt) in Self::embed_images(embed) {
            embed_image_data.push((
                post_uri.to_owned(),
                position,
                image_cid.to_owned(),
                alt.to_owned(),
            ));
        }
    }

    fn extract_video(
        embed: &serde_json::Value,
        post_uri: &str,
        embed_video_data: &mut Vec<(String, String, Option<String>)>,
    ) {
        // Get the video CID - can be in video.ref.$link (CBOR decoded) or video.ref (string)
        let video_cid = embed.get("video").and_then(|vid| {
            vid.get("ref")
                .and_then(|r| r.get("$link").and_then(|l| l.as_str()))
                .or_else(|| vid.get("ref").and_then(|r| r.as_str()))
        });

        let alt = embed
            .get("alt")
            .and_then(|a| a.as_str())
            .map(ToOwned::to_owned);

        if let Some(video_cid) = video_cid {
            embed_video_data.push((post_uri.to_owned(), video_cid.to_owned(), alt));
        }
    }

    async fn copy_batch_insert_likes(
        pool: &Pool,
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
        compute_agg: bool,
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut like_data: Vec<bulk::SubjectRecordRow> = Vec::with_capacity(jobs.len());
        let mut notif_rows: Vec<bulk::NotificationRow> = Vec::new();

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let Some((subject_uri, subject_cid)) = subject_strong_ref(record) else {
                    tracing::warn!("dropping {uri}: subject strongRef lacks a uri or cid");
                    continue;
                };
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at);
                let (via, via_cid) = Self::extract_via(record);

                Self::collect_subject_notifications(
                    &mut notif_rows,
                    record,
                    &pj.did,
                    &uri,
                    &pj.job.cid,
                    subject_uri,
                    &pj.job.indexed_at,
                    "like",
                    "like-via-repost",
                );

                like_data.push(bulk::SubjectRecordRow {
                    uri,
                    cid: pj.job.cid.clone(),
                    creator: pj.did.clone(),
                    subject: subject_uri.to_owned(),
                    subject_cid: subject_cid.to_owned(),
                    created_at: created_at.to_owned(),
                    indexed_at: pj.job.indexed_at.clone(),
                    via,
                    via_cid,
                });

                metrics::INDEXER_LIKE_EVENTS_TOTAL.inc();
            }
        }

        // The notification insert is independent of the like rows (ungated,
        // deduped), so it runs on its own connection concurrently with the
        // bulk insert instead of serially extending the worker's cycle.
        let (insert_result, notif_result) = futures::join!(
            bulk::copy_insert_likes(client, &like_data, compute_agg),
            Self::insert_notifications_pooled(pool, &notif_rows, compute_agg)
        );
        insert_result?;
        notif_result
    }

    async fn insert_notifications_pooled(
        pool: &Pool,
        notif_rows: &[bulk::NotificationRow],
        compute_agg: bool,
    ) -> Result<(), WintermuteError> {
        if !compute_agg || notif_rows.is_empty() {
            return Ok(());
        }
        let conn = pool.get().await.map_err(WintermuteError::Pool)?;
        bulk::copy_insert_notifications(&conn, notif_rows).await
    }

    /// Extract via attribution `{uri, cid}` from a like/repost/follow record.
    pub(crate) fn extract_via(record: &serde_json::Value) -> (Option<String>, Option<String>) {
        let via = record.get("via");
        (
            via.and_then(|v| v.get("uri"))
                .and_then(|v| v.as_str())
                .map(str::to_owned),
            via.and_then(|v| v.get("cid"))
                .and_then(|v| v.as_str())
                .map(str::to_owned),
        )
    }

    /// Collect subject + via notifications for a like or repost record,
    /// mirroring the per-record path's recipients and self-skips.
    #[allow(clippy::too_many_arguments)]
    fn collect_subject_notifications(
        notif_rows: &mut Vec<bulk::NotificationRow>,
        record: &serde_json::Value,
        did: &str,
        uri: &str,
        cid: &str,
        subject_uri: &str,
        indexed_at: &str,
        reason: &'static str,
        via_reason: &'static str,
    ) {
        if subject_uri.is_empty() {
            return;
        }
        let Ok(subject) = AtUri::new(subject_uri.to_owned(), None) else {
            return;
        };
        let subject_author = subject.get_hostname();
        if subject_author != did {
            notif_rows.push(bulk::NotificationRow {
                did: subject_author.to_owned(),
                author: did.to_owned(),
                record_uri: uri.to_owned(),
                record_cid: cid.to_owned(),
                reason,
                reason_subject: Some(subject_uri.to_owned()),
                sort_at: indexed_at.to_owned(),
            });
        }
        let via_uri_str = record
            .get("via")
            .and_then(|v| v.get("uri"))
            .and_then(|v| v.as_str());
        if let Some(via_uri_str) = via_uri_str {
            if let Ok(via_uri) = AtUri::new(via_uri_str.to_owned(), None) {
                let reposter = via_uri.get_hostname();
                if reposter != did {
                    notif_rows.push(bulk::NotificationRow {
                        did: reposter.to_owned(),
                        author: did.to_owned(),
                        record_uri: uri.to_owned(),
                        record_cid: cid.to_owned(),
                        reason: via_reason,
                        reason_subject: Some(via_uri_str.to_owned()),
                        sort_at: indexed_at.to_owned(),
                    });
                }
            }
        }
    }

    async fn copy_batch_insert_follows(
        pool: &Pool,
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
        compute_agg: bool,
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut follow_data: Vec<bulk::FollowCopyRow> = Vec::with_capacity(jobs.len());
        let mut notif_rows: Vec<bulk::NotificationRow> = Vec::new();

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let subject = record.get("subject").and_then(|v| v.as_str()).unwrap_or("");
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at);
                let (via, via_cid) = Self::extract_via(record);

                if !subject.is_empty() {
                    notif_rows.push(bulk::NotificationRow {
                        did: subject.to_owned(),
                        author: pj.did.clone(),
                        record_uri: uri.clone(),
                        record_cid: pj.job.cid.clone(),
                        reason: "follow",
                        reason_subject: None,
                        sort_at: pj.job.indexed_at.clone(),
                    });
                }

                follow_data.push(bulk::FollowCopyRow {
                    uri,
                    cid: pj.job.cid.clone(),
                    creator: pj.did.clone(),
                    subject_did: subject.to_owned(),
                    created_at: created_at.to_owned(),
                    indexed_at: pj.job.indexed_at.clone(),
                    via,
                    via_cid,
                });

                metrics::INDEXER_FOLLOW_EVENTS_TOTAL.inc();
            }
        }

        let (insert_result, notif_result) = futures::join!(
            bulk::copy_insert_follows(client, &follow_data, compute_agg),
            Self::insert_notifications_pooled(pool, &notif_rows, compute_agg)
        );
        let applied = insert_result?;
        Self::keep_batch_duplicates(client, "app.bsky.graph.follow", jobs, &applied).await?;
        notif_result
    }

    async fn copy_batch_insert_reposts(
        pool: &Pool,
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
        compute_agg: bool,
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut repost_data: Vec<bulk::SubjectRecordRow> = Vec::with_capacity(jobs.len());
        let mut feed_item_data: Vec<(String, String, String, String, String, String)> =
            Vec::with_capacity(jobs.len());
        let mut notif_rows: Vec<bulk::NotificationRow> = Vec::new();

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let Some((subject_uri, subject_cid)) = subject_strong_ref(record) else {
                    tracing::warn!("dropping {uri}: subject strongRef lacks a uri or cid");
                    continue;
                };
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at)
                    .to_owned();
                let sort_at = if pj.job.indexed_at < created_at {
                    pj.job.indexed_at.clone()
                } else {
                    created_at.clone()
                };
                let (via, via_cid) = Self::extract_via(record);

                Self::collect_subject_notifications(
                    &mut notif_rows,
                    record,
                    &pj.did,
                    &uri,
                    &pj.job.cid,
                    subject_uri,
                    &pj.job.indexed_at,
                    "repost",
                    "repost-via-repost",
                );

                repost_data.push(bulk::SubjectRecordRow {
                    uri: uri.clone(),
                    cid: pj.job.cid.clone(),
                    creator: pj.did.clone(),
                    subject: subject_uri.to_owned(),
                    subject_cid: subject_cid.to_owned(),
                    created_at,
                    indexed_at: pj.job.indexed_at.clone(),
                    via,
                    via_cid,
                });

                feed_item_data.push((
                    "repost".to_owned(),
                    uri,
                    pj.job.cid.clone(),
                    subject_uri.to_owned(),
                    pj.did.clone(),
                    sort_at,
                ));

                metrics::INDEXER_REPOST_EVENTS_TOTAL.inc();
            }
        }

        let (insert_result, notif_result) = futures::join!(
            async {
                let applied = bulk::copy_insert_reposts(client, &repost_data, compute_agg).await?;
                bulk::copy_insert_feed_items(client, &feed_item_data).await?;
                Ok::<_, WintermuteError>(applied)
            },
            Self::insert_notifications_pooled(pool, &notif_rows, compute_agg)
        );
        let applied = insert_result?;
        Self::keep_batch_duplicates(client, "app.bsky.feed.repost", jobs, &applied).await?;
        notif_result
    }

    async fn copy_batch_insert_blocks(
        client: &deadpool_postgres::Client,
        jobs: &[&ParsedJob<'_>],
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        if jobs.is_empty() {
            return Ok(());
        }

        let mut block_data: Vec<(String, String, String, String, String, String)> =
            Vec::with_capacity(jobs.len());

        for pj in jobs {
            if let Some(record) = &pj.job.record {
                let uri = pj.uri.to_string();
                let subject = record.get("subject").and_then(|v| v.as_str()).unwrap_or("");
                let created_at = record
                    .get("createdAt")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&pj.job.indexed_at);

                block_data.push((
                    uri,
                    pj.job.cid.clone(),
                    pj.did.clone(),
                    subject.to_owned(),
                    created_at.to_owned(),
                    pj.job.indexed_at.clone(),
                ));

                metrics::INDEXER_BLOCK_EVENTS_TOTAL.inc();
            }
        }

        let applied = bulk::copy_insert_blocks(client, &block_data).await?;
        Self::keep_batch_duplicates(client, "app.bsky.graph.block", jobs, &applied).await
    }

    pub async fn process_label_event(
        pool: &Pool,
        label_event: &crate::types::LabelEvent,
    ) -> Result<(), WintermuteError> {
        use crate::metrics;

        metrics::INDEXER_RECORDS_PROCESSED_TOTAL.inc();

        let client = pool.get().await?;

        // Process each label in the event
        for label in &label_event.labels {
            let cid = label.cid.as_deref().unwrap_or("");
            let exp: Option<&str> = label.exp.as_deref();

            // Upsert the label with its exact (src, uri, cid, val) key
            let result = client
                .execute(
                    "INSERT INTO label (src, uri, cid, val, neg, cts, exp)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)
                     ON CONFLICT (src, uri, cid, val) DO UPDATE SET
                       neg = EXCLUDED.neg,
                       cts = EXCLUDED.cts,
                       exp = EXCLUDED.exp",
                    &[
                        &label.src, &label.uri, &cid, &label.val, &label.neg, &label.cts, &exp,
                    ],
                )
                .await;

            match result {
                Ok(_) => {
                    if label.neg {
                        tracing::info!(
                            "negated label: src={} uri={} val={}",
                            label.src,
                            label.uri,
                            label.val
                        );
                    } else {
                        tracing::debug!(
                            "indexed label: src={} uri={} val={}",
                            label.src,
                            label.uri,
                            label.val
                        );
                    }
                }
                Err(e) => {
                    tracing::error!(
                        "failed to insert label: src={} uri={} val={} neg={}: {e}",
                        label.src,
                        label.uri,
                        label.val,
                        label.neg
                    );
                    metrics::INDEXER_RECORDS_FAILED_TOTAL.inc();
                }
            }

            // When a negation arrives, also negate ALL existing labels with
            // matching (src, uri, val) regardless of CID. The appview hydration
            // layer skips neg=true labels but does NOT use them to cancel other
            // rows. If a negation arrives with a different CID than the original
            // label, the ON CONFLICT upsert above creates a new row instead of
            // updating the original, leaving the original takedown active.
            if label.neg {
                let negated = client
                    .execute(
                        "UPDATE label SET neg = true
                         WHERE src = $1 AND uri = $2 AND val = $3 AND neg = false",
                        &[&label.src, &label.uri, &label.val],
                    )
                    .await;

                match negated {
                    Ok(count) if count > 0 => {
                        tracing::info!(
                            "negated {count} additional label(s) with different CIDs: \
                             src={} uri={} val={}",
                            label.src,
                            label.uri,
                            label.val
                        );
                    }
                    Ok(_) => {}
                    Err(e) => {
                        tracing::error!(
                            "failed to negate labels by (src, uri, val): \
                             src={} uri={} val={}: {e}",
                            label.src,
                            label.uri,
                            label.val
                        );
                    }
                }
            }
        }

        Ok(())
    }

    async fn index_post(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.post/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let text = sanitize_text(record.get("text").and_then(|v| v.as_str()).unwrap_or(""));
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        // Extract reply info
        let reply = record.get("reply");
        let reply_root = reply
            .and_then(|r| r.get("root"))
            .and_then(|r| r.get("uri"))
            .and_then(|v| v.as_str());
        let reply_root_cid = reply
            .and_then(|r| r.get("root"))
            .and_then(|r| r.get("cid"))
            .and_then(|v| v.as_str());
        let reply_parent = reply
            .and_then(|r| r.get("parent"))
            .and_then(|r| r.get("uri"))
            .and_then(|v| v.as_str());
        let reply_parent_cid = reply
            .and_then(|r| r.get("parent"))
            .and_then(|r| r.get("cid"))
            .and_then(|v| v.as_str());

        let row_count = client
            .execute(
                "INSERT INTO post (uri, cid, creator, text, \"replyRoot\", \"replyRootCid\", \"replyParent\", \"replyParentCid\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &text, &reply_root, &reply_root_cid, &reply_parent, &reply_parent_cid, &created_at, &indexed_at],
            )
            .await?;

        // sortAt is the earlier of indexedAt and createdAt
        let sort_at = if indexed_at < created_at {
            indexed_at
        } else {
            created_at
        };

        client
            .execute(
                "INSERT INTO feed_item (type, uri, cid, \"postUri\", \"originatorDid\", \"sortAt\")
                 VALUES ('post', $1, $2, $1, $3, $4)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &sort_at],
            )
            .await?;

        if row_count > 0 {
            client
                .execute(
                    "INSERT INTO profile_agg (did, \"postsCount\")
                     VALUES ($1, 1)
                     ON CONFLICT (did) DO UPDATE SET \"postsCount\" = profile_agg.\"postsCount\" + 1",
                    &[&did],
                )
                .await?;
        }

        // Generate mention notifications from facets
        if let Some(facets) = record.get("facets").and_then(|f| f.as_array()) {
            for facet in facets {
                if let Some(features) = facet.get("features").and_then(|f| f.as_array()) {
                    for feature in features {
                        let feature_type =
                            feature.get("$type").and_then(|t| t.as_str()).unwrap_or("");
                        if feature_type == "app.bsky.richtext.facet#mention" {
                            if let Some(mention_did) = feature.get("did").and_then(|d| d.as_str()) {
                                if mention_did == did {
                                    tracing::debug!("skipping self-mention for {}", did);
                                } else {
                                    tracing::debug!(
                                        "inserting mention notification: recipient={}, author={}, uri={}",
                                        mention_did,
                                        did,
                                        uri
                                    );
                                    match client
                                        .execute(
                                            "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"sortAt\")
                                             VALUES ($1, $2, $3, $4, $5, $6)
                                             ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                                            &[
                                                &mention_did, &did, &uri, &cid, &"mention",
                                                &sort_at,
                                            ],
                                        )
                                        .await
                                    {
                                        Ok(rows) => tracing::debug!(
                                            "mention notification result: rows_affected={}, recipient={}, uri={}",
                                            rows,
                                            mention_did,
                                            uri
                                        ),
                                        Err(e) => tracing::warn!("failed to insert mention notification for {uri}: {e}"),
                                    }
                                }
                            }
                        }
                    }
                }
            }
        } else {
            tracing::debug!("no facets found for post {}", uri);
        }

        // Reply notifications: walk ancestor chain up to REPLY_NOTIF_DEPTH
        // Matches official Bluesky behavior from post.ts notifsForInsert
        if let Some(parent_uri_str) = reply_parent {
            Self::write_reply_notifications(client, did, &uri, cid, sort_at).await?;

            // Update replyCount for parent post
            client
                .execute(
                    "INSERT INTO post_agg (uri, \"replyCount\")
                     SELECT $1::varchar, COUNT(*) FROM post
                     WHERE \"replyParent\" = $1
                       AND (\"violatesThreadGate\" IS NULL OR \"violatesThreadGate\" = false)
                     ON CONFLICT (uri) DO UPDATE SET \"replyCount\" = EXCLUDED.\"replyCount\"",
                    &[&parent_uri_str],
                )
                .await?;

            // Eurosky: a reply that names a second of the video it answers
            if let Some(seconds) = media_time::media_time_seconds(record) {
                media_time::insert_media_times(
                    client,
                    &[(uri.clone(), parent_uri_str.to_owned(), seconds)],
                )
                .await?;
            }
        }

        // Handle embed.record (quote posts)
        if let Some(embed) = record.get("embed") {
            Self::handle_post_embeds(client, embed, &uri, cid, did, created_at, indexed_at).await?;
        }

        Ok(())
    }

    /// Notify ancestor authors of a new reply, including descendant repair for
    /// out-of-order indexing. Shared by the per-record and batch paths.
    async fn write_reply_notifications(
        client: &deadpool_postgres::Client,
        did: &str,
        uri: &str,
        cid: &str,
        sort_at: &str,
    ) -> Result<(), WintermuteError> {
        {
            const REPLY_NOTIF_DEPTH: i32 = 5;

            // Query ancestors using recursive CTE
            // Height 0 = self, 1 = parent, 2 = grandparent, etc.
            let ancestors = client
                .query(
                    "WITH RECURSIVE ancestor(uri, ancestor_uri, height) AS (
                        SELECT p.uri, p.\"replyParent\", 0
                        FROM post p
                        WHERE p.uri = $1
                      UNION ALL
                        SELECT p.uri, p.\"replyParent\", a.height + 1
                        FROM post p
                        INNER JOIN ancestor a ON a.ancestor_uri = p.uri
                        WHERE a.height < $2
                    )
                    SELECT uri, height FROM ancestor",
                    &[&uri, &REPLY_NOTIF_DEPTH],
                )
                .await?;

            // Notify each ancestor author (skip self at height 0)
            for row in &ancestors {
                let height: i32 = row.get(1);
                if height == 0 || height >= REPLY_NOTIF_DEPTH {
                    continue;
                }
                let ancestor_uri_str: String = row.get(0);
                if let Ok(ancestor_uri) = AtUri::new(ancestor_uri_str.clone(), None) {
                    let ancestor_author = ancestor_uri.get_hostname();
                    if ancestor_author != did {
                        if let Err(e) = client
                            .execute(
                                "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"reasonSubject\", \"sortAt\")
                                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                                 ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                                &[
                                    &ancestor_author,
                                    &did,
                                    &uri,
                                    &cid,
                                    &"reply",
                                    &ancestor_uri_str,
                                    &sort_at,
                                ],
                            )
                            .await
                        {
                            tracing::warn!("failed to insert reply notification for {uri}: {e}");
                        }
                    }
                }
            }

            // Descendant notifications for out-of-order indexing
            // When a post in the middle of a thread is indexed after its replies,
            // we notify ancestors about existing descendant replies
            let descendants = client
                .query(
                    "WITH RECURSIVE descendent(uri, depth) AS (
                        SELECT p.uri, 1
                        FROM post p
                        WHERE p.\"replyParent\" = $1 AND 1 <= $2
                      UNION ALL
                        SELECT p.uri, d.depth + 1
                        FROM post p
                        INNER JOIN descendent d ON d.uri = p.\"replyParent\"
                        WHERE d.depth < $2
                    )
                    SELECT d.uri, d.depth, p.cid, p.creator, p.\"sortAt\"
                    FROM descendent d
                    INNER JOIN post p ON p.uri = d.uri",
                    &[&uri, &REPLY_NOTIF_DEPTH],
                )
                .await?;

            for desc_row in &descendants {
                let desc_uri: String = desc_row.get(0);
                let desc_depth: i32 = desc_row.get(1);
                let desc_cid: String = desc_row.get(2);
                let desc_creator: String = desc_row.get(3);
                let desc_sort_at: String = desc_row.get(4);

                for anc_row in &ancestors {
                    let anc_height: i32 = anc_row.get(1);
                    if desc_depth + anc_height < REPLY_NOTIF_DEPTH {
                        let anc_uri: String = anc_row.get(0);
                        if let Ok(anc_uri_parsed) = AtUri::new(anc_uri.clone(), None) {
                            let anc_author = anc_uri_parsed.get_hostname();
                            if anc_author != &desc_creator {
                                if let Err(e) = client
                                    .execute(
                                        "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"reasonSubject\", \"sortAt\")
                                         VALUES ($1, $2, $3, $4, $5, $6, $7)
                                         ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                                        &[
                                            &anc_author,
                                            &desc_creator,
                                            &desc_uri,
                                            &desc_cid,
                                            &"reply",
                                            &anc_uri,
                                            &desc_sort_at,
                                        ],
                                    )
                                    .await
                                {
                                    tracing::warn!("failed to insert reply notification for {desc_uri}: {e}");
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }

    async fn handle_post_embeds(
        client: &deadpool_postgres::Client,
        embed: &serde_json::Value,
        post_uri: &str,
        post_cid: &str,
        creator: &str,
        created_at: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let embed_type = embed.get("$type").and_then(|t| t.as_str()).unwrap_or("");

        // Handle app.bsky.embed.images and app.bsky.embed.gallery
        if embed_type == EMBED_IMAGES || embed_type == EMBED_GALLERY {
            Self::handle_embed_images(client, embed, post_uri).await?;
        }

        // Handle app.bsky.embed.video
        if embed_type == "app.bsky.embed.video" {
            Self::handle_embed_video(client, embed, post_uri).await?;
        }

        // Handle app.bsky.embed.record (quote post)
        if embed_type == "app.bsky.embed.record" {
            if let Some(record) = embed.get("record") {
                Self::handle_embed_record(
                    client, record, post_uri, post_cid, creator, created_at, indexed_at,
                )
                .await?;
            }
        }

        // Handle app.bsky.embed.recordWithMedia (quote post with media)
        if embed_type == "app.bsky.embed.recordWithMedia" {
            // Handle the record part (quote)
            if let Some(record) = embed.get("record").and_then(|r| r.get("record")) {
                Self::handle_embed_record(
                    client, record, post_uri, post_cid, creator, created_at, indexed_at,
                )
                .await?;
            }

            // Handle the media part (images or video)
            if let Some(media) = embed.get("media") {
                let media_type = media.get("$type").and_then(|t| t.as_str()).unwrap_or("");
                if media_type == EMBED_IMAGES || media_type == EMBED_GALLERY {
                    Self::handle_embed_images(client, media, post_uri).await?;
                } else if media_type == "app.bsky.embed.video" {
                    Self::handle_embed_video(client, media, post_uri).await?;
                }
            }
        }

        Ok(())
    }

    async fn handle_embed_images(
        client: &deadpool_postgres::Client,
        embed: &serde_json::Value,
        post_uri: &str,
    ) -> Result<(), WintermuteError> {
        let table = if embed.get("$type").and_then(|t| t.as_str()) == Some(EMBED_GALLERY) {
            EMBED_GALLERY_IMAGE_TABLE
        } else {
            EMBED_IMAGE_TABLE
        };
        let insert = format!(
            "INSERT INTO {table} (\"postUri\", position, \"imageCid\", alt)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT DO NOTHING"
        );
        for (position, image_cid, alt) in Self::embed_images(embed) {
            client
                .execute(&insert, &[&post_uri, &position, &image_cid, &alt])
                .await?;
        }
        Ok(())
    }

    async fn handle_embed_video(
        client: &deadpool_postgres::Client,
        embed: &serde_json::Value,
        post_uri: &str,
    ) -> Result<(), WintermuteError> {
        // Get the video CID - can be in video.ref.$link (CBOR decoded) or video.ref (string)
        let video_cid = embed.get("video").and_then(|vid| {
            vid.get("ref")
                .and_then(|r| r.get("$link").and_then(|l| l.as_str()))
                .or_else(|| vid.get("ref").and_then(|r| r.as_str()))
        });

        let alt = embed.get("alt").and_then(|a| a.as_str());

        if let Some(video_cid) = video_cid {
            client
                .execute(
                    "INSERT INTO post_embed_video (\"postUri\", \"videoCid\", alt)
                     VALUES ($1, $2, $3)
                     ON CONFLICT DO NOTHING",
                    &[&post_uri, &video_cid, &alt],
                )
                .await?;
        }
        Ok(())
    }

    async fn handle_embed_record(
        client: &deadpool_postgres::Client,
        record: &serde_json::Value,
        post_uri: &str,
        post_cid: &str,
        creator: &str,
        created_at: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let embed_uri = record.get("uri").and_then(|v| v.as_str());
        let embed_cid = record.get("cid").and_then(|v| v.as_str());

        if let (Some(embed_uri), Some(embed_cid)) = (embed_uri, embed_cid) {
            // Only process if it's a post being quoted
            if embed_uri.contains("/app.bsky.feed.post/") {
                // sortAt is GENERATED ALWAYS; creator is unread by rsky/atproto appview (verified) so neither is written.
                client
                    .execute(
                        "INSERT INTO quote (uri, cid, subject, \"subjectCid\", \"createdAt\", \"indexedAt\")
                         VALUES ($1, $2, $3, $4, $5, $6)
                         ON CONFLICT DO NOTHING",
                        &[&post_uri, &post_cid, &embed_uri, &embed_cid, &created_at, &indexed_at],
                    )
                    .await?;

                // Update quoteCount for quoted post
                client
                    .execute(
                        "INSERT INTO post_agg (uri, \"quoteCount\")
                         SELECT $1::varchar, COUNT(*) FROM quote WHERE subject = $1
                         ON CONFLICT (uri) DO UPDATE SET \"quoteCount\" = EXCLUDED.\"quoteCount\"",
                        &[&embed_uri],
                    )
                    .await?;

                // Generate quote notification
                if let Ok(quoted_uri) = AtUri::new(embed_uri.to_owned(), None) {
                    let quoted_author = quoted_uri.get_hostname();
                    if quoted_author != creator {
                        let sort_at = if indexed_at < created_at {
                            indexed_at
                        } else {
                            created_at
                        };
                        if let Err(e) = client
                            .execute(
                                "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"reasonSubject\", \"sortAt\")
                                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                                 ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                                &[&quoted_author, &creator, &post_uri, &post_cid, &"quote", &Some(embed_uri), &sort_at],
                            )
                            .await
                        {
                            tracing::warn!("failed to insert quote notification for {post_uri}: {e}");
                        }
                    }
                }
            }
        }

        Ok(())
    }

    async fn delete_post(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.post/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();

        let deleted = client
            .query(
                "DELETE FROM post WHERE uri = $1 RETURNING creator, \"replyParent\"",
                &[&uri],
            )
            .await?;
        client
            .execute("DELETE FROM feed_item WHERE uri = $1", &[&uri])
            .await?;
        client
            .execute(
                "DELETE FROM post_media_time WHERE \"postUri\" = $1",
                &[&uri],
            )
            .await?;

        if let Some(row) = deleted.first() {
            if let Some(creator) = row.get::<_, Option<String>>(0) {
                client
                    .execute(
                        "UPDATE profile_agg SET \"postsCount\" = GREATEST(\"postsCount\" - 1, 0) WHERE did = $1",
                        &[&creator],
                    )
                    .await?;
            }
            if let Some(parent) = row.get::<_, Option<String>>(1) {
                client
                    .execute(
                        "INSERT INTO post_agg (uri, \"replyCount\")
                         SELECT $1::varchar, COUNT(*) FROM post
                         WHERE \"replyParent\" = $1
                           AND (\"violatesThreadGate\" IS NULL OR \"violatesThreadGate\" = false)
                         ON CONFLICT (uri) DO UPDATE SET \"replyCount\" = EXCLUDED.\"replyCount\"",
                        &[&parent],
                    )
                    .await?;
            }
        }

        Ok(())
    }

    /// Index a community post stub arriving from the firehose.
    /// The full content was already stored via community.blacksky.feed.submitPost XRPC.
    /// This just updates the CID on the existing `community_post` row.
    async fn index_community_post_stub(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri = format!("at://{did}/community.blacksky.feed.post/{rkey}");

        let rows = client
            .execute(
                "UPDATE community_post SET cid = $1, \"indexedAt\" = $2 WHERE uri = $3",
                &[&cid, &indexed_at, &uri],
            )
            .await?;

        if rows == 0 {
            tracing::debug!(
                "community post stub for {} not found in community_post table (content not yet submitted)",
                uri
            );
        } else {
            tracing::info!("updated community post stub cid for {}", uri);
        }

        Ok(())
    }

    async fn delete_community_post(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri = format!("at://{did}/community.blacksky.feed.post/{rkey}");
        client
            .execute("DELETE FROM community_post WHERE uri = $1", &[&uri])
            .await?;
        tracing::info!("deleted community post {}", uri);
        Ok(())
    }

    async fn index_like(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.like/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let Some((subject, subject_cid)) = subject_strong_ref(record) else {
            tracing::warn!("dropping {uri}: subject strongRef lacks a uri or cid");
            return Ok(());
        };
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        let via = record
            .get("via")
            .and_then(|v| v.get("uri"))
            .and_then(|v| v.as_str());
        let via_cid = record
            .get("via")
            .and_then(|v| v.get("cid"))
            .and_then(|v| v.as_str());

        let row_count = client
            .execute(
                "INSERT INTO \"like\" (uri, cid, creator, subject, \"subjectCid\", via, \"viaCid\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &subject, &subject_cid, &via, &via_cid, &created_at, &indexed_at],
            )
            .await?;

        if row_count > 0 && !subject.is_empty() {
            if let Ok(subject_uri) = AtUri::new(subject.to_owned(), None) {
                let subject_author = subject_uri.get_hostname();
                if subject_author != did {
                    if let Err(e) = client
                        .execute(
                            "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"reasonSubject\", \"sortAt\")
                             VALUES ($1, $2, $3, $4, $5, $6, $7)
                             ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                            &[&subject_author, &did, &uri, &cid, &"like", &Some(subject), &indexed_at],
                        )
                        .await
                    {
                        tracing::warn!("failed to insert like notification for {uri}: {e}");
                    }
                }

                // like-via-repost: notify the reposter whose repost was liked through
                if let Some(via_uri_str) = via {
                    if let Ok(via_uri) = AtUri::new(via_uri_str.to_owned(), None) {
                        let reposter = via_uri.get_hostname();
                        if reposter != did {
                            drop(
                                client
                                    .execute(
                                        "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"reasonSubject\", \"sortAt\")
                                         VALUES ($1, $2, $3, $4, $5, $6, $7)
                                         ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                                        &[&reposter, &did, &uri, &cid, &"like-via-repost", &Some(via_uri_str), &indexed_at],
                                    )
                                    .await,
                            );
                        }
                    }
                }
            }
        }

        if !subject.is_empty() {
            client
                .execute(
                    "INSERT INTO post_agg (uri, \"likeCount\")
                     SELECT $1::varchar, COUNT(*) FROM \"like\" WHERE subject = $1
                     ON CONFLICT (uri) DO UPDATE SET \"likeCount\" = EXCLUDED.\"likeCount\"",
                    &[&subject],
                )
                .await?;
        }

        Ok(())
    }

    async fn delete_like(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.like/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();

        let deleted = client
            .query(
                "DELETE FROM \"like\" WHERE uri = $1 RETURNING subject",
                &[&uri],
            )
            .await?;

        if let Some(subject) = deleted.first().and_then(|r| r.get::<_, Option<String>>(0)) {
            client
                .execute(
                    "INSERT INTO post_agg (uri, \"likeCount\")
                     SELECT $1::varchar, COUNT(*) FROM \"like\" WHERE subject = $1
                     ON CONFLICT (uri) DO UPDATE SET \"likeCount\" = EXCLUDED.\"likeCount\"",
                    &[&subject],
                )
                .await?;
        }

        Ok(())
    }

    async fn index_follow(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
        rev: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.follow/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let subject = record.get("subject").and_then(|v| v.as_str()).unwrap_or("");
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);
        let (via, via_cid) = Self::extract_via(record);

        // Ensure the follow subject also has an actor row (cached)
        if !subject.is_empty() && !ACTOR_CACHE.contains_key(subject) {
            Self::ensure_actor_exists(client, subject, indexed_at).await?;
            if ACTOR_CACHE.len() < ACTOR_CACHE_MAX_SIZE {
                ACTOR_CACHE.insert(subject.to_owned(), ());
            }
        }

        let row_count = client
            .execute(
                "INSERT INTO follow (uri, cid, creator, \"subjectDid\", \"createdAt\", \"indexedAt\", via, \"viaCid\")
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &subject, &created_at, &indexed_at, &via, &via_cid],
            )
            .await?;

        if row_count == 0 {
            // Lost on (creator, subjectDid) or already indexed: keep it aside
            // if another follow holds the pair (INF-154).
            if let Some(candidate) = duplicates::Candidate::new(
                "app.bsky.graph.follow",
                &uri,
                did,
                cid,
                rev,
                indexed_at,
                record,
            ) {
                duplicates::keep(client, "app.bsky.graph.follow", &[candidate]).await?;
            }
        } else {
            if let Err(e) = client
                .execute(
                    "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"reasonSubject\", \"sortAt\")
                     VALUES ($1, $2, $3, $4, $5, $6, $7)
                     ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                    &[&subject, &did, &uri, &cid, &"follow", &None::<String>, &indexed_at],
                )
                .await
            {
                tracing::warn!("failed to insert follow notification for {uri}: {e}");
            }

            client
                .execute(
                    "INSERT INTO profile_agg (did, \"followersCount\")
                     VALUES ($1, 1)
                     ON CONFLICT (did) DO UPDATE SET \"followersCount\" = profile_agg.\"followersCount\" + 1",
                    &[&subject],
                )
                .await?;

            client
                .execute(
                    "INSERT INTO profile_agg (did, \"followsCount\")
                     VALUES ($1, 1)
                     ON CONFLICT (did) DO UPDATE SET \"followsCount\" = profile_agg.\"followsCount\" + 1",
                    &[&did],
                )
                .await?;
        }

        Ok(())
    }

    async fn delete_follow(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.follow/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();

        // Fetch creator and subjectDid before deleting so we can decrement aggregate counts
        let row = client
            .query_opt(
                "SELECT creator, \"subjectDid\" FROM follow WHERE uri = $1",
                &[&uri],
            )
            .await?;

        client
            .execute("DELETE FROM follow WHERE uri = $1", &[&uri])
            .await?;

        if let Some(row) = row {
            let creator: String = row.get("creator");
            let subject_did: String = row.get("subjectDid");

            client
                .execute(
                    "UPDATE profile_agg SET \"followsCount\" = GREATEST(\"followsCount\" - 1, 0) WHERE did = $1",
                    &[&creator],
                )
                .await?;

            client
                .execute(
                    "UPDATE profile_agg SET \"followersCount\" = GREATEST(\"followersCount\" - 1, 0) WHERE did = $1",
                    &[&subject_did],
                )
                .await?;
        }

        Ok(())
    }

    async fn index_repost(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
        rev: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.repost/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let Some((subject, subject_cid)) = subject_strong_ref(record) else {
            tracing::warn!("dropping {uri}: subject strongRef lacks a uri or cid");
            return Ok(());
        };
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        let via = record
            .get("via")
            .and_then(|v| v.get("uri"))
            .and_then(|v| v.as_str());
        let via_cid = record
            .get("via")
            .and_then(|v| v.get("cid"))
            .and_then(|v| v.as_str());

        let row_count = client
            .execute(
                "INSERT INTO repost (uri, cid, creator, subject, \"subjectCid\", via, \"viaCid\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &subject, &subject_cid, &via, &via_cid, &created_at, &indexed_at],
            )
            .await?;

        if row_count == 0 {
            // Lost on (creator, subject) or already indexed: keep it aside if
            // another repost holds the pair (INF-154).
            if let Some(candidate) = duplicates::Candidate::new(
                "app.bsky.feed.repost",
                &uri,
                did,
                cid,
                rev,
                indexed_at,
                record,
            ) {
                duplicates::keep(client, "app.bsky.feed.repost", &[candidate]).await?;
            }
        }

        // sortAt is the earlier of indexedAt and createdAt
        let sort_at = if indexed_at < created_at {
            indexed_at
        } else {
            created_at
        };

        // feed_item for repost: postUri is the subject (reposted post)
        client
            .execute(
                "INSERT INTO feed_item (type, uri, cid, \"postUri\", \"originatorDid\", \"sortAt\")
                 VALUES ('repost', $1, $2, $3, $4, $5)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &subject, &did, &sort_at],
            )
            .await?;

        if row_count > 0 && !subject.is_empty() {
            if let Ok(subject_uri) = AtUri::new(subject.to_owned(), None) {
                let subject_author = subject_uri.get_hostname();
                if subject_author != did {
                    if let Err(e) = client
                        .execute(
                            "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"reasonSubject\", \"sortAt\")
                             VALUES ($1, $2, $3, $4, $5, $6, $7)
                             ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                            &[&subject_author, &did, &uri, &cid, &"repost", &Some(subject), &indexed_at],
                        )
                        .await
                    {
                        tracing::warn!("failed to insert repost notification for {uri}: {e}");
                    }
                }

                // repost-via-repost: notify the reposter whose repost was re-reposted through
                if let Some(via_uri_str) = via {
                    if let Ok(via_uri) = AtUri::new(via_uri_str.to_owned(), None) {
                        let original_reposter = via_uri.get_hostname();
                        if original_reposter != did {
                            drop(
                                client
                                    .execute(
                                        "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"reasonSubject\", \"sortAt\")
                                         VALUES ($1, $2, $3, $4, $5, $6, $7)
                                         ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                                        &[&original_reposter, &did, &uri, &cid, &"repost-via-repost", &Some(via_uri_str), &indexed_at],
                                    )
                                    .await,
                            );
                        }
                    }
                }
            }
        }

        if !subject.is_empty() {
            client
                .execute(
                    "INSERT INTO post_agg (uri, \"repostCount\")
                     SELECT $1::varchar, COUNT(*) FROM repost WHERE subject = $1
                     ON CONFLICT (uri) DO UPDATE SET \"repostCount\" = EXCLUDED.\"repostCount\"",
                    &[&subject],
                )
                .await?;
        }

        Ok(())
    }

    async fn delete_repost(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.repost/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();

        let deleted = client
            .query(
                "DELETE FROM repost WHERE uri = $1 RETURNING subject",
                &[&uri],
            )
            .await?;
        client
            .execute("DELETE FROM feed_item WHERE uri = $1", &[&uri])
            .await?;

        if let Some(subject) = deleted.first().and_then(|r| r.get::<_, Option<String>>(0)) {
            client
                .execute(
                    "INSERT INTO post_agg (uri, \"repostCount\")
                     SELECT $1::varchar, COUNT(*) FROM repost WHERE subject = $1
                     ON CONFLICT (uri) DO UPDATE SET \"repostCount\" = EXCLUDED.\"repostCount\"",
                    &[&subject],
                )
                .await?;
        }

        Ok(())
    }

    async fn index_block(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
        rev: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.block/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let subject = record.get("subject").and_then(|v| v.as_str()).unwrap_or("");
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        // Ensure the block subject also has an actor row (cached)
        if !subject.is_empty() && !ACTOR_CACHE.contains_key(subject) {
            Self::ensure_actor_exists(client, subject, indexed_at).await?;
            if ACTOR_CACHE.len() < ACTOR_CACHE_MAX_SIZE {
                ACTOR_CACHE.insert(subject.to_owned(), ());
            }
        }

        let row_count = client
            .execute(
                "INSERT INTO actor_block (uri, cid, creator, \"subjectDid\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &subject, &created_at, &indexed_at],
            )
            .await?;

        if row_count == 0 {
            // Lost on (creator, subjectDid) or already indexed: keep it aside
            // if another block holds the pair (INF-154).
            if let Some(candidate) = duplicates::Candidate::new(
                "app.bsky.graph.block",
                &uri,
                did,
                cid,
                rev,
                indexed_at,
                record,
            ) {
                duplicates::keep(client, "app.bsky.graph.block", &[candidate]).await?;
            }
        }

        Ok(())
    }

    async fn delete_block(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.block/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM actor_block WHERE uri = $1", &[&uri])
            .await?;
        Ok(())
    }

    async fn index_profile(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        if rkey != "self" {
            return Ok(());
        }

        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.actor.profile/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let display_name = sanitize_opt(record.get("displayName").and_then(|v| v.as_str()));
        let description = sanitize_opt(record.get("description").and_then(|v| v.as_str()));
        let avatar_cid = record
            .get("avatar")
            .and_then(|v| v.get("ref"))
            .and_then(|v| v.get("$link"))
            .and_then(|v| v.as_str());
        let banner_cid = record
            .get("banner")
            .and_then(|v| v.get("ref"))
            .and_then(|v| v.get("$link"))
            .and_then(|v| v.as_str());
        let joined_via_uri = record
            .get("joinedViaStarterPack")
            .and_then(|v| v.get("uri"))
            .and_then(|v| v.as_str());
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        let row_count = client
            .execute(
                "INSERT INTO profile (uri, cid, creator, \"displayName\", description, \"avatarCid\", \"bannerCid\", \"joinedViaStarterPackUri\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                 ON CONFLICT (uri) DO UPDATE SET
                   cid = EXCLUDED.cid,
                   \"displayName\" = EXCLUDED.\"displayName\",
                   description = EXCLUDED.description,
                   \"avatarCid\" = EXCLUDED.\"avatarCid\",
                   \"bannerCid\" = EXCLUDED.\"bannerCid\",
                   \"indexedAt\" = EXCLUDED.\"indexedAt\"",
                &[&uri, &cid, &did, &display_name, &description, &avatar_cid, &banner_cid, &joined_via_uri, &created_at, &indexed_at],
            )
            .await?;

        if row_count > 0 {
            if let Some(starter_pack_uri_str) = joined_via_uri {
                if let Ok(starter_pack_uri) = AtUri::new(starter_pack_uri_str.to_owned(), None) {
                    let starter_pack_author = starter_pack_uri.get_hostname();
                    if let Err(e) = client
                        .execute(
                            "INSERT INTO notification (did, author, \"recordUri\", \"recordCid\", reason, \"reasonSubject\", \"sortAt\")
                             VALUES ($1, $2, $3, $4, $5, $6, $7)
                             ON CONFLICT (did, \"recordUri\", reason) DO NOTHING",
                            &[&starter_pack_author, &did, &uri, &cid, &"starterpack-joined", &Some(starter_pack_uri_str), &indexed_at],
                        )
                        .await
                    {
                        tracing::warn!("failed to insert starterpack-joined notification for {uri}: {e}");
                    }
                }
            }
        }

        Ok(())
    }

    async fn delete_profile(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.actor.profile/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM profile WHERE uri = $1", &[&uri])
            .await?;
        Ok(())
    }

    async fn index_feed_generator(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.generator/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let feed_did = record.get("did").and_then(|v| v.as_str());
        let display_name = sanitize_opt(record.get("displayName").and_then(|v| v.as_str()));
        let description = sanitize_opt(record.get("description").and_then(|v| v.as_str()));
        let description_facets = record
            .get("descriptionFacets")
            .map(std::string::ToString::to_string);
        let avatar_cid = record
            .get("avatar")
            .and_then(|v| v.get("ref"))
            .and_then(|v| v.get("$link"))
            .and_then(|v| v.as_str());
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        client
            .execute(
                "INSERT INTO feed_generator (uri, cid, creator, \"feedDid\", \"displayName\", description, \"descriptionFacets\", \"avatarCid\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                 ON CONFLICT (uri) DO UPDATE SET
                   cid = EXCLUDED.cid,
                   \"displayName\" = EXCLUDED.\"displayName\",
                   description = EXCLUDED.description,
                   \"descriptionFacets\" = EXCLUDED.\"descriptionFacets\",
                   \"avatarCid\" = EXCLUDED.\"avatarCid\",
                   \"indexedAt\" = EXCLUDED.\"indexedAt\"",
                &[&uri, &cid, &did, &feed_did, &display_name, &description, &description_facets, &avatar_cid, &created_at, &indexed_at],
            )
            .await?;

        Ok(())
    }

    async fn delete_feed_generator(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.generator/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM feed_generator WHERE uri = $1", &[&uri])
            .await?;
        Ok(())
    }

    async fn index_list(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.list/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let name = sanitize_opt(record.get("name").and_then(|v| v.as_str()));
        let purpose = record.get("purpose").and_then(|v| v.as_str());
        let description = sanitize_opt(record.get("description").and_then(|v| v.as_str()));
        let description_facets = record
            .get("descriptionFacets")
            .map(std::string::ToString::to_string);
        let avatar_cid = record
            .get("avatar")
            .and_then(|v| v.get("ref"))
            .and_then(|v| v.get("$link"))
            .and_then(|v| v.as_str());
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        client
            .execute(
                "INSERT INTO list (uri, cid, creator, name, purpose, description, \"descriptionFacets\", \"avatarCid\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                 ON CONFLICT (uri) DO UPDATE SET
                   cid = EXCLUDED.cid,
                   name = EXCLUDED.name,
                   description = EXCLUDED.description,
                   \"descriptionFacets\" = EXCLUDED.\"descriptionFacets\",
                   \"avatarCid\" = EXCLUDED.\"avatarCid\",
                   \"indexedAt\" = EXCLUDED.\"indexedAt\"",
                &[&uri, &cid, &did, &name, &purpose, &description, &description_facets, &avatar_cid, &created_at, &indexed_at],
            )
            .await?;

        Ok(())
    }

    async fn delete_list(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.list/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM list WHERE uri = $1", &[&uri])
            .await?;
        Ok(())
    }

    async fn index_list_item(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.listitem/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let list_uri = record.get("list").and_then(|v| v.as_str());
        let subject = record.get("subject").and_then(|v| v.as_str());
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        // Ensure the list item subject also has an actor row
        if let Some(subj) = subject {
            if !subj.is_empty() {
                Self::ensure_actor_exists(client, subj, indexed_at).await?;
            }
        }

        client
            .execute(
                "INSERT INTO list_item (uri, cid, creator, \"listUri\", \"subjectDid\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &list_uri, &subject, &created_at, &indexed_at],
            )
            .await?;

        Ok(())
    }

    async fn delete_list_item(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.listitem/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM list_item WHERE uri = $1", &[&uri])
            .await?;
        Ok(())
    }

    async fn index_list_block(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.listblock/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let subject = record.get("subject").and_then(|v| v.as_str());
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        client
            .execute(
                "INSERT INTO list_block (uri, cid, creator, \"subjectUri\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &subject, &created_at, &indexed_at],
            )
            .await?;

        Ok(())
    }

    async fn delete_list_block(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.graph.listblock/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM list_block WHERE uri = $1", &[&uri])
            .await?;
        Ok(())
    }

    async fn index_starter_pack(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(
            format!("at://{did}/app.bsky.graph.starterpack/{rkey}"),
            None,
        )
        .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let name = record.get("name").and_then(|v| v.as_str());
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        client
            .execute(
                "INSERT INTO starter_pack (uri, cid, creator, name, \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (uri) DO UPDATE SET
                   cid = EXCLUDED.cid,
                   name = EXCLUDED.name,
                   \"indexedAt\" = EXCLUDED.\"indexedAt\"",
                &[&uri, &cid, &did, &name, &created_at, &indexed_at],
            )
            .await?;

        Ok(())
    }

    async fn delete_starter_pack(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(
            format!("at://{did}/app.bsky.graph.starterpack/{rkey}"),
            None,
        )
        .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM starter_pack WHERE uri = $1", &[&uri])
            .await?;
        Ok(())
    }

    async fn index_labeler(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        // An account's labeler service is its `self` record; Bluesky's indexer
        // ignores the rest (indexing/plugins/labeler.ts). Storing them gave a
        // few accounts several rows, and the AppView's "is this account a
        // labeler" lookup then failed every request that showed one (EUR-647).
        if rkey != "self" {
            return Ok(());
        }
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.labeler.service/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        client
            .execute(
                "INSERT INTO labeler (uri, cid, creator, \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &created_at, &indexed_at],
            )
            .await?;

        Ok(())
    }

    async fn delete_labeler(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.labeler.service/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM labeler WHERE uri = $1", &[&uri])
            .await?;
        Ok(())
    }

    async fn index_threadgate(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.threadgate/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let post_uri = record.get("post").and_then(|v| v.as_str());
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        client
            .execute(
                "INSERT INTO thread_gate (uri, cid, creator, \"postUri\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &post_uri, &created_at, &indexed_at],
            )
            .await?;

        // Set hasThreadGate flag on the associated post so the hydrator knows
        // to load threadgate rules when computing viewer.replyDisabled
        if let Some(post_uri) = post_uri {
            client
                .execute(
                    "UPDATE post SET \"hasThreadGate\" = true WHERE uri = $1",
                    &[&post_uri],
                )
                .await?;
        }

        Ok(())
    }

    async fn delete_threadgate(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.threadgate/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM thread_gate WHERE uri = $1", &[&uri])
            .await?;

        // Clear hasThreadGate flag on the associated post
        let post_uri = format!("at://{did}/app.bsky.feed.post/{rkey}");
        client
            .execute(
                "UPDATE post SET \"hasThreadGate\" = false WHERE uri = $1",
                &[&post_uri],
            )
            .await?;

        Ok(())
    }

    async fn index_postgate(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.postgate/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        let post_uri = record.get("post").and_then(|v| v.as_str());
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        client
            .execute(
                "INSERT INTO post_gate (uri, cid, creator, \"postUri\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &did, &post_uri, &created_at, &indexed_at],
            )
            .await?;

        // Set hasPostGate flag on the associated post so the hydrator knows
        // to load postgate rules when computing viewer.embeddingDisabled
        if let Some(post_uri) = post_uri {
            client
                .execute(
                    "UPDATE post SET \"hasPostGate\" = true WHERE uri = $1",
                    &[&post_uri],
                )
                .await?;
        }

        Ok(())
    }

    async fn delete_postgate(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.feed.postgate/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM post_gate WHERE uri = $1", &[&uri])
            .await?;

        // Clear hasPostGate flag on the associated post
        let post_uri = format!("at://{did}/app.bsky.feed.post/{rkey}");
        client
            .execute(
                "UPDATE post SET \"hasPostGate\" = false WHERE uri = $1",
                &[&post_uri],
            )
            .await?;

        Ok(())
    }

    #[allow(clippy::unused_async)]
    async fn index_chat_declaration(
        _client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        _record: &serde_json::Value,
        _cid: &str,
        _indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(
            format!("at://{did}/chat.bsky.actor.declaration/{rkey}"),
            None,
        )
        .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;

        if uri_obj.get_rkey() != "self" {
            return Ok(());
        }

        Ok(())
    }

    #[allow(clippy::unused_async)]
    async fn delete_chat_declaration(
        _client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(
            format!("at://{did}/chat.bsky.actor.declaration/{rkey}"),
            None,
        )
        .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;

        if uri_obj.get_rkey() != "self" {
            return Ok(());
        }

        Ok(())
    }

    #[allow(clippy::unused_async)]
    async fn index_notif_declaration(
        _client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        _record: &serde_json::Value,
        _cid: &str,
        _indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        // Placeholder - this record type is only indexed in the generic record table
        let uri_obj = AtUri::new(
            format!("at://{did}/app.bsky.notification.declaration/{rkey}"),
            None,
        )
        .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;

        if uri_obj.get_rkey() != "self" {
            return Ok(());
        }

        Ok(())
    }

    #[allow(clippy::unused_async)]
    async fn delete_notif_declaration(
        _client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        // Placeholder - this record type is only indexed in the generic record table
        let uri_obj = AtUri::new(
            format!("at://{did}/app.bsky.notification.declaration/{rkey}"),
            None,
        )
        .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;

        if uri_obj.get_rkey() != "self" {
            return Ok(());
        }

        Ok(())
    }

    #[allow(clippy::unused_async)]
    async fn index_status(
        _client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        _record: &serde_json::Value,
        _cid: &str,
        _indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        // Placeholder - app.bsky.actor.status table doesn't exist in production schema
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.actor.status/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;

        if uri_obj.get_rkey() != "self" {
            return Ok(());
        }

        Ok(())
    }

    #[allow(clippy::unused_async)]
    async fn delete_status(
        _client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        // Placeholder - app.bsky.actor.status table doesn't exist in production schema
        let uri_obj = AtUri::new(format!("at://{did}/app.bsky.actor.status/{rkey}"), None)
            .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;

        if uri_obj.get_rkey() != "self" {
            return Ok(());
        }

        Ok(())
    }

    async fn index_verification(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
        record: &serde_json::Value,
        cid: &str,
        indexed_at: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(
            format!("at://{did}/app.bsky.graph.verification/{rkey}"),
            None,
        )
        .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();

        // Extract fields from the verification record
        let subject = record.get("subject").and_then(|v| v.as_str()).unwrap_or("");
        let handle = record.get("handle").and_then(|v| v.as_str()).unwrap_or("");
        let display_name = sanitize_text(
            record
                .get("displayName")
                .and_then(|v| v.as_str())
                .unwrap_or(""),
        );
        let created_at = record
            .get("createdAt")
            .and_then(|v| v.as_str())
            .unwrap_or(indexed_at);

        client
            .execute(
                "INSERT INTO verification (uri, cid, rkey, creator, subject, handle, \"displayName\", \"createdAt\", \"indexedAt\")
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 ON CONFLICT DO NOTHING",
                &[&uri, &cid, &rkey, &did, &subject, &handle, &display_name, &created_at, &indexed_at],
            )
            .await?;

        Ok(())
    }

    async fn delete_verification(
        client: &deadpool_postgres::Client,
        did: &str,
        rkey: &str,
    ) -> Result<(), WintermuteError> {
        let uri_obj = AtUri::new(
            format!("at://{did}/app.bsky.graph.verification/{rkey}"),
            None,
        )
        .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
        let uri = uri_obj.to_string();
        client
            .execute("DELETE FROM verification WHERE uri = $1", &[&uri])
            .await?;
        Ok(())
    }
}

/// DIDs picked by the handle sweep and not yet finished, in pick order, with
/// whether each came from the stale non-NULL query. `add` skips DIDs already
/// queued or in flight, so overlapping fetches never resolve a row twice.
#[derive(Default)]
pub(crate) struct SweepQueue {
    pending: std::collections::VecDeque<(String, bool)>,
    active: std::collections::HashSet<String>,
}

impl SweepQueue {
    /// Queues the new DIDs of a fetch (the first `stale_count` are stale
    /// non-NULL picks); returns how many were new.
    pub(crate) fn add(&mut self, dids: Vec<String>, stale_count: usize) -> usize {
        let mut added = 0;
        for (i, did) in dids.into_iter().enumerate() {
            if self.active.insert(did.clone()) {
                self.pending.push_back((did, i < stale_count));
                added += 1;
            }
        }
        added
    }

    /// The next DID to start; it stays active until `done`.
    pub(crate) fn next(&mut self) -> Option<(String, bool)> {
        self.pending.pop_front()
    }

    pub(crate) fn done(&mut self, did: &str) {
        self.active.remove(did);
    }

    /// DIDs waiting to start (not counting those in flight).
    pub(crate) fn len(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
}

/// Handle-sweep progress over a 30s window, for the periodic log line.
struct SweepWindow {
    since: std::time::Instant,
    started_stale: u64,
    started_null: u64,
    finished: u64,
    resolved: u64,
}

impl SweepWindow {
    fn new() -> Self {
        Self {
            since: std::time::Instant::now(),
            started_stale: 0,
            started_null: 0,
            finished: 0,
            resolved: 0,
        }
    }

    const fn started(&mut self, stale: bool) {
        if stale {
            self.started_stale += 1;
        } else {
            self.started_null += 1;
        }
    }

    fn finished(&mut self, resolved: bool) {
        self.finished += 1;
        self.resolved += u64::from(resolved);
    }

    fn report(&mut self, in_flight: usize, total_resolved: u64) -> Option<String> {
        let secs = self.since.elapsed().as_secs_f64();
        if secs < 30.0 {
            return None;
        }
        #[allow(clippy::cast_precision_loss)]
        let rate = self.finished as f64 / secs;
        let line = format!(
            "handle resolution: {}/{} resolved in {secs:.0}s ({rate:.1}/s; started stale={}, null={}; in flight {in_flight}; total resolved: {total_resolved})",
            self.resolved, self.finished, self.started_stale, self.started_null
        );
        *self = Self::new();
        Some(line)
    }
}

/// A like/repost subject strongRef as (uri, cid), or None when either is
/// missing or empty. Such a record is invalid (a strongRef requires both) and
/// is dropped: the COPY path rendered the missing cid as `""` under `NULL ''`, so
/// one such record violated `subject_cid NOT NULL` and failed every like/repost
/// in its batch, requeued with it indefinitely.
pub(crate) fn subject_strong_ref(record: &serde_json::Value) -> Option<(&str, &str)> {
    let subject = record.get("subject")?;
    let uri = subject.get("uri")?.as_str().filter(|v| !v.is_empty())?;
    let cid = subject.get("cid")?.as_str().filter(|v| !v.is_empty())?;
    Some((uri, cid))
}
