//! `dry-run`: reads a sample of `record` and counts what the rules would
//! drop and keep, by type and reason, without writing anything and without
//! `prepare`. It reads and sorts each sampled chunk with the copy's own
//! code, own-table lookups included, so it also measures how long those
//! take. And it measures the archive: the dropped rows as CSV, and
//! compressed.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use tokio_postgres::Client;
use tracing::info;

use super::copy::{LOOKUP_PLANNER, chunk_transaction, read_chunk, sort_rows};
use super::{RECORD_COLUMNS, Target, connect};

#[derive(Debug, Clone)]
pub struct DryRunOpts {
    pub workers: usize,
    pub chunk_pages: i64,
    /// Read one chunk in this many.
    pub every: i64,
    /// zstd level for the archive measurement.
    pub level: i32,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct KindCounts {
    pub rows: u64,
    pub dropped: u64,
    pub dropped_with_via: u64,
    pub kept: BTreeMap<&'static str, u64>,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct DryRunReport {
    pub pages_total: u64,
    pub pages_read: u64,
    pub chunks: u64,
    pub rows: u64,
    /// Rows of other collections (posts, profiles, …).
    pub other_rows: u64,
    pub kinds: BTreeMap<&'static str, KindCounts>,
    /// Bytes of the values of the rows kept and dropped.
    pub bytes_kept: u64,
    pub bytes_dropped: u64,
    /// The dropped rows as archive CSV, and compressed.
    pub csv_bytes: u64,
    pub zstd_bytes: u64,
    /// Own-table URIs looked up, and the time the lookups and the reads
    /// took, summed over the workers.
    pub lookups: u64,
    pub lookup_seconds: f64,
    pub read_seconds: f64,
    /// Wall-clock time of the whole sample, and the workers that shared it.
    pub wall_seconds: f64,
    pub workers: usize,
}

impl DryRunReport {
    fn merge(&mut self, o: Self) {
        self.pages_read += o.pages_read;
        self.chunks += o.chunks;
        self.rows += o.rows;
        self.other_rows += o.other_rows;
        self.bytes_kept += o.bytes_kept;
        self.bytes_dropped += o.bytes_dropped;
        self.csv_bytes += o.csv_bytes;
        self.zstd_bytes += o.zstd_bytes;
        self.lookups += o.lookups;
        self.lookup_seconds += o.lookup_seconds;
        self.read_seconds += o.read_seconds;
        for (k, v) in o.kinds {
            let e = self.kinds.entry(k).or_default();
            e.rows += v.rows;
            e.dropped += v.dropped;
            e.dropped_with_via += v.dropped_with_via;
            for (reason, n) in v.kept {
                *e.kept.entry(reason).or_default() += n;
            }
        }
    }

    /// How many times the sample has to be taken to cover the table.
    #[must_use]
    pub fn scale(&self) -> f64 {
        #[allow(clippy::cast_precision_loss)]
        if self.pages_read == 0 {
            0.0
        } else {
            self.pages_total as f64 / self.pages_read as f64
        }
    }
}

pub async fn dry_run(url: &str, t: &Target, o: &DryRunOpts) -> Result<DryRunReport> {
    let control = connect(url).await?;
    let cols: Vec<(String, String)> = control
        .query(
            "SELECT attname::text, format_type(atttypid, atttypmod) FROM pg_attribute \
             WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
            &[&t.source()],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    let expected: Vec<(String, String)> = RECORD_COLUMNS
        .iter()
        .map(|(n, ty)| ((*n).to_owned(), (*ty).to_owned()))
        .collect();
    if cols != expected {
        bail!("{} doesn't have the columns of `record`", t.source());
    }
    if o.chunk_pages < 1 || o.every < 1 {
        bail!("chunk pages and the sampling step must be at least 1");
    }
    let pages: i64 = control
        .query_one(
            "SELECT (pg_relation_size(to_regclass($1)) / current_setting('block_size')::bigint)::bigint",
            &[&t.source()],
        )
        .await?
        .get(0);
    let chunks = (pages + o.chunk_pages - 1) / o.chunk_pages;
    let picked: VecDeque<(i64, i64)> = (0..chunks)
        .filter(|i| i % o.every == o.every / 2 || (chunks <= o.every / 2 && *i == 0))
        .map(|i| (i * o.chunk_pages, ((i + 1) * o.chunk_pages).min(pages)))
        .collect();
    info!(
        "dry-run: {} of {chunks} chunks ({pages} pages) with {} workers",
        picked.len(),
        o.workers
    );
    let started = Instant::now();
    let queue = Arc::new(Mutex::new(picked));
    let mut tasks = Vec::new();
    for _ in 0..o.workers.max(1) {
        let (url, t, queue, level) = (url.to_owned(), t.clone(), Arc::clone(&queue), o.level);
        tasks.push(tokio::spawn(async move {
            let mut c = connect(&url).await?;
            c.batch_execute(&format!(
                "SET default_transaction_read_only = on; {LOOKUP_PLANNER}"
            ))
            .await?;
            let mut report = DryRunReport::default();
            loop {
                let next = queue
                    .lock()
                    .map_err(|_| eyre!("queue poisoned"))?
                    .pop_front();
                let Some((first, end)) = next else { break };
                report.merge(sample_chunk(&mut c, &t, first, end, level).await?);
                let left = queue.lock().map_or(0, |q| q.len());
                if left % 100 == 0 {
                    info!("dry-run: {left} chunks left");
                }
            }
            Ok::<_, color_eyre::Report>(report)
        }));
    }
    let mut report = DryRunReport {
        pages_total: u64::try_from(pages)?,
        workers: o.workers.max(1),
        ..DryRunReport::default()
    };
    for task in tasks {
        report.merge(task.await??);
    }
    report.wall_seconds = started.elapsed().as_secs_f64();
    Ok(report)
}

/// One sampled chunk, sorted exactly as the copy sorts it, in one
/// read-only snapshot.
async fn sample_chunk(
    c: &mut Client,
    t: &Target,
    first: i64,
    end: i64,
    level: i32,
) -> Result<DryRunReport> {
    let mut rep = DryRunReport {
        pages_read: u64::try_from(end - first)?,
        chunks: 1,
        ..DryRunReport::default()
    };
    let tx = chunk_transaction(c, true).await?;
    let started = Instant::now();
    let rows = read_chunk(&tx, t, first, end, false).await?;
    rep.read_seconds = started.elapsed().as_secs_f64();
    let started = Instant::now();
    let sorted = sort_rows(&tx, t, rows).await?;
    rep.lookup_seconds = started.elapsed().as_secs_f64();
    rep.lookups = sorted.lookups;
    tx.commit().await?;
    for (r, kind, reason) in &sorted.kept {
        rep.rows += 1;
        rep.bytes_kept += r.value_bytes();
        match kind {
            None => rep.other_rows += 1,
            Some(kind) => {
                let counts = rep.kinds.entry(kind.name()).or_default();
                counts.rows += 1;
                *counts.kept.entry(reason.name()).or_default() += 1;
            }
        }
    }
    let mut csv = Vec::new();
    for (r, kind, via) in &sorted.dropped {
        rep.rows += 1;
        rep.bytes_dropped += r.value_bytes();
        let counts = rep.kinds.entry(kind.name()).or_default();
        counts.rows += 1;
        counts.dropped += 1;
        counts.dropped_with_via += u64::from(via.is_some());
        r.csv(&mut csv);
    }
    rep.csv_bytes = csv.len() as u64;
    if !csv.is_empty() {
        rep.zstd_bytes = zstd::bulk::compress(&csv, level)?.len() as u64;
    }
    Ok(rep)
}
