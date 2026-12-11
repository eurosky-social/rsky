//! `dry-run`: reads a sample of `record` and counts what the rules would
//! drop and keep, by type and reason, without writing anything and without
//! `prepare`. It reads and sorts each sampled chunk with the copy's own
//! code, own-table lookups included, so it also measures how long those
//! take. And it measures the archive: the dropped rows as CSV, and
//! compressed.
//!
//! For a move as it is (`keep-all`), [`dry_run_move`] measures the reads,
//! the new heap at the fill factor and, with saved vias, how many rows
//! would take one and how long the lookups take.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use tokio_postgres::Client;
use tracing::info;

use super::copy::{LOOKUP_PLANNER, chunk_transaction, read_chunk, sort_rows};
use super::{RECORD_COLUMNS, Target, ViaFill, connect, exists};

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
    let pages = source_pages(&control, t).await?;
    let picked = pick_chunks(pages, o.chunk_pages, o.every);
    info!(
        "dry-run: {} chunks of {} pages each ({pages} pages) with {} workers",
        picked.len(),
        o.chunk_pages,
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

/// The source's size in pages.
async fn source_pages(c: &Client, t: &Target) -> Result<i64> {
    Ok(c.query_one(
        "SELECT (pg_relation_size(to_regclass($1)) / current_setting('block_size')::bigint)::bigint",
        &[&t.source()],
    )
    .await?
    .get(0))
}

/// One chunk in `every`, from the middle of each run of `every` (the first
/// chunk if there are fewer), as `(first page, end page)`.
fn pick_chunks(pages: i64, chunk_pages: i64, every: i64) -> VecDeque<(i64, i64)> {
    let chunks = (pages + chunk_pages - 1) / chunk_pages;
    (0..chunks)
        .filter(|i| i % every == every / 2 || (chunks <= every / 2 && *i == 0))
        .map(|i| (i * chunk_pages, ((i + 1) * chunk_pages).min(pages)))
        .collect()
}

#[derive(Debug, Clone)]
pub struct MoveDryRunOpts {
    pub workers: usize,
    pub chunk_pages: i64,
    /// Read one chunk in this many.
    pub every: i64,
    /// The new table's fill factor; the source's if not given.
    pub fillfactor: Option<u8>,
    /// The run whose saved vias the move would write (`record`).
    pub via_from: Option<String>,
}

/// Rows of one month (of `indexedAt`) that may take a saved via, and those
/// that have one.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MonthCounts {
    pub eligible: u64,
    pub filled: u64,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct MoveDryRunReport {
    pub pages_total: u64,
    pub pages_read: u64,
    pub chunks: u64,
    pub rows: u64,
    /// The rows read, as heap tuples with their line pointers.
    pub tuple_bytes: u64,
    pub fillfactor: u8,
    /// `(from, cutoff)` of the saved vias, if the move would write them.
    pub via: Option<(String, String)>,
    pub months: BTreeMap<String, MonthCounts>,
    /// What the saved vias would add to the rows that take them.
    pub via_bytes: u64,
    /// Reading the chunks; then reading them again (now cached) with the
    /// via lookups. Summed over the workers.
    pub read_seconds: f64,
    pub lookup_seconds: f64,
    pub wall_seconds: f64,
    pub workers: usize,
}

impl MoveDryRunReport {
    fn merge(&mut self, o: Self) {
        self.pages_read += o.pages_read;
        self.chunks += o.chunks;
        self.rows += o.rows;
        self.tuple_bytes += o.tuple_bytes;
        self.via_bytes += o.via_bytes;
        self.read_seconds += o.read_seconds;
        self.lookup_seconds += o.lookup_seconds;
        for (month, m) in o.months {
            let e = self.months.entry(month).or_default();
            e.eligible += m.eligible;
            e.filled += m.filled;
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

    /// The new heap for the rows read, in bytes: 8 KB pages filled to the
    /// fill factor, after the 24-byte page header. An estimate: it leaves
    /// out the space a page can't use for want of room for one more row.
    #[must_use]
    pub fn heap_bytes(&self, with_via: bool) -> f64 {
        let usable = 8192.0 - 24.0 - 8192.0 * f64::from(100 - self.fillfactor.min(100)) / 100.0;
        #[allow(clippy::cast_precision_loss)]
        let bytes = (self.tuple_bytes + if with_via { self.via_bytes } else { 0 }) as f64;
        bytes / usable * 8192.0
    }

    #[must_use]
    pub fn eligible(&self) -> u64 {
        self.months.values().map(|m| m.eligible).sum()
    }

    #[must_use]
    pub fn filled(&self) -> u64 {
        self.months.values().map(|m| m.filled).sum()
    }
}

/// `dry-run` of a move as it is (keep-all). Read-only; needs no `prepare`.
///
/// Reads a sample of the source and measures what the copy would read and
/// write; with `via_from`, also how many rows would take a saved via, by
/// month, and how long those lookups take.
pub async fn dry_run_move(url: &str, t: &Target, o: &MoveDryRunOpts) -> Result<MoveDryRunReport> {
    let control = connect(url).await?;
    if !exists(&control, &t.source()).await? {
        bail!("{} doesn't exist", t.source());
    }
    if o.chunk_pages < 1 || o.every < 1 {
        bail!("chunk pages and the sampling step must be at least 1");
    }
    let fillfactor = match o.fillfactor {
        Some(f) if (10..=100).contains(&f) => f,
        Some(f) => bail!("fill factor {f}: it must be between 10 and 100"),
        None => {
            let f: i32 = control
                .query_one(
                    "SELECT coalesce((SELECT option_value::int FROM pg_options_to_table(c.reloptions) \
                     WHERE option_name = 'fillfactor'), 100) FROM pg_class c WHERE c.oid = to_regclass($1)",
                    &[&t.source()],
                )
                .await?
                .get(0);
            u8::try_from(f)?
        }
    };
    let via = match &o.via_from {
        None => None,
        Some(from) => Some(ViaFill::resolve(&control, t, from).await?),
    };
    let pages = source_pages(&control, t).await?;
    let picked = pick_chunks(pages, o.chunk_pages, o.every);
    info!(
        "dry-run: {} chunks of {} pages each ({pages} pages) with {} workers{}",
        picked.len(),
        o.chunk_pages,
        o.workers,
        via.as_ref().map_or_else(String::new, |v| format!(
            ", with the {} vias {} saved before {}",
            v.kind, v.from, v.cutoff
        ))
    );
    let started = Instant::now();
    let queue = Arc::new(Mutex::new(picked));
    let mut tasks = Vec::new();
    for _ in 0..o.workers.max(1) {
        let (url, t, queue, via) = (url.to_owned(), t.clone(), Arc::clone(&queue), via.clone());
        tasks.push(tokio::spawn(async move {
            let mut c = connect(&url).await?;
            c.batch_execute(&format!(
                "SET default_transaction_read_only = on; {LOOKUP_PLANNER}"
            ))
            .await?;
            let mut report = MoveDryRunReport::default();
            loop {
                let next = queue
                    .lock()
                    .map_err(|_| eyre!("queue poisoned"))?
                    .pop_front();
                let Some((first, end)) = next else { break };
                report.merge(sample_move_chunk(&mut c, &t, via.as_ref(), first, end).await?);
                let left = queue.lock().map_or(0, |q| q.len());
                if left % 100 == 0 {
                    info!("dry-run: {left} chunks left");
                }
            }
            Ok::<_, color_eyre::Report>(report)
        }));
    }
    let mut report = MoveDryRunReport {
        pages_total: u64::try_from(pages)?,
        fillfactor,
        via: via.map(|v| (v.from, v.cutoff)),
        workers: o.workers.max(1),
        ..MoveDryRunReport::default()
    };
    for task in tasks {
        report.merge(task.await??);
    }
    report.wall_seconds = started.elapsed().as_secs_f64();
    Ok(report)
}

/// One sampled chunk in one read-only snapshot: read it, then read it again
/// with the via lookups the copy would make.
async fn sample_move_chunk(
    c: &mut Client,
    t: &Target,
    via: Option<&ViaFill>,
    first: i64,
    end: i64,
) -> Result<MoveDryRunReport> {
    let mut rep = MoveDryRunReport {
        pages_read: u64::try_from(end - first)?,
        chunks: 1,
        ..MoveDryRunReport::default()
    };
    let range = format!("r.ctid >= '({first},0)'::tid AND r.ctid < '({end},0)'::tid");
    let tx = chunk_transaction(c, true).await?;
    let started = Instant::now();
    // A heap tuple is its row, padded to 8 bytes, plus a 4-byte line pointer.
    let row = tx
        .query_one(
            &format!(
                "SELECT count(*)::bigint, coalesce(sum((pg_column_size(r.*) + 7) / 8 * 8 + 4), 0)::bigint \
                 FROM {} r WHERE {range}",
                t.source()
            ),
            &[],
        )
        .await?;
    rep.read_seconds = started.elapsed().as_secs_f64();
    rep.rows = u64::try_from(row.get::<_, i64>(0))?;
    rep.tuple_bytes = u64::try_from(row.get::<_, i64>(1))?;
    if let Some(v) = via {
        let started = Instant::now();
        let rows = tx
            .query(
                &format!(
                    "SELECT left(r.\"indexedAt\", 7), count(*)::bigint, count(sv.via)::bigint, \
                     coalesce(sum(pg_column_size(sv.via) + pg_column_size(sv.via_cid)), 0)::bigint \
                     FROM {src} r{join} WHERE {range} AND {eligible} GROUP BY 1",
                    src = t.source(),
                    join = v.join("r"),
                    eligible = v.eligible("r"),
                ),
                &[],
            )
            .await?;
        rep.lookup_seconds = started.elapsed().as_secs_f64();
        for row in &rows {
            let month: Option<String> = row.get(0);
            let m = rep.months.entry(month.unwrap_or_default()).or_default();
            m.eligible += u64::try_from(row.get::<_, i64>(1))?;
            m.filled += u64::try_from(row.get::<_, i64>(2))?;
            rep.via_bytes += u64::try_from(row.get::<_, i64>(3))?;
        }
    }
    tx.commit().await?;
    Ok(rep)
}
