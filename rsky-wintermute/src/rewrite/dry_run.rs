//! `dry-run`: reads a sample of `record` and counts what the rules would
//! drop and keep, by type and reason, without writing anything and without
//! `prepare`. Own-table rows are looked up directly. Also measures the
//! archive: the dropped rows as CSV, and compressed.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use futures::{TryStreamExt, pin_mut};
use tokio_postgres::Client;
use tokio_postgres::binary_copy::BinaryCopyOutStream;
use tracing::info;

use super::copy::{RECORD_SELECT, RECORD_TYPES, RecordRow};
use super::rules::{self, Keep, Kind};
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

#[derive(Debug, Default, Clone, PartialEq, Eq)]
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
    let queue = Arc::new(Mutex::new(picked));
    let mut tasks = Vec::new();
    for _ in 0..o.workers.max(1) {
        let (url, t, queue, level) = (url.to_owned(), t.clone(), Arc::clone(&queue), o.level);
        tasks.push(tokio::spawn(async move {
            let c = connect(&url).await?;
            c.batch_execute("SET default_transaction_read_only = on")
                .await?;
            let mut report = DryRunReport::default();
            loop {
                let next = queue
                    .lock()
                    .map_err(|_| eyre!("queue poisoned"))?
                    .pop_front();
                let Some((first, end)) = next else { break };
                report.merge(sample_chunk(&c, &t, first, end, level).await?);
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
        ..DryRunReport::default()
    };
    for task in tasks {
        report.merge(task.await??);
    }
    Ok(report)
}

fn value_bytes(r: &RecordRow) -> u64 {
    (r.uri.len()
        + r.cid.len()
        + r.did.len()
        + r.json.len()
        + r.indexed_at.len()
        + r.takedown.as_ref().map_or(0, String::len)
        + r.tags.as_ref().map_or(0, |t| t.0.len())
        + r.rev.as_ref().map_or(0, String::len)) as u64
}

async fn sample_chunk(
    c: &Client,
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
    let stream = c
        .copy_out(&format!(
            "COPY (SELECT {RECORD_SELECT} FROM {} r WHERE r.ctid >= '({first},0)'::tid AND r.ctid < '({end},0)'::tid) \
             TO STDOUT (FORMAT binary)",
            t.source()
        ))
        .await?;
    let rows = BinaryCopyOutStream::new(stream, &RECORD_TYPES);
    pin_mut!(rows);
    let mut candidates: BTreeMap<Kind, Vec<(RecordRow, bool)>> = BTreeMap::new();
    while let Some(row) = rows.try_next().await? {
        let r = RecordRow::read(&row)?;
        rep.rows += 1;
        let Some(kind) = rules::kind_of(&r.uri) else {
            rep.other_rows += 1;
            rep.bytes_kept += value_bytes(&r);
            continue;
        };
        let counts = rep.kinds.entry(kind.name()).or_default();
        counts.rows += 1;
        match rules::shape(&r.uri, &r.json, r.takedown.is_some(), r.tags.is_some()) {
            Err(reason) => {
                *counts.kept.entry(reason.name()).or_default() += 1;
                rep.bytes_kept += value_bytes(&r);
            }
            Ok(cand) => candidates
                .entry(kind)
                .or_default()
                .push((r, cand.via.is_some())),
        }
    }
    let mut csv = Vec::new();
    for (kind, rows) in candidates {
        let uris: Vec<&str> = rows.iter().map(|(r, _)| r.uri.as_str()).collect();
        let held: HashSet<String> = c
            .query(
                &format!(
                    "SELECT uri::text FROM {} WHERE uri = ANY($1::text[])",
                    t.q(kind.own_table())
                ),
                &[&uris],
            )
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        let counts = rep.kinds.entry(kind.name()).or_default();
        for (r, has_via) in rows {
            if held.contains(&r.uri) {
                counts.dropped += 1;
                counts.dropped_with_via += u64::from(has_via);
                rep.bytes_dropped += value_bytes(&r);
                r.csv(&mut csv);
            } else {
                *counts.kept.entry(Keep::NoOwnRow.name()).or_default() += 1;
                rep.bytes_kept += value_bytes(&r);
            }
        }
    }
    rep.csv_bytes = csv.len() as u64;
    if !csv.is_empty() {
        rep.zstd_bytes = zstd::bulk::compress(&csv, level)?.len() as u64;
    }
    Ok(rep)
}
