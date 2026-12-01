//! Stage 3: the copy, one chunk of pages per short transaction.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use futures::{TryStreamExt, pin_mut};
use tokio_postgres::binary_copy::{BinaryCopyInWriter, BinaryCopyOutRow, BinaryCopyOutStream};
use tokio_postgres::types::{Json, Type};
use tokio_postgres::{Client, GenericClient};
use tracing::{info, warn};

use super::rules::{self, Keep};
use super::{
    Meta, Mode, RawJsonb, Target, archive, connect, ident, lock_job, meta, need, refuse, state_get,
    state_set,
};

/// The column types of `record`, in order (see [`super::RECORD_COLUMNS`]).
pub const RECORD_TYPES: [Type; 8] = [
    Type::VARCHAR,
    Type::VARCHAR,
    Type::VARCHAR,
    Type::TEXT,
    Type::VARCHAR,
    Type::VARCHAR,
    Type::JSONB,
    Type::VARCHAR,
];

pub const RECORD_SELECT: &str = "uri, cid, did, json, \"indexedAt\", \"takedownRef\", tags, rev";

#[derive(Debug, Clone)]
pub struct ArchiveOpts {
    pub dir: PathBuf,
    /// A segment is closed once it reaches this size.
    pub segment_bytes: u64,
    /// The copy pauses while more than this waits in `dir` for the uploader.
    pub max_pending_bytes: u64,
    /// zstd level.
    pub level: i32,
}

#[derive(Debug, Clone)]
pub struct CopyOpts {
    pub workers: usize,
    /// Required for the drop rules: every dropped row goes into it.
    pub archive: Option<ArchiveOpts>,
    /// The copy stops after the chunks in progress once this file exists.
    pub stop_file: Option<PathBuf>,
    /// Copy at most this many chunks in this run.
    pub max_chunks: Option<usize>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CopyReport {
    pub chunks: u64,
    pub rows: u64,
    pub kept: u64,
    pub dropped: u64,
    pub via: u64,
    /// Every chunk is done.
    pub finished: bool,
}

/// A row of `record` as the copy reads and writes it.
#[derive(Debug, Clone)]
pub struct RecordRow {
    pub uri: String,
    pub cid: String,
    pub did: String,
    pub json: String,
    pub indexed_at: String,
    pub takedown: Option<String>,
    pub tags: Option<RawJsonb>,
    pub rev: Option<String>,
}

impl RecordRow {
    pub fn read(row: &BinaryCopyOutRow) -> Result<Self> {
        Ok(Self {
            uri: row.try_get(0)?,
            cid: row.try_get(1)?,
            did: row.try_get(2)?,
            json: row.try_get(3)?,
            indexed_at: row.try_get(4)?,
            takedown: row.try_get(5)?,
            tags: row.try_get(6)?,
            rev: row.try_get(7)?,
        })
    }

    /// The archive's CSV line for this row.
    pub fn csv(&self, buf: &mut Vec<u8>) {
        let tags = self
            .tags
            .as_ref()
            .and_then(|t| t.0.split_first())
            .and_then(|(_, text)| std::str::from_utf8(text).ok());
        archive::csv_line(
            buf,
            &[
                Some(&self.uri),
                Some(&self.cid),
                Some(&self.did),
                Some(&self.json),
                Some(&self.indexed_at),
                self.takedown.as_deref(),
                tags,
                self.rev.as_deref(),
            ],
        );
    }
}

#[derive(Debug, Default, Clone)]
struct Counts {
    rows: u64,
    kept: u64,
    dropped: u64,
    via: u64,
    reasons: BTreeMap<&'static str, u64>,
}

impl Counts {
    fn keep(&mut self, reason: Keep) {
        self.kept += 1;
        *self.reasons.entry(reason.name()).or_default() += 1;
    }
}

#[derive(Debug, Clone, Copy)]
struct Chunk {
    id: i32,
    first: i64,
    end: i64,
}

#[derive(Default)]
struct Progress {
    chunks: AtomicU64,
    pages: AtomicU64,
    rows: AtomicU64,
    kept: AtomicU64,
    dropped: AtomicU64,
    via: AtomicU64,
}

struct Shared {
    url: String,
    t: Target,
    m: Meta,
    untyped: HashSet<String>,
    queue: Mutex<VecDeque<Chunk>>,
    stop: Arc<AtomicBool>,
    stop_file: Option<PathBuf>,
    archive: Option<ArchiveOpts>,
    seq: Arc<AtomicU64>,
    manifest: tokio::sync::Mutex<()>,
    progress: Progress,
}

impl Shared {
    fn stopping(&self) -> bool {
        if self.stop_file.as_ref().is_some_and(|p| p.exists()) {
            self.stop.store(true, Ordering::SeqCst);
        }
        self.stop.load(Ordering::SeqCst)
    }
}

/// Copies the chunks not done yet. Stops early, after the chunks in
/// progress, when `stop` is set or the stop file appears; run it again to
/// go on.
pub async fn copy(
    url: &str,
    t: &Target,
    o: &CopyOpts,
    stop: Arc<AtomicBool>,
) -> Result<CopyReport> {
    let control = connect(url).await?;
    let _lock = lock_job(url, t).await?;
    let m = meta(&control, t).await?;
    refuse(&control, t, "swapped", "already swapped").await?;
    if state_get(&control, t, "copy_done").await?.is_some() {
        info!("copy: already done");
        return Ok(CopyReport {
            finished: true,
            ..CopyReport::default()
        });
    }
    let mut untyped = HashSet::new();
    if m.mode == Mode::DropDuplicates {
        need(&control, t, "untyped_done", "untyped").await?;
        if o.archive.is_none() {
            bail!("the drop rules need an archive directory");
        }
        let rows = control
            .query(&format!("SELECT uri FROM {}", t.aux("untyped")), &[])
            .await?;
        untyped = rows.iter().map(|r| r.get(0)).collect();
        info!("copy: {} URIs without an own-table row stay", untyped.len());
    }
    if state_get(&control, t, "copy_started").await?.is_none() {
        state_set(
            &control,
            t,
            "copy_started",
            &super::prepare::now(&control).await?,
        )
        .await?;
    }
    let manifest = tokio::sync::Mutex::new(());
    let mut seq = 0;
    if let Some(a) = &o.archive {
        std::fs::create_dir_all(&a.dir)?;
        recover(&control, t, &a.dir, &manifest).await?;
        seq = archive::max_seq(&a.dir, &t.archive_prefix())?;
        let files = control
            .query(&format!("SELECT file FROM {}", t.aux("archive")), &[])
            .await?;
        for row in files {
            let file: String = row.get(0);
            seq = seq.max(archive::seq_of(&t.archive_prefix(), &file).unwrap_or(0));
        }
    }
    let mut todo: VecDeque<Chunk> = control
        .query(
            &format!(
                "SELECT id, first_page, end_page FROM {} WHERE done_at IS NULL ORDER BY id",
                t.aux("chunk")
            ),
            &[],
        )
        .await?
        .iter()
        .map(|r| Chunk {
            id: r.get(0),
            first: r.get(1),
            end: r.get(2),
        })
        .collect();
    if let Some(max) = o.max_chunks {
        todo.truncate(max);
    }
    let todo_pages: i64 = todo.iter().map(|c| c.end - c.first).sum();
    info!(
        "copy: {} chunks ({todo_pages} pages) with {} workers",
        todo.len(),
        o.workers
    );

    let shared = Arc::new(Shared {
        url: url.to_owned(),
        t: t.clone(),
        m,
        untyped,
        queue: Mutex::new(todo),
        stop,
        stop_file: o.stop_file.clone(),
        archive: o.archive.clone(),
        seq: Arc::new(AtomicU64::new(seq)),
        manifest,
        progress: Progress::default(),
    });
    let reporter = tokio::spawn(report_progress(Arc::clone(&shared), todo_pages));
    let mut tasks = Vec::new();
    for _ in 0..o.workers.max(1) {
        let sh = Arc::clone(&shared);
        tasks.push(tokio::spawn(async move {
            let r = worker(&sh).await;
            if r.is_err() {
                sh.stop.store(true, Ordering::SeqCst);
            }
            r
        }));
    }
    let mut first_error = None;
    for task in tasks {
        if let Err(e) = task.await? {
            warn!("copy: worker failed: {e:#}");
            first_error.get_or_insert(e);
        }
    }
    reporter.abort();
    if let Some(e) = first_error {
        return Err(e);
    }
    let left: i64 = control
        .query_one(
            &format!(
                "SELECT count(*) FROM {} WHERE done_at IS NULL",
                t.aux("chunk")
            ),
            &[],
        )
        .await?
        .get(0);
    if left == 0 {
        state_set(
            &control,
            t,
            "copy_done",
            &super::prepare::now(&control).await?,
        )
        .await?;
        info!("copy: every chunk is done");
    } else {
        info!("copy: stopped with {left} chunks left");
    }
    let p = &shared.progress;
    Ok(CopyReport {
        chunks: p.chunks.load(Ordering::SeqCst),
        rows: p.rows.load(Ordering::SeqCst),
        kept: p.kept.load(Ordering::SeqCst),
        dropped: p.dropped.load(Ordering::SeqCst),
        via: p.via.load(Ordering::SeqCst),
        finished: left == 0,
    })
}

async fn report_progress(sh: Arc<Shared>, todo_pages: i64) {
    let started = Instant::now();
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    tick.tick().await;
    loop {
        tick.tick().await;
        let p = &sh.progress;
        let pages = p.pages.load(Ordering::SeqCst);
        let secs = started.elapsed().as_secs_f64().max(1.0);
        #[allow(clippy::cast_precision_loss)]
        let rate = pages as f64 / secs;
        #[allow(clippy::cast_precision_loss)]
        let left = (u64::try_from(todo_pages).unwrap_or(0).saturating_sub(pages)) as f64;
        let eta_h = if rate > 0.0 {
            left / rate / 3600.0
        } else {
            f64::INFINITY
        };
        info!(
            "copy: {} chunks, {pages} pages ({:.0} MB/s), rows {} kept {} dropped {} via {}; about {eta_h:.1} h left",
            p.chunks.load(Ordering::SeqCst),
            rate * 8192.0 / 1e6,
            p.rows.load(Ordering::SeqCst),
            p.kept.load(Ordering::SeqCst),
            p.dropped.load(Ordering::SeqCst),
            p.via.load(Ordering::SeqCst),
        );
    }
}

async fn worker(sh: &Shared) -> Result<()> {
    let mut c = connect(&sh.url).await?;
    // The change-log check must be an index lookup per row, whatever the
    // log's statistics say.
    c.batch_execute(&format!(
        "SET enable_seqscan = off; SET enable_bitmapscan = off; SET enable_hashjoin = off; \
         SET enable_mergejoin = off; SET synchronous_commit = off; SET temp_tablespaces = {}",
        ident(&sh.m.tablespace)
    ))
    .await?;
    let mut writer = sh.archive.as_ref().map(|a| {
        archive::Writer::new(
            a.dir.clone(),
            sh.t.archive_prefix(),
            a.segment_bytes,
            a.level,
            Arc::clone(&sh.seq),
        )
    });
    loop {
        if sh.stopping() {
            break;
        }
        if let Some(a) = &sh.archive {
            wait_for_uploads(sh, a).await?;
            if sh.stopping() {
                break;
            }
        }
        let next = sh
            .queue
            .lock()
            .map_err(|_| eyre!("queue poisoned"))?
            .pop_front();
        let Some(chunk) = next else { break };
        let counts = match sh.m.mode {
            Mode::DropDuplicates => {
                let w = writer.as_mut().ok_or_else(|| eyre!("no archive"))?;
                copy_drop(&mut c, sh, chunk, w).await?
            }
            Mode::KeepAll => copy_keep(&mut c, sh, chunk).await?,
        };
        let p = &sh.progress;
        p.chunks.fetch_add(1, Ordering::SeqCst);
        p.pages.fetch_add(
            u64::try_from(chunk.end - chunk.first).unwrap_or(0),
            Ordering::SeqCst,
        );
        p.rows.fetch_add(counts.rows, Ordering::SeqCst);
        p.kept.fetch_add(counts.kept, Ordering::SeqCst);
        p.dropped.fetch_add(counts.dropped, Ordering::SeqCst);
        p.via.fetch_add(counts.via, Ordering::SeqCst);
        if let (Some(w), Some(a)) = (writer.as_mut(), &sh.archive) {
            if let Some(name) = w.take_full() {
                close_segment(&c, &sh.t, &a.dir, &name, &sh.manifest).await?;
            }
        }
    }
    if let (Some(w), Some(a)) = (writer.as_mut(), &sh.archive) {
        if let Some(name) = w.take() {
            close_segment(&c, &sh.t, &a.dir, &name, &sh.manifest).await?;
        }
    }
    Ok(())
}

async fn wait_for_uploads(sh: &Shared, a: &ArchiveOpts) -> Result<()> {
    let mut said = None::<Instant>;
    loop {
        let pending = archive::pending_bytes(&a.dir, &sh.t.archive_prefix())?;
        if pending <= a.max_pending_bytes || sh.stopping() {
            return Ok(());
        }
        if said.is_none_or(|s| s.elapsed() > Duration::from_secs(300)) {
            info!("copy: {pending} archive bytes wait for the upload; pausing");
            said = Some(Instant::now());
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
}

fn tid_range(chunk: Chunk) -> String {
    format!(
        "r.ctid >= '({},0)'::tid AND r.ctid < '({},0)'::tid",
        chunk.first, chunk.end
    )
}

/// One chunk under the drop rules: read in one statement, sort in Rust,
/// write the kept rows, the vias and the archive frame, mark the chunk done.
async fn copy_drop(
    c: &mut Client,
    sh: &Shared,
    chunk: Chunk,
    writer: &mut archive::Writer,
) -> Result<Counts> {
    let started = Instant::now();
    let t = &sh.t;
    let tx = c.transaction().await?;
    let out = format!(
        "COPY (SELECT {RECORD_SELECT} FROM {src} r WHERE {range} \
         AND NOT EXISTS (SELECT 1 FROM {log} l WHERE l.key = r.uri::text)) TO STDOUT (FORMAT binary)",
        src = t.source(),
        range = tid_range(chunk),
        log = t.aux("log"),
    );
    let stream = tx.copy_out(&out).await?;
    let rows = BinaryCopyOutStream::new(stream, &RECORD_TYPES);
    pin_mut!(rows);
    let mut counts = Counts::default();
    let mut kept = Vec::new();
    let mut vias = Vec::new();
    let mut csv = Vec::new();
    while let Some(row) = rows.try_next().await? {
        let r = RecordRow::read(&row)?;
        counts.rows += 1;
        match rules::shape(&r.uri, &r.json, r.takedown.is_some(), r.tags.is_some()) {
            Err(reason) => {
                counts.keep(reason);
                kept.push(r);
            }
            Ok(_) if sh.untyped.contains(&r.uri) => {
                counts.keep(Keep::NoOwnRow);
                kept.push(r);
            }
            Ok(candidate) => {
                counts.dropped += 1;
                r.csv(&mut csv);
                if let Some(via) = candidate.via {
                    counts.via += 1;
                    vias.push((r.uri, candidate.kind.name(), via));
                }
            }
        }
    }
    write_records(&tx, &t.q(&t.new_name()), &kept).await?;
    if !vias.is_empty() {
        let sink = tx
            .copy_in(&format!(
                "COPY {} (uri, kind, via, via_cid) FROM STDIN (FORMAT binary)",
                t.aux("via")
            ))
            .await?;
        let w = BinaryCopyInWriter::new(sink, &[Type::TEXT, Type::TEXT, Type::TEXT, Type::TEXT]);
        pin_mut!(w);
        for (uri, kind, via) in &vias {
            w.as_mut().write(&[uri, kind, &via.uri, &via.cid]).await?;
        }
        w.finish().await?;
    }
    // Synced before the commit: a committed chunk always has its frame. A
    // frame whose chunk didn't commit is cut off by the next run.
    let (file, end) = if csv.is_empty() {
        (None, None)
    } else {
        let (file, _, end) = writer.append(&csv)?;
        (Some(file), Some(i64::try_from(end)?))
    };
    finish_chunk(&tx, t, chunk, &counts, file.as_deref(), end, started).await?;
    tx.commit().await?;
    Ok(counts)
}

pub async fn write_records(
    c: &tokio_postgres::Transaction<'_>,
    table: &str,
    rows: &[RecordRow],
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let sink = c
        .copy_in(&format!(
            "COPY {table} ({RECORD_SELECT}) FROM STDIN (FORMAT binary)"
        ))
        .await?;
    let w = BinaryCopyInWriter::new(sink, &RECORD_TYPES);
    pin_mut!(w);
    for r in rows {
        w.as_mut()
            .write(&[
                &r.uri,
                &r.cid,
                &r.did,
                &r.json,
                &r.indexed_at,
                &r.takedown,
                &r.tags,
                &r.rev,
            ])
            .await?;
    }
    w.finish().await?;
    Ok(())
}

/// One chunk, every row, copied inside the database.
async fn copy_keep(c: &mut Client, sh: &Shared, chunk: Chunk) -> Result<Counts> {
    let started = Instant::now();
    let t = &sh.t;
    let cols = sh.m.column_list();
    let tx = c.transaction().await?;
    let n: i64 = tx
        .query_one(
            &format!(
                "WITH ins AS (INSERT INTO {new} ({cols}) SELECT {cols} FROM {src} r WHERE {range} \
                 AND NOT EXISTS (SELECT 1 FROM {log} l WHERE l.key = r.{key}::text) RETURNING 1) \
                 SELECT count(*) FROM ins",
                new = t.q(&t.new_name()),
                src = t.source(),
                range = tid_range(chunk),
                log = t.aux("log"),
                key = ident(&sh.m.key),
            ),
            &[],
        )
        .await?
        .get(0);
    let n = u64::try_from(n)?;
    let counts = Counts {
        rows: n,
        kept: n,
        ..Counts::default()
    };
    finish_chunk(&tx, t, chunk, &counts, None, None, started).await?;
    tx.commit().await?;
    Ok(counts)
}

async fn finish_chunk(
    tx: &(impl GenericClient + Sync),
    t: &Target,
    chunk: Chunk,
    counts: &Counts,
    file: Option<&str>,
    end: Option<i64>,
    started: Instant,
) -> Result<()> {
    let n = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);
    let reasons = Json(serde_json::to_value(&counts.reasons)?);
    let updated = tx
        .execute(
            &format!(
                "UPDATE {} SET done_at = now(), rows = $2, kept = $3, dropped = $4, via = $5, \
                 kept_reasons = $6, archive_file = $7, archive_end = $8, seconds = $9 \
                 WHERE id = $1 AND done_at IS NULL",
                t.aux("chunk")
            ),
            &[
                &chunk.id,
                &n(counts.rows),
                &n(counts.kept),
                &n(counts.dropped),
                &n(counts.via),
                &reasons,
                &file,
                &end,
                &started.elapsed().as_secs_f32(),
            ],
        )
        .await?;
    if updated != 1 {
        bail!("chunk {} was done by someone else", chunk.id);
    }
    Ok(())
}

/// Brings the unfinished segments of an earlier run into order: cut each
/// back to its last committed chunk and close it.
async fn recover(
    c: &Client,
    t: &Target,
    dir: &Path,
    manifest: &tokio::sync::Mutex<()>,
) -> Result<()> {
    for name in archive::part_files(dir, &t.archive_prefix())? {
        let registered = c
            .query_opt(
                &format!(
                    "SELECT bytes, sha256 FROM {} WHERE file = $1",
                    t.aux("archive")
                ),
                &[&name],
            )
            .await?;
        if let Some(row) = registered {
            // Closed in the database but not renamed yet.
            let (bytes, sha): (i64, String) = (row.get(0), row.get(1));
            archive::truncate_part(dir, &name, u64::try_from(bytes)?)?;
            let (len, sum) = archive::checksum_part(dir, &name)?;
            if len != u64::try_from(bytes)? || sum != sha {
                bail!("archive segment {name} doesn't match its checksum");
            }
            archive::publish(dir, &name)?;
            continue;
        }
        let end: Option<i64> = c
            .query_one(
                &format!(
                    "SELECT max(archive_end) FROM {} WHERE archive_file = $1 AND done_at IS NOT NULL",
                    t.aux("chunk")
                ),
                &[&name],
            )
            .await?
            .get(0);
        match end {
            None => {
                archive::remove_part(dir, &name)?;
                info!("archive: removed {name}, none of its chunks committed");
            }
            Some(end) => {
                archive::truncate_part(dir, &name, u64::try_from(end)?)?;
                close_segment(c, t, dir, &name, manifest).await?;
                info!("archive: closed {name} at its last committed chunk");
            }
        }
    }
    Ok(())
}

/// Records a full segment's checksum, then renames it for the uploader.
async fn close_segment(
    c: &Client,
    t: &Target,
    dir: &Path,
    name: &str,
    manifest: &tokio::sync::Mutex<()>,
) -> Result<()> {
    let (bytes, sha) = archive::checksum_part(dir, name)?;
    let _guard = manifest.lock().await;
    c.execute(
        &format!(
            "INSERT INTO {archive} (file, rows, bytes, sha256, first_chunk, last_chunk) \
             SELECT $1, coalesce(sum(dropped), 0)::bigint, $2, $3, min(id), max(id) \
             FROM {chunk} WHERE archive_file = $1 AND done_at IS NOT NULL",
            archive = t.aux("archive"),
            chunk = t.aux("chunk"),
        ),
        &[&name, &i64::try_from(bytes)?, &sha],
    )
    .await?;
    archive::publish(dir, name)?;
    write_manifest(c, t, dir).await
}

/// `<prefix>-manifest.tsv`: every closed segment with its rows, size and
/// SHA-256. Rewritten whole each time; the uploader copies it along.
async fn write_manifest(c: &Client, t: &Target, dir: &Path) -> Result<()> {
    let rows = c
        .query(
            &format!(
                "SELECT file, rows, bytes, sha256, coalesce(first_chunk, -1), coalesce(last_chunk, -1), \
                 finished_at::text FROM {} ORDER BY file",
                t.aux("archive")
            ),
            &[],
        )
        .await?;
    let mut out = String::from("file\trows\tbytes\tsha256\tfirst_chunk\tlast_chunk\tfinished_at\n");
    for r in rows {
        let (file, n, bytes, sha, first, last, at): (String, i64, i64, String, i32, i32, String) = (
            r.get(0),
            r.get(1),
            r.get(2),
            r.get(3),
            r.get(4),
            r.get(5),
            r.get(6),
        );
        let _ = writeln!(out, "{file}\t{n}\t{bytes}\t{sha}\t{first}\t{last}\t{at}");
    }
    let path = dir.join(format!("{}-manifest.tsv", t.archive_prefix()));
    let tmp = dir.join(format!("{}-manifest.tsv.tmp", t.archive_prefix()));
    std::fs::write(&tmp, out)?;
    std::fs::rename(&tmp, &path)?;
    Ok(())
}
