//! After the swap: puts the `via` saved in `<table>_rw_via` into the own
//! tables (INF-137).
//!
//! wintermute has written a like's, repost's or follow's `via` into its own
//! table only since 3 Aug 2026. For older rows the `via` was only in the
//! `record` copy, which the copy dropped after saving the `via` into the
//! side table. The `AppView` builds these records from the own tables, so
//! until this runs it serves them without their `via`.
//!
//! The side table no longer changes after the swap, so it is read in page
//! chunks, each in one short transaction. A saved `via` goes into its own
//! row only if that row
//!
//! - exists (an unlike or unfollow since the copy removed it);
//! - has neither `via` nor `viaCid`, so nothing is ever overwritten;
//! - was indexed before the run's `prepare`. A row indexed later was written
//!   by a wintermute that stores `via` itself. If it has none, the record was
//!   deleted and created again without one, and the saved `via` belongs to
//!   the old version.
//!
//! Rows another transaction holds are skipped (`SKIP LOCKED`), so the fill
//! never waits on wintermute and can't deadlock with it. Their chunk stays
//! queued, and the next run picks them up.
//!
//! `--check` makes the same pass without writing and counts, for each saved
//! `via`, whether its own row has it, has another one, still lacks it, is
//! newer, or is gone. A complete check of all three types with nothing
//! missing is what `cleanup --drop-via` needs.
//!
//! The chunks of each pass are kept in `<table>_rw_fill`, so a pass can be
//! stopped and run again. Like every stage it holds the run's lock: to swap
//! back during the safety window, stop it first (stop file or Ctrl-C).

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use tokio_postgres::{Client, GenericClient};
use tracing::{info, warn};

use super::copy::LOOKUP_PLANNER;
use super::rules::Kind;
use super::{
    LOCK_TIMEOUT, Mode, Target, connect, exists, is_lock_error, lock_job, meta, need, state_get,
    state_set,
};

/// The types whose own tables have `via` and `viaCid`.
pub const VIA_KINDS: [Kind; 3] = [Kind::Like, Kind::Repost, Kind::Follow];

/// Tries per chunk when a lock wait runs out or a deadlock is reported.
const CHUNK_ATTEMPTS: u32 = 5;

#[derive(Debug, Clone)]
pub struct FillViaOpts {
    /// Which own tables to fill (or check): like, repost, follow.
    pub kinds: Vec<Kind>,
    /// Count only; write nothing.
    pub check: bool,
    /// Read one chunk in this many (1 = every chunk).
    pub every: i64,
    pub workers: usize,
    /// Pages of the side table per chunk, when a pass starts.
    pub chunk_pages: i64,
    /// Stop after the chunks in progress once this file exists.
    pub stop_file: Option<PathBuf>,
    /// Do at most this many chunks in this run.
    pub max_chunks: Option<usize>,
    /// Start the pass over: its chunks are forgotten first.
    pub restart: bool,
}

/// What a pass found, summed over its chunks.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FillCounts {
    /// Saved vias of the kinds asked for.
    pub rows: u64,
    /// Written into their own row by this pass.
    pub filled: u64,
    /// The own row has exactly the saved via (including those just filled).
    pub same: u64,
    /// The own row has another via: left as it is.
    pub other: u64,
    /// The own row still lacks it and could take it: a held row skipped
    /// by the fill, or, in a check, not filled yet.
    pub missing: u64,
    /// The own row lacks it but was indexed after `prepare`: left as it is.
    pub newer: u64,
    /// No own row any more.
    pub no_own_row: u64,
}

impl FillCounts {
    const fn add(&mut self, o: &Self) {
        self.rows += o.rows;
        self.filled += o.filled;
        self.same += o.same;
        self.other += o.other;
        self.missing += o.missing;
        self.newer += o.newer;
        self.no_own_row += o.no_own_row;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillViaReport {
    /// The pass's name in `<table>_rw_fill`.
    pub pass: String,
    /// Chunks done in this run.
    pub chunks: u64,
    /// Chunks of the pass still to do (or, for a fill, with held rows left).
    pub left: i64,
    /// The whole pass so far.
    pub totals: FillCounts,
}

impl FillViaReport {
    /// Every chunk done and nothing missing.
    #[must_use]
    pub const fn complete(&self) -> bool {
        self.left == 0 && self.totals.missing == 0
    }
}

/// Parses `like`, `repost`, `follow`.
pub fn parse_kinds(list: &[String]) -> Result<Vec<Kind>> {
    let mut kinds = Vec::new();
    for s in list {
        let kind = VIA_KINDS
            .into_iter()
            .find(|k| k.name() == s.trim())
            .ok_or_else(|| eyre!("{s}: the kinds with a via are like, repost and follow"))?;
        if !kinds.contains(&kind) {
            kinds.push(kind);
        }
    }
    if kinds.is_empty() {
        bail!("name at least one kind: like, repost, follow");
    }
    kinds.sort();
    Ok(kinds)
}

/// The pass's name: what it does, to which kinds, and its sample.
#[must_use]
pub fn pass_name(check: bool, kinds: &[Kind], every: i64) -> String {
    let mut sorted = kinds.to_vec();
    sorted.sort();
    sorted.dedup();
    let names: Vec<&str> = sorted.iter().map(|k| k.name()).collect();
    let mut name = format!(
        "{}:{}",
        if check { "check" } else { "fill" },
        names.join(",")
    );
    if every > 1 {
        let _ = write!(name, ":every{every}");
    }
    name
}

/// `<table>_rw_fill`, created on first use.
fn fill_table_sql(t: &Target) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {} (pass text NOT NULL, id integer NOT NULL, \
           first_page bigint NOT NULL, end_page bigint NOT NULL, done_at timestamptz, \
           rows bigint, filled bigint, same bigint, other bigint, missing bigint, newer bigint, \
           no_own_row bigint, seconds real, PRIMARY KEY (pass, id))",
        t.aux("fill")
    )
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
    filled: AtomicU64,
    missing: AtomicU64,
}

struct Shared {
    url: String,
    t: Target,
    pass: String,
    kinds: Vec<Kind>,
    check: bool,
    cutoff: String,
    queue: Mutex<VecDeque<Chunk>>,
    stop: Arc<AtomicBool>,
    stop_file: Option<PathBuf>,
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

/// Fills (or checks) the chunks of a pass not done yet. Stops early, after
/// the chunks in progress, when `stop` is set or the stop file appears; run
/// it again to go on.
pub async fn fill_via(
    url: &str,
    t: &Target,
    o: &FillViaOpts,
    stop: Arc<AtomicBool>,
) -> Result<FillViaReport> {
    let _lock = lock_job(url, t).await?;
    let control = connect(url).await?;
    let m = meta(&control, t).await?;
    if m.mode != Mode::DropDuplicates {
        bail!("{} was moved as it is: it has no via table", t.table);
    }
    need(&control, t, "swapped", "swap").await?;
    need(&control, t, "indexes_done", "build-indexes").await?;
    if !exists(&control, &t.aux("via")).await? {
        bail!("{} is gone", t.aux_name("via"));
    }
    if o.every < 1 || o.chunk_pages < 1 {
        bail!("--every and --chunk-pages are at least 1");
    }
    let kinds = {
        let mut k = o.kinds.clone();
        k.sort();
        k.dedup();
        k
    };
    if kinds.is_empty() || kinds.iter().any(|k| !VIA_KINDS.contains(k)) {
        bail!("the kinds with a via are like, repost and follow");
    }
    for kind in &kinds {
        if !exists(&control, &t.q(kind.own_table())).await? {
            bail!("{} is missing", kind.own_table());
        }
    }
    control.batch_execute(&fill_table_sql(t)).await?;
    check_via_table(&control, t, o.restart).await?;
    let cutoff = cutoff(&control, t).await?;
    let pass = pass_name(o.check, &kinds, o.every);

    if o.restart {
        control
            .execute(
                &format!("DELETE FROM {} WHERE pass = $1", t.aux("fill")),
                &[&pass],
            )
            .await?;
    }
    plan_chunks(&control, t, &pass, o).await?;
    let mut todo: VecDeque<Chunk> = control
        .query(
            &format!(
                "SELECT id, first_page, end_page FROM {} \
                 WHERE pass = $1 AND (done_at IS NULL OR ($2 AND missing > 0)) ORDER BY id",
                t.aux("fill")
            ),
            &[&pass, &!o.check],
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
        "fill-via: pass {pass}, {} chunks ({todo_pages} pages) with {} workers; \
         own rows indexed before {cutoff} only",
        todo.len(),
        o.workers
    );

    let shared = Arc::new(Shared {
        url: url.to_owned(),
        t: t.clone(),
        pass: pass.clone(),
        kinds,
        check: o.check,
        cutoff,
        queue: Mutex::new(todo),
        stop,
        stop_file: o.stop_file.clone(),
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
            warn!("fill-via: worker failed: {e:#}");
            first_error.get_or_insert(e);
        }
    }
    reporter.abort();
    if let Some(e) = first_error {
        return Err(e);
    }
    let (left, totals) = pass_totals(&control, t, &pass, !o.check).await?;
    Ok(FillViaReport {
        pass,
        chunks: shared.progress.chunks.load(Ordering::SeqCst),
        left,
        totals,
    })
}

/// The run's `prepare`, written as `indexedAt` writes time: own rows
/// indexed before it may take a saved via.
pub async fn cutoff(c: &(impl GenericClient + Sync), t: &Target) -> Result<String> {
    let prepared = need(c, t, "prepared_at", "prepare").await?;
    Ok(c.query_one(
        "SELECT to_char($1::text::timestamptz AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')",
        &[&prepared],
    )
    .await?
    .get(0))
}

/// The side table must be the one the passes' page ranges were made for.
/// After a rewrite of it (VACUUM FULL, CLUSTER) every pass has to start
/// over, which `restart` allows.
async fn check_via_table(c: &(impl GenericClient + Sync), t: &Target, restart: bool) -> Result<()> {
    let node: i64 = c
        .query_one(
            "SELECT pg_relation_filenode(to_regclass($1))::bigint",
            &[&t.aux("via")],
        )
        .await?
        .get(0);
    match state_get(c, t, "via_filenode").await? {
        Some(v) if v == node.to_string() => return Ok(()),
        Some(v) if !restart => bail!(
            "{} was rewritten (file {v}, now {node}): its page ranges no longer hold; \
             run again with --restart, and every pass starts over",
            t.aux_name("via")
        ),
        Some(v) => {
            warn!(
                "fill-via: {} was rewritten (file {v}, now {node}): every pass starts over",
                t.aux_name("via")
            );
            c.execute(&format!("DELETE FROM {}", t.aux("fill")), &[])
                .await?;
        }
        None => {}
    }
    state_set(c, t, "via_filenode", &node.to_string()).await
}

/// Lists the pass's chunks, once.
async fn plan_chunks(c: &Client, t: &Target, pass: &str, o: &FillViaOpts) -> Result<()> {
    let fill = t.aux("fill");
    let planned: i64 = c
        .query_one(
            &format!("SELECT count(*) FROM {fill} WHERE pass = $1"),
            &[&pass],
        )
        .await?
        .get(0);
    if planned > 0 {
        return Ok(());
    }
    let pages: i64 = c
        .query_one(
            "SELECT (pg_relation_size(to_regclass($1)) / current_setting('block_size')::bigint)::bigint",
            &[&t.aux("via")],
        )
        .await?
        .get(0);
    let n = c
        .execute(
            &format!(
                "INSERT INTO {fill} (pass, id, first_page, end_page) \
                 SELECT $1::text, i, i::bigint * $2::bigint, least((i::bigint + 1) * $2::bigint, $3::bigint) \
                 FROM generate_series(0, (($3::bigint + $2::bigint - 1) / $2::bigint)::int - 1) AS i \
                 WHERE i::bigint % $4::bigint = 0"
            ),
            &[&pass, &o.chunk_pages, &pages, &o.every],
        )
        .await?;
    info!(
        "fill-via: pass {pass} planned: {n} chunks of {} pages ({pages} pages in {})",
        o.chunk_pages,
        t.aux_name("via")
    );
    Ok(())
}

/// Chunks left, and the counts of every chunk done.
async fn pass_totals(
    c: &(impl GenericClient + Sync),
    t: &Target,
    pass: &str,
    held_count_as_left: bool,
) -> Result<(i64, FillCounts)> {
    let r = c
        .query_one(
            &format!(
                "SELECT count(*) FILTER (WHERE done_at IS NULL OR ($2 AND missing > 0)), \
                   coalesce(sum(rows), 0)::bigint, coalesce(sum(filled), 0)::bigint, \
                   coalesce(sum(same), 0)::bigint, coalesce(sum(other), 0)::bigint, \
                   coalesce(sum(missing), 0)::bigint, coalesce(sum(newer), 0)::bigint, \
                   coalesce(sum(no_own_row), 0)::bigint \
                 FROM {} WHERE pass = $1",
                t.aux("fill")
            ),
            &[&pass, &held_count_as_left],
        )
        .await?;
    let n = |i: usize| u64::try_from(r.get::<_, i64>(i)).unwrap_or(0);
    Ok((
        r.get(0),
        FillCounts {
            rows: n(1),
            filled: n(2),
            same: n(3),
            other: n(4),
            missing: n(5),
            newer: n(6),
            no_own_row: n(7),
        },
    ))
}

/// Every pass so far with its counts, for `status`.
pub async fn passes(c: &Client, t: &Target) -> Result<Vec<(String, i64, i64, FillCounts)>> {
    if !exists(c, &t.aux("fill")).await? {
        return Ok(Vec::new());
    }
    let names: Vec<(String, i64, i64)> = c
        .query(
            &format!(
                "SELECT pass, count(*) FILTER (WHERE done_at IS NOT NULL), count(*) FROM {} \
                 GROUP BY pass ORDER BY min(done_at) NULLS LAST, pass",
                t.aux("fill")
            ),
            &[],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    let mut out = Vec::new();
    for (pass, done, total) in names {
        let (_, counts) = pass_totals(c, t, &pass, false).await?;
        out.push((pass, done, total, counts));
    }
    Ok(out)
}

/// Whether a complete check of like, repost and follow found nothing
/// missing: the condition for dropping the via table.
pub async fn checked_complete(c: &Client, t: &Target) -> Result<bool> {
    let want = pass_name(true, &VIA_KINDS, 1);
    if !exists(c, &t.aux("fill")).await? {
        return Ok(false);
    }
    let (left, totals) = pass_totals(c, t, &want, false).await?;
    let planned: i64 = c
        .query_one(
            &format!("SELECT count(*) FROM {} WHERE pass = $1", t.aux("fill")),
            &[&want],
        )
        .await?
        .get(0);
    Ok(planned > 0 && left == 0 && totals.missing == 0)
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
            "fill-via: {} chunks, {pages} pages ({:.0} MB/s), saved vias {} filled {} missing {}; about {eta_h:.1} h left",
            p.chunks.load(Ordering::SeqCst),
            rate * 8192.0 / 1e6,
            p.rows.load(Ordering::SeqCst),
            p.filled.load(Ordering::SeqCst),
            p.missing.load(Ordering::SeqCst),
        );
    }
}

async fn worker(sh: &Shared) -> Result<()> {
    let mut c = connect(&sh.url).await?;
    c.batch_execute(LOOKUP_PLANNER).await?;
    loop {
        if sh.stopping() {
            break;
        }
        let next = sh
            .queue
            .lock()
            .map_err(|_| eyre!("queue poisoned"))?
            .pop_front();
        let Some(chunk) = next else { break };
        let mut attempt = 0;
        let counts = loop {
            attempt += 1;
            match do_chunk(&mut c, sh, chunk).await {
                Ok(counts) => break counts,
                Err(e) if is_lock_error(&e) && attempt < CHUNK_ATTEMPTS => {
                    warn!(
                        "fill-via: chunk {} busy, trying again in 5 s ({attempt}/{CHUNK_ATTEMPTS}): {e:#}",
                        chunk.id
                    );
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                Err(e) => return Err(e),
            }
        };
        let p = &sh.progress;
        p.chunks.fetch_add(1, Ordering::SeqCst);
        p.pages.fetch_add(
            u64::try_from(chunk.end - chunk.first).unwrap_or(0),
            Ordering::SeqCst,
        );
        p.rows.fetch_add(counts.rows, Ordering::SeqCst);
        p.filled.fetch_add(counts.filled, Ordering::SeqCst);
        p.missing.fetch_add(counts.missing, Ordering::SeqCst);
    }
    Ok(())
}

/// The chunk's saved vias of one kind.
fn via_rows_sql(t: &Target, chunk: Chunk) -> String {
    format!(
        "SELECT uri, via, via_cid FROM {} r \
         WHERE r.ctid >= '({},0)'::tid AND r.ctid < '({},0)'::tid AND r.kind = $1",
        t.aux("via"),
        chunk.first,
        chunk.end
    )
}

/// Writes the saved vias into the own rows that can take them, skipping
/// rows another transaction holds.
fn fill_sql(t: &Target, kind: Kind, chunk: Chunk) -> String {
    format!(
        "WITH v AS MATERIALIZED ({rows}), \
         l AS (SELECT o.uri, v.via, v.via_cid FROM {own} o JOIN v ON o.uri = v.uri \
               WHERE o.via IS NULL AND o.\"viaCid\" IS NULL AND o.\"indexedAt\" < $2 \
               FOR UPDATE OF o SKIP LOCKED) \
         UPDATE {own} o SET via = l.via, \"viaCid\" = l.via_cid FROM l WHERE o.uri = l.uri",
        rows = via_rows_sql(t, chunk),
        own = t.q(kind.own_table())
    )
}

/// Sorts each saved via of the chunk by what its own row holds.
fn count_sql(t: &Target, kind: Kind, chunk: Chunk) -> String {
    format!(
        "WITH v AS MATERIALIZED ({rows}) \
         SELECT count(*)::bigint, \
           count(*) FILTER (WHERE o.uri IS NULL)::bigint, \
           count(*) FILTER (WHERE o.uri IS NOT NULL AND o.via IS NULL AND o.\"viaCid\" IS NULL \
                              AND o.\"indexedAt\" < $2)::bigint, \
           count(*) FILTER (WHERE o.uri IS NOT NULL AND o.via IS NULL AND o.\"viaCid\" IS NULL \
                              AND o.\"indexedAt\" >= $2)::bigint, \
           count(*) FILTER (WHERE o.via = v.via AND o.\"viaCid\" = v.via_cid)::bigint, \
           count(*) FILTER (WHERE (o.via IS NOT NULL OR o.\"viaCid\" IS NOT NULL) \
                              AND NOT coalesce(o.via = v.via AND o.\"viaCid\" = v.via_cid, false))::bigint \
         FROM v LEFT JOIN {own} o ON o.uri = v.uri",
        rows = via_rows_sql(t, chunk),
        own = t.q(kind.own_table())
    )
}

/// One chunk in one transaction: fill (unless checking), count, mark done.
async fn do_chunk(c: &mut Client, sh: &Shared, chunk: Chunk) -> Result<FillCounts> {
    let started = Instant::now();
    let tx = c.transaction().await?;
    tx.batch_execute(&format!("SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'"))
        .await?;
    let mut counts = FillCounts::default();
    for &kind in &sh.kinds {
        let name = kind.name();
        if !sh.check {
            counts.filled += tx
                .execute(&fill_sql(&sh.t, kind, chunk), &[&name, &sh.cutoff])
                .await?;
        }
        let r = tx
            .query_one(&count_sql(&sh.t, kind, chunk), &[&name, &sh.cutoff])
            .await?;
        let n = |i: usize| u64::try_from(r.get::<_, i64>(i)).unwrap_or(0);
        let k = FillCounts {
            rows: n(0),
            filled: 0,
            no_own_row: n(1),
            missing: n(2),
            newer: n(3),
            same: n(4),
            other: n(5),
        };
        if k.no_own_row + k.missing + k.newer + k.same + k.other != k.rows {
            bail!(
                "chunk {} ({name}): the counts don't add up: {k:?}",
                chunk.id
            );
        }
        counts.add(&k);
    }
    let i = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    tx.execute(
        &format!(
            "UPDATE {} SET done_at = now(), rows = $3, filled = $4, same = $5, other = $6, \
               missing = $7, newer = $8, no_own_row = $9, seconds = $10 \
             WHERE pass = $1 AND id = $2",
            sh.t.aux("fill")
        ),
        &[
            &sh.pass,
            &chunk.id,
            &i(counts.rows),
            &i(counts.filled),
            &i(counts.same),
            &i(counts.other),
            &i(counts.missing),
            &i(counts.newer),
            &i(counts.no_own_row),
            &(started.elapsed().as_secs_f32()),
        ],
    )
    .await?;
    tx.commit().await?;
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_parse_sorted_and_once() {
        let s = |v: &[&str]| v.iter().map(|x| (*x).to_owned()).collect::<Vec<_>>();
        assert_eq!(
            parse_kinds(&s(&["follow", "like", "follow"])).unwrap(),
            vec![Kind::Like, Kind::Follow]
        );
        assert!(parse_kinds(&s(&["block"])).is_err());
        assert!(parse_kinds(&s(&["likes"])).is_err());
        assert!(parse_kinds(&[]).is_err());
    }

    #[test]
    fn pass_names_say_what_where_and_how_much() {
        assert_eq!(
            pass_name(false, &[Kind::Follow, Kind::Repost], 1),
            "fill:repost,follow"
        );
        assert_eq!(
            pass_name(true, &[Kind::Follow, Kind::Like, Kind::Repost], 1),
            "check:like,repost,follow"
        );
        assert_eq!(pass_name(true, &[Kind::Like], 100), "check:like:every100");
    }
}
