//! `verify`: compares the rewritten table with the original, key range by
//! key range, each range in one snapshot.
//!
//! * every row of the rewritten table is in the original, identical (for a
//!   move with saved vias: identical but for the via the rule gave it);
//! * every row of the original that the rewritten table lacks is one the
//!   rules drop: the standard shape, an own-table row with its URI, and its
//!   `via`, if any, in the via table.
//!
//! After the swap it compares `<table>` with `<table>_old`; before it,
//! `<table>_new` with `<table>`, leaving out keys still in the change log.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Transaction};
use tracing::info;

use super::rules::{self, Kind, Via};
use super::{Meta, Mode, Target, connect, ident, meta, state_get};

/// Rows fetched per round from a cursor.
const FETCH: i64 = 10_000;
/// Problems listed in the report; the rest are only counted.
const LISTED: usize = 50;

#[derive(Debug, Clone)]
pub struct VerifyOpts {
    pub workers: usize,
    /// Check only this many key ranges, picked at random.
    pub sample_ranges: Option<i64>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    pub ranges: u64,
    pub original_rows: u64,
    pub rewritten_rows: u64,
    /// Rows of the original that the rules dropped, correctly.
    pub dropped: u64,
    pub dropped_with_via: u64,
    pub problem_count: u64,
    /// The first problems found.
    pub problems: Vec<String>,
}

impl VerifyReport {
    #[must_use]
    pub const fn ok(&self) -> bool {
        self.problem_count == 0
    }

    fn problem(&mut self, p: String) {
        self.problem_count += 1;
        if self.problems.len() < LISTED {
            self.problems.push(p);
        }
    }

    fn merge(&mut self, o: Self) {
        self.ranges += o.ranges;
        self.original_rows += o.original_rows;
        self.rewritten_rows += o.rewritten_rows;
        self.dropped += o.dropped;
        self.dropped_with_via += o.dropped_with_via;
        self.problem_count += o.problem_count;
        for p in o.problems {
            if self.problems.len() < LISTED {
                self.problems.push(p);
            }
        }
    }
}

#[derive(Debug, Clone)]
struct Pair {
    original: String,
    rewritten: String,
    /// Leave out keys in the change log (before the swap).
    skip_logged: bool,
}

type Range = (i32, Option<String>, Option<String>);

pub async fn verify(url: &str, t: &Target, o: &VerifyOpts) -> Result<VerifyReport> {
    let control = connect(url).await?;
    let m = meta(&control, t).await?;
    let swapped = state_get(&control, t, "swapped").await?.is_some();
    let back = state_get(&control, t, "swapped_back").await?.is_some();
    let dropped = state_get(&control, t, "dropped_old").await?.is_some();
    let pair = if swapped && !back && !dropped {
        Pair {
            original: t.q(&t.old_name()),
            rewritten: t.source(),
            skip_logged: false,
        }
    } else if !swapped && state_get(&control, t, "indexes_done").await?.is_some() {
        Pair {
            original: t.source(),
            rewritten: t.q(&t.new_name()),
            skip_logged: true,
        }
    } else {
        bail!("nothing to compare: verify runs after build-indexes and until drop-old");
    };
    let order = if o.sample_ranges.is_some() {
        "random()"
    } else {
        "id"
    };
    let limit = o.sample_ranges.unwrap_or(i64::MAX);
    let ranges: VecDeque<Range> = control
        .query(
            &format!(
                "SELECT id, lo, hi FROM {} ORDER BY {order} LIMIT $1",
                t.aux("slice")
            ),
            &[&limit],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    info!(
        "verify: {} key ranges of {} against {}",
        ranges.len(),
        pair.rewritten,
        pair.original
    );
    let queue = Arc::new(Mutex::new(ranges));
    let mut tasks = Vec::new();
    for _ in 0..o.workers.max(1) {
        let (url, t, m, pair, queue) = (
            url.to_owned(),
            t.clone(),
            m.clone(),
            pair.clone(),
            Arc::clone(&queue),
        );
        tasks.push(tokio::spawn(async move {
            let mut c = connect(&url).await?;
            let mut report = VerifyReport::default();
            loop {
                let next = queue
                    .lock()
                    .map_err(|_| eyre!("queue poisoned"))?
                    .pop_front();
                let Some(range) = next else { break };
                report.merge(check_range(&mut c, &t, &m, &pair, &range).await?);
            }
            Ok::<_, color_eyre::Report>(report)
        }));
    }
    let mut report = VerifyReport::default();
    for task in tasks {
        report.merge(task.await??);
    }
    Ok(report)
}

fn bounds(alias: &str, key: &str, range: &Range) -> String {
    let mut cond = vec!["true".to_owned()];
    let mut n = 0;
    if range.1.is_some() {
        n += 1;
        cond.push(format!("{alias}.{key} >= ${n}"));
    }
    if range.2.is_some() {
        n += 1;
        cond.push(format!("{alias}.{key} < ${n}"));
    }
    cond.join(" AND ")
}

fn params(range: &Range) -> Vec<&(dyn ToSql + Sync)> {
    range
        .1
        .iter()
        .chain(range.2.iter())
        .map(|s| s as &(dyn ToSql + Sync))
        .collect()
}

async fn check_range(
    c: &mut Client,
    t: &Target,
    m: &Meta,
    pair: &Pair,
    range: &Range,
) -> Result<VerifyReport> {
    let mut report = VerifyReport {
        ranges: 1,
        ..VerifyReport::default()
    };
    let key = ident(&m.key);
    let logged = |alias: &str| {
        if pair.skip_logged {
            format!(
                " AND NOT EXISTS (SELECT 1 FROM {} l WHERE l.key = {alias}.{key}::text)",
                t.aux("log")
            )
        } else {
            String::new()
        }
    };
    let (bo, bn) = (bounds("o", &key, range), bounds("n", &key, range));
    let args = params(range);
    let tx = c
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    let count = |table: &str, alias: &str, b: &str| {
        format!(
            "SELECT count(*) FROM {table} {alias} WHERE {b}{}",
            logged(alias)
        )
    };
    let orig: i64 = tx
        .query_one(&count(&pair.original, "o", &bo), &args)
        .await?
        .get(0);
    let rewritten: i64 = tx
        .query_one(&count(&pair.rewritten, "n", &bn), &args)
        .await?
        .get(0);
    report.original_rows = u64::try_from(orig)?;
    report.rewritten_rows = u64::try_from(rewritten)?;

    // What the rewritten row must be: the original's, with the saved via a
    // move writes where the rule allows.
    let ocols = m.values("o");
    let ncols: Vec<String> = m
        .columns
        .iter()
        .map(|c| format!("n.{}", ident(c)))
        .collect();
    tx.execute(
        &format!(
            "DECLARE rw_diff NO SCROLL CURSOR FOR \
             SELECT n.{key}::text, o.{key} IS NULL FROM {rw} n LEFT JOIN {orig} o ON o.{key} = n.{key}{join} \
             WHERE {bn}{lg} AND (o.{key} IS NULL OR ROW({oc}) IS DISTINCT FROM ROW({nc}))",
            rw = pair.rewritten,
            orig = pair.original,
            join = m.via_join("o"),
            lg = logged("n"),
            oc = ocols.join(", "),
            nc = ncols.join(", "),
        ),
        &args,
    )
    .await?;
    loop {
        let rows = tx
            .query(&format!("FETCH {FETCH} FROM rw_diff"), &[])
            .await?;
        for row in &rows {
            let (k, extra): (String, bool) = (row.get(0), row.get(1));
            report.problem(if extra {
                format!("{k}: in the rewritten table but not in the original")
            } else {
                format!("{k}: differs from the original")
            });
        }
        if rows.len() < usize::try_from(FETCH)? {
            break;
        }
    }

    let select = if m.mode == Mode::DropDuplicates {
        "o.uri::text, o.cid::text, o.json, o.\"takedownRef\" IS NOT NULL, o.tags IS NOT NULL"
            .to_owned()
    } else {
        format!("o.{key}::text")
    };
    tx.execute(
        &format!(
            "DECLARE rw_missing NO SCROLL CURSOR FOR SELECT {select} FROM {orig} o \
             WHERE {bo}{lg} AND NOT EXISTS (SELECT 1 FROM {rw} n WHERE n.{key} = o.{key})",
            orig = pair.original,
            rw = pair.rewritten,
            lg = logged("o"),
        ),
        &args,
    )
    .await?;
    loop {
        let rows = tx
            .query(&format!("FETCH {FETCH} FROM rw_missing"), &[])
            .await?;
        if m.mode == Mode::KeepAll {
            for row in &rows {
                report.problem(format!(
                    "{}: missing from the rewritten table",
                    row.get::<_, String>(0)
                ));
            }
        } else {
            let batch: Vec<Missing> = rows
                .iter()
                .map(|row| Missing {
                    uri: row.get(0),
                    cid: row.get(1),
                    json: row.get(2),
                    takedown: row.get(3),
                    tags: row.get(4),
                })
                .collect();
            check_dropped(&tx, t, &batch, &mut report).await?;
        }
        if rows.len() < usize::try_from(FETCH)? {
            break;
        }
    }
    tx.commit().await?;
    Ok(report)
}

/// A row of the original that the rewritten table lacks.
struct Missing {
    uri: String,
    cid: String,
    json: String,
    takedown: bool,
    tags: bool,
}

/// Rows the rewritten table lacks must be ones the rules drop: the
/// standard shape, and the own table holding the same URI and CID.
async fn check_dropped(
    tx: &Transaction<'_>,
    t: &Target,
    batch: &[Missing],
    r: &mut VerifyReport,
) -> Result<()> {
    let mut by_kind: BTreeMap<Kind, Vec<(&str, &str)>> = BTreeMap::new();
    let mut vias: BTreeMap<String, Via> = BTreeMap::new();
    for Missing {
        uri,
        cid,
        json,
        takedown,
        tags,
    } in batch
    {
        match rules::shape(uri, json, *takedown, *tags) {
            Err(reason) => r.problem(format!(
                "{uri}: missing, but kept by the rules ({})",
                reason.name()
            )),
            Ok(candidate) => {
                if let Some(via) = candidate.via {
                    vias.insert(uri.clone(), via);
                }
                by_kind.entry(candidate.kind).or_default().push((uri, cid));
            }
        }
    }
    for (kind, rows) in &by_kind {
        let uris: Vec<&str> = rows.iter().map(|(u, _)| *u).collect();
        let held: HashMap<String, String> = tx
            .query(
                &format!(
                    "SELECT uri::text, cid::text FROM {} WHERE uri = ANY($1::text[])",
                    t.q(kind.own_table())
                ),
                &[&uris],
            )
            .await?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        for (uri, cid) in rows {
            match held.get(*uri) {
                Some(own) if own == cid => r.dropped += 1,
                Some(_) => r.problem(format!(
                    "{uri}: missing, but {} holds another version (CID)",
                    kind.own_table()
                )),
                None => r.problem(format!(
                    "{uri}: missing, and {} has no row for it",
                    kind.own_table()
                )),
            }
        }
    }
    if !vias.is_empty() {
        let uris: Vec<&String> = vias.keys().collect();
        let saved: HashMap<String, (String, String)> = tx
            .query(
                &format!(
                    "SELECT uri, via, via_cid FROM {} WHERE uri = ANY($1::text[])",
                    t.aux("via")
                ),
                &[&uris],
            )
            .await?
            .iter()
            .map(|row| (row.get(0), (row.get(1), row.get(2))))
            .collect();
        for (uri, via) in &vias {
            if saved.get(uri) == Some(&(via.uri.clone(), via.cid.clone())) {
                r.dropped_with_via += 1;
            } else {
                r.problem(format!(
                    "{uri}: dropped, but its via isn't in the via table"
                ));
            }
        }
    }
    Ok(())
}
