//! Stage 2 (`record` only): the like, repost, follow and block rows whose
//! own table has no row with the same URI. They stay in `record`.
//!
//! One pass over `record`'s primary key in key ranges; for each row of the
//! four types it looks up the own table's primary key, so both indexes are
//! read in key order. Each range is one statement and one short transaction.
//!
//! A second run (`--recheck`, after the copy) looks again: a URI it finds
//! that the first run didn't is also written to the change log, so the
//! catch-up copies the row back from `record`.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use color_eyre::Result;
use color_eyre::eyre::bail;
use tracing::info;

use super::rules::Kind;
use super::{
    Mode, Target, connect, lock_job, meta, need, refuse, state_clear, state_get, state_set,
};

/// The URI pattern of a kind's rows. It matches every URI that
/// [`super::rules::kind_of`] gives that kind (and some more, which are only
/// looked up, never dropped because of it).
fn pattern(kind: Kind) -> String {
    format!("at://%/{}/%", kind.collection())
}

/// The statement for one key range: finds, stores and (on a recheck after
/// the copy started) logs the URIs without an own-table row.
pub fn slice_sql(t: &Target, lo: bool, hi: bool, log_new: bool) -> String {
    let mut bounds = Vec::new();
    if lo {
        bounds.push("r.uri >= $1".to_owned());
    }
    if hi {
        bounds.push(format!("r.uri < ${}", if lo { 2 } else { 1 }));
    }
    let lookups: Vec<String> = Kind::ALL
        .iter()
        .map(|k| {
            format!(
                "(r.uri LIKE '{}' AND NOT EXISTS (SELECT 1 FROM {} x WHERE x.uri = r.uri))",
                pattern(*k),
                t.q(k.own_table())
            )
        })
        .collect();
    let mut cond = bounds;
    cond.push(format!("({})", lookups.join("\n  OR ")));
    let log = if log_new {
        format!(
            ", logged AS (INSERT INTO {} (key) SELECT uri FROM ins RETURNING 1)",
            t.aux("log")
        )
    } else {
        String::new()
    };
    format!(
        "WITH found AS (SELECT r.uri::text AS uri FROM {src} r WHERE {cond}), \
         ins AS (INSERT INTO {untyped} (uri) SELECT uri FROM found ON CONFLICT DO NOTHING RETURNING uri){log} \
         SELECT (SELECT count(*) FROM found), (SELECT count(*) FROM ins)",
        src = t.source(),
        cond = cond.join(" AND "),
        untyped = t.aux("untyped"),
    )
}

/// Runs the pass over every range not yet done. Returns the URIs found.
pub async fn find_untyped(url: &str, t: &Target, workers: usize, recheck: bool) -> Result<u64> {
    let control = connect(url).await?;
    let _lock = lock_job(url, t).await?;
    let m = meta(&control, t).await?;
    if m.mode != Mode::DropDuplicates {
        bail!("`untyped` is only for the drop rules (mode drop-duplicates)");
    }
    refuse(&control, t, "swapped", "already swapped").await?;
    if recheck {
        need(&control, t, "untyped_done", "untyped").await?;
        control
            .execute(
                &format!("UPDATE {} SET done_at = NULL, found = NULL", t.aux("slice")),
                &[],
            )
            .await?;
        state_clear(&control, t, "untyped_done").await?;
    } else if state_get(&control, t, "untyped_done").await?.is_some() {
        info!("untyped: already done (use --recheck to look again)");
        return Ok(0);
    }
    let log_new = state_get(&control, t, "copy_started").await?.is_some();
    let todo: VecDeque<(i32, Option<String>, Option<String>)> = control
        .query(
            &format!(
                "SELECT id, lo, hi FROM {} WHERE done_at IS NULL ORDER BY id",
                t.aux("slice")
            ),
            &[],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    let total = todo.len();
    info!("untyped: {total} key ranges to read with {workers} workers");
    let queue = Arc::new(Mutex::new(todo));
    let mut tasks = Vec::new();
    for _ in 0..workers.max(1) {
        let (url, t, queue) = (url.to_owned(), t.clone(), Arc::clone(&queue));
        tasks.push(tokio::spawn(async move {
            worker(&url, &t, &queue, log_new, total).await
        }));
    }
    let mut found = 0;
    for task in tasks {
        found += task.await??;
    }
    let left: i64 = control
        .query_one(
            &format!(
                "SELECT count(*) FROM {} WHERE done_at IS NULL",
                t.aux("slice")
            ),
            &[],
        )
        .await?
        .get(0);
    if left == 0 {
        state_set(
            &control,
            t,
            "untyped_done",
            &super::prepare::now(&control).await?,
        )
        .await?;
        if recheck {
            info!(
                "untyped: recheck found {found} more; they are in the change log for the catch-up"
            );
        }
    }
    Ok(found)
}

type Queue = Mutex<VecDeque<(i32, Option<String>, Option<String>)>>;

async fn worker(url: &str, t: &Target, queue: &Queue, log_new: bool, total: usize) -> Result<u64> {
    let mut c = connect(url).await?;
    // Index lookups in key order, never a hash of a whole own table.
    c.batch_execute(
        "SET enable_seqscan = off; SET enable_bitmapscan = off; SET enable_hashjoin = off; \
         SET enable_mergejoin = off; SET synchronous_commit = off",
    )
    .await?;
    let mut new_rows = 0;
    loop {
        let next = queue
            .lock()
            .map_err(|_| color_eyre::eyre::eyre!("queue poisoned"))?
            .pop_front();
        let Some((id, lo, hi)) = next else { break };
        let sql = slice_sql(t, lo.is_some(), hi.is_some(), log_new);
        let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = lo
            .iter()
            .chain(hi.iter())
            .map(|s| s as &(dyn tokio_postgres::types::ToSql + Sync))
            .collect();
        let tx = c.transaction().await?;
        let row = tx.query_one(&sql, &params).await?;
        let (found, inserted): (i64, i64) = (row.get(0), row.get(1));
        tx.execute(
            &format!(
                "UPDATE {} SET done_at = now(), found = $2 WHERE id = $1",
                t.aux("slice")
            ),
            &[&id, &found],
        )
        .await?;
        tx.commit().await?;
        new_rows += u64::try_from(inserted).unwrap_or(0);
        let left = queue.lock().map_or(0, |q| q.len());
        info!(
            "untyped: range {id} done, {found} without an own row ({} of {total} left)",
            left
        );
    }
    Ok(new_rows)
}
