//! Stages 4 to 8: indexes, freeze, catch-up, swap, swap back, drop.

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use serde::{Deserialize, Serialize};
use tokio_postgres::{Client, Transaction};
use tracing::{info, warn};

use super::copy::{check_archive, check_source};
use super::prepare::{no_truncate_sql, now, trigger_fn};
use super::rules::Kind;
use super::{
    LOCK_TIMEOUT, Meta, Mode, Target, connect, exists, ident, is_lock_error, literal, lock_job,
    meta, need, refuse, state_get, state_set,
};

/// Runs `once` until it gets its locks, at most `attempts` times.
macro_rules! retry_locks {
    ($what:expr, $attempts:expr, $once:expr) => {{
        let mut attempt = 0;
        loop {
            attempt += 1;
            match $once.await {
                Ok(v) => break Ok(v),
                Err(e) if is_lock_error(&e) && attempt < $attempts => {
                    warn!(
                        "{}: tables busy, trying again in 5 s ({attempt}/{})",
                        $what, $attempts
                    );
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                Err(e) => break Err(e),
            }
        }
    }};
}

/// Log rows applied per catch-up transaction.
const BATCH: i64 = 10_000;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndexName {
    /// The source's name, which the new table's index takes at the swap.
    pub orig: String,
    /// The name on the new table before the swap.
    pub new: String,
    /// The name on the old table after the swap.
    pub old: String,
}

/// `<table>_rest` becomes `<to>_rest`; other names get `<to>_` in front.
fn renamed(name: &str, table: &str, to: &str) -> Result<String> {
    let out = name
        .strip_prefix(&format!("{table}_"))
        .map_or_else(|| format!("{to}_{name}"), |rest| format!("{to}_{rest}"));
    if out.len() > 63 {
        bail!("index name {out} would be longer than 63 bytes");
    }
    Ok(out)
}

/// Builds the source's indexes on the new table, in the target tablespace.
/// A duplicate key fails the unique index: the copy would have a bug.
pub async fn build_indexes(
    url: &str,
    t: &Target,
    maintenance_work_mem: Option<&str>,
) -> Result<()> {
    let _lock = lock_job(url, t).await?;
    let mut conn = connect(url).await?;
    let c = &mut conn;
    let m = meta(c, t).await?;
    need(c, t, "copy_done", "copy").await?;
    refuse(c, t, "swapped", "already swapped").await?;
    if state_get(c, t, "indexes_done").await?.is_some() {
        info!("indexes: already built");
        return Ok(());
    }
    if let Some(mem) = maintenance_work_mem {
        c.batch_execute(&format!("SET maintenance_work_mem = {}", literal(mem)))
            .await?;
    }
    c.batch_execute(&format!(
        "SET default_tablespace = {ts}; SET temp_tablespaces = {ts}",
        ts = ident(&m.tablespace)
    ))
    .await?;
    let rows = c
        .query(
            "SELECT i.relname::text, pg_get_indexdef(x.indexrelid), x.indisunique, \
                    con.conname::text, con.contype::text \
             FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid \
             LEFT JOIN pg_constraint con ON con.conindid = x.indexrelid AND con.conrelid = x.indrelid \
             WHERE x.indrelid = to_regclass($1) ORDER BY x.indisprimary DESC, i.relname",
            &[&t.source()],
        )
        .await?;
    let mut names = Vec::new();
    for row in rows {
        let (name, def, unique, conname, contype): (
            String,
            String,
            bool,
            Option<String>,
            Option<String>,
        ) = (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4));
        let n = IndexName {
            new: renamed(&name, &t.table, &t.new_name())?,
            old: renamed(&name, &t.table, &t.old_name())?,
            orig: name.clone(),
        };
        let constraint = match contype.as_deref() {
            None => "",
            Some("p") => "PRIMARY KEY",
            Some("u") => "UNIQUE",
            Some(other) => bail!("index {name} backs a constraint of type {other}"),
        };
        if conname.as_deref().is_some_and(|cn| cn != name) {
            bail!("index {name} and its constraint have different names");
        }
        if exists(c, &t.q(&n.new)).await? {
            info!("indexes: {} exists", n.new);
            names.push(n);
            continue;
        }
        let (_, using) = def
            .split_once(" USING ")
            .ok_or_else(|| eyre!("can't read the definition of {name}: {def}"))?;
        let mut sql = format!(
            "CREATE {}INDEX {} ON {} USING {using};",
            if unique { "UNIQUE " } else { "" },
            ident(&n.new),
            t.q(&t.new_name())
        );
        if !constraint.is_empty() {
            let _ = write!(
                sql,
                "ALTER TABLE {} ADD CONSTRAINT {new} {constraint} USING INDEX {new};",
                t.q(&t.new_name()),
                new = ident(&n.new)
            );
        }
        info!("indexes: building {} (as {name})", n.new);
        let started = Instant::now();
        // One implicit transaction: the index and its constraint, or neither.
        c.batch_execute(&sql).await?;
        info!(
            "indexes: {} built in {:.0} s",
            n.new,
            started.elapsed().as_secs_f64()
        );
        names.push(n);
    }
    if m.mode == Mode::DropDuplicates {
        info!("indexes: building the via table's URI index");
        c.batch_execute(&format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} (uri)",
            ident(&t.aux_name("via_uri")),
            t.aux("via")
        ))
        .await?;
    }
    state_set(c, t, "indexes", &serde_json::to_string(&names)?).await?;
    state_set(c, t, "indexes_done", &now(c).await?).await?;
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub struct FreezeOpts {
    /// `vacuum_cost_limit` for this vacuum.
    pub cost_limit: Option<i32>,
    /// `vacuum_cost_delay` in milliseconds.
    pub cost_delay_ms: Option<f64>,
}

/// `VACUUM (FREEZE, ANALYZE)` of the new table, so that it starts with
/// frozen rows, a visibility map and statistics.
pub async fn freeze(url: &str, t: &Target, o: &FreezeOpts) -> Result<()> {
    let _lock = lock_job(url, t).await?;
    let mut conn = connect(url).await?;
    let c = &mut conn;
    meta(c, t).await?;
    need(c, t, "indexes_done", "build-indexes").await?;
    refuse(c, t, "swapped", "already swapped").await?;
    if let Some(limit) = o.cost_limit {
        c.batch_execute(&format!("SET vacuum_cost_limit = {limit}"))
            .await?;
    }
    if let Some(delay) = o.cost_delay_ms {
        c.batch_execute(&format!(
            "SET vacuum_cost_delay = {}",
            literal(&format!("{delay}ms"))
        ))
        .await?;
    }
    let started = Instant::now();
    info!("freeze: vacuuming {}", t.new_name());
    c.batch_execute(&format!("VACUUM (FREEZE, ANALYZE) {}", t.q(&t.new_name())))
        .await?;
    info!("freeze: done in {:.0} s", started.elapsed().as_secs_f64());
    state_set(c, t, "frozen", &now(c).await?).await?;
    Ok(())
}

/// Applies up to [`BATCH`] log rows: each logged key's row in `dst` is
/// replaced by the source's current row, if any, as it is.
async fn apply_batch(
    tx: &Transaction<'_>,
    t: &Target,
    m: &Meta,
    src: &str,
    dst: &str,
) -> Result<u64> {
    let rows = tx
        .query(
            &format!("SELECT id, key FROM {} ORDER BY id LIMIT $1", t.aux("log")),
            &[&BATCH],
        )
        .await?;
    if rows.is_empty() {
        return Ok(0);
    }
    let ids: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
    let mut keys: Vec<String> = rows.iter().map(|r| r.get(1)).collect();
    keys.sort_unstable();
    keys.dedup();
    let key = ident(&m.key);
    let cols = m.column_list();
    tx.execute(
        &format!("DELETE FROM {dst} WHERE {key} = ANY($1::text[])"),
        &[&keys],
    )
    .await?;
    // The source's current row, with a saved via where a move takes them.
    tx.execute(
        &format!(
            "INSERT INTO {dst} ({cols}) SELECT {select} FROM {src} r{join} \
             WHERE r.{key} = ANY($1::text[])",
            select = m.select_list("r"),
            join = m.via_join("r"),
        ),
        &[&keys],
    )
    .await?;
    if m.mode == Mode::DropDuplicates {
        // The row is kept as it is now (or gone): a via saved when the copy
        // dropped an earlier version no longer applies.
        tx.execute(
            &format!("DELETE FROM {} WHERE uri = ANY($1::text[])", t.aux("via")),
            &[&keys],
        )
        .await?;
    }
    tx.execute(
        &format!("DELETE FROM {} WHERE id = ANY($1)", t.aux("log")),
        &[&ids],
    )
    .await?;
    Ok(rows.len() as u64)
}

async fn drain(c: &mut Client, t: &Target, m: &Meta) -> Result<u64> {
    let (src, dst) = (t.source(), t.q(&t.new_name()));
    let mut total = 0;
    loop {
        let tx = c.transaction().await?;
        let n = apply_batch(&tx, t, m, &src, &dst).await?;
        tx.commit().await?;
        total += n;
        if n < BATCH as u64 {
            return Ok(total);
        }
    }
}

/// Applies the change log until it is (nearly) empty. Only after the copy:
/// the copy relies on the log to skip changed keys.
pub async fn catch_up(url: &str, t: &Target) -> Result<u64> {
    let _lock = lock_job(url, t).await?;
    let mut conn = connect(url).await?;
    let c = &mut conn;
    let m = meta(c, t).await?;
    need(c, t, "copy_done", "copy").await?;
    need(c, t, "indexes_done", "build-indexes").await?;
    refuse(c, t, "swapped", "already swapped").await?;
    check_source(c, t).await?;
    let started = Instant::now();
    let n = drain(c, t, &m).await?;
    info!(
        "catch-up: applied {n} logged changes in {:.0} s",
        started.elapsed().as_secs_f64()
    );
    Ok(n)
}

async fn index_names(c: &Client, t: &Target) -> Result<Vec<IndexName>> {
    let names = need(c, t, "indexes", "build-indexes").await?;
    Ok(serde_json::from_str(&names)?)
}

fn rename_sql(t: &Target, from_table: &str, to_table: &str, renames: &[(&str, &str)]) -> String {
    let mut sql = format!(
        "ALTER TABLE {} RENAME TO {};\n",
        t.q(from_table),
        ident(to_table)
    );
    for (from, to) in renames {
        let _ = writeln!(sql, "ALTER INDEX {} RENAME TO {};", t.q(from), ident(to));
    }
    sql
}

fn drop_log_triggers_sql(t: &Target, on: &str) -> String {
    let mut sql = String::new();
    for trg in ["log_ins", "log_upd", "log_del", "no_truncate"] {
        let _ = writeln!(
            sql,
            "DROP TRIGGER IF EXISTS {} ON {on};",
            ident(&t.aux_name(trg))
        );
    }
    for f in ["log_new", "log_old", "log_both", "no_truncate"] {
        let _ = writeln!(sql, "DROP FUNCTION IF EXISTS {}();", t.aux(f));
    }
    sql
}

/// Triggers that keep `<table>_old` equal to the swapped-in table, and for
/// `record` delete there what is deleted from the four own tables.
fn sync_triggers_sql(t: &Target, m: &Meta) -> String {
    let old = t.q(&t.old_name());
    let cur = t.source();
    let key = ident(&m.key);
    let cols = m.column_list();
    let set: Vec<String> = m
        .columns
        .iter()
        .filter(|c| **c != m.key)
        .map(|c| format!("{0} = EXCLUDED.{0}", ident(c)))
        .collect();
    // For record: never overwrite a newer version in the old table with an
    // older one (an old write to a URI the new table dropped).
    let newer = if m.mode == Mode::DropDuplicates {
        format!(" WHERE {old}.rev IS NULL OR EXCLUDED.rev IS NULL OR {old}.rev <= EXCLUDED.rev")
    } else {
        String::new()
    };
    let on_conflict = if set.is_empty() {
        "NOTHING".to_owned()
    } else {
        format!("UPDATE SET {}{newer}", set.join(", "))
    };
    let upsert = format!(
        "INSERT INTO {old} ({cols}) SELECT {cols} FROM rw_new ON CONFLICT ({key}) DO {on_conflict};"
    );
    let mut sql = String::new();
    sql.push_str(&trigger_fn(&t.aux("sync_ins"), &upsert));
    sql.push_str(&trigger_fn(
        &t.aux("sync_upd"),
        &format!(
            "DELETE FROM {old} o USING rw_old x WHERE o.{key} = x.{key} \
             AND NOT EXISTS (SELECT 1 FROM rw_new n WHERE n.{key} = x.{key});\n{upsert}"
        ),
    ));
    sql.push_str(&trigger_fn(
        &t.aux("sync_del"),
        &format!("DELETE FROM {old} o USING rw_old x WHERE o.{key} = x.{key};"),
    ));
    let _ = writeln!(
        sql,
        "CREATE TRIGGER {ins} AFTER INSERT ON {cur} REFERENCING NEW TABLE AS rw_new \
           FOR EACH STATEMENT EXECUTE FUNCTION {fins}();\n\
         CREATE TRIGGER {upd} AFTER UPDATE ON {cur} REFERENCING OLD TABLE AS rw_old NEW TABLE AS rw_new \
           FOR EACH STATEMENT EXECUTE FUNCTION {fupd}();\n\
         CREATE TRIGGER {del} AFTER DELETE ON {cur} REFERENCING OLD TABLE AS rw_old \
           FOR EACH STATEMENT EXECUTE FUNCTION {fdel}();",
        ins = ident(&t.aux_name("sync_ins")),
        upd = ident(&t.aux_name("sync_upd")),
        del = ident(&t.aux_name("sync_del")),
        fins = t.aux("sync_ins"),
        fupd = t.aux("sync_upd"),
        fdel = t.aux("sync_del"),
    );
    sql.push_str(&no_truncate_sql(t, &cur));
    if m.mode == Mode::DropDuplicates {
        sql.push_str(&trigger_fn(
            &t.aux("sync_own_del"),
            // Only what the new table doesn't hold: a row it keeps is deleted
            // there (and so here) by the indexer, or stays in both.
            &format!(
                "DELETE FROM {old} o USING rw_old x WHERE o.uri = x.uri \
                 AND NOT EXISTS (SELECT 1 FROM {cur} n WHERE n.uri = o.uri);"
            ),
        ));
        for kind in Kind::ALL {
            let _ = writeln!(
                sql,
                "CREATE TRIGGER {trg} AFTER DELETE ON {own} REFERENCING OLD TABLE AS rw_old \
                 FOR EACH STATEMENT EXECUTE FUNCTION {f}();",
                trg = ident(&t.aux_name("sync_del")),
                own = t.q(kind.own_table()),
                f = t.aux("sync_own_del"),
            );
        }
    }
    sql
}

/// Drops the sync triggers on the swapped-in table. The own tables' triggers
/// are only disabled here: dropping one needs an ACCESS EXCLUSIVE lock on its
/// table, which [`drop_own_triggers`] takes later, one table at a time.
fn drop_sync_triggers_sql(t: &Target, m: &Meta, on: &str, own_present: &[Kind]) -> String {
    let mut sql = String::new();
    for trg in ["sync_ins", "sync_upd", "sync_del", "no_truncate"] {
        let _ = writeln!(
            sql,
            "DROP TRIGGER IF EXISTS {} ON {on};",
            ident(&t.aux_name(trg))
        );
    }
    if m.mode == Mode::DropDuplicates {
        for kind in own_present {
            let _ = writeln!(
                sql,
                "ALTER TABLE {} DISABLE TRIGGER {};",
                t.q(kind.own_table()),
                ident(&t.aux_name("sync_del"))
            );
        }
    }
    for f in ["sync_ins", "sync_upd", "sync_del", "no_truncate"] {
        let _ = writeln!(sql, "DROP FUNCTION IF EXISTS {}();", t.aux(f));
    }
    sql
}

/// The own tables that still carry the delete trigger.
async fn own_triggers(c: &Client, t: &Target) -> Result<Vec<Kind>> {
    let mut out = Vec::new();
    for kind in Kind::ALL {
        let n: i64 = c
            .query_one(
                "SELECT count(*) FROM pg_trigger WHERE tgrelid = to_regclass($1) AND tgname = $2",
                &[&t.q(kind.own_table()), &t.aux_name("sync_del")],
            )
            .await?
            .get(0);
        if n > 0 {
            out.push(kind);
        }
    }
    Ok(out)
}

/// Drops the own tables' delete triggers, each in its own short
/// transaction, so that no other lock is held while waiting. A table that
/// stays busy keeps its trigger (disabled); `abort` or `cleanup` try again.
async fn drop_own_triggers(c: &mut Client, t: &Target, attempts: u32) -> Result<bool> {
    let mut all = true;
    for kind in own_triggers(c, t).await? {
        let sql = format!(
            "SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'; DROP TRIGGER IF EXISTS {} ON {};",
            ident(&t.aux_name("sync_del")),
            t.q(kind.own_table())
        );
        let r: Result<()> = retry_locks!("drop own-table trigger", attempts, async {
            let tx = c.transaction().await?;
            tx.batch_execute(&sql).await?;
            tx.commit().await?;
            Ok(())
        });
        if let Err(e) = r {
            warn!(
                "{} is busy; its disabled trigger stays for now: {e:#}",
                kind.own_table()
            );
            all = false;
        }
    }
    if all {
        c.batch_execute(&format!(
            "DROP FUNCTION IF EXISTS {}()",
            t.aux("sync_own_del")
        ))
        .await?;
    }
    Ok(all)
}

/// Takes the locks (own tables first, then the table itself), with
/// `lock_timeout` so that a busy table only delays us.
async fn lock_tables(tx: &Transaction<'_>, t: &Target, m: &Meta, tables: &[String]) -> Result<()> {
    tx.batch_execute(&format!("SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'"))
        .await?;
    if m.mode == Mode::DropDuplicates {
        for kind in Kind::ALL {
            tx.batch_execute(&format!(
                "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE",
                t.q(kind.own_table())
            ))
            .await?;
        }
    }
    tx.batch_execute(&format!(
        "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
        tables.join(", ")
    ))
    .await?;
    Ok(())
}

/// Applies the log, then in one short transaction under lock: the rest of
/// the log, the renames and the sync triggers.
pub async fn swap(url: &str, t: &Target, lock_attempts: u32) -> Result<()> {
    let _lock = lock_job(url, t).await?;
    let mut conn = connect(url).await?;
    let c = &mut conn;
    let m = meta(c, t).await?;
    need(c, t, "copy_done", "copy").await?;
    need(c, t, "indexes_done", "build-indexes").await?;
    need(c, t, "frozen", "freeze").await?;
    refuse(c, t, "swapped", "already swapped").await?;
    check_source(c, t).await?;
    if m.mode == Mode::DropDuplicates {
        check_archive(c, t).await?;
    }
    let names = index_names(c, t).await?;
    let n = drain(c, t, &m).await?;
    info!("swap: caught up {n} logged changes; taking the locks");
    let started = Instant::now();
    let drained: Result<u64> = retry_locks!("swap", lock_attempts, swap_once(c, t, &m, &names));
    // Outside the log line: a disabled `info!` doesn't evaluate its
    // arguments, and a failed swap would then return Ok.
    let drained = drained?;
    info!(
        "swap: {} is the rewritten table now ({drained} changes applied under lock, {:.1} s)",
        t.table,
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

async fn swap_once(c: &mut Client, t: &Target, m: &Meta, names: &[IndexName]) -> Result<u64> {
    let tx = c.transaction().await?;
    let (src, new) = (t.source(), t.q(&t.new_name()));
    lock_tables(&tx, t, m, &[src.clone(), new.clone()]).await?;
    let mut drained = 0;
    loop {
        let n = apply_batch(&tx, t, m, &src, &new).await?;
        drained += n;
        if n == 0 {
            break;
        }
    }
    let mut sql = drop_log_triggers_sql(t, &src);
    let to_old: Vec<(&str, &str)> = names
        .iter()
        .map(|n| (n.orig.as_str(), n.old.as_str()))
        .collect();
    sql.push_str(&rename_sql(t, &t.table, &t.old_name(), &to_old));
    let to_orig: Vec<(&str, &str)> = names
        .iter()
        .map(|n| (n.new.as_str(), n.orig.as_str()))
        .collect();
    sql.push_str(&rename_sql(t, &t.new_name(), &t.table, &to_orig));
    sql.push_str(&sync_triggers_sql(t, m));
    tx.batch_execute(&sql).await?;
    state_set(&tx, t, "swapped", &now(&tx).await?).await?;
    state_set(&tx, t, "swap_drained", &drained.to_string()).await?;
    tx.commit().await?;
    Ok(drained)
}

/// Puts the original table back. It has every change since the swap.
pub async fn swap_back(url: &str, t: &Target, lock_attempts: u32) -> Result<()> {
    let _lock = lock_job(url, t).await?;
    let mut conn = connect(url).await?;
    let c = &mut conn;
    let m = meta(c, t).await?;
    need(c, t, "swapped", "swap").await?;
    refuse(c, t, "swapped_back", "already swapped back").await?;
    refuse(c, t, "dropped_old", "the old table is dropped").await?;
    let names = index_names(c, t).await?;
    let own = own_triggers(c, t).await?;
    let r: Result<()> = retry_locks!(
        "swap-back",
        lock_attempts,
        swap_back_once(c, t, &m, &names, &own)
    );
    r?;
    drop_own_triggers(c, t, lock_attempts).await?;
    info!(
        "swap-back: {} is the original table again; `abort` drops {}",
        t.table,
        t.new_name()
    );
    Ok(())
}

async fn swap_back_once(
    c: &mut Client,
    t: &Target,
    m: &Meta,
    names: &[IndexName],
    own: &[Kind],
) -> Result<()> {
    let tx = c.transaction().await?;
    lock_tables(&tx, t, m, &[t.source(), t.q(&t.old_name())]).await?;
    let mut sql = drop_sync_triggers_sql(t, m, &t.source(), own);
    let to_new: Vec<(&str, &str)> = names
        .iter()
        .map(|n| (n.orig.as_str(), n.new.as_str()))
        .collect();
    sql.push_str(&rename_sql(t, &t.table, &t.new_name(), &to_new));
    let to_orig: Vec<(&str, &str)> = names
        .iter()
        .map(|n| (n.old.as_str(), n.orig.as_str()))
        .collect();
    sql.push_str(&rename_sql(t, &t.old_name(), &t.table, &to_orig));
    tx.batch_execute(&sql).await?;
    state_set(&tx, t, "swapped_back", &now(&tx).await?).await?;
    tx.commit().await?;
    Ok(())
}

/// Drops `<table>_old` after the safety window. Can't be undone.
pub async fn drop_old(url: &str, t: &Target, window_days: i32, lock_attempts: u32) -> Result<()> {
    let _lock = lock_job(url, t).await?;
    let mut conn = connect(url).await?;
    let c = &mut conn;
    let m = meta(c, t).await?;
    let swapped = need(c, t, "swapped", "swap").await?;
    refuse(c, t, "swapped_back", "swapped back: run `abort` instead").await?;
    refuse(c, t, "dropped_old", "already dropped").await?;
    let ends: String = c
        .query_one(
            "SELECT ($1::text::timestamptz + make_interval(days => $2::int))::text",
            &[&swapped, &window_days],
        )
        .await?
        .get(0);
    let open: bool = c
        .query_one("SELECT now() < $1::text::timestamptz", &[&ends])
        .await?
        .get(0);
    if open {
        bail!("the safety window runs until {ends}");
    }
    check_archive(c, t).await?;
    let own = own_triggers(c, t).await?;
    let r: Result<()> = retry_locks!("drop-old", lock_attempts, drop_old_once(c, t, &m, &own));
    r?;
    drop_own_triggers(c, t, lock_attempts).await?;
    info!("drop-old: {} is dropped", t.old_name());
    Ok(())
}

async fn drop_old_once(c: &mut Client, t: &Target, m: &Meta, own: &[Kind]) -> Result<()> {
    let tx = c.transaction().await?;
    lock_tables(&tx, t, m, &[t.source(), t.q(&t.old_name())]).await?;
    let mut sql = drop_sync_triggers_sql(t, m, &t.source(), own);
    let _ = writeln!(
        sql,
        "DROP TABLE {};\nDROP TABLE IF EXISTS {};",
        t.q(&t.old_name()),
        t.aux("log")
    );
    tx.batch_execute(&sql).await?;
    state_set(&tx, t, "dropped_old", &now(&tx).await?).await?;
    tx.commit().await?;
    Ok(())
}

/// Before the swap, or after a swap back: removes the triggers, the new
/// table and every helper table. Archive files stay where they are.
pub async fn abort(url: &str, t: &Target, lock_attempts: u32) -> Result<()> {
    let _lock = lock_job(url, t).await?;
    let mut conn = connect(url).await?;
    let c = &mut conn;
    let swapped = state_get(c, t, "swapped").await?.is_some();
    let back = state_get(c, t, "swapped_back").await?.is_some();
    if swapped && !back {
        bail!("{} is swapped: run `swap-back` first", t.table);
    }
    if !drop_own_triggers(c, t, lock_attempts).await? {
        bail!("an own table stays busy; run abort again later");
    }
    let r: Result<()> = retry_locks!("abort", lock_attempts, abort_once(c, t));
    r?;
    info!(
        "abort: {} is as before; archive files, if any, are left in place",
        t.table
    );
    Ok(())
}

async fn abort_once(c: &mut Client, t: &Target) -> Result<()> {
    let tx = c.transaction().await?;
    tx.batch_execute(&format!("SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'"))
        .await?;
    let mut sql = drop_log_triggers_sql(t, &t.source());
    let _ = writeln!(sql, "DROP TABLE IF EXISTS {};", t.q(&t.new_name()));
    for part in ["log", "chunk", "slice", "via", "fill", "archive", "state"] {
        let _ = writeln!(sql, "DROP TABLE IF EXISTS {};", t.aux(part));
    }
    tx.batch_execute(&sql).await?;
    tx.commit().await?;
    Ok(())
}

/// After `drop-old`: removes the bookkeeping tables.
///
/// The via table goes too only with `drop_via`, and, if it holds any vias,
/// only after a complete `fill-via --check` of like, repost and follow found
/// nothing missing.
pub async fn cleanup(url: &str, t: &Target, drop_via: bool) -> Result<()> {
    let _lock = lock_job(url, t).await?;
    let mut conn = connect(url).await?;
    let c = &mut conn;
    need(c, t, "dropped_old", "drop-old").await?;
    if !drop_own_triggers(c, t, 10).await? {
        bail!("an own table stays busy; run cleanup again later");
    }
    if exists(c, &t.aux("via")).await? {
        if !drop_via {
            bail!(
                "{} still exists: move its vias into the own tables first, then pass --drop-via",
                t.aux_name("via")
            );
        }
        let saved: bool = c
            .query_one(
                &format!("SELECT EXISTS (SELECT 1 FROM {})", t.aux("via")),
                &[],
            )
            .await?
            .get(0);
        if saved && !super::fill_via::checked_complete(c, t).await? {
            bail!(
                "{} can go only after `fill-via --check --kinds like,repost,follow` \
                 has read every chunk and found nothing missing",
                t.aux_name("via")
            );
        }
    }
    let mut sql = String::new();
    for part in ["via", "fill", "chunk", "slice", "archive", "state"] {
        let _ = writeln!(sql, "DROP TABLE IF EXISTS {};", t.aux(part));
    }
    c.batch_execute(&sql).await?;
    info!("cleanup: helper tables of {} dropped", t.table);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_names_follow_the_table() {
        assert_eq!(
            renamed("record_pkey", "record", "record_new").unwrap(),
            "record_new_pkey"
        );
        assert_eq!(
            renamed("record_did_idx", "record", "record_old").unwrap(),
            "record_old_did_idx"
        );
        assert_eq!(
            renamed("like_subject_idx", "record", "record_new").unwrap(),
            "record_new_like_subject_idx"
        );
        assert!(renamed(&"x".repeat(60), "record", "record_new").is_err());
    }
}
