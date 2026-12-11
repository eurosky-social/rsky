//! Stage 1: the new table, the helper tables and the change log.

use std::fmt::Write as _;
use std::time::Duration;

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use tokio_postgres::Client;
use tracing::{info, warn};

use super::{
    LOCK_TIMEOUT, Mode, RECORD_COLUMNS, Target, ViaFill, connect, exists, ident, is_lock_error,
    literal, lock_job, state_get, state_set,
};
use crate::rewrite::rules::Kind;

/// The alphabet of `did:plc` identifiers, which the key ranges split on.
const PLC_ALPHABET: &str = "234567abcdefghijklmnopqrstuvwxyz";

#[derive(Debug, Clone)]
pub struct PrepareOpts {
    pub mode: Mode,
    pub tablespace: String,
    /// Pages per chunk of the copy.
    pub chunk_pages: i64,
    /// `did:plc` characters the key ranges split on: 2 gives 1,025 ranges.
    pub slice_chars: u32,
    /// Fill factor for the new table, instead of the source's.
    pub fillfactor: Option<u8>,
    /// Lock attempts for the triggers, 2 s each.
    pub lock_attempts: u32,
    /// For a move of `like`, `repost` or `follow`: the run whose saved vias
    /// the copy writes (`record`). See [`super::ViaFill`].
    pub via_from: Option<String>,
}

#[derive(Debug)]
struct Column {
    name: String,
    type_name: String,
    generated: bool,
    stattarget: Option<i32>,
    options: Vec<String>,
    has_acl: bool,
}

#[derive(Debug)]
struct Source {
    owner: String,
    reloptions: Vec<String>,
    toast_reloptions: Vec<String>,
    columns: Vec<Column>,
    key: String,
    collation: String,
    grants: Vec<(String, String, bool)>,
}

/// Creates everything the later stages need. The source gets its triggers
/// here, so its rows are counted into chunks only after every later change
/// is logged.
pub async fn prepare(url: &str, t: &Target, o: &PrepareOpts) -> Result<()> {
    let _lock = lock_job(url, t).await?;
    let mut conn = connect(url).await?;
    let c = &mut conn;
    if exists(c, &t.aux("state")).await? {
        if state_get(c, t, "prepared_at").await?.is_some() {
            bail!(
                "{} is already prepared: see `status`, or `abort` to start over",
                t.table
            );
        }
        bail!(
            "an earlier prepare of {} stopped halfway: run `abort`, then prepare again",
            t.table
        );
    }
    for name in [t.new_name(), t.old_name()] {
        if exists(c, &t.q(&name)).await? {
            bail!("{} already exists", t.q(&name));
        }
    }
    if o.chunk_pages < 1 {
        bail!("chunk pages must be at least 1");
    }
    let ts_found = c
        .query_opt(
            "SELECT 1 FROM pg_tablespace WHERE spcname = $1",
            &[&o.tablespace],
        )
        .await?
        .is_some();
    if !ts_found {
        bail!("tablespace {} doesn't exist", o.tablespace);
    }
    if o.via_from.is_some() && o.mode != Mode::KeepAll {
        bail!("--via-from is for a move as it is (keep-all)");
    }
    let src = inspect(c, t, o.mode).await?;
    let via = match &o.via_from {
        None => None,
        Some(from) => {
            let v = ViaFill::resolve(&*c, t, from).await?;
            if src.key != "uri" {
                bail!("{} must be keyed by uri to take saved vias", t.source());
            }
            info!(
                "prepare: the copy writes the {} vias {from} saved into rows indexed before {}",
                v.kind, v.cutoff
            );
            Some(v)
        }
    };

    let mut attempt = 0;
    loop {
        attempt += 1;
        match create(c, t, o, &src, via.as_ref()).await {
            Ok(()) => break,
            Err(e) if is_lock_error(&e) && attempt < o.lock_attempts => {
                warn!(
                    "prepare: {} is busy, trying again ({attempt}/{})",
                    t.table, o.lock_attempts
                );
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
            Err(e) => return Err(e),
        }
    }

    // Counted only now: every row in a page past this point was written
    // after the triggers, so the change log has it.
    let tx = c.transaction().await?;
    let pages: i64 = tx
        .query_one(
            "SELECT (pg_relation_size(to_regclass($1)) / current_setting('block_size')::bigint)::bigint",
            &[&t.source()],
        )
        .await?
        .get(0);
    tx.execute(
        &format!(
            "INSERT INTO {} (id, first_page, end_page) \
             SELECT (row_number() OVER (ORDER BY g) - 1)::int, g, least(g + $2::bigint, $1::bigint) \
             FROM generate_series(0::bigint, $1::bigint - 1, $2::bigint) g",
            t.aux("chunk")
        ),
        &[&pages, &o.chunk_pages],
    )
    .await?;
    let bounds = slice_bounds(o.slice_chars);
    let sorted: Vec<String> = tx
        .query(
            &format!(
                "SELECT b FROM unnest($1::text[]) b ORDER BY b COLLATE {}",
                ident(&src.collation)
            ),
            &[&bounds],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
    let (ids, los, his) = slices(&sorted);
    tx.execute(
        &format!(
            "INSERT INTO {} (id, lo, hi) SELECT * FROM unnest($1::int[], $2::text[], $3::text[])",
            t.aux("slice")
        ),
        &[&ids, &los, &his],
    )
    .await?;
    let filenode: String = tx
        .query_one(
            "SELECT pg_relation_filenode(to_regclass($1))::text",
            &[&t.source()],
        )
        .await?
        .get(0);
    state_set(&tx, t, "filenode", &filenode).await?;
    state_set(&tx, t, "pages", &pages.to_string()).await?;
    state_set(&tx, t, "chunk_pages", &o.chunk_pages.to_string()).await?;
    state_set(&tx, t, "prepared_at", &now(&tx).await?).await?;
    tx.commit().await?;
    info!(
        "prepared {}: {pages} pages in {} chunks, {} key ranges",
        t.table,
        (pages + o.chunk_pages - 1) / o.chunk_pages,
        ids.len()
    );
    Ok(())
}

pub async fn now(c: &(impl tokio_postgres::GenericClient + Sync)) -> Result<String> {
    Ok(c.query_one("SELECT now()::text", &[]).await?.get(0))
}

/// Reads the source's catalog entries and refuses anything the swap
/// wouldn't carry over.
async fn inspect(c: &Client, t: &Target, mode: Mode) -> Result<Source> {
    let src = t.source();
    let row = c
        .query_opt(
            "SELECT c.relkind::text, c.relpersistence::text, pg_get_userbyid(c.relowner)::text, \
                    coalesce(c.reloptions, '{}')::text[], coalesce(tc.reloptions, '{}')::text[], \
                    c.relrowsecurity, c.relhassubclass, c.relispartition \
             FROM pg_class c LEFT JOIN pg_class tc ON tc.oid = c.reltoastrelid \
             WHERE c.oid = to_regclass($1)",
            &[&src],
        )
        .await?
        .ok_or_else(|| eyre!("table {src} not found"))?;
    let (kind, persistence): (String, String) = (row.get(0), row.get(1));
    if kind != "r" || persistence != "p" {
        bail!("{src} must be an ordinary, logged table");
    }
    if row.get::<_, bool>(5) || row.get::<_, bool>(6) || row.get::<_, bool>(7) {
        bail!("{src} has row security, child tables or is a partition");
    }
    let blockers = c
        .query_one(
            "SELECT \
               (SELECT count(*) FROM pg_inherits WHERE inhrelid = r OR inhparent = r), \
               (SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND (conrelid = r OR confrelid = r)), \
               (SELECT count(*) FROM pg_constraint WHERE contype = 'x' AND conrelid = r), \
               (SELECT count(*) FROM pg_trigger WHERE tgrelid = r AND NOT tgisinternal), \
               (SELECT count(*) FROM pg_rewrite WHERE ev_class = r), \
               (SELECT count(*) FROM pg_depend d JOIN pg_rewrite w ON w.oid = d.objid \
                  WHERE d.classid = 'pg_rewrite'::regclass AND d.refobjid = r AND w.ev_class <> r), \
               (SELECT count(*) FROM pg_publication_rel WHERE prrelid = r), \
               (SELECT count(*) FROM pg_policy WHERE polrelid = r) \
             FROM (SELECT to_regclass($1)::oid AS r) x",
            &[&src],
        )
        .await?;
    let names = [
        "inheritance",
        "foreign keys",
        "exclusion constraints",
        "triggers",
        "rules",
        "views or materialized views",
        "publications",
        "policies",
    ];
    let found: Vec<&str> = names
        .iter()
        .enumerate()
        .filter(|(i, _)| blockers.get::<_, i64>(*i) > 0)
        .map(|(_, n)| *n)
        .collect();
    if !found.is_empty() {
        bail!(
            "{src} has {}, which the swap wouldn't carry over",
            found.join(", ")
        );
    }

    let columns: Vec<Column> = c
        .query(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod), a.attgenerated::text <> '', \
                    a.attstattarget::int, coalesce(a.attoptions, '{}')::text[], a.attacl IS NOT NULL \
             FROM pg_attribute a WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
            &[&src],
        )
        .await?
        .iter()
        .map(|r| Column {
            name: r.get(0),
            type_name: r.get(1),
            generated: r.get(2),
            stattarget: r.get(3),
            options: r.get(4),
            has_acl: r.get(5),
        })
        .collect();
    if columns.iter().any(|col| col.has_acl) {
        bail!("{src} has column grants, which the swap wouldn't carry over");
    }
    let key_row = c
        .query_opt(
            "SELECT i.indnatts::int, a.attname::text, format_type(a.atttypid, a.atttypmod), \
                    coalesce(co.collname, 'default')::text \
             FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
             LEFT JOIN pg_collation co ON co.oid = a.attcollation \
             WHERE i.indrelid = to_regclass($1) AND i.indisprimary",
            &[&src],
        )
        .await?
        .ok_or_else(|| eyre!("{src} has no primary key"))?;
    let (natts, key, key_type, collation): (i32, String, String, String) = (
        key_row.get(0),
        key_row.get(1),
        key_row.get(2),
        key_row.get(3),
    );
    if natts != 1 || !matches!(key_type.as_str(), "text" | "character varying") {
        bail!("{src}'s primary key must be one text column");
    }

    if mode == Mode::DropDuplicates {
        let shape: Vec<(String, String)> = columns
            .iter()
            .map(|col| (col.name.clone(), col.type_name.clone()))
            .collect();
        let expected: Vec<(String, String)> = RECORD_COLUMNS
            .iter()
            .map(|(n, ty)| ((*n).to_owned(), (*ty).to_owned()))
            .collect();
        if shape != expected || key != "uri" {
            bail!("{src} doesn't have the columns of `record`; the drop rules apply only to it");
        }
        for kind in Kind::ALL {
            let own = t.q(kind.own_table());
            let own_key: Option<String> = c
                .query_opt(
                    "SELECT a.attname::text FROM pg_index i \
                     JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
                     WHERE i.indrelid = to_regclass($1) AND i.indisprimary AND i.indnatts = 1",
                    &[&own],
                )
                .await?
                .map(|r| r.get(0));
            if own_key.as_deref() != Some("uri") {
                bail!("{own} must exist with primary key uri");
            }
        }
    }

    let grants = c
        .query(
            "SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee)::text END, \
                    a.privilege_type, a.is_grantable \
             FROM pg_class c, aclexplode(c.relacl) a \
             WHERE c.oid = to_regclass($1) AND a.grantee <> c.relowner",
            &[&src],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();

    Ok(Source {
        owner: row.get(2),
        reloptions: row.get(3),
        toast_reloptions: row.get(4),
        columns,
        key,
        collation,
        grants,
    })
}

/// One transaction: helper tables, the new table, the triggers.
async fn create(
    c: &mut Client,
    t: &Target,
    o: &PrepareOpts,
    src: &Source,
    via: Option<&ViaFill>,
) -> Result<()> {
    let tx = c.transaction().await?;
    tx.batch_execute(&aux_sql(t, &o.tablespace)).await?;
    tx.batch_execute(&new_table_sql(t, o, src)).await?;
    tx.batch_execute(&format!("SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'"))
        .await?;
    tx.batch_execute(&log_trigger_sql(t, &src.key)).await?;
    let columns: Vec<&str> = src
        .columns
        .iter()
        .filter(|col| !col.generated)
        .map(|col| col.name.as_str())
        .collect();
    state_set(&tx, t, "mode", o.mode.as_str()).await?;
    state_set(&tx, t, "tablespace", &o.tablespace).await?;
    state_set(&tx, t, "key", &src.key).await?;
    state_set(&tx, t, "columns", &serde_json::to_string(&columns)?).await?;
    if let Some(v) = via {
        state_set(&tx, t, "via_from", &v.from).await?;
        state_set(&tx, t, "via_table", &v.table).await?;
        state_set(&tx, t, "via_kind", &v.kind).await?;
        state_set(&tx, t, "via_cutoff", &v.cutoff).await?;
    }
    state_set(&tx, t, "triggers_at", &now(&tx).await?).await?;
    tx.commit().await?;
    Ok(())
}

fn aux_sql(t: &Target, tablespace: &str) -> String {
    let ts = ident(tablespace);
    format!(
        "CREATE TABLE {state} (key text PRIMARY KEY, value text NOT NULL, at timestamptz NOT NULL DEFAULT now());
         CREATE TABLE {log} (id bigserial PRIMARY KEY USING INDEX TABLESPACE {ts}, key text NOT NULL) TABLESPACE {ts};
         CREATE INDEX {log_key} ON {log} (key) TABLESPACE {ts};
         CREATE TABLE {chunk} (id integer PRIMARY KEY, first_page bigint NOT NULL, end_page bigint NOT NULL,
           done_at timestamptz, rows bigint, kept bigint, dropped bigint, via bigint, kept_reasons jsonb,
           archive_file text, archive_end bigint, seconds real);
         CREATE TABLE {slice} (id integer PRIMARY KEY, lo text, hi text, done_at timestamptz, found bigint);
         CREATE TABLE {via} (uri text NOT NULL, kind text NOT NULL, via text NOT NULL, via_cid text NOT NULL) TABLESPACE {ts};
         CREATE TABLE {archive} (file text PRIMARY KEY, rows bigint NOT NULL, bytes bigint NOT NULL,
           sha256 text NOT NULL, first_chunk integer, last_chunk integer,
           finished_at timestamptz NOT NULL DEFAULT now());",
        state = t.aux("state"),
        log = t.aux("log"),
        log_key = ident(&t.aux_name("log_key")),
        chunk = t.aux("chunk"),
        slice = t.aux("slice"),
        via = t.aux("via"),
        archive = t.aux("archive"),
    )
}

/// `key=value` as stored in `reloptions`, as an option assignment.
fn option(prefix: &str, entry: &str) -> String {
    let (k, v) = entry.split_once('=').unwrap_or((entry, ""));
    format!("{prefix}{} = {}", ident(k), literal(v))
}

fn new_table_sql(t: &Target, o: &PrepareOpts, src: &Source) -> String {
    let new = t.q(&t.new_name());
    let mut sql = format!(
        "CREATE TABLE {new} (LIKE {} INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY \
         INCLUDING CONSTRAINTS INCLUDING STORAGE INCLUDING COMPRESSION INCLUDING STATISTICS \
         INCLUDING COMMENTS) TABLESPACE {};\n",
        t.source(),
        ident(&o.tablespace)
    );
    let mut opts: Vec<String> = src
        .reloptions
        .iter()
        .filter(|e| o.fillfactor.is_none() || !e.starts_with("fillfactor="))
        .map(|e| option("", e))
        .collect();
    if let Some(ff) = o.fillfactor {
        opts.push(format!("fillfactor = {ff}"));
    }
    opts.extend(src.toast_reloptions.iter().map(|e| option("toast.", e)));
    if !opts.is_empty() {
        let _ = writeln!(sql, "ALTER TABLE {new} SET ({});", opts.join(", "));
    }
    for col in &src.columns {
        if let Some(n) = col.stattarget.filter(|n| *n >= 0) {
            let _ = writeln!(
                sql,
                "ALTER TABLE {new} ALTER COLUMN {} SET STATISTICS {n};",
                ident(&col.name)
            );
        }
        if !col.options.is_empty() {
            let opts: Vec<String> = col.options.iter().map(|e| option("", e)).collect();
            let _ = writeln!(
                sql,
                "ALTER TABLE {new} ALTER COLUMN {} SET ({});",
                ident(&col.name),
                opts.join(", ")
            );
        }
    }
    let _ = writeln!(sql, "ALTER TABLE {new} OWNER TO {};", ident(&src.owner));
    for (grantee, privilege, grantable) in &src.grants {
        let to = if grantee == "PUBLIC" {
            "PUBLIC".to_owned()
        } else {
            ident(grantee)
        };
        let with = if *grantable { " WITH GRANT OPTION" } else { "" };
        let _ = writeln!(sql, "GRANT {privilege} ON {new} TO {to}{with};");
    }
    sql
}

/// A trigger function that runs as its owner, so that wintermute's role
/// needs no rights on the helper tables.
pub fn trigger_fn(name: &str, body: &str) -> String {
    format!(
        "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER \
         SET search_path = pg_catalog, pg_temp AS $rw$\nBEGIN\n{body}\nRETURN NULL;\nEND\n$rw$;\n"
    )
}

pub fn no_truncate_sql(t: &Target, on: &str) -> String {
    format!(
        "CREATE FUNCTION {f}() RETURNS trigger LANGUAGE plpgsql AS $rw$\nBEGIN\n\
         RAISE EXCEPTION '{table} is being rewritten (rewrite_table): TRUNCATE is blocked until it is finished or aborted';\n\
         END\n$rw$;\n\
         CREATE TRIGGER {trg} BEFORE TRUNCATE ON {on} FOR EACH STATEMENT EXECUTE FUNCTION {f}();\n",
        f = t.aux("no_truncate"),
        table = t.table.replace('\'', "''"),
        trg = ident(&t.aux_name("no_truncate")),
    )
}

fn log_trigger_sql(t: &Target, key: &str) -> String {
    let log = t.aux("log");
    let k = ident(key);
    let src = t.source();
    let mut sql = String::new();
    sql.push_str(&trigger_fn(
        &t.aux("log_new"),
        &format!("INSERT INTO {log} (key) SELECT {k}::text FROM rw_new;"),
    ));
    sql.push_str(&trigger_fn(
        &t.aux("log_old"),
        &format!("INSERT INTO {log} (key) SELECT {k}::text FROM rw_old;"),
    ));
    sql.push_str(&trigger_fn(
        &t.aux("log_both"),
        &format!("INSERT INTO {log} (key) SELECT {k}::text FROM rw_old UNION ALL SELECT {k}::text FROM rw_new;"),
    ));
    let _ = writeln!(
        sql,
        "CREATE TRIGGER {ins} AFTER INSERT ON {src} REFERENCING NEW TABLE AS rw_new \
           FOR EACH STATEMENT EXECUTE FUNCTION {fnew}();\n\
         CREATE TRIGGER {upd} AFTER UPDATE ON {src} REFERENCING OLD TABLE AS rw_old NEW TABLE AS rw_new \
           FOR EACH STATEMENT EXECUTE FUNCTION {fboth}();\n\
         CREATE TRIGGER {del} AFTER DELETE ON {src} REFERENCING OLD TABLE AS rw_old \
           FOR EACH STATEMENT EXECUTE FUNCTION {fold}();",
        ins = ident(&t.aux_name("log_ins")),
        upd = ident(&t.aux_name("log_upd")),
        del = ident(&t.aux_name("log_del")),
        fnew = t.aux("log_new"),
        fold = t.aux("log_old"),
        fboth = t.aux("log_both"),
    );
    sql.push_str(&no_truncate_sql(t, &src));
    sql
}

/// `at://did:plc:` followed by every combination of `chars` characters.
fn slice_bounds(chars: u32) -> Vec<String> {
    let mut out = vec![String::new()];
    for _ in 0..chars {
        out = out
            .iter()
            .flat_map(|p| PLC_ALPHABET.chars().map(move |ch| format!("{p}{ch}")))
            .collect();
    }
    if chars == 0 {
        return Vec::new();
    }
    out.into_iter()
        .map(|s| format!("at://did:plc:{s}"))
        .collect()
}

type Slices = (Vec<i32>, Vec<Option<String>>, Vec<Option<String>>);

/// Ranges `[lo, hi)` between sorted bounds, open at both ends.
fn slices(sorted: &[String]) -> Slices {
    let mut lo: Vec<Option<String>> = vec![None];
    lo.extend(sorted.iter().cloned().map(Some));
    let mut hi: Vec<Option<String>> = sorted.iter().cloned().map(Some).collect();
    hi.push(None);
    let ids = (0..i32::try_from(lo.len()).unwrap_or(i32::MAX)).collect();
    (ids, lo, hi)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_cover_the_plc_space() {
        assert!(slice_bounds(0).is_empty());
        let one = slice_bounds(1);
        assert_eq!(one.len(), 32);
        assert_eq!(one[0], "at://did:plc:2");
        assert_eq!(slice_bounds(2).len(), 1024);
        let (ids, lo, hi) = slices(&one);
        assert_eq!(ids.len(), 33);
        assert_eq!(
            (lo[0].as_deref(), hi[0].as_deref()),
            (None, Some("at://did:plc:2"))
        );
        assert_eq!(hi[32], None);
        let (ids, lo, hi) = slices(&[]);
        assert_eq!((ids, lo, hi), (vec![0], vec![None], vec![None]));
    }
}
