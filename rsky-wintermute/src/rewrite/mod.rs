//! Rewrites a big table into another tablespace while wintermute keeps
//! writing to it.
//!
//! First `record`, without the exact duplicates of likes, reposts, follows
//! and blocks (INF-137); later `like`, into the 32K storage (INF-113,
//! phase 5).
//!
//! The stages, each resumable and run by `rewrite_table`:
//!
//! 1. **prepare** creates the new table (no indexes yet) in the target
//!    tablespace, with the source's owner, grants and storage options, and
//!    the helper tables `<table>_rw_*`. Statement triggers on the source log
//!    the key of every row inserted, updated or deleted from then on into
//!    `<table>_rw_log`. Then it splits the source into page ranges (chunks)
//!    and key ranges (slices).
//! 2. **copy** copies each chunk in one short transaction, from one
//!    snapshot: the rows the rules keep go into the new table, a dropped
//!    row's `via` goes into `<table>_rw_via` and the dropped row itself into
//!    the archive. For `record` a row of the four types is dropped only if
//!    its own table has the same URI with the same CID, looked up in that
//!    snapshot. A row whose key is in the change log is skipped: the
//!    catch-up copies it. A rewrite of the source (VACUUM FULL, CLUSTER,
//!    `pg_repack`) stops the copy.
//! 3. **build-indexes** builds the source's indexes on the new table (a
//!    duplicate key would fail the unique index here), and the `via` index.
//! 4. **freeze** vacuums the new table with FREEZE and ANALYZE.
//! 5. **catch-up** applies the change log: for each logged key it replaces
//!    the new table's row with the source's current row, as it is (rows
//!    that change during the run are kept, never dropped).
//! 6. **swap** takes the locks for a few seconds, applies the rest of the
//!    log and renames: the source becomes `<table>_old`, the new table takes
//!    its name. From then on triggers keep `<table>_old` in sync (and, for
//!    `record`, delete there what is deleted from the four own tables), so
//!    **swap-back** loses nothing.
//! 7. **fill-via** (for `record`, after the swap) puts the saved `via`s
//!    into the own tables, where rows indexed before wintermute stored
//!    `via` lack it; `fill-via --check` counts what is still missing.
//!    A move of an own table (`like`) with `--via-from record` writes them
//!    during its copy instead, by the same rule (see [`ViaFill`]).
//! 8. **drop-old** drops `<table>_old`, only with an explicit go-ahead.
//! 9. **cleanup** drops the helper tables; the via table only after a
//!    complete check found nothing missing.
//!
//! Why a row can't be copied twice: a chunk is read in one statement that
//! skips every key the change log holds in that statement's snapshot, and
//! every change to the source writes its log row in the same transaction.
//! Two versions of one key can only both be visible in two snapshots if the
//! change between them committed in between, and then its log row is
//! visible to the later one, which skips the key. The log is only emptied
//! (by the catch-up) after the copy has finished.

pub mod archive;
mod copy;
mod dry_run;
mod fill_via;
mod finish;
mod prepare;
pub mod rules;
mod status;
mod verify;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_fill_via;
#[cfg(test)]
mod tests_juice;
#[cfg(test)]
mod tests_move;

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, GenericClient, NoTls};
use tracing::warn;

pub use copy::{ArchiveOpts, CopyOpts, CopyReport, copy};
pub use dry_run::{
    DryRunOpts, DryRunReport, KindCounts, MonthCounts, MoveDryRunOpts, MoveDryRunReport, dry_run,
    dry_run_move,
};
pub use fill_via::{
    FillCounts, FillViaOpts, FillViaReport, VIA_KINDS, fill_via, parse_kinds, pass_name,
};
pub use finish::{
    FreezeOpts, abort, build_indexes, catch_up, cleanup, drop_old, freeze, swap, swap_back,
};
pub use prepare::{PrepareOpts, prepare};
pub use status::status;
pub use verify::{VerifyOpts, VerifyReport, verify};

/// The columns `record` must have, in order, for the drop rules to apply.
pub const RECORD_COLUMNS: [(&str, &str); 8] = [
    ("uri", "character varying"),
    ("cid", "character varying"),
    ("did", "character varying"),
    ("json", "text"),
    ("indexedAt", "character varying"),
    ("takedownRef", "character varying"),
    ("tags", "jsonb"),
    ("rev", "character varying"),
];

/// How long a stage waits for its locks before it backs off and tries again.
pub const LOCK_TIMEOUT: &str = "2s";

/// What the copy does with the rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// `record`: drop the exact duplicates of likes, reposts, follows and
    /// blocks (see [`rules`]).
    DropDuplicates,
    /// Any table keyed by one text column: copy every row.
    KeepAll,
}

impl Mode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DropDuplicates => "drop-duplicates",
            Self::KeepAll => "keep-all",
        }
    }

    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "drop-duplicates" => Some(Self::DropDuplicates),
            "keep-all" => Some(Self::KeepAll),
            _ => None,
        }
    }
}

/// The table being rewritten, in the connection's current schema.
#[derive(Debug, Clone)]
pub struct Target {
    pub schema: String,
    pub table: String,
}

impl Target {
    /// `table` in `current_schema()`, which production sets with
    /// `search_path=bsky` on the connection string.
    pub async fn resolve(client: &Client, table: &str) -> Result<Self> {
        let schema: Option<String> = client
            .query_one("SELECT current_schema()::text", &[])
            .await?
            .get(0);
        let schema = schema.ok_or_else(|| eyre!("no current schema: check search_path"))?;
        Ok(Self {
            schema,
            table: table.to_owned(),
        })
    }

    /// A name in the target's schema, quoted.
    #[must_use]
    pub fn q(&self, name: &str) -> String {
        format!("{}.{}", ident(&self.schema), ident(name))
    }

    #[must_use]
    pub fn source(&self) -> String {
        self.q(&self.table)
    }

    #[must_use]
    pub fn new_name(&self) -> String {
        format!("{}_new", self.table)
    }

    #[must_use]
    pub fn old_name(&self) -> String {
        format!("{}_old", self.table)
    }

    /// The name of a helper table or function, `<table>_rw_<part>`.
    #[must_use]
    pub fn aux_name(&self, part: &str) -> String {
        format!("{}_rw_{part}", self.table)
    }

    /// A helper table or function, quoted and qualified.
    #[must_use]
    pub fn aux(&self, part: &str) -> String {
        self.q(&self.aux_name(part))
    }

    /// The archive's file prefix.
    #[must_use]
    pub fn archive_prefix(&self) -> String {
        format!("{}-dropped", self.table)
    }
}

/// Quotes an identifier.
#[must_use]
pub fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// Quotes a string literal.
#[must_use]
pub fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// A connection with no statement or idle timeouts, so that long stages
/// aren't cut off by role defaults.
pub async fn connect(url: &str) -> Result<Client> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            warn!("connection ended: {e}");
        }
    });
    client
        .batch_execute(
            "SET client_min_messages TO warning; SET statement_timeout = 0; \
             SET idle_in_transaction_session_timeout = 0; SET lock_timeout = 0",
        )
        .await?;
    Ok(client)
}

/// Whether a relation exists. `qualified` is a quoted name such as
/// [`Target::q`] returns.
pub(crate) async fn exists(c: &(impl GenericClient + Sync), qualified: &str) -> Result<bool> {
    let row = c
        .query_one("SELECT to_regclass($1) IS NOT NULL", &[&qualified])
        .await?;
    Ok(row.get(0))
}

pub(crate) async fn state_get(
    c: &(impl GenericClient + Sync),
    t: &Target,
    key: &str,
) -> Result<Option<String>> {
    if !exists(c, &t.aux("state")).await? {
        return Ok(None);
    }
    let sql = format!("SELECT value FROM {} WHERE key = $1", t.aux("state"));
    Ok(c.query_opt(&sql, &[&key]).await?.map(|r| r.get(0)))
}

pub(crate) async fn state_set(
    c: &(impl GenericClient + Sync),
    t: &Target,
    key: &str,
    value: &str,
) -> Result<()> {
    let sql = format!(
        "INSERT INTO {} (key, value) VALUES ($1, $2) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, at = now()",
        t.aux("state")
    );
    c.execute(&sql, &[&key, &value]).await?;
    Ok(())
}

/// Fails unless `key` is set, naming the stage that sets it.
pub(crate) async fn need(
    c: &(impl GenericClient + Sync),
    t: &Target,
    key: &str,
    stage: &str,
) -> Result<String> {
    state_get(c, t, key)
        .await?
        .ok_or_else(|| eyre!("`{stage}` hasn't finished for {} yet", t.table))
}

/// Fails if `key` is set.
pub(crate) async fn refuse(
    c: &(impl GenericClient + Sync),
    t: &Target,
    key: &str,
    why: &str,
) -> Result<()> {
    if let Some(at) = state_get(c, t, key).await? {
        bail!("{why} ({key} {at})");
    }
    Ok(())
}

/// What `prepare` recorded about the run.
#[derive(Debug, Clone)]
pub(crate) struct Meta {
    pub mode: Mode,
    pub tablespace: String,
    /// The key column (the primary key, one text column).
    pub key: String,
    /// The columns the copy writes: all but generated ones.
    pub columns: Vec<String>,
    /// For a move of an own table: the saved vias it writes as it copies.
    pub via: Option<ViaFill>,
}

impl Meta {
    pub fn column_list(&self) -> String {
        self.columns
            .iter()
            .map(|c| ident(c))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// The values the move writes from source row `r`, one per column: as
    /// they are, except `via` and `viaCid`, which take a saved via where the
    /// rule allows (from [`ViaFill::join`], alias `sv`).
    pub fn values(&self, r: &str) -> Vec<String> {
        self.columns
            .iter()
            .map(|col| match (self.via.is_some(), col.as_str()) {
                (true, "via") => format!("coalesce(sv.via, {r}.via)"),
                (true, "viaCid") => format!("coalesce(sv.via_cid, {r}.\"viaCid\")"),
                _ => format!("{r}.{}", ident(col)),
            })
            .collect()
    }

    /// [`Self::values`] as a select list, each named after its column.
    pub fn select_list(&self, r: &str) -> String {
        self.values(r)
            .iter()
            .zip(&self.columns)
            .map(|(v, col)| format!("{v} AS {}", ident(col)))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// The join that [`Self::select_list`] needs, or nothing.
    pub fn via_join(&self, r: &str) -> String {
        self.via.as_ref().map_or_else(String::new, |v| v.join(r))
    }
}

/// A move of `like`, `repost` or `follow` that writes the `via`s another
/// run (`record`'s) saved, as `fill-via` would after it: into a row only if
/// it has neither `via` nor `viaCid` and was indexed before that run's
/// `prepare`. Everything else is copied as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ViaFill {
    /// The run that saved the vias (`record`).
    pub from: String,
    /// Its via table, quoted and qualified.
    pub table: String,
    /// The kind of the rows moved, as the via table names it (`like`).
    pub kind: String,
    /// That run's `prepare`, as `indexedAt` writes time.
    pub cutoff: String,
}

impl ViaFill {
    /// `LEFT JOIN LATERAL … sv`: the saved via of source row `r`, looked up
    /// only for a row the rule lets take one. The `LIMIT` keeps the
    /// subquery apart, so the rule's test on `r` runs before the index
    /// lookup, not after it; and it picks the same via every time, should
    /// a URI ever have two.
    pub fn join(&self, r: &str) -> String {
        format!(
            " LEFT JOIN LATERAL (SELECT v.via, v.via_cid FROM {table} v \
             WHERE {eligible} AND v.uri = {r}.uri::text AND v.kind = {kind} \
             ORDER BY v.via, v.via_cid LIMIT 1) sv ON true",
            table = self.table,
            eligible = self.eligible(r),
            kind = literal(&self.kind),
        )
    }

    /// The rule's test on source row `r`: may it take a saved via?
    pub fn eligible(&self, r: &str) -> String {
        format!(
            "({r}.via IS NULL AND {r}.\"viaCid\" IS NULL AND {r}.\"indexedAt\" < {})",
            literal(&self.cutoff)
        )
    }

    /// Checks that `t` can take the vias `from`'s run saved, and where they
    /// are: `t` is an own table with a via, `from` was swapped (not back)
    /// and its via table is there with its URI index.
    pub async fn resolve(c: &(impl GenericClient + Sync), t: &Target, from: &str) -> Result<Self> {
        let kind = fill_via::VIA_KINDS
            .into_iter()
            .find(|k| k.own_table() == t.table)
            .ok_or_else(|| {
                eyre!(
                    "{} has no via: only like, repost and follow take saved vias",
                    t.table
                )
            })?;
        let have: Vec<String> = c
            .query_one(
                "SELECT coalesce(array_agg(attname::text), '{}') FROM pg_attribute \
                 WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped \
                 AND attname IN ('uri', 'via', 'viaCid', 'indexedAt')",
                &[&t.source()],
            )
            .await?
            .get(0);
        if have.len() != 4 {
            bail!("{} lacks uri, via, viaCid or indexedAt", t.source());
        }
        let src = Target {
            schema: t.schema.clone(),
            table: from.to_owned(),
        };
        let m = meta(c, &src).await?;
        if m.mode != Mode::DropDuplicates {
            bail!("{from} was moved as it is: it saved no vias");
        }
        need(c, &src, "swapped", "swap").await?;
        refuse(c, &src, "swapped_back", "its run was swapped back").await?;
        need(c, &src, "indexes_done", "build-indexes").await?;
        if !exists(c, &src.aux("via")).await? || !exists(c, &src.aux("via_uri")).await? {
            bail!("{} or its URI index is gone", src.aux_name("via"));
        }
        Ok(Self {
            from: from.to_owned(),
            table: src.aux("via"),
            kind: kind.name().to_owned(),
            cutoff: fill_via::cutoff(c, &src).await?,
        })
    }
}

pub(crate) async fn meta(c: &(impl GenericClient + Sync), t: &Target) -> Result<Meta> {
    need(c, t, "prepared_at", "prepare").await?;
    let mode = need(c, t, "mode", "prepare").await?;
    let columns = need(c, t, "columns", "prepare").await?;
    let via = match state_get(c, t, "via_from").await? {
        None => None,
        Some(from) => Some(ViaFill {
            from,
            table: need(c, t, "via_table", "prepare").await?,
            kind: need(c, t, "via_kind", "prepare").await?,
            cutoff: need(c, t, "via_cutoff", "prepare").await?,
        }),
    };
    Ok(Meta {
        mode: Mode::parse(&mode).ok_or_else(|| eyre!("unknown mode {mode}"))?,
        tablespace: need(c, t, "tablespace", "prepare").await?,
        key: need(c, t, "key", "prepare").await?,
        columns: serde_json::from_str(&columns)?,
        via,
    })
}

/// A connection holding the job's advisory lock, so that two stages never
/// run at once. The lock goes when the connection is dropped.
pub(crate) async fn lock_job(url: &str, t: &Target) -> Result<Client> {
    let c = connect(url).await?;
    // The two-key form: its own lock space, apart from the one-key locks
    // wintermute takes per DID (`hashtext(did)`).
    let key = format!("rewrite_table:{}.{}", t.schema, t.table);
    let got: bool = c
        .query_one("SELECT pg_try_advisory_lock(137137, hashtext($1))", &[&key])
        .await?
        .get(0);
    if !got {
        bail!("another rewrite_table stage is running for {}", t.table);
    }
    Ok(c)
}

/// A lock wait that ran out or a deadlock: worth trying again.
pub(crate) fn is_lock_error(e: &color_eyre::Report) -> bool {
    e.downcast_ref::<tokio_postgres::Error>()
        .and_then(tokio_postgres::Error::code)
        .is_some_and(|c| {
            *c == SqlState::LOCK_NOT_AVAILABLE || *c == SqlState::T_R_DEADLOCK_DETECTED
        })
}

/// Raw `jsonb` passed through unchanged (version byte and text), so that
/// the copy never reformats a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawJsonb(pub Vec<u8>);

impl<'a> tokio_postgres::types::FromSql<'a> for RawJsonb {
    fn from_sql(
        _ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        *ty == tokio_postgres::types::Type::JSONB
    }
}

impl tokio_postgres::types::ToSql for RawJsonb {
    fn to_sql(
        &self,
        _ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> std::result::Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        out.extend_from_slice(&self.0);
        Ok(tokio_postgres::types::IsNull::No)
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        *ty == tokio_postgres::types::Type::JSONB
    }

    tokio_postgres::types::to_sql_checked!();
}
