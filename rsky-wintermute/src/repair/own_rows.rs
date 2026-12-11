//! Writes the own-table rows of likes, reposts, follows and blocks that
//! `record` holds without one (INF-153).
//!
//! Until `RECORD_SKIP_BOILERPLATE` went on (25 Nov 2026) wintermute wrote
//! these four to `record` and to their own tables on separate connections, so
//! a failed own-table write could leave the copy in `record` alone. The
//! appview serves them from the own tables only: such a record is "not found",
//! and it is missing from counts and lists.
//!
//! For each URI the fill reads the copy in `record` and writes what the
//! indexer writes for it: the own row, the actor rows it needs, a repost's
//! feed item, and the counts (a post's likes and reposts, an account's follows
//! and followers). It writes no notifications, since the records are months
//! old. The row keeps the copy's `indexedAt`, so it sorts where it was
//! indexed, and the copy's takedown, which the dataplane reads from the own
//! tables for these four.
//!
//! What it leaves alone, by outcome:
//! - `duplicate`: the author already has a row for the same subject. The own
//!   tables keep one per author and subject, as the reference appview's do.
//! - `present`: the own row is there already, for example on a second run.
//! - `gone`: `record` no longer holds the URI, so the record was deleted.
//! - `invalid`: the subject is missing or malformed; the indexer drops these
//!   too.
//! - `deferred`: a reconcile holds the author; run again later.
//! - `below_boundary`: the author was reconciled after the copy was written.
//!
//! Each batch is one transaction holding a share lock on its copies in
//! `record`. A live delete removes the copy in `record` before the own row, so
//! it either waits for the fill and then removes the row the fill wrote, or it
//! comes first and the fill finds the copy gone.

use std::collections::{BTreeSet, HashMap};

use deadpool_postgres::Client;
use serde_json::Value;

use crate::indexer::IndexerManager;
use crate::indexer::bulk::{increment_post_agg, sorted_deltas};
use crate::indexer::subject_strong_ref;
use crate::reconcile::{Admission, Gate, GateMode, Provenance, Source};
use crate::rewrite::rules::Kind;
use crate::types::WintermuteError;

/// What the fill did with one URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The own row was written (or, in a dry run, would have been).
    Filled,
    /// The own table already holds this URI.
    Present,
    /// The author already has a row for the same subject: the URI of that
    /// row, `None` if it was deleted while the batch ran.
    Duplicate(Option<String>),
    /// `record` no longer holds the URI.
    Gone,
    /// Not written, and why.
    Invalid(String),
    /// A reconcile holds the author's fence or lock.
    Deferred,
    /// The copy is at or below the author's reconcile boundary.
    BelowBoundary,
}

impl Outcome {
    #[must_use]
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Filled => "filled",
            Self::Present => "present",
            Self::Duplicate(_) => "duplicate",
            Self::Gone => "gone",
            Self::Invalid(_) => "invalid",
            Self::Deferred => "deferred",
            Self::BelowBoundary => "below_boundary",
        }
    }

    // Not const: `String::as_str` is const only from Rust 1.87 on.
    #[allow(clippy::missing_const_for_fn)]
    #[must_use]
    pub fn detail(&self) -> &str {
        match self {
            Self::Duplicate(Some(of)) => of,
            Self::Invalid(why) => why,
            _ => "",
        }
    }
}

/// One URI's result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Done {
    pub uri: String,
    /// `None` for a URI that names none of the four collections.
    pub kind: Option<Kind>,
    pub outcome: Outcome,
}

/// The kind and author named by `uri`, if it is one of the four
/// collections and names its author by DID.
#[must_use]
pub fn parse_uri(uri: &str) -> Option<(Kind, &str)> {
    let mut parts = uri.strip_prefix("at://")?.split('/');
    let did = parts.next()?;
    let kind = Kind::from_collection(parts.next()?)?;
    let rkey = parts.next()?;
    if parts.next().is_some() || !did.starts_with("did:") || rkey.is_empty() {
        return None;
    }
    Some((kind, did))
}

/// An own row to write, read from a copy in `record`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    kind: Kind,
    uri: String,
    cid: String,
    creator: String,
    /// A post URI for likes and reposts, a DID for follows and blocks.
    subject: String,
    subject_cid: Option<String>,
    via: Option<String>,
    via_cid: Option<String>,
    created_at: String,
    indexed_at: String,
    /// A moderation takedown of the copy. The dataplane reads these four
    /// kinds' takedowns from their own tables, so it moves with the row.
    takedown_ref: Option<String>,
}

impl Row {
    /// The own row the indexer writes for this copy, or why it writes none.
    fn from_copy(
        kind: Kind,
        uri: &str,
        creator: &str,
        cid: &str,
        json: &str,
        indexed_at: &str,
        takedown_ref: Option<&str>,
    ) -> Result<Self, String> {
        let record: Value =
            serde_json::from_str(json).map_err(|e| format!("unreadable JSON: {e}"))?;
        let (subject, subject_cid) = match kind {
            Kind::Like | Kind::Repost => {
                let (subject, cid) =
                    subject_strong_ref(&record).ok_or("subject strongRef lacks a uri or cid")?;
                (subject.to_owned(), Some(cid.to_owned()))
            }
            Kind::Follow | Kind::Block => {
                let subject = record
                    .get("subject")
                    .and_then(Value::as_str)
                    .filter(|s| s.starts_with("did:"))
                    .ok_or("subject is not a DID")?;
                (subject.to_owned(), None)
            }
        };
        let (via, via_cid) = match kind {
            Kind::Block => (None, None),
            _ => IndexerManager::extract_via(&record),
        };
        let created_at = record
            .get("createdAt")
            .and_then(Value::as_str)
            .unwrap_or(indexed_at)
            .to_owned();
        Ok(Self {
            kind,
            uri: uri.to_owned(),
            cid: cid.to_owned(),
            creator: creator.to_owned(),
            subject,
            subject_cid,
            via,
            via_cid,
            created_at,
            indexed_at: indexed_at.to_owned(),
            takedown_ref: takedown_ref.map(str::to_owned),
        })
    }

    /// A repost's feed item sorts at the earlier of its two times, as the
    /// indexer's does.
    fn sort_at(&self) -> &str {
        if self.indexed_at < self.created_at {
            &self.indexed_at
        } else {
            &self.created_at
        }
    }
}

/// Fills the own rows for `uris`, in one transaction that `dry_run` rolls
/// back. Returns one result per distinct URI.
///
/// `client` must not be inside a transaction. The author's reconcile gate is
/// taken as every writer takes it, and released before returning.
pub async fn fill_batch(
    client: &Client,
    uris: &[String],
    dry_run: bool,
) -> Result<Vec<Done>, WintermuteError> {
    let mut done = Vec::with_capacity(uris.len());
    let mut wanted: Vec<String> = Vec::new();
    let mut seen = BTreeSet::new();
    for uri in uris {
        if !seen.insert(uri.as_str()) {
            continue;
        }
        if parse_uri(uri).is_some() {
            wanted.push(uri.clone());
        } else {
            done.push(Done {
                uri: uri.clone(),
                kind: None,
                outcome: Outcome::Invalid("not a like, repost, follow or block by DID".into()),
            });
        }
    }
    if wanted.is_empty() {
        return Ok(done);
    }

    let dids: Vec<&str> = wanted
        .iter()
        .filter_map(|uri| parse_uri(uri).map(|(_, did)| did))
        .collect();
    let gate = Gate::open(client, &dids, GateMode::Normal).await?;
    let filled = in_transaction(client, &gate, &wanted, dry_run).await;
    let closed = gate.close(client).await;
    done.extend(filled?);
    closed?;
    Ok(done)
}

async fn in_transaction(
    client: &Client,
    gate: &Gate,
    uris: &[String],
    dry_run: bool,
) -> Result<Vec<Done>, WintermuteError> {
    client.batch_execute("BEGIN").await?;
    match fill_locked(client, gate, uris).await {
        Ok(done) => {
            client
                .batch_execute(if dry_run { "ROLLBACK" } else { "COMMIT" })
                .await?;
            Ok(done)
        }
        Err(e) => {
            if let Err(rollback) = client.batch_execute("ROLLBACK").await {
                tracing::warn!("rollback after a failed batch failed too: {rollback}");
            }
            Err(e)
        }
    }
}

async fn fill_locked(
    client: &Client,
    gate: &Gate,
    uris: &[String],
) -> Result<Vec<Done>, WintermuteError> {
    let copies = client
        .query(
            "SELECT uri, cid, json, rev, \"indexedAt\", \"takedownRef\" FROM record \
             WHERE uri = ANY($1) ORDER BY uri FOR SHARE",
            &[&uris],
        )
        .await?;
    let dids: Vec<String> = copies
        .iter()
        .filter_map(|r| parse_uri(r.get::<_, &str>(0)).map(|(_, did)| did.to_owned()))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let generations: HashMap<String, i64> = client
        .query(
            "SELECT did, generation FROM wintermute.did_generation WHERE did = ANY($1)",
            &[&dids],
        )
        .await?
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();

    let mut done = Vec::with_capacity(uris.len());
    let mut found = BTreeSet::new();
    let mut rows = Vec::with_capacity(copies.len());
    for copy in &copies {
        let uri: &str = copy.get(0);
        found.insert(uri.to_owned());
        let Some((kind, did)) = parse_uri(uri) else {
            continue;
        };
        let rev: &str = copy.get(3);
        let provenance = Provenance {
            generation: generations.get(did).copied(),
            source: Source::Direct,
        };
        let outcome = match gate.admit(did, rev, Some(&provenance)) {
            Admission::Apply => None,
            Admission::BelowBoundary => Some(Outcome::BelowBoundary),
            Admission::Deferred | Admission::StaleGeneration => Some(Outcome::Deferred),
        };
        let outcome = match outcome {
            Some(outcome) => outcome,
            None => match Row::from_copy(
                kind,
                uri,
                did,
                copy.get(1),
                copy.get(2),
                copy.get(4),
                copy.get(5),
            ) {
                Ok(row) => {
                    rows.push(row);
                    continue;
                }
                Err(why) => Outcome::Invalid(why),
            },
        };
        done.push(Done {
            uri: uri.to_owned(),
            kind: Some(kind),
            outcome,
        });
    }
    for uri in uris {
        if !found.contains(uri) {
            done.push(Done {
                uri: uri.clone(),
                kind: parse_uri(uri).map(|(kind, _)| kind),
                outcome: Outcome::Gone,
            });
        }
    }

    // The earliest copy of an author's subject wins, as it did live.
    rows.sort_by(|a, b| (&a.indexed_at, &a.uri).cmp(&(&b.indexed_at, &b.uri)));
    ensure_actors(client, &rows).await?;
    for kind in Kind::ALL {
        let of_kind: Vec<&Row> = rows.iter().filter(|r| r.kind == kind).collect();
        if !of_kind.is_empty() {
            done.extend(write_kind(client, kind, &of_kind).await?);
        }
    }
    Ok(done)
}

/// The actor rows the indexer makes for a record's author and for a follow's
/// or block's subject, with the same epoch `indexedAt` that queues them for
/// handle resolution.
async fn ensure_actors(client: &Client, rows: &[Row]) -> Result<(), WintermuteError> {
    let mut dids = BTreeSet::new();
    for row in rows {
        dids.insert(row.creator.as_str());
        if matches!(row.kind, Kind::Follow | Kind::Block) {
            dids.insert(row.subject.as_str());
        }
    }
    if dids.is_empty() {
        return Ok(());
    }
    let dids: Vec<&str> = dids.into_iter().collect();
    client
        .execute(
            "INSERT INTO actor (did, \"indexedAt\") \
             SELECT d, '1970-01-01T00:00:00Z' FROM unnest($1::text[]) AS d \
             ON CONFLICT (did) DO NOTHING",
            &[&dids],
        )
        .await?;
    Ok(())
}

/// Inserts one kind's rows in order, then sorts the rest into present and
/// duplicate and updates what the written ones count towards.
async fn write_kind(
    client: &Client,
    kind: Kind,
    rows: &[&Row],
) -> Result<Vec<Done>, WintermuteError> {
    let uris: Vec<&str> = rows.iter().map(|r| r.uri.as_str()).collect();
    let cids: Vec<&str> = rows.iter().map(|r| r.cid.as_str()).collect();
    let creators: Vec<&str> = rows.iter().map(|r| r.creator.as_str()).collect();
    let subjects: Vec<&str> = rows.iter().map(|r| r.subject.as_str()).collect();
    let subject_cids: Vec<Option<&str>> = rows.iter().map(|r| r.subject_cid.as_deref()).collect();
    let vias: Vec<Option<&str>> = rows.iter().map(|r| r.via.as_deref()).collect();
    let via_cids: Vec<Option<&str>> = rows.iter().map(|r| r.via_cid.as_deref()).collect();
    let created: Vec<&str> = rows.iter().map(|r| r.created_at.as_str()).collect();
    let indexed: Vec<&str> = rows.iter().map(|r| r.indexed_at.as_str()).collect();
    let takedowns: Vec<Option<&str>> = rows.iter().map(|r| r.takedown_ref.as_deref()).collect();

    let inserted = match kind {
        Kind::Like | Kind::Repost => {
            client
                .query(
                    &format!(
                        "INSERT INTO {} (uri, cid, creator, subject, \"subjectCid\", via, \"viaCid\", \"createdAt\", \"indexedAt\", \"takedownRef\") \
                         SELECT uri, cid, creator, subject, subject_cid, via, via_cid, created_at, indexed_at, takedown \
                         FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], \
                                     $6::text[], $7::text[], $8::text[], $9::text[], $10::text[]) WITH ORDINALITY \
                              AS x(uri, cid, creator, subject, subject_cid, via, via_cid, created_at, indexed_at, takedown, n) \
                         ORDER BY n \
                         ON CONFLICT DO NOTHING RETURNING uri",
                        own_table(kind)
                    ),
                    &[&uris, &cids, &creators, &subjects, &subject_cids, &vias, &via_cids, &created, &indexed, &takedowns],
                )
                .await?
        }
        Kind::Follow => {
            client
                .query(
                    "INSERT INTO follow (uri, cid, creator, \"subjectDid\", \"createdAt\", \"indexedAt\", via, \"viaCid\", \"takedownRef\") \
                     SELECT uri, cid, creator, subject, created_at, indexed_at, via, via_cid, takedown \
                     FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], \
                                 $6::text[], $7::text[], $8::text[], $9::text[]) WITH ORDINALITY \
                          AS x(uri, cid, creator, subject, created_at, indexed_at, via, via_cid, takedown, n) \
                     ORDER BY n \
                     ON CONFLICT DO NOTHING RETURNING uri",
                    &[&uris, &cids, &creators, &subjects, &created, &indexed, &vias, &via_cids, &takedowns],
                )
                .await?
        }
        Kind::Block => {
            client
                .query(
                    "INSERT INTO actor_block (uri, cid, creator, \"subjectDid\", \"createdAt\", \"indexedAt\", \"takedownRef\") \
                     SELECT uri, cid, creator, subject, created_at, indexed_at, takedown \
                     FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[]) \
                          WITH ORDINALITY AS x(uri, cid, creator, subject, created_at, indexed_at, takedown, n) \
                     ORDER BY n \
                     ON CONFLICT DO NOTHING RETURNING uri",
                    &[&uris, &cids, &creators, &subjects, &created, &indexed, &takedowns],
                )
                .await?
        }
    };
    let inserted: BTreeSet<String> = inserted.into_iter().map(|r| r.get(0)).collect();

    let rest: Vec<&Row> = rows
        .iter()
        .copied()
        .filter(|r| !inserted.contains(&r.uri))
        .collect();
    let (present, duplicate_of) = sort_rest(client, kind, &rest).await?;

    let written: Vec<&Row> = rows
        .iter()
        .copied()
        .filter(|r| inserted.contains(&r.uri))
        .collect();
    count_written(client, kind, &written).await?;

    Ok(rows
        .iter()
        .map(|r| Done {
            uri: r.uri.clone(),
            kind: Some(kind),
            outcome: if inserted.contains(&r.uri) {
                Outcome::Filled
            } else if present.contains(&r.uri) {
                Outcome::Present
            } else {
                Outcome::Duplicate(duplicate_of.get(&r.uri).cloned())
            },
        })
        .collect())
}

const fn own_table(kind: Kind) -> &'static str {
    match kind {
        Kind::Like => "\"like\"",
        Kind::Repost => "repost",
        Kind::Follow => "follow",
        Kind::Block => "actor_block",
    }
}

/// Of the rows not inserted: those whose URI the own table holds, and for
/// the others the URI of the author's row for the same subject.
async fn sort_rest(
    client: &Client,
    kind: Kind,
    rest: &[&Row],
) -> Result<(BTreeSet<String>, HashMap<String, String>), WintermuteError> {
    if rest.is_empty() {
        return Ok((BTreeSet::new(), HashMap::new()));
    }
    let uris: Vec<&str> = rest.iter().map(|r| r.uri.as_str()).collect();
    let creators: Vec<&str> = rest.iter().map(|r| r.creator.as_str()).collect();
    let subjects: Vec<&str> = rest.iter().map(|r| r.subject.as_str()).collect();
    let table = own_table(kind);
    let present: BTreeSet<String> = client
        .query(
            &format!("SELECT uri FROM {table} WHERE uri = ANY($1)"),
            &[&uris],
        )
        .await?
        .into_iter()
        .map(|r| r.get(0))
        .collect();
    let subject_column = match kind {
        Kind::Like | Kind::Repost => "subject",
        Kind::Follow | Kind::Block => "\"subjectDid\"",
    };
    let duplicate_of: HashMap<String, String> = client
        .query(
            &format!(
                "SELECT x.uri, o.uri FROM unnest($1::text[], $2::text[], $3::text[]) \
                      AS x(uri, creator, subject) \
                 JOIN {table} o ON o.creator = x.creator AND o.{subject_column} = x.subject"
            ),
            &[&uris, &creators, &subjects],
        )
        .await?
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .filter(|(uri, of): &(String, String)| uri != of)
        .collect();
    Ok((present, duplicate_of))
}

/// What a written row counts towards, as the indexer's batch path updates
/// it: the subject post's likes or reposts, a repost's feed item, and the
/// follows and followers of both accounts. Blocks count towards nothing.
async fn count_written(
    client: &Client,
    kind: Kind,
    written: &[&Row],
) -> Result<(), WintermuteError> {
    if written.is_empty() {
        return Ok(());
    }
    let per = |key: fn(&Row) -> &str| {
        let mut counts: HashMap<String, i64> = HashMap::new();
        for row in written {
            *counts.entry(key(row).to_owned()).or_insert(0) += 1;
        }
        counts
    };
    match kind {
        Kind::Like => increment_post_agg(client, "likeCount", per(|r| &r.subject)).await?,
        Kind::Repost => {
            increment_post_agg(client, "repostCount", per(|r| &r.subject)).await?;
            let uris: Vec<&str> = written.iter().map(|r| r.uri.as_str()).collect();
            let cids: Vec<&str> = written.iter().map(|r| r.cid.as_str()).collect();
            let posts: Vec<&str> = written.iter().map(|r| r.subject.as_str()).collect();
            let creators: Vec<&str> = written.iter().map(|r| r.creator.as_str()).collect();
            let sort_at: Vec<&str> = written.iter().map(|r| r.sort_at()).collect();
            client
                .execute(
                    "INSERT INTO feed_item (type, uri, cid, \"postUri\", \"originatorDid\", \"sortAt\") \
                     SELECT 'repost', * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[]) \
                     ON CONFLICT DO NOTHING",
                    &[&uris, &cids, &posts, &creators, &sort_at],
                )
                .await?;
        }
        Kind::Follow => {
            for (column, counts) in [
                ("followsCount", per(|r| &r.creator)),
                ("followersCount", per(|r| &r.subject)),
            ] {
                let (dids, deltas) = sorted_deltas(counts);
                client
                    .execute(
                        &format!(
                            "INSERT INTO profile_agg (did, \"{column}\") \
                             SELECT * FROM unnest($1::text[], $2::int8[]) \
                             ON CONFLICT (did) DO UPDATE \
                               SET \"{column}\" = COALESCE(profile_agg.\"{column}\", 0) + EXCLUDED.\"{column}\""
                        ),
                        &[&dids, &deltas],
                    )
                    .await?;
            }
        }
        Kind::Block => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests;
