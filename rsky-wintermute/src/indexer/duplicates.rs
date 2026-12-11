//! Duplicate follows, reposts and blocks (INF-154).
//!
//! A repo can hold two records of one kind for the same subject: two follows
//! of one account, two reposts of one post, two blocks of one account. Their
//! own tables keep one row per (creator, subject), so the later record loses
//! on that unique key and gets no row. That is right while the first record
//! exists. When the author deletes the first one, the later one has to take
//! its place, as in the Bluesky appview; otherwise the follow, repost or
//! block disappears from the appview while the author's repo still holds it.
//!
//! A record that loses on the pair key is kept in `wintermute.duplicate_row`
//! with its JSON, pointing at the record whose row holds the pair. When that
//! record is deleted, the oldest duplicate pointing at it is indexed in its
//! place, and the other duplicates are pointed at whatever row holds the pair
//! then. Deleting a duplicate forgets it.
//!
//! Likes are not handled here: in production `like_unique_subject` is not a
//! unique index, so a second like of a post gets a row of its own.

use super::IndexerManager;
use crate::types::WintermuteError;
use rsky_syntax::aturi::AtUri;
use std::collections::BTreeMap;

/// The own table of a collection whose rows are unique per (creator,
/// subject), and that table's subject column.
pub fn pair_table(collection: &str) -> Option<(&'static str, &'static str)> {
    match collection {
        "app.bsky.graph.follow" => Some(("follow", "\"subjectDid\"")),
        "app.bsky.feed.repost" => Some(("repost", "subject")),
        "app.bsky.graph.block" => Some(("actor_block", "\"subjectDid\"")),
        _ => None,
    }
}

/// A record that may have lost on its table's (creator, subject) key.
pub struct Candidate {
    pub uri: String,
    pub creator: String,
    pub subject: String,
    pub cid: String,
    pub rev: String,
    pub record: String,
    pub indexed_at: String,
}

impl Candidate {
    /// The candidate for a record of `collection`, or `None` when the record
    /// names no subject (then it cannot have lost on the pair key).
    pub fn new(
        collection: &str,
        uri: &str,
        creator: &str,
        cid: &str,
        rev: &str,
        indexed_at: &str,
        record: &serde_json::Value,
    ) -> Option<Self> {
        let subject = if collection == "app.bsky.feed.repost" {
            super::subject_strong_ref(record)?.0
        } else {
            record.get("subject").and_then(|v| v.as_str())?
        };
        Some(Self {
            uri: uri.to_owned(),
            creator: creator.to_owned(),
            subject: subject.to_owned(),
            cid: cid.to_owned(),
            rev: rev.to_owned(),
            record: serde_json::to_string(record).ok()?,
            indexed_at: indexed_at.to_owned(),
        })
    }
}

/// Keeps every candidate that has no row of its own while another record's
/// row holds its pair. A record seen again replaces the kept copy unless the
/// kept copy is newer. Returns how many were kept.
pub async fn keep(
    client: &deadpool_postgres::Client,
    collection: &str,
    candidates: &[Candidate],
) -> Result<u64, WintermuteError> {
    let Some((table, subject_column)) = pair_table(collection) else {
        return Ok(0);
    };
    // One row per uri: a statement may not upsert the same row twice.
    let mut newest: BTreeMap<&str, &Candidate> = BTreeMap::new();
    for candidate in candidates {
        match newest.get(candidate.uri.as_str()) {
            Some(seen) if seen.rev >= candidate.rev => {}
            _ => {
                newest.insert(candidate.uri.as_str(), candidate);
            }
        }
    }
    if newest.is_empty() {
        return Ok(0);
    }
    let mut uris = Vec::with_capacity(newest.len());
    let mut creators = Vec::with_capacity(newest.len());
    let mut subjects = Vec::with_capacity(newest.len());
    let mut cids = Vec::with_capacity(newest.len());
    let mut revs = Vec::with_capacity(newest.len());
    let mut records = Vec::with_capacity(newest.len());
    let mut indexed_ats = Vec::with_capacity(newest.len());
    for candidate in newest.values() {
        uris.push(candidate.uri.as_str());
        creators.push(candidate.creator.as_str());
        subjects.push(candidate.subject.as_str());
        cids.push(candidate.cid.as_str());
        revs.push(candidate.rev.as_str());
        records.push(candidate.record.as_str());
        indexed_ats.push(candidate.indexed_at.as_str());
    }
    let kept = client
        .execute(
            &format!(
                "INSERT INTO wintermute.duplicate_row
                   (uri, collection, creator, subject, duplicate_of, cid, rev, record, indexed_at)
                 SELECT d.uri, $1::text, d.creator, d.subject, t.uri, d.cid, d.rev, d.record, d.indexed_at
                 FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::text[],
                             $7::text[], $8::text[])
                      AS d(uri, creator, subject, cid, rev, record, indexed_at)
                 JOIN {table} t
                   ON t.creator = d.creator AND t.{subject_column} = d.subject AND t.uri <> d.uri
                 WHERE NOT EXISTS (SELECT 1 FROM {table} x WHERE x.uri = d.uri)
                 ON CONFLICT (uri) DO UPDATE SET
                   duplicate_of = EXCLUDED.duplicate_of,
                   cid = EXCLUDED.cid,
                   rev = EXCLUDED.rev,
                   record = EXCLUDED.record,
                   indexed_at = EXCLUDED.indexed_at
                 WHERE wintermute.duplicate_row.rev <= EXCLUDED.rev"
            ),
            &[
                &collection,
                &uris,
                &creators,
                &subjects,
                &cids,
                &revs,
                &records,
                &indexed_ats,
            ],
        )
        .await?;
    if kept > 0 {
        crate::metrics::INDEXER_DUPLICATES_TOTAL
            .with_label_values(&["kept"])
            .inc_by(kept);
    }
    Ok(kept)
}

/// Forgets the kept duplicates among the deleted `uris`, unless the kept
/// copy is newer than the delete (`revs` pairs with `uris`).
pub async fn forget(
    client: &deadpool_postgres::Client,
    uris: &[String],
    revs: &[String],
) -> Result<u64, WintermuteError> {
    if uris.is_empty() {
        return Ok(0);
    }
    Ok(client
        .execute(
            "DELETE FROM wintermute.duplicate_row d
             USING unnest($1::text[], $2::text[]) AS x(uri, rev)
             WHERE d.uri = x.uri AND d.rev <= x.rev",
            &[&uris, &revs],
        )
        .await?)
}

impl IndexerManager {
    /// Keeps the records of a batch insert that got no row (`applied` holds
    /// the uris that did) while another record's row holds their pair.
    pub(super) async fn keep_batch_duplicates(
        client: &deadpool_postgres::Client,
        collection: &str,
        jobs: &[&super::ParsedJob<'_>],
        applied: &std::collections::HashSet<String>,
    ) -> Result<(), WintermuteError> {
        let candidates: Vec<Candidate> = jobs
            .iter()
            .filter_map(|pj| {
                let uri = pj.uri.to_string();
                if applied.contains(&uri) {
                    return None;
                }
                Candidate::new(
                    collection,
                    &uri,
                    &pj.did,
                    &pj.job.cid,
                    &pj.job.rev,
                    &pj.job.indexed_at,
                    pj.job.record.as_ref()?,
                )
            })
            .collect();
        if !candidates.is_empty() {
            keep(client, collection, &candidates).await?;
        }
        Ok(())
    }

    /// For each record in `deleted` whose row is gone, indexes the oldest
    /// duplicate kept for it in its place, then points the other duplicates
    /// kept for it at whatever row holds their pair now. Run after the
    /// deleted records' own rows are removed and their own kept copies are
    /// forgotten.
    pub(super) async fn promote_duplicates(
        client: &deadpool_postgres::Client,
        collection: &str,
        deleted: &[String],
    ) -> Result<(), WintermuteError> {
        let Some((table, subject_column)) = pair_table(collection) else {
            return Ok(());
        };
        if deleted.is_empty() {
            return Ok(());
        }
        let oldest = client
            .query(
                &format!(
                    "SELECT DISTINCT ON (d.duplicate_of) d.uri, d.cid, d.rev, d.record, d.indexed_at
                     FROM wintermute.duplicate_row d
                     WHERE d.collection = $1 AND d.duplicate_of = ANY($2)
                       AND NOT EXISTS (SELECT 1 FROM {table} t WHERE t.uri = d.duplicate_of)
                     ORDER BY d.duplicate_of, d.indexed_at, d.rev, d.uri"
                ),
                &[&collection, &deleted],
            )
            .await?;
        // Almost every delete has no duplicate kept for it: nothing to
        // promote and no other duplicate to point elsewhere.
        if oldest.is_empty() {
            return Ok(());
        }
        let mut tried: Vec<String> = Vec::with_capacity(oldest.len());
        for row in &oldest {
            let uri: String = row.get(0);
            let cid: String = row.get(1);
            let rev: String = row.get(2);
            let record_text: String = row.get(3);
            let indexed_at: String = row.get(4);
            let record: serde_json::Value = match serde_json::from_str(&record_text) {
                Ok(record) => record,
                Err(e) => {
                    tracing::error!("kept duplicate {uri} has unreadable JSON: {e}");
                    continue;
                }
            };
            let at = AtUri::new(uri.clone(), None)
                .map_err(|e| WintermuteError::Other(format!("invalid uri: {e}")))?;
            let did = at.get_hostname().clone();
            let rkey = at.get_rkey().clone();
            // The single-record paths: they write the notification, feed item
            // and counts as for a create, and keep the record again if
            // another row took its pair meanwhile.
            match collection {
                "app.bsky.graph.follow" => {
                    Self::index_follow(client, &did, &rkey, &record, &cid, &indexed_at, &rev)
                        .await?;
                }
                "app.bsky.feed.repost" => {
                    Self::index_repost(client, &did, &rkey, &record, &cid, &indexed_at, &rev)
                        .await?;
                }
                "app.bsky.graph.block" => {
                    Self::index_block(client, &did, &rkey, &record, &cid, &indexed_at, &rev)
                        .await?;
                }
                _ => continue,
            }
            tried.push(uri);
        }
        if !tried.is_empty() {
            let promoted = client
                .execute(
                    &format!(
                        "DELETE FROM wintermute.duplicate_row d
                         WHERE d.uri = ANY($1)
                           AND EXISTS (SELECT 1 FROM {table} t WHERE t.uri = d.uri)"
                    ),
                    &[&tried],
                )
                .await?;
            if promoted > 0 {
                crate::metrics::INDEXER_DUPLICATES_TOTAL
                    .with_label_values(&["promoted"])
                    .inc_by(promoted);
            }
        }
        client
            .execute(
                &format!(
                    "UPDATE wintermute.duplicate_row d SET duplicate_of = t.uri
                     FROM {table} t
                     WHERE d.collection = $1 AND d.duplicate_of = ANY($2)
                       AND t.creator = d.creator AND t.{subject_column} = d.subject
                       AND t.uri <> d.uri"
                ),
                &[&collection, &deleted],
            )
            .await?;
        Ok(())
    }
}
