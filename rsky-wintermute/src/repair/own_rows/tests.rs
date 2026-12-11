//! Database-backed tests of the own-row fill. They need a Postgres with the
//! appview schema (`DATABASE_URL`, default
//! `postgresql://postgres:postgres@localhost:5432/bsky_test`). Each test uses
//! accounts of its own, so they run in parallel.

#![allow(clippy::many_single_char_names)]

use std::time::Duration;

use deadpool_postgres::Pool;
use serde_json::json;

use super::{Done, Kind, Outcome, fill_batch, parse_uri};
use crate::indexer::IndexerManager;
use crate::types::{IndexJob, WriteAction};

const COPY_REV: &str = "3kaaaaaaaaaa2";
const COPY_INDEXED: &str = "2026-07-30T21:47:25.646Z";

async fn pool() -> Pool {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:postgres@localhost:5432/bsky_test".to_owned());
    let pool = crate::config::create_pg_pool(&url, crate::config::pg_pool_config(4)).unwrap();
    pool.get()
        .await
        .unwrap()
        .batch_execute(crate::reconcile::SCHEMA_DDL)
        .await
        .unwrap();
    pool
}

/// The accounts and posts of one test, all under a prefix no other test
/// shares.
struct World {
    pool: Pool,
    tag: &'static str,
}

impl World {
    async fn new(tag: &'static str) -> Self {
        let w = Self {
            pool: pool().await,
            tag,
        };
        w.clean().await;
        w
    }

    fn did(&self, name: &str) -> String {
        format!("did:plc:{}{name}", self.tag)
    }

    fn uri(&self, author: &str, kind: Kind, rkey: &str) -> String {
        format!("at://{}/{}/{rkey}", self.did(author), kind.collection())
    }

    fn post(&self, author: &str, rkey: &str) -> String {
        format!("at://{}/app.bsky.feed.post/{rkey}", self.did(author))
    }

    async fn clean(&self) {
        let did = format!("did:plc:{}%", self.tag);
        let uri = format!("at://did:plc:{}%", self.tag);
        let c = self.pool.get().await.unwrap();
        for (sql, pattern) in [
            ("DELETE FROM record WHERE uri LIKE $1", &uri),
            ("DELETE FROM \"like\" WHERE uri LIKE $1", &uri),
            ("DELETE FROM repost WHERE uri LIKE $1", &uri),
            ("DELETE FROM follow WHERE uri LIKE $1", &uri),
            ("DELETE FROM actor_block WHERE uri LIKE $1", &uri),
            ("DELETE FROM feed_item WHERE uri LIKE $1", &uri),
            ("DELETE FROM post_agg WHERE uri LIKE $1", &uri),
            ("DELETE FROM notification WHERE \"recordUri\" LIKE $1", &uri),
            ("DELETE FROM profile_agg WHERE did LIKE $1", &did),
            ("DELETE FROM actor WHERE did LIKE $1", &did),
            (
                "DELETE FROM wintermute.reconcile_fence WHERE did LIKE $1",
                &did,
            ),
            (
                "DELETE FROM wintermute.reconcile_boundary WHERE did LIKE $1",
                &did,
            ),
            (
                "DELETE FROM wintermute.did_generation WHERE did LIKE $1",
                &did,
            ),
            (
                "DELETE FROM wintermute.did_progress WHERE did LIKE $1",
                &did,
            ),
        ] {
            c.execute(sql, &[pattern]).await.unwrap();
        }
    }

    /// A copy in `record` as wintermute wrote it before the skip.
    async fn copy(&self, uri: &str, record: &serde_json::Value, indexed_at: &str) {
        let did = parse_uri(uri).map_or("did:plc:x", |(_, did)| did);
        self.copy_raw(uri, did, &record.to_string(), indexed_at)
            .await;
    }

    async fn copy_raw(&self, uri: &str, did: &str, json: &str, indexed_at: &str) {
        self.pool
            .get()
            .await
            .unwrap()
            .execute(
                "INSERT INTO record (uri, cid, did, json, \"indexedAt\", rev) \
                 VALUES ($1::text, 'bafy' || md5($1::text), $2, $3, $4, $5)",
                &[&uri, &did, &json, &indexed_at, &COPY_REV],
            )
            .await
            .unwrap();
    }

    async fn take_down(&self, uri: &str, takedown: &str) {
        self.pool
            .get()
            .await
            .unwrap()
            .execute(
                "UPDATE record SET \"takedownRef\" = $2 WHERE uri = $1",
                &[&uri, &takedown],
            )
            .await
            .unwrap();
    }

    async fn fill(&self, uris: &[&str], dry_run: bool) -> Vec<Done> {
        let uris: Vec<String> = uris.iter().map(|u| (*u).to_owned()).collect();
        let c = self.pool.get().await.unwrap();
        let mut done = fill_batch(&c, &uris, dry_run).await.unwrap();
        done.sort_by(|a, b| a.uri.cmp(&b.uri));
        done
    }

    async fn count(&self, sql: &str, arg: &str) -> i64 {
        self.pool
            .get()
            .await
            .unwrap()
            .query_one(sql, &[&arg])
            .await
            .unwrap()
            .get(0)
    }

    async fn post_agg(&self, post: &str) -> (i64, i64) {
        let row = self
            .pool
            .get()
            .await
            .unwrap()
            .query_opt(
                "SELECT \"likeCount\", \"repostCount\" FROM post_agg WHERE uri = $1",
                &[&post],
            )
            .await
            .unwrap();
        row.map_or((0, 0), |r| (r.get(0), r.get(1)))
    }

    async fn profile_agg(&self, did: &str) -> (i64, i64) {
        let row = self
            .pool
            .get()
            .await
            .unwrap()
            .query_opt(
                "SELECT \"followsCount\", \"followersCount\" FROM profile_agg WHERE did = $1",
                &[&did],
            )
            .await
            .unwrap();
        row.map_or((0, 0), |r| (r.get(0), r.get(1)))
    }
}

fn like(subject: &str, via: Option<&str>) -> serde_json::Value {
    let mut record = json!({
        "$type": "app.bsky.feed.like",
        "createdAt": "2026-07-30T21:47:25.218Z",
        "subject": {"uri": subject, "cid": "bafysubject"},
    });
    if let Some(via) = via {
        record["via"] = json!({"uri": via, "cid": "bafyvia"});
    }
    record
}

fn repost(subject: &str) -> serde_json::Value {
    json!({
        "$type": "app.bsky.feed.repost",
        "createdAt": "2026-07-30T21:47:26.000Z",
        "subject": {"uri": subject, "cid": "bafysubject"},
    })
}

fn graph(kind: Kind, subject: &str) -> serde_json::Value {
    json!({
        "$type": kind.collection(),
        "createdAt": "2026-07-30T21:47:25.218Z",
        "subject": subject,
    })
}

fn outcomes(done: &[Done]) -> Vec<(&str, &Outcome)> {
    done.iter().map(|d| (d.uri.as_str(), &d.outcome)).collect()
}

#[tokio::test]
async fn writes_each_kind_as_the_indexer_does_without_notifications() {
    let w = World::new("ofwrite").await;
    let p = w.post("poster", "p1");
    let via = w.uri("friend", Kind::Repost, "r0");
    let l = w.uri("alice", Kind::Like, "l1");
    let r = w.uri("alice", Kind::Repost, "r1");
    let f = w.uri("alice", Kind::Follow, "f1");
    let b = w.uri("alice", Kind::Block, "b1");
    w.copy(&l, &like(&p, Some(&via)), COPY_INDEXED).await;
    w.copy(&r, &repost(&p), "2026-07-30T21:47:27.000Z").await;
    w.copy(&f, &graph(Kind::Follow, &w.did("bob")), COPY_INDEXED)
        .await;
    w.copy(&b, &graph(Kind::Block, &w.did("carol")), COPY_INDEXED)
        .await;
    let c = w.pool.get().await.unwrap();
    c.execute(
        "INSERT INTO post_agg (uri, \"likeCount\") VALUES ($1, 5)",
        &[&p],
    )
    .await
    .unwrap();
    c.execute(
        "INSERT INTO profile_agg (did, \"followsCount\") VALUES ($1, 10)",
        &[&w.did("alice")],
    )
    .await
    .unwrap();

    let done = w.fill(&[&l, &r, &f, &b], false).await;
    assert!(
        done.iter().all(|d| d.outcome == Outcome::Filled),
        "{done:?}"
    );

    let row = c
        .query_one(
            "SELECT cid, creator, subject, \"subjectCid\", via, \"viaCid\", \"createdAt\", \"indexedAt\" \
             FROM \"like\" WHERE uri = $1",
            &[&l],
        )
        .await
        .unwrap();
    let got: (
        String,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        String,
        String,
    ) = (
        row.get(0),
        row.get(1),
        row.get(2),
        row.get(3),
        row.get(4),
        row.get(5),
        row.get(6),
        row.get(7),
    );
    let cid: String = c
        .query_one("SELECT cid FROM record WHERE uri = $1", &[&l])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        got,
        (
            cid,
            w.did("alice"),
            p.clone(),
            "bafysubject".to_owned(),
            Some(via.clone()),
            Some("bafyvia".to_owned()),
            "2026-07-30T21:47:25.218Z".to_owned(),
            COPY_INDEXED.to_owned(),
        )
    );
    assert_eq!(w.post_agg(&p).await, (6, 1));

    let sort_at: String = c
        .query_one(
            "SELECT \"sortAt\" FROM feed_item WHERE uri = $1 AND type = 'repost' AND \"postUri\" = $2 \
             AND \"originatorDid\" = $3",
            &[&r, &p, &w.did("alice")],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        sort_at, "2026-07-30T21:47:26.000Z",
        "the earlier of the two times"
    );

    let follow: (String, String) = c
        .query_one(
            "SELECT \"subjectDid\", \"indexedAt\" FROM follow WHERE uri = $1",
            &[&f],
        )
        .await
        .map(|r| (r.get(0), r.get(1)))
        .unwrap();
    assert_eq!(follow, (w.did("bob"), COPY_INDEXED.to_owned()));
    assert_eq!(w.profile_agg(&w.did("alice")).await, (11, 0));
    assert_eq!(w.profile_agg(&w.did("bob")).await, (0, 1));
    assert_eq!(
        w.count("SELECT count(*) FROM actor_block WHERE uri = $1", &b)
            .await,
        1
    );
    for did in ["alice", "bob", "carol"] {
        assert_eq!(
            w.count("SELECT count(*) FROM actor WHERE did = $1", &w.did(did))
                .await,
            1,
            "actor row for {did}"
        );
    }
    assert_eq!(
        w.count(
            "SELECT count(*) FROM notification WHERE \"recordUri\" LIKE $1",
            &format!("at://{}%", w.did("")),
        )
        .await,
        0
    );
    w.clean().await;
}

#[tokio::test]
async fn a_takedown_on_the_copy_goes_with_the_row() {
    let w = World::new("oftakedown").await;
    let p = w.post("poster", "p1");
    let mut uris = Vec::new();
    for (i, kind) in Kind::ALL.into_iter().enumerate() {
        let uri = w.uri("alice", kind, &format!("t{i}"));
        let record = match kind {
            Kind::Like => like(&p, None),
            Kind::Repost => repost(&p),
            Kind::Follow | Kind::Block => graph(kind, &w.did("bob")),
        };
        w.copy(&uri, &record, COPY_INDEXED).await;
        w.take_down(&uri, &format!("mod:{i}")).await;
        uris.push((kind, uri));
    }
    let plain = w.uri("carol", Kind::Like, "free");
    w.copy(&plain, &like(&p, None), COPY_INDEXED).await;

    let mut all: Vec<&str> = uris.iter().map(|(_, u)| u.as_str()).collect();
    all.push(&plain);
    let done = w.fill(&all, false).await;
    assert!(
        done.iter().all(|d| d.outcome == Outcome::Filled),
        "{done:?}"
    );
    let c = w.pool.get().await.unwrap();
    for (i, (kind, uri)) in uris.iter().enumerate() {
        let table = match kind {
            Kind::Like => "\"like\"",
            Kind::Repost => "repost",
            Kind::Follow => "follow",
            Kind::Block => "actor_block",
        };
        let takedown: Option<String> = c
            .query_one(
                &format!("SELECT \"takedownRef\" FROM {table} WHERE uri = $1"),
                &[uri],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(takedown, Some(format!("mod:{i}")), "{uri}");
    }
    let takedown: Option<String> = c
        .query_one(
            "SELECT \"takedownRef\" FROM \"like\" WHERE uri = $1",
            &[&plain],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(takedown, None);
    w.clean().await;
}

#[tokio::test]
async fn a_second_run_finds_everything_present_and_counts_nothing_twice() {
    let w = World::new("ofagain").await;
    let p = w.post("poster", "p1");
    let l = w.uri("alice", Kind::Like, "l1");
    let f = w.uri("alice", Kind::Follow, "f1");
    w.copy(&l, &like(&p, None), COPY_INDEXED).await;
    w.copy(&f, &graph(Kind::Follow, &w.did("bob")), COPY_INDEXED)
        .await;

    let first = w.fill(&[&l, &f], false).await;
    assert!(first.iter().all(|d| d.outcome == Outcome::Filled));
    let again = w.fill(&[&l, &f], false).await;
    assert_eq!(
        outcomes(&again),
        [
            (l.as_str(), &Outcome::Present),
            (f.as_str(), &Outcome::Present)
        ]
    );
    assert_eq!(w.post_agg(&p).await, (1, 0));
    assert_eq!(w.profile_agg(&w.did("alice")).await, (1, 0));
    assert_eq!(w.profile_agg(&w.did("bob")).await, (0, 1));
    w.clean().await;
}

#[tokio::test]
async fn an_authors_second_record_for_a_subject_is_a_duplicate() {
    let w = World::new("ofdupe").await;
    let p = w.post("poster", "p1");
    // A like the own table already holds, and a second like of the same post.
    let held = w.uri("alice", Kind::Like, "l0");
    let second = w.uri("alice", Kind::Like, "l1");
    w.copy(&held, &like(&p, None), COPY_INDEXED).await;
    w.fill(&[&held], false).await;
    w.copy(&second, &like(&p, None), COPY_INDEXED).await;
    // Two follows of one account, neither held; the later one sorts first
    // by URI, and the earlier one must win as it did live.
    let early = w.uri("alice", Kind::Follow, "fz");
    let late = w.uri("alice", Kind::Follow, "fa");
    w.copy(
        &early,
        &graph(Kind::Follow, &w.did("bob")),
        "2026-07-01T00:00:00.000Z",
    )
    .await;
    w.copy(
        &late,
        &graph(Kind::Follow, &w.did("bob")),
        "2026-08-01T00:00:00.000Z",
    )
    .await;

    let done = w.fill(&[&second, &late, &early], false).await;
    assert_eq!(
        outcomes(&done),
        [
            (second.as_str(), &Outcome::Duplicate(Some(held.clone()))),
            (late.as_str(), &Outcome::Duplicate(Some(early.clone()))),
            (early.as_str(), &Outcome::Filled),
        ]
    );
    assert_eq!(w.post_agg(&p).await, (1, 0));
    assert_eq!(w.profile_agg(&w.did("bob")).await, (0, 1));
    assert_eq!(
        w.count("SELECT count(*) FROM \"like\" WHERE uri = $1", &second)
            .await,
        0
    );
    w.clean().await;
}

#[tokio::test]
async fn uris_it_cannot_fill_are_reported_with_the_reason() {
    let w = World::new("ofbad").await;
    let p = w.post("poster", "p1");
    let gone = w.uri("alice", Kind::Like, "gone");
    let no_cid = w.uri("alice", Kind::Like, "nocid");
    let bad_subject = w.uri("alice", Kind::Follow, "badsubject");
    let unreadable = w.uri("alice", Kind::Block, "unreadable");
    let post = w.post("alice", "p2");
    w.copy(
        &no_cid,
        &json!({"$type": "app.bsky.feed.like", "subject": {"uri": p}}),
        COPY_INDEXED,
    )
    .await;
    w.copy(
        &bad_subject,
        &graph(Kind::Follow, "bob.example"),
        COPY_INDEXED,
    )
    .await;
    w.copy_raw(&unreadable, &w.did("alice"), "{not json", COPY_INDEXED)
        .await;

    let done = w
        .fill(
            &[&gone, &no_cid, &bad_subject, &unreadable, &post, &gone],
            false,
        )
        .await;
    let labels: Vec<(&str, Option<Kind>, &str)> = done
        .iter()
        .map(|d| (d.uri.as_str(), d.kind, d.outcome.label()))
        .collect();
    assert_eq!(
        labels,
        [
            (gone.as_str(), Some(Kind::Like), "gone"),
            (no_cid.as_str(), Some(Kind::Like), "invalid"),
            (post.as_str(), None, "invalid"),
            (unreadable.as_str(), Some(Kind::Block), "invalid"),
            (bad_subject.as_str(), Some(Kind::Follow), "invalid"),
        ]
    );
    let detail = |uri: &str| {
        done.iter()
            .find(|d| d.uri == uri)
            .map(|d| d.outcome.detail().to_owned())
            .unwrap()
    };
    assert_eq!(detail(&no_cid), "subject strongRef lacks a uri or cid");
    assert_eq!(detail(&bad_subject), "subject is not a DID");
    assert!(detail(&unreadable).starts_with("unreadable JSON"));
    assert_eq!(
        w.count("SELECT count(*) FROM actor WHERE did = $1", &w.did("alice"))
            .await,
        0,
        "nothing written for an author with nothing to fill"
    );
    w.clean().await;
}

#[tokio::test]
async fn a_reconcile_fence_or_a_later_boundary_holds_the_fill_back() {
    let w = World::new("ofgate").await;
    let p = w.post("poster", "p1");
    let fenced = w.uri("fenced", Kind::Like, "l1");
    let behind = w.uri("behind", Kind::Like, "l1");
    let ahead = w.uri("ahead", Kind::Like, "l1");
    let reconciled = w.uri("reconciled", Kind::Like, "l1");
    for uri in [&fenced, &behind, &ahead, &reconciled] {
        w.copy(uri, &like(&p, None), COPY_INDEXED).await;
    }
    let c = w.pool.get().await.unwrap();
    c.execute(
        "INSERT INTO wintermute.reconcile_fence (did, workflow_id) VALUES ($1, 'wf')",
        &[&w.did("fenced")],
    )
    .await
    .unwrap();
    for (did, rev) in [("behind", "3zzzzzzzzzzz2"), ("ahead", "3aaaaaaaaaaa2")] {
        c.execute(
            "INSERT INTO wintermute.reconcile_boundary (did, rev) VALUES ($1, $2)",
            &[&w.did(did), &rev],
        )
        .await
        .unwrap();
    }
    c.execute(
        "INSERT INTO wintermute.did_generation (did, generation) VALUES ($1, 7)",
        &[&w.did("reconciled")],
    )
    .await
    .unwrap();

    let done = w
        .fill(&[&fenced, &behind, &ahead, &reconciled], false)
        .await;
    assert_eq!(
        outcomes(&done),
        [
            (ahead.as_str(), &Outcome::Filled),
            (behind.as_str(), &Outcome::BelowBoundary),
            (fenced.as_str(), &Outcome::Deferred),
            (reconciled.as_str(), &Outcome::Filled),
        ]
    );
    assert_eq!(w.post_agg(&p).await, (2, 0));

    // A reconcile holding the author's lock defers the fill too.
    let holder = w.pool.get().await.unwrap();
    holder
        .execute("SELECT pg_advisory_lock(hashtext($1))", &[&w.did("fenced")])
        .await
        .unwrap();
    c.execute(
        "DELETE FROM wintermute.reconcile_fence WHERE did = $1",
        &[&w.did("fenced")],
    )
    .await
    .unwrap();
    let done = w.fill(&[&fenced], false).await;
    assert_eq!(outcomes(&done), [(fenced.as_str(), &Outcome::Deferred)]);
    holder
        .execute("SELECT pg_advisory_unlock_all()", &[])
        .await
        .unwrap();
    let done = w.fill(&[&fenced], false).await;
    assert_eq!(outcomes(&done), [(fenced.as_str(), &Outcome::Filled)]);
    w.clean().await;
}

#[tokio::test]
async fn a_dry_run_reports_and_writes_nothing() {
    let w = World::new("ofdry").await;
    let p = w.post("poster", "p1");
    let r = w.uri("alice", Kind::Repost, "r1");
    let f = w.uri("alice", Kind::Follow, "f1");
    w.copy(&r, &repost(&p), COPY_INDEXED).await;
    w.copy(&f, &graph(Kind::Follow, &w.did("bob")), COPY_INDEXED)
        .await;

    let c = w.pool.get().await.unwrap();
    let done = fill_batch(&c, &[r.clone(), f.clone()], true).await.unwrap();
    assert!(
        done.iter().all(|d| d.outcome == Outcome::Filled),
        "{done:?}"
    );
    // The connection is left outside any transaction: a savepoint fails there.
    assert!(c.batch_execute("SAVEPOINT probe").await.is_err());
    for (sql, arg) in [
        ("SELECT count(*) FROM repost WHERE uri = $1", r.as_str()),
        ("SELECT count(*) FROM feed_item WHERE uri = $1", r.as_str()),
        ("SELECT count(*) FROM follow WHERE uri = $1", f.as_str()),
        ("SELECT count(*) FROM post_agg WHERE uri = $1", p.as_str()),
        (
            "SELECT count(*) FROM actor WHERE did LIKE $1",
            "did:plc:ofdry%",
        ),
        (
            "SELECT count(*) FROM profile_agg WHERE did LIKE $1",
            "did:plc:ofdry%",
        ),
    ] {
        assert_eq!(w.count(sql, arg).await, 0, "{sql}");
    }
    w.clean().await;
}

#[tokio::test]
async fn a_delete_already_under_way_wins_over_the_fill() {
    let w = World::new("ofrace").await;
    let p = w.post("poster", "p1");
    let l = w.uri("alice", Kind::Like, "l1");
    w.copy(&l, &like(&p, None), COPY_INDEXED).await;

    // The live delete has removed the copy but not committed yet.
    let deleter = w.pool.get().await.unwrap();
    deleter.batch_execute("BEGIN").await.unwrap();
    deleter
        .execute("DELETE FROM record WHERE uri = $1", &[&l])
        .await
        .unwrap();

    let pool = w.pool.clone();
    let uris = vec![l.clone()];
    let fill = tokio::spawn(async move {
        let c = pool.get().await.unwrap();
        fill_batch(&c, &uris, false).await.unwrap()
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!fill.is_finished(), "the fill waits for the delete");
    deleter.batch_execute("COMMIT").await.unwrap();

    let done = tokio::time::timeout(Duration::from_secs(10), fill)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcomes(&done), [(l.as_str(), &Outcome::Gone)]);
    assert_eq!(
        w.count("SELECT count(*) FROM \"like\" WHERE uri = $1", &l)
            .await,
        0
    );
    assert_eq!(w.post_agg(&p).await, (0, 0));
    w.clean().await;
}

#[tokio::test]
async fn a_live_delete_after_the_fill_removes_the_row_and_its_counts() {
    let w = World::new("ofundo").await;
    let p = w.post("poster", "p1");
    let l = w.uri("alice", Kind::Like, "l1");
    let f = w.uri("alice", Kind::Follow, "f1");
    w.copy(&l, &like(&p, None), COPY_INDEXED).await;
    w.copy(&f, &graph(Kind::Follow, &w.did("bob")), COPY_INDEXED)
        .await;
    w.fill(&[&l, &f], false).await;
    assert_eq!(w.post_agg(&p).await, (1, 0));
    assert_eq!(w.profile_agg(&w.did("bob")).await, (0, 1));

    for uri in [&l, &f] {
        let job = IndexJob {
            uri: uri.clone(),
            cid: String::new(),
            action: WriteAction::Delete,
            record: None,
            indexed_at: "2026-12-11T00:00:00.000Z".to_owned(),
            rev: "3mzzzzzzzzzz2".to_owned(),
            provenance: None,
        };
        IndexerManager::process_job(&w.pool, &job, true)
            .await
            .unwrap();
    }
    for (sql, arg) in [
        ("SELECT count(*) FROM \"like\" WHERE uri = $1", l.as_str()),
        ("SELECT count(*) FROM follow WHERE uri = $1", f.as_str()),
        ("SELECT count(*) FROM record WHERE uri = $1", l.as_str()),
    ] {
        assert_eq!(w.count(sql, arg).await, 0, "{sql}");
    }
    assert_eq!(w.post_agg(&p).await, (0, 0));
    assert_eq!(w.profile_agg(&w.did("alice")).await, (0, 0));
    assert_eq!(w.profile_agg(&w.did("bob")).await, (0, 0));
    w.clean().await;
}

#[test]
fn parse_uri_accepts_the_four_kinds_by_did_only() {
    assert_eq!(
        parse_uri("at://did:plc:a/app.bsky.feed.like/3k"),
        Some((Kind::Like, "did:plc:a"))
    );
    assert_eq!(
        parse_uri("at://did:web:x.example/app.bsky.graph.block/3k"),
        Some((Kind::Block, "did:web:x.example"))
    );
    for bad in [
        "at://did:plc:a/app.bsky.feed.post/3k",
        "at://alice.example/app.bsky.feed.like/3k",
        "at://did:plc:a/app.bsky.feed.like/",
        "at://did:plc:a/app.bsky.feed.like/3k/extra",
        "did:plc:a/app.bsky.feed.like/3k",
    ] {
        assert_eq!(parse_uri(bad), None, "{bad}");
    }
}
