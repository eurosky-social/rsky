//! Database-backed tests of the rewrite. Each test works in its own schema
//! with copies of `record` and the four own tables, so tests run in parallel
//! and never touch the tables other tests use.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::{SinkExt, pin_mut};
use tokio_postgres::Client;

use super::*;

pub(super) fn base_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:postgres@localhost:5432/bsky_test".to_owned())
}

pub(super) struct Db {
    pub(super) url: String,
    pub(super) c: Client,
    pub(super) t: Target,
}

/// The test database's URL with `schema` as the only schema on the search path.
pub(super) fn schema_url(schema: &str) -> String {
    let sep = if base_url().contains('?') { '&' } else { '?' };
    format!("{}{sep}options=-csearch_path%3D{schema}", base_url())
}

/// A schema of its own with empty copies of the tables the rewrite touches.
pub(super) async fn fresh(name: &str) -> Db {
    let admin = connect(&base_url()).await.unwrap();
    let schema = format!("rw_{name}");
    let mut sql = format!(
        "DROP SCHEMA IF EXISTS {s} CASCADE; CREATE SCHEMA {s};",
        s = ident(&schema)
    );
    for table in ["record", "like", "repost", "follow", "actor_block"] {
        let _ = write!(
            sql,
            "CREATE TABLE {s}.{t} (LIKE public.{t} INCLUDING ALL);",
            s = ident(&schema),
            t = ident(table)
        );
    }
    admin.batch_execute(&sql).await.unwrap();
    let url = schema_url(&schema);
    let c = connect(&url).await.unwrap();
    let t = Target::resolve(&c, "record").await.unwrap();
    assert_eq!(t.schema, schema);
    Db { url, c, t }
}

pub(super) fn did(uri: &str) -> &str {
    uri.trim_start_matches("at://").split('/').next().unwrap()
}

pub(super) async fn put_record(
    c: &Client,
    uri: &str,
    json: &str,
    takedown: Option<&str>,
    tags: Option<&str>,
) {
    c.execute(
        "INSERT INTO record (uri, cid, did, json, \"indexedAt\", \"takedownRef\", tags, rev) \
         VALUES ($1::text, 'bafy' || md5($1::text), $2, $3, '2024-01-01T00:00:00.000Z', $4, $5::text::jsonb, '3kaaa')",
        &[&uri, &did(uri), &json, &takedown, &tags],
    )
    .await
    .unwrap();
}

pub(super) async fn put_own(c: &Client, kind: rules::Kind, uri: &str) {
    let sql = match kind {
        rules::Kind::Like | rules::Kind::Repost => format!(
            "INSERT INTO {} (uri, cid, creator, subject, \"subjectCid\", \"createdAt\", \"indexedAt\") \
             VALUES ($1::text, 'bafy' || md5($1::text), $2, 'at://did:plc:x/app.bsky.feed.post/1', 'bafyx', '2024', '2024')",
            ident(kind.own_table())
        ),
        rules::Kind::Follow | rules::Kind::Block => format!(
            "INSERT INTO {} (uri, cid, creator, \"subjectDid\", \"createdAt\", \"indexedAt\") \
             VALUES ($1::text, 'bafy' || md5($1::text), $2, 'did:plc:x', '2024', '2024')",
            ident(kind.own_table())
        ),
    };
    c.execute(&sql, &[&uri, &did(uri)]).await.unwrap();
}

pub(super) const SUBJECT: &str = r#"{"uri":"at://did:plc:x/app.bsky.feed.post/1","cid":"bafyx"}"#;
pub(super) const VIA: &str = r#"{"uri":"at://did:plc:y/app.bsky.feed.repost/2","cid":"bafyy"}"#;

pub(super) fn json(kind: rules::Kind, extra: &str) -> String {
    let subject = match kind {
        rules::Kind::Like | rules::Kind::Repost => SUBJECT,
        rules::Kind::Follow | rules::Kind::Block => r#""did:plc:x""#,
    };
    format!(
        r#"{{"$type":"{}","subject":{subject},"createdAt":"2024-01-01T00:00:00.000Z"{extra}}}"#,
        kind.collection()
    )
}

pub(super) fn uri(n: usize, kind: Option<rules::Kind>) -> String {
    let collection = kind.map_or("app.bsky.feed.post", rules::Kind::collection);
    // Spread over the key ranges: the DID starts with one of the plc characters.
    let first = b"234567abcdefghijklmnopqrstuvwxyz"[n % 32] as char;
    format!("at://did:plc:{first}{n:06}/{collection}/3k{n:06}")
}

fn bump(n: &mut usize, kind: Option<rules::Kind>) -> String {
    *n += 1;
    uri(*n, kind)
}

pub(super) fn post_json(n: usize) -> String {
    format!(
        r#"{{"$type":"app.bsky.feed.post","text":"post {n} {}","createdAt":"2024"}}"#,
        "x".repeat(200)
    )
}

pub(super) async fn uris(c: &Client, table: &str) -> BTreeSet<String> {
    c.query(&format!("SELECT uri::text FROM {table}"), &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
}

/// Every row of a table as text, keyed by URI.
pub(super) async fn rows(c: &Client, table: &str) -> BTreeMap<String, String> {
    c.query(&format!("SELECT uri::text, r::text FROM {table} r"), &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect()
}

pub(super) fn prep(mode: Mode, chunk_pages: i64) -> PrepareOpts {
    PrepareOpts {
        mode,
        tablespace: "pg_default".to_owned(),
        chunk_pages,
        slice_chars: 1,
        fillfactor: None,
        lock_attempts: 3,
        via_from: None,
    }
}

pub(super) fn copy_opts(dir: &Path, workers: usize, max_chunks: Option<usize>) -> CopyOpts {
    CopyOpts {
        workers,
        archive: Some(ArchiveOpts {
            dir: dir.to_owned(),
            segment_bytes: 4096,
            max_pending_bytes: u64::MAX,
            level: 3,
        }),
        stop_file: None,
        max_chunks,
    }
}

pub(super) async fn our_triggers(c: &Client, t: &Target, table: &str) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_trigger WHERE tgrelid = to_regclass($1) AND tgname LIKE 'record_rw_%'",
        &[&t.q(table)],
    )
    .await
    .unwrap()
    .get(0)
}

/// Loads every closed archive segment back with COPY, into a table shaped
/// like `record`, and returns its rows.
pub(super) async fn load_archive(c: &Client, dir: &Path) -> BTreeMap<String, String> {
    c.batch_execute("DROP TABLE IF EXISTS archive_check; CREATE TABLE archive_check (LIKE record)")
        .await
        .unwrap();
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.to_str().unwrap().ends_with(archive::SUFFIX))
        .collect();
    files.sort();
    for f in files {
        let data = zstd::decode_all(std::fs::File::open(&f).unwrap()).unwrap();
        let sink = c
            .copy_in(&format!(
                "COPY archive_check ({}) FROM STDIN WITH (FORMAT csv)",
                super::copy::RECORD_SELECT
            ))
            .await
            .unwrap();
        pin_mut!(sink);
        sink.send(bytes::Bytes::from(data)).await.unwrap();
        sink.finish().await.unwrap();
    }
    rows(c, "archive_check").await
}

#[tokio::test]
async fn record_rewrite_drops_only_exact_duplicates_and_swaps_back_losslessly() {
    use rules::Kind::{Block, Follow, Like, Repost};
    let db = fresh("e2e").await;
    let c = &db.c;
    let mut kept = BTreeSet::new();
    let mut dropped = BTreeSet::new();
    let mut via_saved = BTreeSet::new();
    let mut n = 0;
    for _ in 0..150 {
        let u = bump(&mut n, None);
        put_record(c, &u, &post_json(n), None, None).await;
        kept.insert(u);
        for kind in [Like, Repost, Follow, Block] {
            let u = bump(&mut n, Some(kind));
            put_record(c, &u, &json(kind, ""), None, None).await;
            put_own(c, kind, &u).await;
            dropped.insert(u);
        }
    }
    for kind in [Like, Repost, Follow] {
        let u = bump(&mut n, Some(kind));
        put_record(c, &u, &json(kind, &format!(r#","via":{VIA}"#)), None, None).await;
        put_own(c, kind, &u).await;
        dropped.insert(u.clone());
        via_saved.insert(u);
    }
    let odd = [
        (
            Like,
            json(Like, "").replace(
                SUBJECT,
                r#"{"$type":"com.atproto.repo.strongRef","uri":"at://x","cid":"b"}"#,
            ),
            None,
            None,
        ),
        (Like, json(Like, r#","text":"hi""#), None, None),
        (Follow, json(Follow, r#","type":"x""#), None, None),
        (Block, json(Block, &format!(r#","via":{VIA}"#)), None, None),
        (Like, json(Like, ""), Some("takedown:1"), None),
        (Repost, json(Repost, ""), None, Some(r#"["spam"]"#)),
    ];
    let mut odd_uris = Vec::new();
    for (kind, body, takedown, tags) in &odd {
        let u = bump(&mut n, Some(*kind));
        put_record(c, &u, body, *takedown, *tags).await;
        put_own(c, *kind, &u).await;
        kept.insert(u.clone());
        odd_uris.push(u);
    }
    // A kept row from before the indexer stored revisions.
    let no_rev = odd_uris[1].clone();
    c.execute("UPDATE record SET rev = NULL WHERE uri = $1", &[&no_rev])
        .await
        .unwrap();
    // A like the own table lacks: our only copy, so it stays.
    let no_own = bump(&mut n, Some(Like));
    put_record(c, &no_own, &json(Like, ""), None, None).await;
    kept.insert(no_own.clone());
    // Updated in record, but the own table still has the first version
    // (its inserts are ON CONFLICT DO NOTHING): the newer copy stays.
    for kind in [Like, Follow] {
        let u = bump(&mut n, Some(kind));
        put_record(c, &u, &json(kind, ""), None, None).await;
        put_own(c, kind, &u).await;
        c.execute(
            &format!(
                "UPDATE {} SET cid = 'bafyfirstversion' WHERE uri = $1",
                ident(kind.own_table())
            ),
            &[&u],
        )
        .await
        .unwrap();
        kept.insert(u);
    }

    let original = rows(c, "record").await;
    let dir = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    let pages: i64 =
        db.c.query_one("SELECT count(*) FROM record_rw_chunk", &[])
            .await
            .unwrap()
            .get(0);
    assert!(pages > 10, "the test data spans {pages} pages");
    let stop = Arc::new(AtomicBool::new(false));
    let report = copy(&db.url, &db.t, &copy_opts(dir.path(), 3, None), stop)
        .await
        .unwrap();
    assert!(report.finished);
    assert_eq!(report.dropped, dropped.len() as u64);
    assert_eq!(report.via, 3);
    let reasons: BTreeMap<String, i64> = c
        .query(
            "SELECT k, sum(v::bigint)::bigint FROM record_rw_chunk, jsonb_each_text(kept_reasons) e(k, v) GROUP BY k",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(reasons.get("cid_differs"), Some(&2));
    assert_eq!(reasons.get("no_own_row"), Some(&1));
    build_indexes(&db.url, &db.t, None).await.unwrap();
    freeze(&db.url, &db.t, &FreezeOpts::default())
        .await
        .unwrap();
    assert_eq!(catch_up(&db.url, &db.t).await.unwrap(), 0);
    let before = verify(
        &db.url,
        &db.t,
        &VerifyOpts {
            workers: 2,
            sample_ranges: None,
        },
    )
    .await
    .unwrap();
    assert!(before.ok(), "{:?}", before.problems);
    assert_eq!(before.dropped, dropped.len() as u64);
    swap(&db.url, &db.t, 3).await.unwrap();
    let c = &db.c;

    assert_eq!(uris(c, "record").await, kept);
    assert_eq!(rows(c, "record_old").await, original);
    let new_rows = rows(c, "record").await;
    for (u, row) in &new_rows {
        assert_eq!(original.get(u), Some(row), "{u} changed");
    }
    let saved: BTreeSet<String> = uris(c, "record_rw_via").await;
    assert_eq!(saved, via_saved);
    let archived = load_archive(c, dir.path()).await;
    let expected: BTreeMap<String, String> = original
        .iter()
        .filter(|(u, _)| dropped.contains(*u))
        .map(|(u, r)| (u.clone(), r.clone()))
        .collect();
    assert_eq!(
        archived, expected,
        "the archive holds exactly the dropped rows"
    );
    let segments: i64 = c
        .query_one("SELECT count(*) FROM record_rw_archive", &[])
        .await
        .unwrap()
        .get(0);
    assert!(segments > 1);
    assert!(dir.path().join("record-dropped-manifest.tsv").exists());
    assert_eq!(our_triggers(c, &db.t, "record").await, 4);
    assert_eq!(our_triggers(c, &db.t, "record_old").await, 0);
    let names: Vec<String> = c
        .query("SELECT indexname::text FROM pg_indexes WHERE schemaname = current_schema() AND tablename = 'record' ORDER BY 1", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(names, vec!["record_did_idx", "record_pkey"]);
    let after = verify(
        &db.url,
        &db.t,
        &VerifyOpts {
            workers: 2,
            sample_ranges: None,
        },
    )
    .await
    .unwrap();
    assert!(after.ok(), "{:?}", after.problems);
    assert_eq!(
        (after.dropped, after.dropped_with_via),
        (dropped.len() as u64, 3)
    );
    assert!(status(c, &db.t).await.unwrap().contains("swapped"));

    // During the safety window the old table follows every change.
    let new_post = uri(9_000, None);
    put_record(c, &new_post, &post_json(9_000), None, None).await;
    let first_kept = kept.iter().next().unwrap().clone();
    c.execute(
        "UPDATE record SET json = '{\"edited\":true}' WHERE uri = $1",
        &[&first_kept],
    )
    .await
    .unwrap();
    let gone_post = kept.iter().nth(1).unwrap().clone();
    c.execute("DELETE FROM record WHERE uri = $1", &[&gone_post])
        .await
        .unwrap();
    // An unlike: wintermute deletes from record (nothing there now) and from the own table.
    let unliked = dropped
        .iter()
        .find(|u| u.contains("feed.like"))
        .unwrap()
        .clone();
    c.execute("DELETE FROM record WHERE uri = $1", &[&unliked])
        .await
        .unwrap();
    c.execute("DELETE FROM \"like\" WHERE uri = $1", &[&unliked])
        .await
        .unwrap();
    // An unlike of a kept row without a revision: the indexer's
    // `rev <= $2` doesn't match, so the row stays in record; only the own
    // row goes. The old table keeps it too.
    c.execute(
        "DELETE FROM record WHERE uri = $1 AND rev <= '3kzzzzzzzzzzz'",
        &[&no_rev],
    )
    .await
    .unwrap();
    c.execute("DELETE FROM \"like\" WHERE uri = $1", &[&no_rev])
        .await
        .unwrap();
    assert!(uris(c, "record").await.contains(&no_rev));
    assert!(
        uris(c, "record_old").await.contains(&no_rev),
        "the old table keeps what record keeps"
    );
    let truncate = c.batch_execute("TRUNCATE record").await;
    assert!(truncate.is_err(), "TRUNCATE is blocked during the window");
    assert!(
        matches!(drop_old(&db.url, &db.t, 14, 3).await, Err(e) if e.to_string().contains("safety window"))
    );

    swap_back(&db.url, &db.t, 3).await.unwrap();
    let c = &db.c;
    let back = rows(c, "record").await;
    let mut expected = original;
    expected.remove(&gone_post);
    expected.remove(&unliked);
    let edited = c
        .query_one(
            "SELECT r::text FROM record r WHERE uri = $1",
            &[&first_kept],
        )
        .await
        .unwrap()
        .get::<_, String>(0);
    expected.insert(first_kept.clone(), edited.clone());
    assert!(edited.contains("edited"));
    let added = back.get(&new_post).cloned().unwrap();
    expected.insert(new_post, added);
    assert_eq!(back, expected, "swapping back loses nothing");
    assert_eq!(our_triggers(c, &db.t, "record").await, 0);
    assert_eq!(our_triggers(c, &db.t, "like").await, 0);
    assert!(exists(c, &db.t.q("record_new")).await.unwrap());

    abort(&db.url, &db.t, 3).await.unwrap();
    let c = &db.c;
    assert!(!exists(c, &db.t.q("record_new")).await.unwrap());
    assert!(!exists(c, &db.t.aux("state")).await.unwrap());
    assert_eq!(rows(c, "record").await, back);
}

#[tokio::test]
async fn writes_during_the_run_are_not_lost() {
    use rules::Kind::Like;
    let db = fresh("writes").await;
    for n in 0..600 {
        let (p, l) = (uri(n, None), uri(n, Some(Like)));
        put_record(&db.c, &p, &post_json(n), None, None).await;
        put_record(&db.c, &l, &json(Like, ""), None, None).await;
        put_own(&db.c, Like, &l).await;
    }
    let dir = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));

    // Step by step, changing pages already copied and pages still to come.
    let r = copy(
        &db.url,
        &db.t,
        &copy_opts(dir.path(), 1, Some(5)),
        Arc::clone(&stop),
    )
    .await
    .unwrap();
    assert!(!r.finished);
    let c = &db.c;
    for n in [0, 1, 2, 300, 301, 599] {
        c.execute(
            "UPDATE record SET json = $2 WHERE uri = $1",
            &[&uri(n, None), &format!("{{\"edited\":{n}}}")],
        )
        .await
        .unwrap();
    }
    for n in [3, 400] {
        c.execute("DELETE FROM record WHERE uri = $1", &[&uri(n, None)])
            .await
            .unwrap();
        c.execute("DELETE FROM record WHERE uri = $1", &[&uri(n, Some(Like))])
            .await
            .unwrap();
        c.execute(
            "DELETE FROM \"like\" WHERE uri = $1",
            &[&uri(n, Some(Like))],
        )
        .await
        .unwrap();
    }
    for n in 1000..1010 {
        put_record(c, &uri(n, None), &post_json(n), None, None).await;
    }
    // A like written into record during the run: logged, so kept as it is.
    put_record(c, &uri(1100, Some(Like)), &json(Like, ""), None, None).await;
    put_own(c, Like, &uri(1100, Some(Like))).await;
    c.execute(
        "INSERT INTO record (uri, cid, did, json, \"indexedAt\") VALUES ($1, 'c2', 'd', '{\"upsert\":1}', 'now') \
         ON CONFLICT (uri) DO UPDATE SET json = EXCLUDED.json",
        &[&uri(10, None)],
    )
    .await
    .unwrap();

    // Then the rest in parallel, with a writer running alongside.
    let writing = Arc::new(AtomicBool::new(true));
    let writer = {
        let (url, writing) = (db.url.clone(), Arc::clone(&writing));
        tokio::spawn(async move {
            let c = connect(&url).await.unwrap();
            let mut i = 0;
            while writing.load(Ordering::SeqCst) || i < 50 {
                let n = 20 + (i * 7) % 560;
                c.execute(
                    "UPDATE record SET json = $2 WHERE uri = $1",
                    &[&uri(n, None), &format!("{{\"w\":{i}}}")],
                )
                .await
                .unwrap();
                put_record(&c, &uri(2000 + i, None), &post_json(i), None, None).await;
                if i % 5 == 0 {
                    c.execute("DELETE FROM record WHERE uri = $1", &[&uri(n + 1, None)])
                        .await
                        .unwrap();
                }
                i += 1;
            }
        })
    };
    let r = copy(&db.url, &db.t, &copy_opts(dir.path(), 4, None), stop)
        .await
        .unwrap();
    writing.store(false, Ordering::SeqCst);
    writer.await.unwrap();
    assert!(r.finished);
    build_indexes(&db.url, &db.t, None).await.unwrap();
    freeze(&db.url, &db.t, &FreezeOpts::default())
        .await
        .unwrap();
    assert!(catch_up(&db.url, &db.t).await.unwrap() > 0);
    swap(&db.url, &db.t, 3).await.unwrap();
    let c = &db.c;

    let v = verify(
        &db.url,
        &db.t,
        &VerifyOpts {
            workers: 2,
            sample_ranges: None,
        },
    )
    .await
    .unwrap();
    assert!(v.ok(), "{:?}", v.problems);
    let old = rows(c, "record_old").await;
    let new = rows(c, "record").await;
    for (u, row) in &old {
        if u.contains("feed.post") {
            assert_eq!(new.get(u), Some(row), "post {u}");
        }
    }
    assert!(
        new.contains_key(&uri(1100, Some(Like))),
        "a like that changed during the run stays"
    );
    assert!(!new.contains_key(&uri(3, None)) && !old.contains_key(&uri(3, None)));
    assert!(new.get(&uri(10, None)).unwrap().contains("upsert"));
}

#[tokio::test]
async fn keep_all_moves_every_row_with_a_new_fill_factor() {
    let db = fresh("keepall").await;
    let t = Target {
        schema: db.t.schema.clone(),
        table: "like".to_owned(),
    };
    for n in 0..400 {
        put_own(&db.c, rules::Kind::Like, &uri(n, Some(rules::Kind::Like))).await;
    }
    let mut o = prep(Mode::KeepAll, 2);
    o.fillfactor = Some(90);
    prepare(&db.url, &t, &o).await.unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let no_archive = CopyOpts {
        workers: 2,
        archive: None,
        stop_file: None,
        max_chunks: Some(2),
    };
    copy(&db.url, &t, &no_archive, Arc::clone(&stop))
        .await
        .unwrap();
    db.c.execute(
        "DELETE FROM \"like\" WHERE uri = $1",
        &[&uri(0, Some(rules::Kind::Like))],
    )
    .await
    .unwrap();
    put_own(
        &db.c,
        rules::Kind::Like,
        &uri(5000, Some(rules::Kind::Like)),
    )
    .await;
    let all = CopyOpts {
        max_chunks: None,
        ..no_archive
    };
    assert!(copy(&db.url, &t, &all, stop).await.unwrap().finished);
    build_indexes(&db.url, &t, None).await.unwrap();
    freeze(&db.url, &t, &FreezeOpts::default()).await.unwrap();
    let expected = rows(&db.c, "\"like\"").await;
    swap(&db.url, &t, 3).await.unwrap();
    assert_eq!(rows(&db.c, "\"like\"").await, expected);
    let ff: Vec<String> =
        db.c.query_one(
            "SELECT coalesce(reloptions, '{}')::text[] FROM pg_class WHERE oid = to_regclass($1)",
            &[&t.source()],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(ff, vec!["fillfactor=90"]);
    // The generated column still works on the new table.
    put_own(
        &db.c,
        rules::Kind::Like,
        &uri(6000, Some(rules::Kind::Like)),
    )
    .await;
    let sort_at: String =
        db.c.query_one(
            "SELECT \"sortAt\" FROM \"like\" WHERE uri = $1",
            &[&uri(6000, Some(rules::Kind::Like))],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(sort_at, "2024");
    assert!(exists(&db.c, &t.q("like_old")).await.unwrap());
    let v = verify(
        &db.url,
        &t,
        &VerifyOpts {
            workers: 2,
            sample_ranges: None,
        },
    )
    .await
    .unwrap();
    assert!(v.ok(), "{:?}", v.problems);
    drop_old(&db.url, &t, 0, 3).await.unwrap();
    assert!(!exists(&db.c, &t.q("like_old")).await.unwrap());
    cleanup(&db.url, &t, true).await.unwrap();
    assert!(!exists(&db.c, &t.aux("state")).await.unwrap());
}

#[tokio::test]
async fn prepare_refuses_what_the_swap_wouldnt_carry_over() {
    let db = fresh("refuse").await;
    db.c.batch_execute("CREATE VIEW record_view AS SELECT uri FROM record")
        .await
        .unwrap();
    let e = prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("views"), "{e}");
    assert!(!exists(&db.c, &db.t.aux("state")).await.unwrap());
    db.c.batch_execute("DROP VIEW record_view").await.unwrap();
    let mut o = prep(Mode::DropDuplicates, 1);
    o.tablespace = "no_such_space".to_owned();
    assert!(prepare(&db.url, &db.t, &o).await.is_err());
    let notrecord = Target {
        schema: db.t.schema.clone(),
        table: "follow".to_owned(),
    };
    let e = prepare(&db.url, &notrecord, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("columns of `record`"), "{e}");
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    let again = prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap_err();
    assert!(again.to_string().contains("already prepared"), "{again}");
    // The copy needs an archive, and the catch-up and swap need the copy.
    let stop = Arc::new(AtomicBool::new(false));
    let dir = tempfile::tempdir().unwrap();
    let no_archive = CopyOpts {
        archive: None,
        ..copy_opts(dir.path(), 1, None)
    };
    let e = copy(&db.url, &db.t, &no_archive, stop).await.unwrap_err();
    assert!(e.to_string().contains("archive"), "{e}");
    assert!(catch_up(&db.url, &db.t).await.is_err());
    assert!(swap(&db.url, &db.t, 1).await.is_err());
    abort(&db.url, &db.t, 3).await.unwrap();
    assert_eq!(our_triggers(&db.c, &db.t, "record").await, 0);
}

#[tokio::test]
async fn an_interrupted_copy_leaves_the_archive_consistent() {
    use rules::Kind::Like;
    let db = fresh("crash").await;
    for n in 0..300 {
        let l = uri(n, Some(Like));
        put_record(&db.c, &l, &json(Like, ""), None, None).await;
        put_own(&db.c, Like, &l).await;
    }
    let original = rows(&db.c, "record").await;
    let dir = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    copy(
        &db.url,
        &db.t,
        &copy_opts(dir.path(), 1, Some(2)),
        Arc::clone(&stop),
    )
    .await
    .unwrap();

    // A segment the crash left with a frame whose chunk never committed.
    let c = &db.c;
    let row = c
        .query_one(
            "SELECT id FROM record_rw_chunk WHERE done_at IS NULL ORDER BY id LIMIT 1",
            &[],
        )
        .await
        .unwrap();
    let id: i32 = row.get(0);
    let name = archive::segment_name("record-dropped", "crashrun", 500);
    let good = zstd::bulk::compress(b"\"committed\"\n", 3).unwrap();
    let mut data = good.clone();
    data.extend(zstd::bulk::compress(b"\"never committed\"\n", 3).unwrap());
    std::fs::write(dir.path().join(format!("{name}.part")), &data).unwrap();
    // Pretend the chunk committed with the first frame only, then undo that
    // after the recovery has run, so the test can see both branches.
    c.execute(
        "UPDATE record_rw_chunk SET done_at = now(), dropped = 1, archive_file = $2, archive_end = $3 WHERE id = $1",
        &[&id, &name, &i64::try_from(good.len()).unwrap()],
    )
    .await
    .unwrap();
    let orphan = archive::segment_name("record-dropped", "crashrun", 501);
    std::fs::write(dir.path().join(format!("{orphan}.part")), b"junk").unwrap();
    copy(
        &db.url,
        &db.t,
        &copy_opts(dir.path(), 1, Some(1)),
        Arc::clone(&stop),
    )
    .await
    .unwrap();
    assert!(
        !dir.path().join(format!("{orphan}.part")).exists(),
        "an uncommitted segment is removed"
    );
    let recovered = zstd::decode_all(std::fs::File::open(dir.path().join(&name)).unwrap()).unwrap();
    assert_eq!(
        recovered, b"\"committed\"\n",
        "cut back to its last committed chunk"
    );
    let registered: i64 = c
        .query_one(
            "SELECT rows FROM record_rw_archive WHERE file = $1",
            &[&name],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(registered, 1);
    // Undo the pretend commit and the pretend file, then finish the run.
    std::fs::remove_file(dir.path().join(&name)).unwrap();
    c.execute("DELETE FROM record_rw_archive WHERE file = $1", &[&name])
        .await
        .unwrap();
    c.execute(
        "UPDATE record_rw_chunk SET done_at = NULL, archive_file = NULL WHERE id = $1",
        &[&id],
    )
    .await
    .unwrap();
    let r = copy(&db.url, &db.t, &copy_opts(dir.path(), 2, None), stop)
        .await
        .unwrap();
    assert!(r.finished);
    let archived = load_archive(&db.c, dir.path()).await;
    assert_eq!(
        archived, original,
        "every dropped row is archived exactly once"
    );
    // Each run writes its own names, so the uploader never overwrites one.
    let runs: BTreeSet<String> = uris_of_archive(&db.c).await;
    assert!(runs.len() >= 2, "{runs:?}");
}

/// The run part of each registered segment name.
async fn uris_of_archive(c: &Client) -> BTreeSet<String> {
    c.query("SELECT file FROM record_rw_archive", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get::<_, String>(0).split('-').nth(2).unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn a_missing_archive_segment_stops_the_copy() {
    use rules::Kind::Like;
    let db = fresh("gap").await;
    for n in 0..200 {
        let l = uri(n, Some(Like));
        put_record(&db.c, &l, &json(Like, ""), None, None).await;
        put_own(&db.c, Like, &l).await;
    }
    let dir = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    copy(
        &db.url,
        &db.t,
        &copy_opts(dir.path(), 1, Some(2)),
        Arc::clone(&stop),
    )
    .await
    .unwrap();
    // A committed chunk whose open segment is gone, as after a run with
    // another --archive-dir.
    db.c.execute(
        "UPDATE record_rw_chunk SET done_at = now(), dropped = 5, archive_file = 'record-dropped-elsewhere-000001.csv.zst', \
         archive_end = 100 WHERE id = (SELECT min(id) FROM record_rw_chunk WHERE done_at IS NULL)",
        &[],
    )
    .await
    .unwrap();
    let e = copy(
        &db.url,
        &db.t,
        &copy_opts(dir.path(), 1, None),
        Arc::clone(&stop),
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("archive-dir"), "{e}");
    // A committed chunk whose rows the segments don't account for.
    db.c.execute(
        "UPDATE record_rw_chunk SET archive_file = NULL WHERE archive_file = 'record-dropped-elsewhere-000001.csv.zst'",
        &[],
    )
    .await
    .unwrap();
    let e = copy(&db.url, &db.t, &copy_opts(dir.path(), 1, None), stop)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("archive is incomplete"), "{e}");
}

#[tokio::test]
async fn a_rewrite_of_the_table_stops_the_copy() {
    use rules::Kind::Like;
    let db = fresh("rewritten").await;
    for n in 0..300 {
        let l = uri(n, Some(Like));
        put_record(&db.c, &l, &json(Like, ""), None, None).await;
        put_own(&db.c, Like, &l).await;
    }
    let dir = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    copy(
        &db.url,
        &db.t,
        &copy_opts(dir.path(), 1, Some(2)),
        Arc::clone(&stop),
    )
    .await
    .unwrap();
    // Rows move between pages: the page ranges left are meaningless now.
    db.c.batch_execute("DELETE FROM record WHERE uri LIKE '%000007%'")
        .await
        .unwrap();
    db.c.batch_execute("VACUUM FULL record").await.unwrap();
    let e = copy(&db.url, &db.t, &copy_opts(dir.path(), 1, None), stop)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("rewritten"), "{e}");
}

#[tokio::test]
async fn swap_back_works_while_the_own_tables_are_being_read() {
    use rules::Kind::Like;
    let db = fresh("busy").await;
    for n in 0..100 {
        let l = uri(n, Some(Like));
        put_record(&db.c, &l, &json(Like, ""), None, None).await;
        put_own(&db.c, Like, &l).await;
        put_record(&db.c, &uri(n, None), &post_json(n), None, None).await;
    }
    let original = rows(&db.c, "record").await;
    let dir = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 4))
        .await
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    copy(&db.url, &db.t, &copy_opts(dir.path(), 2, None), stop)
        .await
        .unwrap();
    build_indexes(&db.url, &db.t, None).await.unwrap();
    freeze(&db.url, &db.t, &FreezeOpts::default())
        .await
        .unwrap();
    swap(&db.url, &db.t, 3).await.unwrap();
    // A reader holds `like` (ACCESS SHARE) in an open transaction.
    let mut reader = connect(&db.url).await.unwrap();
    let tx = reader.transaction().await.unwrap();
    tx.query_one("SELECT count(*) FROM \"like\"", &[])
        .await
        .unwrap();
    swap_back(&db.url, &db.t, 2).await.unwrap();
    assert_eq!(
        rows(&db.c, "record").await,
        original,
        "record is the original again"
    );
    let enabled: Vec<String> = db
        .c
        .query(
            "SELECT tgenabled::text FROM pg_trigger WHERE tgrelid = to_regclass('\"like\"') AND tgname LIKE 'record_rw_%'",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        enabled,
        vec!["D"],
        "disabled under the swap-back's locks, dropped once the table is free"
    );
    tx.commit().await.unwrap();
    abort(&db.url, &db.t, 3).await.unwrap();
    assert_eq!(our_triggers(&db.c, &db.t, "like").await, 0);
}

#[tokio::test]
async fn the_job_lock_has_its_own_key_space() {
    let db = fresh("lockspace").await;
    // wintermute takes one-key locks on hashtext(did); the same hash in that
    // space must not block a stage.
    let other = connect(&db.url).await.unwrap();
    other
        .query_one(
            "SELECT pg_advisory_lock_shared(hashtext($1))",
            &[&format!("rewrite_table:{}.record", db.t.schema)],
        )
        .await
        .unwrap();
    let held = lock_job(&db.url, &db.t).await.unwrap();
    let e = prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("another rewrite_table stage"), "{e}");
    drop(held);
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
}

#[tokio::test]
async fn dry_run_counts_without_writing() {
    use rules::Kind::{Follow, Like};
    let db = fresh("dry").await;
    for n in 0..200 {
        put_record(&db.c, &uri(n, None), &post_json(n), None, None).await;
        let l = uri(n, Some(Like));
        let via = if n % 4 == 0 {
            format!(r#","via":{VIA}"#)
        } else {
            String::new()
        };
        put_record(&db.c, &l, &json(Like, &via), None, None).await;
        if n % 10 != 0 {
            put_own(&db.c, Like, &l).await;
        }
        if n % 10 == 5 {
            db.c.execute(
                "UPDATE \"like\" SET cid = 'bafyfirstversion' WHERE uri = $1",
                &[&l],
            )
            .await
            .unwrap();
        }
        let f = uri(n, Some(Follow));
        put_record(
            &db.c,
            &f,
            &json(Follow, if n % 2 == 0 { r#","type":"x""# } else { "" }),
            None,
            None,
        )
        .await;
        put_own(&db.c, Follow, &f).await;
    }
    let o = DryRunOpts {
        workers: 2,
        chunk_pages: 1,
        every: 1,
        level: 3,
    };
    let r = dry_run(&db.url, &db.t, &o).await.unwrap();
    assert_eq!((r.rows, r.other_rows), (600, 200));
    let like = &r.kinds["like"];
    assert_eq!(
        (like.rows, like.dropped, like.dropped_with_via),
        (200, 160, 40)
    );
    assert_eq!(like.kept.get("no_own_row"), Some(&20));
    assert_eq!(like.kept.get("cid_differs"), Some(&20));
    assert_eq!(r.lookups, 300);
    let follow = &r.kinds["follow"];
    assert_eq!(
        (follow.dropped, follow.kept.get("extra_field")),
        (100, Some(&100))
    );
    assert!(r.zstd_bytes > 0 && r.zstd_bytes < r.csv_bytes);
    assert!((r.scale() - 1.0).abs() < f64::EPSILON);
    assert!(!exists(&db.c, &db.t.aux("state")).await.unwrap());
}
