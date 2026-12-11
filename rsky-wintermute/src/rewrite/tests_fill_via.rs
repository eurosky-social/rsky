//! Database-backed tests of `fill-via`: the saved vias go into the own
//! tables after the swap, only where they belong, and never at the cost of
//! wintermute's writes.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use tokio_postgres::Client;

use super::rules::Kind::{self, Block, Follow, Like, Repost};
use super::tests::{Db, copy_opts, fresh, json, post_json, prep, put_own, put_record, uri};
use super::*;

/// Indexed long after any `prepare`: a record deleted and created again.
pub(super) const LATER: &str = "2099-01-01T00:00:00.000Z";

pub(super) struct Run {
    pub(super) db: Db,
    _archive: tempfile::TempDir,
    /// Every saved via: URI → (via, via CID).
    pub(super) saved: BTreeMap<String, (String, String)>,
    /// Own rows of the three kinds without a saved via.
    pub(super) plain: Vec<(Kind, String)>,
}

pub(super) fn via_of(n: usize) -> (String, String) {
    (
        format!("at://did:plc:y/app.bsky.feed.repost/v{n}"),
        format!("bafyv{n}"),
    )
}

fn via_json(n: usize) -> String {
    let (u, c) = via_of(n);
    format!(r#","via":{{"uri":"{u}","cid":"{c}"}}"#)
}

/// `n` likes with a via, reposts with one on every second, follows on every
/// third, blocks and posts; their own rows from before wintermute stored
/// `via`. Runs the rewrite up to the catch-up.
pub(super) async fn up_to_swap(name: &str, n: usize) -> Run {
    let db = fresh(name).await;
    let c = &db.c;
    let mut saved = BTreeMap::new();
    let mut plain = Vec::new();
    for i in 0..n {
        put_record(c, &uri(i, None), &post_json(i), None, None).await;
        for kind in [Like, Repost, Follow, Block] {
            let has_via = match kind {
                Like => true,
                Repost => i % 2 == 0,
                Follow => i % 3 == 0,
                Block => false,
            };
            let u = uri(i, Some(kind));
            let extra = if has_via { via_json(i) } else { String::new() };
            put_record(c, &u, &json(kind, &extra), None, None).await;
            put_own(c, kind, &u).await;
            if has_via {
                saved.insert(u, via_of(i));
            } else if kind != Block {
                plain.push((kind, u));
            }
        }
    }
    let archive = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let r = copy(&db.url, &db.t, &copy_opts(archive.path(), 2, None), stop)
        .await
        .unwrap();
    assert!(r.finished);
    assert_eq!(r.via, saved.len() as u64);
    build_indexes(&db.url, &db.t, None).await.unwrap();
    freeze(&db.url, &db.t, &FreezeOpts::default())
        .await
        .unwrap();
    catch_up(&db.url, &db.t).await.unwrap();
    Run {
        db,
        _archive: archive,
        saved,
        plain,
    }
}

pub(super) async fn swapped(name: &str, n: usize) -> Run {
    let fx = up_to_swap(name, n).await;
    swap(&fx.db.url, &fx.db.t, 3).await.unwrap();
    fx
}

pub(super) fn opts(kinds: &[Kind], check: bool) -> FillViaOpts {
    FillViaOpts {
        kinds: kinds.to_vec(),
        check,
        every: 1,
        workers: 2,
        chunk_pages: 1,
        stop_file: None,
        max_chunks: None,
        restart: false,
    }
}

pub(super) async fn go(db: &Db, o: &FillViaOpts) -> FillViaReport {
    fill_via(&db.url, &db.t, o, Arc::new(AtomicBool::new(false)))
        .await
        .unwrap()
}

/// `via` and `viaCid` of one own row, `None` if the row is gone.
pub(super) async fn own_via(
    c: &Client,
    kind: Kind,
    u: &str,
) -> Option<(Option<String>, Option<String>)> {
    c.query_opt(
        &format!(
            "SELECT via::text, \"viaCid\"::text FROM {} WHERE uri = $1",
            ident(kind.own_table())
        ),
        &[&u],
    )
    .await
    .unwrap()
    .map(|r| (r.get(0), r.get(1)))
}

/// Every own row of the three kinds, as text.
async fn own_rows(c: &Client) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for kind in VIA_KINDS {
        for r in c
            .query(
                &format!(
                    "SELECT uri::text, o::text FROM {} o",
                    ident(kind.own_table())
                ),
                &[],
            )
            .await
            .unwrap()
        {
            out.insert(r.get(0), r.get(1));
        }
    }
    out
}

fn kind_of(u: &str) -> Kind {
    rules::kind_of(u).unwrap()
}

fn both(v: &(String, String)) -> (Option<String>, Option<String>) {
    (Some(v.0.clone()), Some(v.1.clone()))
}

#[tokio::test]
async fn fill_via_writes_saved_vias_only_where_they_belong() {
    let fx = up_to_swap("fv_e2e", 60).await;
    let db = &fx.db;
    let c = &db.c;
    let early = fill_via(
        &db.url,
        &db.t,
        &opts(&[Follow], false),
        Arc::new(AtomicBool::new(false)),
    )
    .await
    .unwrap_err();
    assert!(early.to_string().contains("`swap`"), "{early}");
    swap(&db.url, &db.t, 3).await.unwrap();

    let like = |i| uri(i, Some(Like));
    let repost = |i| uri(i, Some(Repost));
    let follow = |i| uri(i, Some(Follow));
    // Indexed after 3 Aug: wintermute wrote the via itself.
    let had_it = follow(0);
    c.execute(
        "UPDATE follow SET via = $2, \"viaCid\" = $3 WHERE uri = $1",
        &[&had_it, &via_of(0).0, &via_of(0).1],
    )
    .await
    .unwrap();
    // Another via than the saved one, and a via without its CID: left alone.
    let other = like(1);
    c.execute(
        "UPDATE \"like\" SET via = 'at://did:plc:z/app.bsky.feed.repost/o', \"viaCid\" = 'bafyo' WHERE uri = $1",
        &[&other],
    )
    .await
    .unwrap();
    let half = like(5);
    c.execute(
        "UPDATE \"like\" SET via = 'at://did:plc:z/app.bsky.feed.repost/h' WHERE uri = $1",
        &[&half],
    )
    .await
    .unwrap();
    // Unreposted since the copy.
    let gone = repost(2);
    c.execute("DELETE FROM repost WHERE uri = $1", &[&gone])
        .await
        .unwrap();
    // Unliked and liked again with a record without a via: the saved via
    // belongs to the old version.
    let again = like(3);
    c.execute("DELETE FROM \"like\" WHERE uri = $1", &[&again])
        .await
        .unwrap();
    c.execute(
        "INSERT INTO \"like\" (uri, cid, creator, subject, \"subjectCid\", \"createdAt\", \"indexedAt\") \
         VALUES ($1::text, 'bafysecond', split_part(substr($1::text, 6), '/', 1), 'at://did:plc:x/app.bsky.feed.post/1', 'bafyx', $2, $2)",
        &[&again, &LATER],
    )
    .await
    .unwrap();
    let special = [&had_it, &other, &half, &gone, &again];
    let total = fx.saved.len() as u64;

    // A check writes nothing.
    let before = own_rows(c).await;
    let check = go(db, &opts(&VIA_KINDS, true)).await;
    assert_eq!(own_rows(c).await, before, "a check writes nothing");
    assert_eq!(check.pass, "check:like,repost,follow");
    assert_eq!(check.left, 0);
    let fillable = total - 5;
    assert_eq!(
        check.totals,
        FillCounts {
            rows: total,
            filled: 0,
            same: 1,
            other: 2,
            missing: fillable,
            newer: 1,
            no_own_row: 1,
        }
    );
    assert!(!check.complete());

    // Follows first, then likes and reposts.
    let follows = go(db, &opts(&[Follow], false)).await;
    assert_eq!(follows.pass, "fill:follow");
    let n_follow = fx.saved.keys().filter(|u| kind_of(u) == Follow).count() as u64;
    assert_eq!(
        (
            follows.totals.rows,
            follows.totals.filled,
            follows.totals.same
        ),
        (n_follow, n_follow - 1, n_follow)
    );
    for (u, v) in &fx.saved {
        let now = own_via(c, kind_of(u), u).await;
        if kind_of(u) == Follow {
            assert_eq!(now, Some(both(v)), "{u}");
        } else if !special.contains(&u) {
            assert_eq!(now, Some((None, None)), "{u} waits for its pass");
        }
    }
    let rest = go(db, &opts(&[Repost, Like], false)).await;
    assert_eq!(rest.pass, "fill:like,repost");
    assert_eq!(rest.left, 0);
    assert_eq!(rest.totals.missing, 0);
    assert_eq!(follows.totals.filled + rest.totals.filled, fillable);

    for (u, v) in &fx.saved {
        let now = own_via(c, kind_of(u), u).await;
        if *u == other {
            assert_eq!(
                now,
                Some((
                    Some("at://did:plc:z/app.bsky.feed.repost/o".to_owned()),
                    Some("bafyo".to_owned())
                ))
            );
        } else if *u == half {
            assert_eq!(
                now,
                Some((
                    Some("at://did:plc:z/app.bsky.feed.repost/h".to_owned()),
                    None
                ))
            );
        } else if *u == gone {
            assert_eq!(now, None);
        } else if *u == again {
            assert_eq!(now, Some((None, None)), "the newer like keeps no via");
        } else {
            assert_eq!(now, Some(both(v)), "{u}");
        }
    }
    for (kind, u) in &fx.plain {
        assert_eq!(
            own_via(c, *kind, u).await,
            Some((None, None)),
            "{u} had no via"
        );
    }
    // What the AppView builds from the own tables matches the old copy.
    let old: BTreeMap<String, String> = c
        .query(
            "SELECT uri::text, json::jsonb->'via'->>'uri' FROM record_old WHERE json::jsonb ? 'via'",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(
        old.len(),
        fx.saved.len() - 2,
        "the unrepost and the unlike left record_old too"
    );
    for (u, v) in &old {
        if !special.contains(&u) {
            assert_eq!(own_via(c, kind_of(u), u).await.unwrap().0.as_ref(), Some(v));
        }
    }

    // Done is done: nothing to do on a second run.
    let again_run = go(db, &opts(&[Repost, Like], false)).await;
    assert_eq!((again_run.chunks, again_run.left), (0, 0));

    // The via table goes only after a complete check.
    drop_old(&db.url, &db.t, 0, 3).await.unwrap();
    let e = cleanup(&db.url, &db.t, true).await.unwrap_err();
    assert!(e.to_string().contains("fill-via --check"), "{e}");
    let mut o = opts(&VIA_KINDS, true);
    o.restart = true;
    let last = go(db, &o).await;
    assert!(last.complete(), "{last:?}");
    assert_eq!(
        last.totals,
        FillCounts {
            rows: total,
            filled: 0,
            same: total - 4,
            other: 2,
            missing: 0,
            newer: 1,
            no_own_row: 1,
        }
    );
    let s = status(c, &db.t).await.unwrap();
    assert!(s.contains("check:like,repost,follow:"), "{s}");
    assert!(s.contains("fill:follow:"), "{s}");
    cleanup(&db.url, &db.t, true).await.unwrap();
    for part in ["via", "fill", "state"] {
        assert!(!exists(c, &db.t.aux(part)).await.unwrap(), "{part}");
    }
}

#[tokio::test]
async fn fill_via_skips_a_held_row_and_takes_it_next_time() {
    let fx = swapped("fv_held", 30).await;
    let db = &fx.db;
    let held = uri(7, Some(Like));
    let mut holder = connect(&db.url).await.unwrap();
    let tx = holder.transaction().await.unwrap();
    tx.query_one("SELECT 1 FROM \"like\" WHERE uri = $1 FOR UPDATE", &[&held])
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(60), go(db, &opts(&[Like], false)))
        .await
        .expect("the fill doesn't wait for the held row");
    assert_eq!(first.totals.missing, 1);
    assert_eq!(first.left, 1, "its chunk stays queued");
    assert!(!first.complete());
    assert_eq!(own_via(&db.c, Like, &held).await, Some((None, None)));
    tx.commit().await.unwrap();
    let second = go(db, &opts(&[Like], false)).await;
    assert_eq!((second.chunks, second.left), (1, 0));
    assert!(second.complete());
    assert_eq!(
        own_via(&db.c, Like, &held).await,
        Some(both(&fx.saved[&held]))
    );
}

#[tokio::test]
async fn fill_via_keeps_up_with_unlikes_and_likes_again() {
    let fx = swapped("fv_busy", 150).await;
    let db = &fx.db;
    let likes: Vec<String> = fx
        .saved
        .keys()
        .filter(|u| kind_of(u) == Like)
        .cloned()
        .collect();
    // wintermute: unlikes, likes again without a via, and unlikes of two at
    // once in descending order, while the fill runs with three workers.
    let writer_url = db.url.clone();
    let order = likes.clone();
    let writer = tokio::spawn(async move {
        let mut c = connect(&writer_url).await.unwrap();
        for (i, u) in order.iter().enumerate().rev() {
            match i % 5 {
                0 => {
                    c.execute("DELETE FROM \"like\" WHERE uri = $1", &[u])
                        .await
                        .unwrap();
                }
                1 => {
                    let tx = c.transaction().await.unwrap();
                    tx.execute("DELETE FROM \"like\" WHERE uri = $1", &[u])
                        .await
                        .unwrap();
                    tx.execute(
                        "INSERT INTO \"like\" (uri, cid, creator, subject, \"subjectCid\", \"createdAt\", \"indexedAt\") \
                         VALUES ($1::text, 'bafysecond', split_part(substr($1::text, 6), '/', 1), 'at://did:plc:x/app.bsky.feed.post/1', 'bafyx', $2, $2)",
                        &[u, &LATER],
                    )
                    .await
                    .unwrap();
                    tx.commit().await.unwrap();
                }
                2 if i > 0 => {
                    let tx = c.transaction().await.unwrap();
                    tx.execute(
                        "DELETE FROM \"like\" WHERE uri = ANY($1::text[])",
                        &[&vec![u.clone(), order[i - 1].clone()]],
                    )
                    .await
                    .unwrap();
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    tx.commit().await.unwrap();
                }
                _ => {}
            }
        }
    });
    let mut o = opts(&[Like], false);
    o.workers = 3;
    let fill = go(db, &o).await;
    writer.await.unwrap();
    // Whatever the timing, a second run leaves nothing missing.
    let fill2 = go(db, &o).await;
    let check = go(db, &opts(&[Like], true)).await;
    assert!(check.complete(), "{fill:?} {fill2:?} {check:?}");
    for u in &likes {
        match own_via(&db.c, Like, u).await {
            None => {}
            Some((None, None)) => {
                let at: String =
                    db.c.query_one(
                        "SELECT \"indexedAt\"::text FROM \"like\" WHERE uri = $1",
                        &[u],
                    )
                    .await
                    .unwrap()
                    .get(0);
                assert_eq!(at, LATER, "{u} lacks its via");
            }
            now => assert_eq!(now, Some(both(&fx.saved[u])), "{u}"),
        }
    }
    let wrong: i64 =
        db.c.query_one(
            "SELECT count(*) FROM \"like\" WHERE \"indexedAt\" = $1 AND via IS NOT NULL",
            &[&LATER],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(wrong, 0, "a like made again never gets the old via");
}

#[tokio::test]
async fn fill_via_samples_stops_and_refuses_a_rewritten_via_table() {
    let fx = swapped("fv_misc", 160).await;
    let db = &fx.db;
    let c = &db.c;
    let all: i64 = c
        .query_one(
            "SELECT (pg_relation_size('record_rw_via') / current_setting('block_size')::bigint)::bigint",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(all >= 4, "the via table spans {all} pages");

    // A sample is its own pass, of every second chunk.
    let mut sample = opts(&VIA_KINDS, true);
    sample.every = 2;
    let r = go(db, &sample).await;
    assert_eq!(r.pass, "check:like,repost,follow:every2");
    assert_eq!(r.chunks, u64::try_from((all + 1) / 2).unwrap());
    assert!(r.totals.rows > 0 && r.totals.rows < fx.saved.len() as u64);

    // The stop file stops before the next chunk; the next run goes on.
    let dir = tempfile::tempdir().unwrap();
    let stop_file = dir.path().join("stop");
    std::fs::write(&stop_file, "").unwrap();
    let mut o = opts(&[Like, Repost, Follow], false);
    o.stop_file = Some(stop_file.clone());
    let stopped = go(db, &o).await;
    assert_eq!(stopped.chunks, 0);
    assert_eq!(stopped.left, all);
    std::fs::remove_file(&stop_file).unwrap();
    o.max_chunks = Some(2);
    let two = go(db, &o).await;
    assert_eq!((two.chunks, two.left), (2, all - 2));

    // After a rewrite of the via table its page ranges mean nothing.
    c.batch_execute("VACUUM FULL record_rw_via").await.unwrap();
    o.max_chunks = None;
    let e = fill_via(&db.url, &db.t, &o, Arc::new(AtomicBool::new(false)))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("rewritten"), "{e}");
    o.restart = true;
    let fresh_pass = go(db, &o).await;
    assert!(fresh_pass.complete(), "{fresh_pass:?}");
    assert_eq!(fresh_pass.totals.rows, fx.saved.len() as u64);
    assert_eq!(fresh_pass.totals.same, fx.saved.len() as u64);
}
