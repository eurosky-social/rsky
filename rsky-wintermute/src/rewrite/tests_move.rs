//! Database-backed tests of a move of `like` that writes the vias `record`
//! saved as it copies: only where `fill-via` would write them, through the
//! catch-up and the swap, checked by `verify`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use tokio_postgres::Client;

use super::rules::Kind::Like;
use super::tests::{Db, prep, put_own, rows, uri};
use super::tests_fill_via::{LATER, Run, go, opts, own_via, swapped, up_to_swap};
use super::*;

fn like_target(db: &Db) -> Target {
    Target {
        schema: db.t.schema.clone(),
        table: "like".to_owned(),
    }
}

fn move_opts() -> PrepareOpts {
    let mut o = prep(Mode::KeepAll, 1);
    o.fillfactor = Some(90);
    o.via_from = Some("record".to_owned());
    o
}

fn no_archive(max_chunks: Option<usize>) -> CopyOpts {
    CopyOpts {
        workers: 2,
        archive: None,
        stop_file: None,
        max_chunks,
    }
}

fn verify_all() -> VerifyOpts {
    VerifyOpts {
        workers: 2,
        sample_ranges: None,
    }
}

/// Every like with all columns but `via` and `viaCid`, as text.
async fn likes_without_via(c: &Client, table: &str) -> BTreeMap<String, String> {
    rows(
        c,
        &format!(
            "(SELECT uri, cid, creator, subject, \"subjectCid\", \"createdAt\", \"indexedAt\", \
             \"sortAt\", \"takedownRef\", space_uri FROM {table})"
        ),
    )
    .await
}

/// Likes in the record run: enough for several chunks of one page.
const N: usize = 100;

/// A record run past its window, with likes the rule must leave alone.
/// Returns the run and the like URIs by what they are.
async fn ready(name: &str) -> (Run, Specials) {
    let fx = swapped(name, N).await;
    let c = &fx.db.c;
    let sp = Specials {
        normal: uri(0, Some(Like)),
        other_via: uri(1, Some(Like)),
        cid_only: uri(2, Some(Like)),
        later: uri(3, Some(Like)),
        changed: uri(5, Some(Like)),
        deleted: uri(6, Some(Like)),
        plain: uri(900, Some(Like)),
    };
    c.execute(
        "UPDATE \"like\" SET via = 'at://did:plc:z/app.bsky.feed.repost/own', \"viaCid\" = 'bafyown' \
         WHERE uri = $1",
        &[&sp.other_via],
    )
    .await
    .unwrap();
    c.execute(
        "UPDATE \"like\" SET \"viaCid\" = 'bafyonly' WHERE uri = $1",
        &[&sp.cid_only],
    )
    .await
    .unwrap();
    c.execute(
        "UPDATE \"like\" SET \"indexedAt\" = $2 WHERE uri = $1",
        &[&sp.later, &LATER],
    )
    .await
    .unwrap();
    put_own(c, Like, &sp.plain).await;
    (fx, sp)
}

struct Specials {
    /// Saved via, own row without one: takes it.
    normal: String,
    /// Own row with another via: keeps it.
    other_via: String,
    /// Own row with only a `viaCid`: untouched.
    cid_only: String,
    /// Indexed after record's prepare: untouched.
    later: String,
    /// Changed during the copy: takes it through the catch-up.
    changed: String,
    /// Deleted during the copy.
    deleted: String,
    /// No saved via.
    plain: String,
}

#[tokio::test]
async fn like_move_writes_the_saved_vias_where_fill_via_would() {
    let (fx, sp) = ready("mv_fill").await;
    let (db, c) = (&fx.db, &fx.db.c);
    let mv = like_target(db);

    // While record's window keeps a trigger on like, like can't move.
    let e = prepare(&db.url, &mv, &move_opts()).await.unwrap_err();
    assert!(e.to_string().contains("triggers"), "{e}");
    drop_old(&db.url, &db.t, 0, 3).await.unwrap();

    let before = likes_without_via(c, "\"like\"").await;
    prepare(&db.url, &mv, &move_opts()).await.unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let first = copy(&db.url, &mv, &no_archive(Some(1)), Arc::clone(&stop))
        .await
        .unwrap();
    assert!(!first.finished);
    c.execute(
        "UPDATE \"like\" SET \"takedownRef\" = 'mod' WHERE uri = $1",
        &[&sp.changed],
    )
    .await
    .unwrap();
    c.execute("DELETE FROM \"like\" WHERE uri = $1", &[&sp.deleted])
        .await
        .unwrap();
    let rest = copy(&db.url, &mv, &no_archive(None), stop).await.unwrap();
    assert!(rest.finished);
    build_indexes(&db.url, &mv, None).await.unwrap();
    freeze(&db.url, &mv, &FreezeOpts::default()).await.unwrap();
    catch_up(&db.url, &mv).await.unwrap();
    let v = verify(&db.url, &mv, &verify_all()).await.unwrap();
    assert!(v.ok(), "{:?}", v.problems);
    swap(&db.url, &mv, 3).await.unwrap();
    let v = verify(&db.url, &mv, &verify_all()).await.unwrap();
    assert!(v.ok(), "{:?}", v.problems);

    // The copy wrote the N - 3 saved vias the rule allows, but those of
    // the two likes changed or deleted before their chunk was copied.
    let copied: i64 = c
        .query_one(
            &format!("SELECT sum(via)::bigint FROM {}", mv.aux("chunk")),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        (N - 5..=N - 3).contains(&usize::try_from(copied).unwrap()),
        "{copied}"
    );

    let saved = |u: &str| {
        let (via, cid) = fx.saved.get(u).unwrap().clone();
        Some((Some(via), Some(cid)))
    };
    assert_eq!(own_via(c, Like, &sp.normal).await, saved(&sp.normal));
    assert_eq!(own_via(c, Like, &sp.changed).await, saved(&sp.changed));
    assert_eq!(
        own_via(c, Like, &sp.other_via).await,
        Some((
            Some("at://did:plc:z/app.bsky.feed.repost/own".to_owned()),
            Some("bafyown".to_owned())
        ))
    );
    assert_eq!(
        own_via(c, Like, &sp.cid_only).await,
        Some((None, Some("bafyonly".to_owned())))
    );
    assert_eq!(own_via(c, Like, &sp.later).await, Some((None, None)));
    assert_eq!(own_via(c, Like, &sp.plain).await, Some((None, None)));
    assert_eq!(own_via(c, Like, &sp.deleted).await, None);
    for i in (0..N).filter(|i| ![1, 2, 3, 6].contains(i)) {
        let u = uri(i, Some(Like));
        assert_eq!(own_via(c, Like, &u).await, saved(&u), "{u}");
    }

    // Nothing else changed: every other column as before, but the change
    // made during the run.
    let mut expected = before;
    expected.remove(&sp.deleted);
    let after = likes_without_via(c, "\"like\"").await;
    assert_eq!(after.len(), expected.len());
    for (u, row) in &after {
        if *u == sp.changed {
            assert!(row.contains("mod"), "{row}");
        } else {
            assert_eq!(Some(row), expected.get(u), "{u}");
        }
    }
    assert_eq!(after, likes_without_via(c, "like_old").await);

    // record's check finds nothing missing for like, and a fill after the
    // move has nothing left to write.
    let check = go(db, &opts(&[Like], true)).await;
    assert_eq!(check.left, 0);
    assert_eq!(check.totals.missing, 0, "{:?}", check.totals);
    assert_eq!(check.totals.newer, 1, "{:?}", check.totals);
    assert_eq!(check.totals.other, 2, "{:?}", check.totals);
    let fill = go(db, &opts(&[Like], false)).await;
    assert_eq!(fill.totals.filled, 0, "{:?}", fill.totals);

    let status = status(c, &mv).await.unwrap();
    assert!(status.contains("vias record saved"), "{status}");
    assert!(status.contains("via written"), "{status}");
}

#[tokio::test]
async fn verify_catches_a_via_the_move_got_wrong() {
    let (fx, sp) = ready("mv_verify").await;
    let (db, c) = (&fx.db, &fx.db.c);
    let mv = like_target(db);
    drop_old(&db.url, &db.t, 0, 3).await.unwrap();
    prepare(&db.url, &mv, &move_opts()).await.unwrap();
    copy(
        &db.url,
        &mv,
        &no_archive(None),
        Arc::new(AtomicBool::new(false)),
    )
    .await
    .unwrap();
    build_indexes(&db.url, &mv, None).await.unwrap();
    freeze(&db.url, &mv, &FreezeOpts::default()).await.unwrap();
    catch_up(&db.url, &mv).await.unwrap();

    // Before the swap: the new table against the source.
    c.execute(
        "UPDATE like_new SET via = NULL, \"viaCid\" = NULL WHERE uri = $1",
        &[&sp.normal],
    )
    .await
    .unwrap();
    let v = verify(&db.url, &mv, &verify_all()).await.unwrap();
    assert_eq!(v.problem_count, 1, "{:?}", v.problems);
    assert!(v.problems[0].starts_with(&sp.normal), "{:?}", v.problems);
    c.execute(
        "UPDATE like_new SET via = $2, \"viaCid\" = $3 WHERE uri = $1",
        &[
            &sp.normal,
            &fx.saved[&sp.normal].0.as_str(),
            &fx.saved[&sp.normal].1.as_str(),
        ],
    )
    .await
    .unwrap();
    swap(&db.url, &mv, 3).await.unwrap();
    assert!(verify(&db.url, &mv, &verify_all()).await.unwrap().ok());

    // After it: a via where the rule allows none, written past the sync
    // triggers.
    c.batch_execute(&format!(
        "SET session_replication_role = replica; \
         UPDATE \"like\" SET via = 'at://did:plc:w/app.bsky.feed.repost/x', \"viaCid\" = 'bafyx' \
         WHERE uri = '{}'; \
         RESET session_replication_role",
        sp.later
    ))
    .await
    .unwrap();
    let v = verify(&db.url, &mv, &verify_all()).await.unwrap();
    assert_eq!(v.problem_count, 1, "{:?}", v.problems);
    assert!(v.problems[0].starts_with(&sp.later), "{:?}", v.problems);
}

#[tokio::test]
async fn a_move_takes_saved_vias_only_from_a_record_run_in_place() {
    let fx = up_to_swap("mv_refuse", 4).await;
    let db = &fx.db;
    let mv = like_target(db);

    // Not swapped yet.
    let e = prepare(&db.url, &mv, &move_opts()).await.unwrap_err();
    assert!(e.to_string().contains("`swap`"), "{e}");
    assert!(!exists(&db.c, &mv.aux("state")).await.unwrap());

    // Only keep-all, and only tables with a via.
    let mut o = move_opts();
    o.mode = Mode::DropDuplicates;
    let e = prepare(&db.url, &mv, &o).await.unwrap_err();
    assert!(e.to_string().contains("keep-all"), "{e}");
    let blocks = Target {
        schema: db.t.schema.clone(),
        table: "actor_block".to_owned(),
    };
    let e = prepare(&db.url, &blocks, &move_opts()).await.unwrap_err();
    assert!(e.to_string().contains("no via"), "{e}");
    assert!(!exists(&db.c, &blocks.aux("state")).await.unwrap());

    // Not from a run that moved its table as it is.
    let follows = Target {
        schema: db.t.schema.clone(),
        table: "follow".to_owned(),
    };
    prepare(&db.url, &follows, &prep(Mode::KeepAll, 1))
        .await
        .unwrap();
    let mut o = move_opts();
    o.via_from = Some("follow".to_owned());
    let e = prepare(&db.url, &mv, &o).await.unwrap_err();
    assert!(e.to_string().contains("saved no vias"), "{e}");
    abort(&db.url, &follows, 3).await.unwrap();

    // Not after a swap back.
    swap(&db.url, &db.t, 3).await.unwrap();
    swap_back(&db.url, &db.t, 3).await.unwrap();
    let e = prepare(&db.url, &mv, &move_opts()).await.unwrap_err();
    assert!(e.to_string().contains("swapped back"), "{e}");
    assert!(!exists(&db.c, &mv.aux("state")).await.unwrap());
}

#[tokio::test]
async fn dry_run_of_the_move_counts_without_writing() {
    let (fx, sp) = ready("mv_dry").await;
    let (db, c) = (&fx.db, &fx.db.c);
    let mv = like_target(db);
    let before = rows(c, "\"like\"").await;
    let o = MoveDryRunOpts {
        workers: 2,
        chunk_pages: 1,
        every: 1,
        fillfactor: Some(90),
        via_from: Some("record".to_owned()),
    };
    let r = dry_run_move(&db.url, &mv, &o).await.unwrap();
    assert_eq!(rows(c, "\"like\"").await, before);
    assert_eq!(r.pages_read, r.pages_total);
    assert_eq!(r.rows, before.len() as u64);
    assert_eq!(r.fillfactor, 90);
    let cutoff = fill_via::cutoff(c, &db.t).await.unwrap();
    assert_eq!(r.via, Some(("record".to_owned(), cutoff)));
    // N + 1 likes: 3 the rule leaves alone, the plain one has no saved via.
    assert_eq!(r.eligible(), N as u64 - 2, "{:?}", r.months);
    assert_eq!(r.filled(), N as u64 - 3, "{:?}", r.months);
    assert_eq!(r.months.keys().collect::<Vec<_>>(), vec!["2024"]);
    let via_bytes: i64 = c
        .query_one(
            "SELECT sum(pg_column_size(via) + pg_column_size(via_cid))::bigint FROM record_rw_via \
             WHERE kind = 'like' AND NOT uri = ANY($1)",
            &[&vec![
                sp.other_via.as_str(),
                sp.cid_only.as_str(),
                sp.later.as_str(),
            ]],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(r.via_bytes, u64::try_from(via_bytes).unwrap());
    assert!(r.heap_bytes(true) > r.heap_bytes(false));
    assert!(r.tuple_bytes > 0);

    let mut bad = o.clone();
    bad.fillfactor = Some(5);
    assert!(dry_run_move(&db.url, &mv, &bad).await.is_err());
    bad.fillfactor = None;
    bad.via_from = Some("repost".to_owned());
    assert!(dry_run_move(&db.url, &mv, &bad).await.is_err());
    let none = MoveDryRunOpts {
        via_from: None,
        fillfactor: None,
        ..o
    };
    let r = dry_run_move(&db.url, &mv, &none).await.unwrap();
    assert_eq!((r.fillfactor, r.via.clone(), r.eligible()), (100, None, 0));
}
