//! Tests of what the run meets on juice (INF-137):
//!
//! * wintermute writing through its own indexer during the copy and the
//!   safety window, compared with a control schema that gets the same
//!   writes and no rewrite;
//! * the new table and its helpers in another tablespace (`appview_32k`),
//!   with the source's owner, grants and storage options;
//! * the uploader taking finished archive segments at any time, and the copy
//!   pausing while the upload is behind;
//! * a long vacuum (anti-wraparound ones don't give way) holding the table
//!   while the swap or the swap back waits for its lock;
//! * the drop rules checked against a second implementation, in SQL.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use tokio_postgres::Client;

use super::tests::{
    Db, base_url, copy_opts, fresh, json, load_archive, our_triggers, post_json, prep, put_own,
    put_record, rows, schema_url, uri, uris,
};
use super::*;
use crate::indexer::IndexerManager;
use crate::types::{IndexJob, WriteAction};

fn verify_all() -> VerifyOpts {
    VerifyOpts {
        workers: 2,
        sample_ranges: None,
    }
}

// --- wintermute writing through its own indexer ---------------------------

/// A schema with empty copies of every table in `public`: the indexer
/// writes to many of them.
async fn fresh_full(name: &str) -> Db {
    let admin = connect(&base_url()).await.unwrap();
    let schema = format!("rw_{name}");
    let tables: Vec<String> = admin
        .query(
            "SELECT tablename::text FROM pg_tables WHERE schemaname = 'public' ORDER BY 1",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    let mut sql = format!(
        "DROP SCHEMA IF EXISTS {s} CASCADE; CREATE SCHEMA {s};",
        s = ident(&schema)
    );
    for table in &tables {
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

const ACCOUNTS: usize = 16;
const AT: &str = "2026-12-04T10:00:00.000Z";
const POST: &str = "app.bsky.feed.post";
const LIKE: &str = "app.bsky.feed.like";
const REPOST: &str = "app.bsky.feed.repost";
const FOLLOW: &str = "app.bsky.graph.follow";
const BLOCK: &str = "app.bsky.graph.block";

fn account(a: usize) -> String {
    format!("did:plc:rwwm{a:04}")
}

fn at(a: usize, collection: &str, n: usize) -> String {
    format!("at://{}/{collection}/3k{n:06}", account(a))
}

fn post_record(a: usize, n: usize, edit: usize) -> Value {
    serde_json::json!({
        "$type": POST,
        "text": format!("post {n} of account {a}, edit {edit}"),
        "createdAt": AT,
    })
}

/// A like or repost of a post of the next account.
fn ref_record(collection: &str, a: usize, n: usize, via: bool) -> Value {
    let mut v = serde_json::json!({
        "$type": collection,
        "subject": {"uri": at((a + 1) % ACCOUNTS, POST, n % 10), "cid": "bafypost"},
        "createdAt": AT,
    });
    if via {
        v["via"] = serde_json::json!({"uri": at((a + 2) % ACCOUNTS, REPOST, n), "cid": "bafyvia"});
    }
    v
}

/// A follow or block of an account outside the test.
fn did_record(collection: &str, a: usize, n: usize, via: bool) -> Value {
    let mut v = serde_json::json!({
        "$type": collection,
        "subject": format!("did:plc:rwsubject{a:02}{n:03}"),
        "createdAt": AT,
    });
    if via {
        v["via"] = serde_json::json!({"uri": "at://did:plc:rwpack/app.bsky.graph.starterpack/1", "cid": "bafypack"});
    }
    v
}

/// One job for the indexer, with the `RECORD_SKIP_BOILERPLATE` it runs under.
#[derive(Clone)]
struct Step {
    account: usize,
    job: IndexJob,
    skip: bool,
}

/// Makes jobs as the firehose delivers them: one counter for the revs, so
/// every account's revs rise in the order the jobs are made.
struct Script {
    seq: u64,
    skip: bool,
    steps: Vec<Step>,
}

impl Script {
    const fn new(skip: bool) -> Self {
        Self {
            seq: 0,
            skip,
            steps: Vec::new(),
        }
    }

    /// The steps made since the last call, under the current skip setting.
    fn take(&mut self) -> Vec<Step> {
        std::mem::take(&mut self.steps)
    }

    fn rev(&mut self) -> String {
        self.seq += 1;
        format!("3m{:011}", self.seq)
    }

    fn push(&mut self, a: usize, action: WriteAction, uri: String, record: Option<Value>) {
        let rev = self.rev();
        let cid = if record.is_some() {
            format!("bafy{rev}")
        } else {
            String::new()
        };
        self.steps.push(Step {
            account: a,
            job: IndexJob {
                uri,
                cid,
                action,
                record,
                indexed_at: AT.to_owned(),
                rev,
                provenance: None,
            },
            skip: self.skip,
        });
    }

    fn create(&mut self, a: usize, uri: String, record: Value) {
        self.push(a, WriteAction::Create, uri, Some(record));
    }

    fn update(&mut self, a: usize, uri: String, record: Value) {
        self.push(a, WriteAction::Update, uri, Some(record));
    }

    fn delete(&mut self, a: usize, uri: String) {
        self.push(a, WriteAction::Delete, uri, None);
    }
}

async fn apply(pool: &deadpool_postgres::Pool, steps: &[Step]) {
    for s in steps {
        IndexerManager::process_job(pool, &s.job, s.skip)
            .await
            .unwrap_or_else(|e| panic!("{:?} {}: {e}", s.job.action, s.job.uri));
    }
}

/// Applies the steps from several connections at once, each account's in order.
async fn apply_parallel(pool: &deadpool_postgres::Pool, steps: &[Step], lanes: usize) {
    let mut by_lane: Vec<Vec<Step>> = vec![Vec::new(); lanes];
    for s in steps {
        by_lane[s.account % lanes].push(s.clone());
    }
    let tasks: Vec<JoinHandle<()>> = by_lane
        .into_iter()
        .map(|lane| {
            let pool = pool.clone();
            tokio::spawn(async move { apply(&pool, &lane).await })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
}

/// Every row of `schema.table` as text, keyed by URI.
async fn table(c: &Client, schema: &str, table: &str) -> BTreeMap<String, String> {
    c.query(
        &format!(
            "SELECT uri::text, r::text FROM {}.{} r",
            ident(schema),
            ident(table)
        ),
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1)))
    .collect()
}

const OWN: [&str; 4] = ["like", "repost", "follow", "actor_block"];

/// During the window: the own tables exactly as in the control,
/// `record_old` exactly the control's `record`, and `record` the same less
/// rows of the four types whose own row has the same URI and CID.
async fn check_window(db: &Db, control: &str) -> u64 {
    let (c, rw) = (&db.c, db.t.schema.as_str());
    for own in OWN {
        assert_eq!(
            table(c, rw, own).await,
            table(c, control, own).await,
            "{own} as in the control"
        );
    }
    let expected = table(c, control, "record").await;
    assert_eq!(
        table(c, rw, "record_old").await,
        expected,
        "record_old has every write"
    );
    let new = table(c, rw, "record").await;
    for (u, row) in &new {
        assert_eq!(expected.get(u), Some(row), "{u} in record");
    }
    let unexplained: Vec<String> = c
        .query(
            &format!(
                "SELECT o.uri::text FROM {ctl}.record o \
                 WHERE NOT EXISTS (SELECT 1 FROM {rw}.record n WHERE n.uri = o.uri) \
                 AND NOT EXISTS (SELECT 1 FROM (SELECT uri, cid FROM {rw}.\"like\" UNION ALL \
                   SELECT uri, cid FROM {rw}.repost UNION ALL SELECT uri, cid FROM {rw}.follow UNION ALL \
                   SELECT uri, cid FROM {rw}.actor_block) x WHERE x.uri = o.uri AND x.cid = o.cid)",
                ctl = ident(control),
                rw = ident(rw),
            ),
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert!(
        unexplained.is_empty(),
        "missing without an own row: {unexplained:?}"
    );
    let v = verify(&db.url, &db.t, &verify_all()).await.unwrap();
    assert!(v.ok(), "{:?}", v.problems);
    assert_eq!(
        usize::try_from(v.dropped).unwrap(),
        expected.len() - new.len()
    );
    v.dropped
}

/// The script both schemas get, phase by phase. `history` is written with
/// the skip switch off (as before 25 Nov), everything after with it on,
/// except `rollback`, the window with the switch off again.
struct Phases {
    history: Vec<Step>,
    recent: Vec<Step>,
    copy_paused: Vec<Step>,
    copy_running: Vec<Step>,
    before_catch_up: Vec<Step>,
    before_swap: Vec<Step>,
    window: Vec<Step>,
    rollback: Vec<Step>,
}

fn phases() -> Phases {
    let mut s = Script::new(false);
    for a in 0..ACCOUNTS {
        for n in 0..10 {
            s.create(a, at(a, POST, n), post_record(a, n, 0));
        }
        for n in 0..20 {
            s.create(a, at(a, LIKE, n), ref_record(LIKE, a, n, n % 4 == 3));
        }
        for n in 0..6 {
            s.create(a, at(a, REPOST, n), ref_record(REPOST, a, n, n % 3 == 2));
        }
        for n in 0..5 {
            s.create(a, at(a, FOLLOW, n), did_record(FOLLOW, a, n, n == 4));
        }
        for n in 0..2 {
            s.create(a, at(a, BLOCK, n), did_record(BLOCK, a, n, false));
        }
        // A subject with a type tag: the own table can't hold it, it stays.
        let mut typed = ref_record(LIKE, a, 90, false);
        typed["subject"]["$type"] = Value::from("com.atproto.repo.strongRef");
        s.create(a, at(a, LIKE, 90), typed);
        // Updated after indexing: record has the new version, the own table
        // the first, so the copy in record stays.
        let mut changed = ref_record(LIKE, a, 1, false);
        changed["createdAt"] = Value::from("2026-12-04T11:00:00.000Z");
        s.update(a, at(a, LIKE, 1), changed);
    }
    let history = s.take();
    s.skip = true;
    for a in 0..ACCOUNTS {
        for n in 20..30 {
            s.create(a, at(a, LIKE, n), ref_record(LIKE, a, n, n % 5 == 0));
        }
        for n in 5..8 {
            s.create(a, at(a, FOLLOW, n), did_record(FOLLOW, a, n, false));
        }
        for n in 10..13 {
            s.create(a, at(a, POST, n), post_record(a, n, 0));
        }
    }
    let recent = s.take();
    for a in 0..ACCOUNTS {
        s.delete(a, at(a, LIKE, 0));
        s.delete(a, at(a, LIKE, 21));
        s.delete(a, at(a, FOLLOW, 0));
        s.delete(a, at(a, POST, 0));
        s.update(a, at(a, POST, 1), post_record(a, 1, 1));
        for n in 30..33 {
            s.create(a, at(a, LIKE, n), ref_record(LIKE, a, n, false));
        }
        s.delete(a, at(a, REPOST, 1));
        s.delete(a, at(a, BLOCK, 0));
    }
    let copy_paused = s.take();
    for a in 0..ACCOUNTS {
        s.delete(a, at(a, LIKE, 2));
        s.delete(a, at(a, LIKE, 3));
        for n in 13..15 {
            s.create(a, at(a, POST, n), post_record(a, n, 0));
        }
        s.update(a, at(a, POST, 2), post_record(a, 2, 1));
        s.delete(a, at(a, LIKE, 1));
        s.create(a, at(a, FOLLOW, 8), did_record(FOLLOW, a, 8, false));
        s.update(a, at(a, POST, 2), post_record(a, 2, 2));
    }
    let copy_running = s.take();
    for a in 0..ACCOUNTS {
        s.delete(a, at(a, LIKE, 4));
        s.create(a, at(a, POST, 15), post_record(a, 15, 0));
    }
    let before_catch_up = s.take();
    for a in 0..ACCOUNTS {
        s.delete(a, at(a, LIKE, 5));
        s.update(a, at(a, POST, 3), post_record(a, 3, 1));
    }
    let before_swap = s.take();
    for a in 0..ACCOUNTS {
        s.delete(a, at(a, LIKE, 6));
        s.delete(a, at(a, LIKE, 7));
        s.delete(a, at(a, POST, 4));
        s.update(a, at(a, POST, 5), post_record(a, 5, 1));
        for n in 40..43 {
            s.create(a, at(a, LIKE, n), ref_record(LIKE, a, n, false));
        }
        s.delete(a, at(a, FOLLOW, 1));
        s.delete(a, at(a, BLOCK, 1));
        s.delete(a, at(a, LIKE, 90));
        s.delete(a, at(a, LIKE, 20));
        s.delete(a, at(a, REPOST, 0));
        s.update(a, at(a, POST, 5), post_record(a, 5, 2));
    }
    let window = s.take();
    s.skip = false;
    for a in 0..ACCOUNTS {
        s.create(a, at(a, LIKE, 50), ref_record(LIKE, a, 50, true));
        s.delete(a, at(a, LIKE, 8));
        s.create(a, at(a, FOLLOW, 20), did_record(FOLLOW, a, 20, false));
        s.update(a, at(a, POST, 6), post_record(a, 6, 1));
        s.create(a, at(a, LIKE, 51), ref_record(LIKE, a, 51, false));
        s.delete(a, at(a, LIKE, 51));
        s.create(a, at(a, REPOST, 20), ref_record(REPOST, a, 20, true));
    }
    let rollback = s.take();
    Phases {
        history,
        recent,
        copy_paused,
        copy_running,
        before_catch_up,
        before_swap,
        window,
        rollback,
    }
}

#[tokio::test]
async fn wintermute_writing_through_the_run_and_the_window_loses_nothing() {
    let db = fresh_full("wm").await;
    let control = fresh_full("wm_control").await;
    let pool = crate::config::create_pg_pool(&db.url, crate::config::pg_pool_config(8)).unwrap();
    let control_pool =
        crate::config::create_pg_pool(&control.url, crate::config::pg_pool_config(2)).unwrap();
    let p = phases();
    for phase in [&p.history, &p.recent] {
        apply(&pool, phase).await;
        apply(&control_pool, phase).await;
    }
    let dir = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    let chunks: i64 =
        db.c.query_one("SELECT count(*) FROM record_rw_chunk", &[])
            .await
            .unwrap()
            .get(0);
    assert!(chunks > 20, "{chunks} chunks");
    let stop = Arc::new(AtomicBool::new(false));
    let r = copy(
        &db.url,
        &db.t,
        &copy_opts(dir.path(), 1, Some(5)),
        Arc::clone(&stop),
    )
    .await
    .unwrap();
    assert!(!r.finished);
    apply(&pool, &p.copy_paused).await;
    // The rest of the copy with the indexer writing from four connections.
    let writer = {
        let (pool, steps) = (pool.clone(), p.copy_running.clone());
        tokio::spawn(async move { apply_parallel(&pool, &steps, 4).await })
    };
    let r = copy(&db.url, &db.t, &copy_opts(dir.path(), 3, None), stop)
        .await
        .unwrap();
    writer.await.unwrap();
    assert!(r.finished);
    build_indexes(&db.url, &db.t, None).await.unwrap();
    freeze(&db.url, &db.t, &FreezeOpts::default())
        .await
        .unwrap();
    apply(&pool, &p.before_catch_up).await;
    assert!(catch_up(&db.url, &db.t).await.unwrap() > 0);
    apply(&pool, &p.before_swap).await;
    swap(&db.url, &db.t, 3).await.unwrap();
    for phase in [
        &p.copy_paused,
        &p.copy_running,
        &p.before_catch_up,
        &p.before_swap,
    ] {
        apply(&control_pool, phase).await;
    }
    let dropped = check_window(&db, &control.t.schema).await;
    assert!(dropped > 200, "{dropped} dropped");

    // The safety window, with the switch on and then off.
    apply_parallel(&pool, &p.window, 4).await;
    apply(&control_pool, &p.window).await;
    check_window(&db, &control.t.schema).await;
    apply_parallel(&pool, &p.rollback, 4).await;
    apply(&control_pool, &p.rollback).await;
    check_window(&db, &control.t.schema).await;

    swap_back(&db.url, &db.t, 3).await.unwrap();
    let (c, rw, ctl) = (&db.c, db.t.schema.as_str(), control.t.schema.as_str());
    assert_eq!(
        table(c, rw, "record").await,
        table(c, ctl, "record").await,
        "after swapping back, record is what it would be without the rewrite"
    );
    for own in OWN {
        assert_eq!(table(c, rw, own).await, table(c, ctl, own).await, "{own}");
    }
    abort(&db.url, &db.t, 3).await.unwrap();
}

// --- the target tablespace -------------------------------------------------

/// A tablespace inside the data directory, which test databases allow.
async fn in_place_tablespace(name: &str) {
    let c = connect(&base_url()).await.unwrap();
    c.batch_execute("SET allow_in_place_tablespaces = on")
        .await
        .unwrap();
    c.batch_execute(&format!("DROP TABLESPACE IF EXISTS {}", ident(name)))
        .await
        .unwrap();
    c.batch_execute(&format!("CREATE TABLESPACE {} LOCATION ''", ident(name)))
        .await
        .unwrap();
}

async fn tablespace_of(c: &Client, relation: &str) -> String {
    c.query_one(
        "SELECT coalesce(s.spcname, 'pg_default')::text FROM pg_class r \
         LEFT JOIN pg_tablespace s ON s.oid = r.reltablespace WHERE r.oid = to_regclass($1)",
        &[&relation],
    )
    .await
    .unwrap()
    .get(0)
}

async fn toast_of(c: &Client, relation: &str) -> String {
    c.query_one(
        "SELECT reltoastrelid::regclass::text FROM pg_class WHERE oid = to_regclass($1)",
        &[&relation],
    )
    .await
    .unwrap()
    .get(0)
}

/// Owner, privileges, storage options (own and TOAST) and the statistics
/// target of `did`.
async fn table_settings(c: &Client, relation: &str) -> Vec<Option<String>> {
    let row = c
        .query_one(
            "SELECT pg_get_userbyid(r.relowner)::text, r.relacl::text, r.reloptions::text, \
                    t.reloptions::text, \
                    (SELECT attstattarget::text FROM pg_attribute WHERE attrelid = r.oid AND attname = 'did') \
             FROM pg_class r LEFT JOIN pg_class t ON t.oid = r.reltoastrelid \
             WHERE r.oid = to_regclass($1)",
            &[&relation],
        )
        .await
        .unwrap();
    (0..5).map(|i| row.get(i)).collect()
}

/// Text that compresses badly, so that a row holding it is stored in TOAST.
fn noise(seed: u64, bytes: usize) -> String {
    let mut x = seed;
    let mut s = String::with_capacity(bytes + 16);
    while s.len() < bytes {
        x = x
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let _ = write!(s, "{x:016x}");
    }
    s
}

#[tokio::test]
async fn the_new_table_and_its_helpers_land_in_the_target_tablespace() {
    use rules::Kind::Like;
    let db = fresh("tablespace").await;
    let ts = "rw_test_32k";
    in_place_tablespace(ts).await;
    let c = &db.c;
    c.batch_execute(
        "DO $$ BEGIN CREATE ROLE rw_test_owner NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$; \
         DO $$ BEGIN CREATE ROLE rw_test_reader NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$; \
         ALTER TABLE record OWNER TO rw_test_owner; \
         GRANT SELECT ON record TO rw_test_reader; \
         ALTER TABLE record SET (autovacuum_vacuum_scale_factor = 0.02, toast.autovacuum_vacuum_scale_factor = 0.05); \
         ALTER TABLE record ALTER COLUMN did SET STATISTICS 500",
    )
    .await
    .unwrap();
    let settings = table_settings(c, "record").await;
    assert!(settings[1].as_deref().unwrap().contains("rw_test_reader=r"));
    for n in 0..100 {
        let l = uri(n, Some(Like));
        let via = if n % 5 == 0 {
            format!(r#","via":{}"#, super::tests::VIA)
        } else {
            String::new()
        };
        put_record(c, &l, &json(Like, &via), None, None).await;
        put_own(c, Like, &l).await;
    }
    for n in 100..150 {
        put_record(c, &uri(n, None), &post_json(n), None, None).await;
    }
    for n in 150..160 {
        let big = format!(
            r#"{{"$type":"app.bsky.feed.post","text":"{}","createdAt":"2024"}}"#,
            noise(n as u64, 12_000)
        );
        put_record(c, &uri(n, None), &big, None, None).await;
    }
    let original = rows(c, "record").await;

    let mut o = prep(Mode::DropDuplicates, 1);
    o.tablespace = ts.to_owned();
    prepare(&db.url, &db.t, &o).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    assert!(
        copy(&db.url, &db.t, &copy_opts(dir.path(), 2, None), stop)
            .await
            .unwrap()
            .finished
    );
    build_indexes(&db.url, &db.t, None).await.unwrap();
    freeze(&db.url, &db.t, &FreezeOpts::default())
        .await
        .unwrap();
    for rel in [
        "record_new",
        "record_new_pkey",
        "record_new_did_idx",
        "record_rw_log",
        "record_rw_log_pkey",
        "record_rw_log_key",
        "record_rw_via",
        "record_rw_via_uri",
    ] {
        assert_eq!(tablespace_of(c, &db.t.q(rel)).await, ts, "{rel}");
    }
    let toast = toast_of(c, &db.t.q("record_new")).await;
    assert_eq!(tablespace_of(c, &toast).await, ts, "record_new's TOAST");
    let toasted: i64 = c
        .query_one(&format!("SELECT count(*) FROM {toast}"), &[])
        .await
        .unwrap()
        .get(0);
    assert!(toasted > 0, "the big posts are in TOAST");

    catch_up(&db.url, &db.t).await.unwrap();
    swap(&db.url, &db.t, 3).await.unwrap();
    for rel in ["record", "record_pkey", "record_did_idx"] {
        assert_eq!(tablespace_of(c, &db.t.q(rel)).await, ts, "{rel}");
    }
    let toast = toast_of(c, &db.t.q("record")).await;
    assert_eq!(tablespace_of(c, &toast).await, ts, "record's TOAST");
    for rel in ["record_old", "record_old_pkey", "record_old_did_idx"] {
        assert_eq!(tablespace_of(c, &db.t.q(rel)).await, "pg_default", "{rel}");
    }
    assert_eq!(
        table_settings(c, "record").await,
        settings,
        "owner, grants, options and statistics target carried over"
    );
    let new = rows(c, "record").await;
    for (u, row) in &new {
        assert_eq!(original.get(u), Some(row), "{u}");
    }
    assert_eq!(new.len(), 60, "the posts, the big ones included");
    assert_eq!(
        c.query_one("SELECT count(*) FROM record_rw_via", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        20
    );
}

// --- the uploader -----------------------------------------------------------

/// What the upload timer's `rclone move --include "/*.csv.zst"` does:
/// copies each finished segment to the box, then deletes it here. `.part`
/// files and the manifest stay.
fn upload(from: &Path, to: &Path) -> usize {
    let mut moved = 0;
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        if !name.ends_with(archive::SUFFIX) {
            continue;
        }
        std::fs::copy(&path, to.join(&name)).unwrap();
        std::fs::remove_file(&path).unwrap();
        moved += 1;
    }
    moved
}

fn sha256_hex(path: &Path) -> String {
    Sha256::digest(std::fs::read(path).unwrap())
        .iter()
        .fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

fn names(dir: &Path) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_str().unwrap().to_owned())
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn the_uploader_can_take_finished_segments_at_any_time() {
    use rules::Kind::{Follow, Like};
    let db = fresh("upload").await;
    let c = &db.c;
    for n in 0..300 {
        let l = uri(n, Some(Like));
        put_record(c, &l, &json(Like, ""), None, None).await;
        put_own(c, Like, &l).await;
        if n % 3 == 0 {
            let f = uri(n, Some(Follow));
            put_record(c, &f, &json(Follow, ""), None, None).await;
            put_own(c, Follow, &f).await;
        }
        if n % 4 == 0 {
            put_record(c, &uri(n, None), &post_json(n), None, None).await;
        }
    }
    let original = rows(c, "record").await;
    let dir = tempfile::tempdir().unwrap();
    let boxed = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    // The uploader runs all along, as the timer does.
    let uploading = Arc::new(AtomicBool::new(true));
    let uploader = {
        let (from, to, on) = (
            dir.path().to_owned(),
            boxed.path().to_owned(),
            Arc::clone(&uploading),
        );
        tokio::spawn(async move {
            let mut moved = 0;
            while on.load(Ordering::SeqCst) {
                moved += upload(&from, &to);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            moved
        })
    };
    // Two runs, as after a stop: the second finds nothing to recover.
    let stop = Arc::new(AtomicBool::new(false));
    let r = copy(
        &db.url,
        &db.t,
        &copy_opts(dir.path(), 3, Some(10)),
        Arc::clone(&stop),
    )
    .await
    .unwrap();
    assert!(!r.finished);
    let r = copy(&db.url, &db.t, &copy_opts(dir.path(), 3, None), stop)
        .await
        .unwrap();
    assert!(r.finished);
    uploading.store(false, Ordering::SeqCst);
    let moved = uploader.await.unwrap() + upload(dir.path(), boxed.path());
    assert_eq!(
        names(dir.path()),
        vec!["record-dropped-manifest.tsv"],
        "only the manifest stays here"
    );

    // Every registered segment is on the box, as registered, and the
    // manifest lists exactly those.
    let registered: Vec<(String, i64, String)> = c
        .query(
            "SELECT file, bytes, sha256 FROM record_rw_archive ORDER BY file",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(registered.len(), moved);
    assert!(moved > 5, "{moved} segments");
    for (file, bytes, sha) in &registered {
        let p = boxed.path().join(file);
        assert_eq!(
            i64::try_from(std::fs::metadata(&p).unwrap().len()).unwrap(),
            *bytes
        );
        assert_eq!(&sha256_hex(&p), sha, "{file}");
    }
    let manifest = std::fs::read_to_string(dir.path().join("record-dropped-manifest.tsv")).unwrap();
    let listed: Vec<(String, i64, String)> = manifest
        .lines()
        .skip(1)
        .map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            (f[0].to_owned(), f[2].parse().unwrap(), f[3].to_owned())
        })
        .collect();
    assert_eq!(listed, registered);

    // The checks before the swap and the drop need only the database.
    build_indexes(&db.url, &db.t, None).await.unwrap();
    freeze(&db.url, &db.t, &FreezeOpts::default())
        .await
        .unwrap();
    catch_up(&db.url, &db.t).await.unwrap();
    swap(&db.url, &db.t, 3).await.unwrap();
    let kept = uris(c, "record").await;
    let expected: BTreeMap<String, String> = original
        .iter()
        .filter(|(u, _)| !kept.contains(*u))
        .map(|(u, r)| (u.clone(), r.clone()))
        .collect();
    assert_eq!(expected.len(), 400);
    assert_eq!(
        load_archive(c, boxed.path()).await,
        expected,
        "the box holds exactly the dropped rows"
    );
    drop_old(&db.url, &db.t, 0, 3).await.unwrap();
}

#[tokio::test]
async fn the_copy_pauses_while_the_upload_is_behind() {
    use rules::Kind::Like;
    let db = fresh("pause").await;
    for n in 0..200 {
        let l = uri(n, Some(Like));
        put_record(&db.c, &l, &json(Like, ""), None, None).await;
        put_own(&db.c, Like, &l).await;
    }
    let dir = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    // Every chunk fills a segment, and one waiting segment is too many.
    let mut o = copy_opts(dir.path(), 1, None);
    if let Some(a) = o.archive.as_mut() {
        a.segment_bytes = 1;
        a.max_pending_bytes = 1;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let run = {
        let (url, t, stop) = (db.url.clone(), db.t.clone(), Arc::clone(&stop));
        tokio::spawn(async move { copy(&url, &t, &o, stop).await })
    };
    let started = Instant::now();
    while archive::pending_bytes(dir.path(), "record-dropped").unwrap() == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "no segment closed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let done: i64 =
        db.c.query_one(
            "SELECT count(*) FROM record_rw_chunk WHERE done_at IS NOT NULL",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(done, 1, "no chunk after the first while its segment waits");
    // A stop ends the pause; nothing is lost.
    stop.store(true, Ordering::SeqCst);
    let r = run.await.unwrap().unwrap();
    assert_eq!((r.chunks, r.finished), (1, false));
    // Once the uploader has taken it, the copy goes on to the end.
    let boxed = tempfile::tempdir().unwrap();
    assert_eq!(upload(dir.path(), boxed.path()), 1);
    let r = copy(
        &db.url,
        &db.t,
        &copy_opts(dir.path(), 2, None),
        Arc::new(AtomicBool::new(false)),
    )
    .await
    .unwrap();
    assert!(r.finished);
}

// --- a long vacuum holding the table ----------------------------------------

/// Holds `table` as VACUUM does (SHARE UPDATE EXCLUSIVE): reads and writes
/// go on, the swap's lock has to wait. Anti-wraparound vacuums hold it for
/// hours on juice and don't give way.
async fn vacuum_lock(url: &str, table: &str) -> Client {
    let c = connect(url).await.unwrap();
    c.batch_execute(&format!(
        "BEGIN; LOCK TABLE {} IN SHARE UPDATE EXCLUSIVE MODE",
        ident(table)
    ))
    .await
    .unwrap();
    c
}

/// Writes a post to `record` and a like to its own table every 20 ms until
/// `on` is cleared; returns the posts written and the longest a pair took.
fn spawn_writer(
    url: String,
    from: usize,
    on: Arc<AtomicBool>,
) -> JoinHandle<(Vec<String>, Duration)> {
    tokio::spawn(async move {
        let c = connect(&url).await.unwrap();
        let (mut wrote, mut longest, mut n) = (Vec::new(), Duration::ZERO, from);
        while on.load(Ordering::SeqCst) {
            let started = Instant::now();
            let p = uri(n, None);
            put_record(&c, &p, &post_json(n), None, None).await;
            put_own(&c, rules::Kind::Like, &uri(n, Some(rules::Kind::Like))).await;
            longest = longest.max(started.elapsed());
            wrote.push(p);
            n += 1;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (wrote, longest)
    })
}

async fn trigger_enabled(c: &Client, t: &Target, table: &str) -> Vec<String> {
    c.query(
        "SELECT tgenabled::text FROM pg_trigger WHERE tgrelid = to_regclass($1) AND tgname = $2",
        &[&t.q(table), &t.aux_name("sync_del")],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

#[tokio::test]
async fn a_long_vacuum_delays_the_swap_and_the_swap_back_without_harm() {
    use rules::Kind::Like;
    let db = fresh("vacuum").await;
    for n in 0..100 {
        let l = uri(n, Some(Like));
        put_record(&db.c, &l, &json(Like, ""), None, None).await;
        put_own(&db.c, Like, &l).await;
        put_record(&db.c, &uri(n, None), &post_json(n), None, None).await;
    }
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
    let writing = Arc::new(AtomicBool::new(true));
    let writer = spawn_writer(db.url.clone(), 10_000, Arc::clone(&writing));

    // The swap gives up after its attempts and leaves everything as it was.
    let vacuum = vacuum_lock(&db.url, "record").await;
    let e = swap(&db.url, &db.t, 2).await.unwrap_err();
    assert!(is_lock_error(&e), "{e:#}");
    let c = &db.c;
    assert!(state_get(c, &db.t, "swapped").await.unwrap().is_none());
    assert!(exists(c, &db.t.q("record_new")).await.unwrap());
    assert!(!exists(c, &db.t.q("record_old")).await.unwrap());
    assert_eq!(
        our_triggers(c, &db.t, "record").await,
        4,
        "the change log still runs"
    );
    vacuum.batch_execute("COMMIT").await.unwrap();
    swap(&db.url, &db.t, 3).await.unwrap();

    // In the window the vacuum is on the old table.
    let vacuum = vacuum_lock(&db.url, "record_old").await;
    let e = swap_back(&db.url, &db.t, 2).await.unwrap_err();
    assert!(is_lock_error(&e), "{e:#}");
    assert!(state_get(c, &db.t, "swapped_back").await.unwrap().is_none());
    assert_eq!(
        our_triggers(c, &db.t, "record").await,
        4,
        "the sync triggers stay"
    );
    assert_eq!(
        trigger_enabled(c, &db.t, "like").await,
        vec!["O"],
        "the own-table trigger stays on"
    );
    vacuum.batch_execute("COMMIT").await.unwrap();
    writing.store(false, Ordering::SeqCst);
    let (wrote, longest) = writer.await.unwrap();
    assert!(wrote.len() > 50, "{} writes", wrote.len());
    assert!(
        longest < Duration::from_millis(3_500),
        "a write waited {longest:?}, more than the lock timeout"
    );

    // Every write is in both tables, and swapping back still works.
    let (new, old) = (uris(c, "record").await, uris(c, "record_old").await);
    for u in &wrote {
        assert!(new.contains(u) && old.contains(u), "{u}");
    }
    let v = verify(&db.url, &db.t, &verify_all()).await.unwrap();
    assert!(v.ok(), "{:?}", v.problems);
    let before = rows(c, "record_old").await;
    swap_back(&db.url, &db.t, 3).await.unwrap();
    assert_eq!(rows(&db.c, "record").await, before);
    abort(&db.url, &db.t, 3).await.unwrap();
}

// --- the drop rules, a second time in SQL ------------------------------------

/// `x` is `{uri, cid}` with both strings and no other key.
const SQL_STRONG_REF: &str = "CREATE FUNCTION rw_strong_ref(x jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ \
     SELECT CASE WHEN jsonb_typeof(x) = 'object' THEN \
       (SELECT count(*) FROM jsonb_object_keys(x)) = 2 \
       AND jsonb_typeof(x->'uri') = 'string' AND jsonb_typeof(x->'cid') = 'string' \
     ELSE false END $$";

/// The rows the rules drop, worked out independently of `rules.rs`, on
/// jsonb.
const SQL_DROPPED: &str = r#"
WITH r AS (
  SELECT uri, cid, "takedownRef", tags, split_part(uri, '/', 4) AS collection,
         CASE WHEN pg_input_is_valid(json, 'jsonb') THEN json::jsonb END AS j
  FROM record
  WHERE uri ~ '^at://[^/]+/[^/]+/[^/]+$'
)
SELECT uri::text, j->'via'->>'uri', j->'via'->>'cid' FROM r
WHERE "takedownRef" IS NULL AND tags IS NULL
  AND CASE WHEN jsonb_typeof(j) = 'object' THEN
        jsonb_typeof(j->'$type') = 'string' AND j->>'$type' = collection
        AND NOT EXISTS (SELECT 1 FROM jsonb_object_keys(j) k
                        WHERE k NOT IN ('$type', 'subject', 'createdAt', 'via'))
        AND jsonb_typeof(j->'createdAt') = 'string'
        AND CASE collection
              WHEN 'app.bsky.feed.like' THEN rw_strong_ref(j->'subject')
              WHEN 'app.bsky.feed.repost' THEN rw_strong_ref(j->'subject')
              WHEN 'app.bsky.graph.follow' THEN jsonb_typeof(j->'subject') = 'string'
              WHEN 'app.bsky.graph.block' THEN jsonb_typeof(j->'subject') = 'string'
              ELSE false END
        AND (NOT j ? 'via' OR (collection <> 'app.bsky.graph.block' AND rw_strong_ref(j->'via')))
      ELSE false END
  AND CASE collection
        WHEN 'app.bsky.feed.like' THEN EXISTS (SELECT 1 FROM "like" o WHERE o.uri = r.uri AND o.cid = r.cid)
        WHEN 'app.bsky.feed.repost' THEN EXISTS (SELECT 1 FROM repost o WHERE o.uri = r.uri AND o.cid = r.cid)
        WHEN 'app.bsky.graph.follow' THEN EXISTS (SELECT 1 FROM follow o WHERE o.uri = r.uri AND o.cid = r.cid)
        WHEN 'app.bsky.graph.block' THEN EXISTS (SELECT 1 FROM actor_block o WHERE o.uri = r.uri AND o.cid = r.cid)
        ELSE false END
"#;

/// The JSON of each type in other spellings, and near misses of it.
fn variants(kind: rules::Kind) -> Vec<String> {
    let ty = format!(r#""{}""#, kind.collection());
    let is_ref = matches!(kind, rules::Kind::Like | rules::Kind::Repost);
    let subject = if is_ref {
        r#"{"uri":"at://did:plc:x/app.bsky.feed.post/1","cid":"bafyx"}"#
    } else {
        r#""did:plc:x""#
    };
    let at = r#""2024-01-01T00:00:00.000Z""#;
    let via = r#"{"uri":"at://did:plc:y/app.bsky.feed.repost/2","cid":"bafyy"}"#;
    let obj = |pairs: &[(&str, &str)]| -> String {
        let body: Vec<String> = pairs.iter().map(|(k, v)| format!("\"{k}\":{v}")).collect();
        format!("{{{}}}", body.join(","))
    };
    let standard = |extra: &[(&str, &str)]| -> String {
        let mut pairs = vec![
            ("$type", ty.as_str()),
            ("subject", subject),
            ("createdAt", at),
        ];
        pairs.extend_from_slice(extra);
        obj(&pairs)
    };
    let with = |key: &str, value: &str| -> String {
        let pairs: Vec<(&str, &str)> = [
            ("$type", ty.as_str()),
            ("subject", subject),
            ("createdAt", at),
        ]
        .into_iter()
        .map(|(k, v)| if k == key { (k, value) } else { (k, v) })
        .collect();
        obj(&pairs)
    };
    let without = |key: &str| -> String {
        let pairs: Vec<(&str, &str)> = [
            ("$type", ty.as_str()),
            ("subject", subject),
            ("createdAt", at),
        ]
        .into_iter()
        .filter(|(k, _)| *k != key)
        .collect();
        obj(&pairs)
    };
    let mut out = vec![
        // The standard shape, spelled differently.
        standard(&[]),
        obj(&[("subject", subject), ("createdAt", at), ("$type", &ty)]),
        obj(&[("createdAt", at), ("$type", &ty), ("subject", subject)]),
        format!("{{ \"$type\" : {ty} ,\n\t\"subject\" : {subject} , \"createdAt\" : {at} }}  "),
        obj(&[
            ("\\u0024type", &ty),
            ("subject", subject),
            ("createdAt", at),
        ]),
        with("$type", &ty.replace('.', "\\u002e")),
        with("createdAt", r#""""#),
        with("createdAt", r#""😀""#),
        // Duplicate keys: the last one counts, in serde_json and in jsonb.
        format!(
            r#"{{"$type":"app.bsky.feed.post","$type":{ty},"subject":{subject},"createdAt":{at}}}"#
        ),
        format!(
            r#"{{"$type":{ty},"$type":"app.bsky.feed.post","subject":{subject},"createdAt":{at}}}"#
        ),
        // via
        standard(&[("via", via)]),
        standard(&[("via", r#"{"cid":"bafyy","uri":"at://y"}"#)]),
        standard(&[("via", "null")]),
        standard(&[("via", r#""at://y""#)]),
        standard(&[("via", r#"{"uri":"at://y"}"#)]),
        standard(&[(
            "via",
            r#"{"uri":"at://y","cid":"b","$type":"com.atproto.repo.strongRef"}"#,
        )]),
        standard(&[("via", r#"{"uri":"at://y","cid":1}"#)]),
        standard(&[("via", "[]")]),
        // $type
        without("$type"),
        with("$type", r#""app.bsky.feed.post""#),
        with("$type", &format!(r#""{} ""#, kind.collection())),
        with("$type", &ty.to_uppercase()),
        with("$type", "1"),
        with("$type", "null"),
        // Fields the own table has no column for.
        standard(&[("text", r#""hi""#)]),
        standard(&[("type", r#""x""#)]),
        standard(&[("", "1")]),
        standard(&[("langs", r#"["en"]"#)]),
        standard(&[("createdat", at)]),
        standard(&[("extra", "1e400")]),
        // createdAt
        without("createdAt"),
        with("createdAt", "1"),
        with("createdAt", "null"),
        with("createdAt", "{}"),
        with("createdAt", r#""\ud83d""#),
        // subject
        without("subject"),
        with("subject", "null"),
        with("subject", "[]"),
        with("subject", "1"),
        // Not JSON, or not an object.
        String::new(),
        "null".to_owned(),
        "[]".to_owned(),
        r#""x""#.to_owned(),
        "true".to_owned(),
        "{".to_owned(),
        format!("{{\"$type\":{ty},}}"),
        format!("{} x", standard(&[])),
        standard(&[]).replace('"', "'"),
    ];
    if is_ref {
        out.extend([
            with("subject", r#"{"cid":"bafyx","uri":"at://x"}"#),
            with("subject", r#"{"uri":"at://x","cid":"a","cid":"b"}"#),
            with("subject", r#"{"uri":"at://x"}"#),
            with(
                "subject",
                r#"{"$type":"com.atproto.repo.strongRef","uri":"at://x","cid":"b"}"#,
            ),
            with("subject", r#"{"uri":1,"cid":"b"}"#),
            with("subject", r#"{"uri":"at://x","cid":null}"#),
            with("subject", r#""did:plc:x""#),
        ]);
    } else {
        out.extend([
            with("subject", r#""""#),
            with("subject", r#"{"uri":"at://x","cid":"b"}"#),
        ]);
    }
    out
}

#[tokio::test]
async fn the_drop_rules_agree_with_an_independent_check_in_sql() {
    use rules::Kind;
    let db = fresh("rules_sql").await;
    let c = &db.c;
    c.batch_execute(SQL_STRONG_REF).await.unwrap();
    let mut n = 0;
    let mut nul = Vec::new();
    for kind in Kind::ALL {
        for body in variants(kind) {
            // Each variant three times: its own row with the same CID, with
            // another CID, and none.
            for own in 0..3 {
                n += 1;
                let u = uri(n, Some(kind));
                put_record(c, &u, &body, None, None).await;
                if own < 2 {
                    put_own(c, kind, &u).await;
                }
                if own == 1 {
                    c.execute(
                        &format!(
                            "UPDATE {} SET cid = 'bafyother' WHERE uri = $1",
                            ident(kind.own_table())
                        ),
                        &[&u],
                    )
                    .await
                    .unwrap();
                }
            }
        }
        // Standard rows with a takedown or tags, including empty ones.
        for (takedown, tags) in [
            (Some(""), None),
            (Some("takedown:1"), None),
            (None, Some("[]")),
            (None, Some("null")),
        ] {
            n += 1;
            let u = uri(n, Some(kind));
            put_record(c, &u, &json(kind, ""), takedown, tags).await;
            put_own(c, kind, &u).await;
        }
        // A standard row whose own row is in another type's table.
        n += 1;
        let u = uri(n, Some(kind));
        put_record(c, &u, &json(kind, ""), None, None).await;
        let other = Kind::ALL.into_iter().find(|k| *k != kind).unwrap();
        put_own(c, other, &u).await;
        // A NUL in createdAt: wintermute strips these before it writes a
        // record, and jsonb can't hold one. The only expected difference.
        n += 1;
        let u = uri(n, Some(kind));
        put_record(
            c,
            &u,
            &json(kind, "").replace("2024-01-01T", "2024-01-01\\u0000T"),
            None,
            None,
        )
        .await;
        put_own(c, kind, &u).await;
        nul.push(u);
    }
    // URIs that aren't exactly at://<did>/<collection>/<rkey>.
    for (i, odd) in [
        "at://did:plc:odd1/app.bsky.feed.like/3k1/x",
        "at://did:plc:odd2/app.bsky.feed.like/",
        "at:///app.bsky.feed.like/3k3",
        "did:plc:odd4/app.bsky.feed.like/3k4",
        "at://did:plc:odd5//3k5",
    ]
    .into_iter()
    .enumerate()
    {
        c.execute(
            "INSERT INTO record (uri, cid, did, json, \"indexedAt\") VALUES ($1::text, 'bafy' || md5($1::text), $2, $3, '2024')",
            &[&odd, &format!("did:plc:odd{i}"), &json(Kind::Like, "")],
        )
        .await
        .unwrap();
        c.execute(
            "INSERT INTO \"like\" (uri, cid, creator, subject, \"subjectCid\", \"createdAt\", \"indexedAt\") \
             VALUES ($1::text, 'bafy' || md5($1::text), 'did:plc:odd', 'at://x/' || $1::text, 'b', '2024', '2024')",
            &[&odd],
        )
        .await
        .unwrap();
    }

    let sql: BTreeMap<String, (Option<String>, Option<String>)> = c
        .query(SQL_DROPPED, &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), (r.get(1), r.get(2))))
        .collect();
    let dir = tempfile::tempdir().unwrap();
    prepare(&db.url, &db.t, &prep(Mode::DropDuplicates, 1))
        .await
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    assert!(
        copy(&db.url, &db.t, &copy_opts(dir.path(), 2, None), stop)
            .await
            .unwrap()
            .finished
    );
    let all = uris(c, "record").await;
    let kept = uris(c, "record_new").await;
    let tool: BTreeSet<String> = all.difference(&kept).cloned().collect();
    let sql_uris: BTreeSet<String> = sql.keys().cloned().collect();
    let only_tool: BTreeSet<String> = tool.difference(&sql_uris).cloned().collect();
    let only_sql: Vec<&String> = sql_uris.difference(&tool).collect();
    assert!(
        only_sql.is_empty(),
        "SQL drops, the tool keeps: {only_sql:?}"
    );
    assert_eq!(
        only_tool,
        nul.into_iter().collect::<BTreeSet<_>>(),
        "the tool drops, SQL keeps"
    );
    assert!(
        tool.len() > 40 && kept.len() > 500,
        "{} dropped, {} kept",
        tool.len(),
        kept.len()
    );
    // The vias saved are the ones in the dropped rows.
    let saved: BTreeMap<String, (Option<String>, Option<String>)> = c
        .query("SELECT uri, via, via_cid FROM record_rw_via", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), (Some(r.get(1)), Some(r.get(2)))))
        .collect();
    let with_via: BTreeMap<String, (Option<String>, Option<String>)> = sql
        .into_iter()
        .filter(|(_, (via, _))| via.is_some())
        .collect();
    assert!(!with_via.is_empty());
    assert_eq!(saved, with_via);
}
