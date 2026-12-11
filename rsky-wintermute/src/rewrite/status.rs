//! `status`: where the run stands, as text.

use std::fmt::Write as _;

use color_eyre::Result;
use tokio_postgres::Client;

use super::{Target, exists};

const STAGES: [&str; 10] = [
    "triggers_at",
    "prepared_at",
    "copy_started",
    "copy_done",
    "indexes_done",
    "frozen",
    "swapped",
    "swapped_back",
    "dropped_old",
    "swap_drained",
];

/// A readable summary of the run, or a line saying there is none.
pub async fn status(c: &Client, t: &Target) -> Result<String> {
    let mut out = String::new();
    if !exists(c, &t.aux("state")).await? {
        let _ = writeln!(out, "{}: no rewrite in progress", t.source());
        return Ok(out);
    }
    let rows = c
        .query(
            &format!(
                "SELECT key, value, at::text FROM {} ORDER BY at, key",
                t.aux("state")
            ),
            &[],
        )
        .await?;
    let get = |k: &str| {
        rows.iter()
            .find(|r| r.get::<_, String>(0) == k)
            .map(|r| r.get::<_, String>(1))
    };
    let _ = writeln!(
        out,
        "{}: mode {}, tablespace {}",
        t.source(),
        get("mode").unwrap_or_default(),
        get("tablespace").unwrap_or_default()
    );
    if let Some(from) = get("via_from") {
        let _ = writeln!(
            out,
            "  writes the {} vias {from} saved into rows indexed before {}",
            get("via_kind").unwrap_or_default(),
            get("via_cutoff").unwrap_or_default()
        );
    }
    for stage in STAGES {
        if let Some(v) = get(stage) {
            let _ = writeln!(out, "  {stage:<14} {v}");
        }
    }

    if exists(c, &t.aux("chunk")).await? {
        let r = c
            .query_one(
                &format!(
                    "SELECT count(*) FILTER (WHERE done_at IS NOT NULL), count(*), \
                       coalesce(sum(end_page - first_page) FILTER (WHERE done_at IS NOT NULL), 0)::bigint, \
                       coalesce(sum(end_page - first_page), 0)::bigint, \
                       coalesce(sum(rows), 0)::bigint, coalesce(sum(kept), 0)::bigint, \
                       coalesce(sum(dropped), 0)::bigint, coalesce(sum(via), 0)::bigint, \
                       coalesce(sum(end_page - first_page) FILTER (WHERE done_at > now() - interval '1 hour'), 0)::bigint \
                     FROM {}",
                    t.aux("chunk")
                ),
                &[],
            )
            .await?;
        let v: Vec<i64> = (0..9).map(|i| r.get(i)).collect();
        #[allow(clippy::cast_precision_loss)]
        let pct = if v[3] > 0 {
            100.0 * v[2] as f64 / v[3] as f64
        } else {
            100.0
        };
        let _ = writeln!(
            out,
            "chunks: {} of {} done ({pct:.1}% of {} pages); rows {}, kept {}, dropped {}, via {} {}",
            v[0],
            v[1],
            v[3],
            v[4],
            v[5],
            v[6],
            if get("via_from").is_some() {
                "written"
            } else {
                "saved"
            },
            v[7]
        );
        if v[8] > 0 && v[2] < v[3] {
            #[allow(clippy::cast_precision_loss)]
            let (left, rate) = ((v[3] - v[2]) as f64, v[8] as f64);
            let _ = writeln!(
                out,
                "  last hour: {} pages ({:.0} MB/s); about {:.1} h left at that rate",
                v[8],
                rate * 8192.0 / 3600.0 / 1e6,
                left / rate
            );
        }
        let reasons = c
            .query(
                &format!(
                    "SELECT k, sum(v::bigint)::bigint FROM {}, jsonb_each_text(kept_reasons) AS e(k, v) \
                     WHERE kept_reasons IS NOT NULL GROUP BY k ORDER BY k",
                    t.aux("chunk")
                ),
                &[],
            )
            .await?;
        if !reasons.is_empty() {
            let list: Vec<String> = reasons
                .iter()
                .map(|r| format!("{} {}", r.get::<_, String>(0), r.get::<_, i64>(1)))
                .collect();
            let _ = writeln!(out, "  kept because: {}", list.join(", "));
        }
    }

    for (pass, done, total, k) in super::fill_via::passes(c, t).await? {
        let _ = writeln!(
            out,
            "{pass}: {done} of {total} chunks; saved vias {}, filled {}, same {}, other {}, \
             missing {}, newer {}, no own row {}",
            k.rows, k.filled, k.same, k.other, k.missing, k.newer, k.no_own_row
        );
    }

    if exists(c, &t.aux("log")).await? {
        let n: i64 = c
            .query_one(&format!("SELECT count(*) FROM {}", t.aux("log")), &[])
            .await?
            .get(0);
        let _ = writeln!(out, "change log: {n} rows waiting for the catch-up");
    }
    if exists(c, &t.aux("archive")).await? {
        let r = c
            .query_one(
                &format!(
                    "SELECT count(*), coalesce(sum(rows), 0)::bigint, coalesce(sum(bytes), 0)::bigint FROM {}",
                    t.aux("archive")
                ),
                &[],
            )
            .await?;
        let (n, rows, bytes): (i64, i64, i64) = (r.get(0), r.get(1), r.get(2));
        #[allow(clippy::cast_precision_loss)]
        let gb = bytes as f64 / 1e9;
        let _ = writeln!(out, "archive: {n} closed segments, {rows} rows, {gb:.1} GB");
    }
    for name in [t.new_name(), t.table.clone(), t.old_name()] {
        if exists(c, &t.q(&name)).await? {
            let size: String = c
                .query_one(
                    "SELECT pg_size_pretty(pg_total_relation_size(to_regclass($1)))",
                    &[&t.q(&name)],
                )
                .await?
                .get(0);
            let _ = writeln!(out, "{name}: {size} in Postgres");
        }
    }
    Ok(out)
}
