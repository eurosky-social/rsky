//! Writes the own-table rows of likes, reposts, follows and blocks that
//! `record` holds without one (INF-153); see `repair::own_rows` for what is
//! written and what is left alone.
//!
//! Reads AT URIs from `--uris`, one per line. A CSV line counts by its first
//! field, so the list the find step wrote works as it is; lines that don't
//! start with `at://` are skipped. Works through them in batches of
//! `--batch-size`, each in one transaction, and prints one
//! `uri<TAB>kind<TAB>outcome<TAB>detail` line per URI on stdout, progress and
//! a summary on stderr.
//!
//! `--dry-run` does everything in transactions it rolls back. SIGINT or
//! SIGTERM stops after the batch in progress. A second run is safe, since
//! rows already written are `present`; `--skip` starts at a position a
//! progress line reported. `deferred` URIs (a reconcile held the author) can
//! simply be run again later.
//!
//! Run it with the service's environment (`DATABASE_URL`), and with
//! `--dry-run` first.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use clap::Parser;
use color_eyre::Result;
use color_eyre::eyre::{WrapErr, eyre};
use rsky_wintermute::repair::own_rows::{Done, fill_batch};

#[derive(Debug, Parser)]
#[command(name = "fill_own_rows")]
#[command(
    about = "Write the own-table rows of likes, reposts, follows and blocks that record holds without one"
)]
struct Args {
    /// File of AT URIs, one per line (or CSV with the URI first).
    #[arg(long)]
    uris: PathBuf,

    /// URIs per transaction.
    #[arg(long, default_value = "200")]
    batch_size: usize,

    /// Pause between batches, in milliseconds.
    #[arg(long, default_value = "100")]
    pause_ms: u64,

    /// Start at this position in the list (0-based, after skipped lines).
    #[arg(long, default_value = "0")]
    skip: usize,

    /// Process at most this many URIs.
    #[arg(long)]
    limit: Option<usize>,

    /// Write a progress line every this many batches.
    #[arg(long, default_value = "50")]
    progress_every: usize,

    /// Do everything in transactions that are rolled back.
    #[arg(long)]
    dry_run: bool,

    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    database_url: String,
}

/// The AT URIs in `reader`: the first field of every line that starts
/// with `at://`, and how many lines were skipped.
fn read_uris(reader: impl BufRead) -> std::io::Result<(Vec<String>, usize)> {
    let mut uris = Vec::new();
    let mut skipped = 0;
    for line in reader.lines() {
        let line = line?;
        let field = line.split(',').next().unwrap_or("").trim();
        if field.starts_with("at://") {
            uris.push(field.to_owned());
        } else {
            skipped += 1;
        }
    }
    Ok((uris, skipped))
}

/// Counts by kind and outcome.
#[derive(Default)]
struct Tally(BTreeMap<(&'static str, &'static str), u64>);

impl Tally {
    fn add(&mut self, done: &Done) {
        let kind = done.kind.map_or("other", |k| k.name());
        *self.0.entry((kind, done.outcome.label())).or_insert(0) += 1;
    }

    fn by_outcome(&self) -> String {
        let mut totals: BTreeMap<&str, u64> = BTreeMap::new();
        for ((_, outcome), n) in &self.0 {
            *totals.entry(outcome).or_insert(0) += n;
        }
        totals
            .iter()
            .map(|(outcome, n)| format!("{outcome} {n}"))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn table(&self) -> String {
        self.0
            .iter()
            .map(|((kind, outcome), n)| format!("  {kind:<7} {outcome:<15} {n}"))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    color_eyre::install()?;
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();
    if args.batch_size == 0 || args.progress_every == 0 {
        return Err(eyre!(
            "--batch-size and --progress-every must be at least 1"
        ));
    }
    let file = std::fs::File::open(&args.uris)
        .wrap_err_with(|| format!("opening {}", args.uris.display()))?;
    let (uris, skipped_lines) = read_uris(BufReader::new(file))?;
    let end = args.limit.map_or(uris.len(), |limit| {
        args.skip.saturating_add(limit).min(uris.len())
    });
    let start = args.skip.min(end);
    eprintln!(
        "{} URIs in {} ({skipped_lines} other lines skipped); positions {start}..{end}{}",
        uris.len(),
        args.uris.display(),
        if args.dry_run {
            ", dry run: nothing is kept"
        } else {
            ""
        }
    );

    let stop = Arc::new(AtomicBool::new(false));
    {
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            eprintln!("stopping after the batch in progress");
            stop.store(true, Ordering::SeqCst);
        });
    }

    let pool = rsky_wintermute::config::create_pg_pool(
        &args.database_url,
        rsky_wintermute::config::pg_pool_config(2),
    )?;
    let client = pool.get().await?;
    let mut tally = Tally::default();
    let mut out = std::io::stdout().lock();
    let started = Instant::now();
    let mut position = start;
    let mut batches = 0usize;
    while position < end {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        let next = (position + args.batch_size).min(end);
        let done = match fill_batch(&client, &uris[position..next], args.dry_run).await {
            Ok(done) => done,
            Err(e) => {
                eprintln!(
                    "batch at position {position} failed, nothing of it kept: {e}\n\
                     so far: {}\nresume with --skip {position}",
                    tally.by_outcome()
                );
                return Err(e.into());
            }
        };
        for d in &done {
            writeln!(
                out,
                "{}\t{}\t{}\t{}",
                d.uri,
                d.kind.map_or("other", |k| k.name()),
                d.outcome.label(),
                d.outcome.detail()
            )?;
            tally.add(d);
        }
        out.flush()?;
        position = next;
        batches += 1;
        if batches % args.progress_every == 0 {
            eprintln!(
                "position {position} of {end}, {:.0} s: {}",
                started.elapsed().as_secs_f64(),
                tally.by_outcome()
            );
        }
        if position < end && args.pause_ms > 0 {
            tokio::time::sleep(Duration::from_millis(args.pause_ms)).await;
        }
    }

    eprintln!(
        "{} at position {position} of {end} after {:.0} s{}\n{}",
        if position < end { "stopped" } else { "done" },
        started.elapsed().as_secs_f64(),
        if position < end {
            format!("; resume with --skip {position}")
        } else {
            String::new()
        },
        tally.table()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::read_uris;

    #[test]
    fn reads_plain_lists_and_the_find_steps_csv() {
        let input = "uri,did,collection\n\
                     at://did:plc:a/app.bsky.feed.like/1,did:plc:a,app.bsky.feed.like\n\
                     \n\
                     at://did:plc:a/app.bsky.graph.follow/2\n  at://did:plc:b/app.bsky.graph.block/3  \n";
        let (uris, skipped) = read_uris(input.as_bytes()).unwrap();
        assert_eq!(
            uris,
            [
                "at://did:plc:a/app.bsky.feed.like/1",
                "at://did:plc:a/app.bsky.graph.follow/2",
                "at://did:plc:b/app.bsky.graph.block/3",
            ]
        );
        assert_eq!(skipped, 2);
    }
}
