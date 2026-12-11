//! Rewrites a big AppView table into another tablespace while wintermute
//! keeps writing to it (INF-137, INF-113).
//!
//! For `record` it drops the exact duplicates of likes, reposts, follows
//! and blocks that their own tables already hold, saving a dropped row's
//! `via` into `record_rw_via` and the row itself into a zstd CSV archive.
//! Any other table keyed by one text column can be moved as it is
//! (`--mode keep-all`). See `rsky_wintermute::rewrite` for how it works and
//! why it doesn't lose writes.
//!
//! The run, one stage at a time (each can be stopped and run again):
//!
//! ```text
//! rewrite_table dry-run                              # read-only sample counts
//! rewrite_table prepare --tablespace appview_32k     # triggers, new table, helpers
//! rewrite_table copy --archive-dir /data/archive     # 1–3 days
//! rewrite_table build-indexes
//! rewrite_table freeze
//! rewrite_table catch-up
//! rewrite_table verify --sample-ranges 20
//! rewrite_table swap                                 # seconds under lock
//! rewrite_table verify --sample-ranges 20            # during the safety window
//! rewrite_table swap-back                            # if anything is wrong
//! rewrite_table fill-via --kinds follow,repost       # saved vias into the own tables
//! rewrite_table drop-old --confirm                   # after the window, with the go-ahead
//! rewrite_table fill-via --check --kinds like,repost,follow
//! rewrite_table cleanup --drop-via
//! ```
//!
//! `like` is moved as it is after `record`'s `drop-old`, writing the vias
//! `record` saved as it copies (the same rule as `fill-via`):
//!
//! ```text
//! rewrite_table --table like dry-run --mode keep-all --via-from record --fillfactor 90
//! rewrite_table --table like prepare --mode keep-all --via-from record \
//!     --tablespace appview_32k --fillfactor 90
//! rewrite_table --table like copy                    # then the stages as above
//! rewrite_table fill-via --check --kinds like,repost,follow   # record's run
//! ```
//!
//! `status` shows where it stands. Run it with the service's environment
//! (`DATABASE_URL` with `search_path=bsky`) as a role that can create
//! tables and triggers there and own the new table (the `postgres` role).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use clap::{Parser, Subcommand};
use color_eyre::Result;
use color_eyre::eyre::bail;
use rsky_wintermute::rewrite::{
    self, ArchiveOpts, CopyOpts, DryRunOpts, FillViaOpts, FreezeOpts, Mode, MoveDryRunOpts,
    PrepareOpts, Target, VerifyOpts, connect,
};
use tracing::{info, warn};

#[derive(Debug, Parser)]
#[command(name = "rewrite_table")]
#[command(about = "Rewrites a big table into another tablespace while it stays in use.")]
struct Args {
    #[arg(long, env = "DATABASE_URL")]
    database_url: String,

    /// The table, in the connection's current schema.
    #[arg(long, default_value = "record")]
    table: String,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Counts on a sample what the rules would drop and keep; for a move as
    /// it is, what it would read and write. Writes nothing.
    DryRun {
        /// `drop-duplicates` (record) or `keep-all`.
        #[arg(long, default_value = "drop-duplicates")]
        mode: String,
        /// keep-all: the run whose saved vias the move would write (record).
        #[arg(long)]
        via_from: Option<String>,
        /// keep-all: the new table's fill factor (default: the source's).
        #[arg(long)]
        fillfactor: Option<u8>,
        #[arg(long, default_value_t = 4)]
        workers: usize,
        #[arg(long, default_value_t = 16_384)]
        chunk_pages: i64,
        /// Read one chunk in this many (100 = a 1% sample).
        #[arg(long, default_value_t = 100)]
        every: i64,
        #[arg(long, default_value_t = 3)]
        zstd_level: i32,
    },
    /// Creates the new table, the helper tables and the change-log triggers.
    Prepare {
        /// `drop-duplicates` (record) or `keep-all`.
        #[arg(long, default_value = "drop-duplicates")]
        mode: String,
        #[arg(long)]
        tablespace: String,
        #[arg(long, default_value_t = 16_384)]
        chunk_pages: i64,
        /// `did:plc` characters to split key ranges on (2 = 1,025 ranges).
        #[arg(long, default_value_t = 2)]
        slice_chars: u32,
        /// Fill factor for the new table instead of the source's.
        #[arg(long)]
        fillfactor: Option<u8>,
        #[arg(long, default_value_t = 30)]
        lock_attempts: u32,
        /// keep-all of like, repost or follow: write the vias this run saved
        /// (record) into the rows that may take them, as the copy goes.
        #[arg(long)]
        via_from: Option<String>,
    },
    /// Copies the chunks not done yet.
    Copy {
        #[arg(long, default_value_t = 4)]
        workers: usize,
        /// Where the archive of dropped rows is written (required for record).
        #[arg(long)]
        archive_dir: Option<PathBuf>,
        #[arg(long, default_value_t = 1024)]
        segment_mb: u64,
        /// Pause while more than this waits in the archive directory.
        #[arg(long, default_value_t = 100)]
        max_pending_gb: u64,
        #[arg(long, default_value_t = 3)]
        zstd_level: i32,
        /// Stop after the chunks in progress once this file exists.
        #[arg(long)]
        stop_file: Option<PathBuf>,
        /// Copy at most this many chunks in this run.
        #[arg(long)]
        max_chunks: Option<usize>,
    },
    /// Builds the source's indexes on the new table.
    BuildIndexes {
        #[arg(long)]
        maintenance_work_mem: Option<String>,
    },
    /// VACUUM (FREEZE, ANALYZE) of the new table.
    Freeze {
        #[arg(long)]
        cost_limit: Option<i32>,
        #[arg(long)]
        cost_delay_ms: Option<f64>,
    },
    /// Applies the change log to the new table.
    CatchUp,
    /// Compares the rewritten table with the original.
    Verify {
        #[arg(long, default_value_t = 4)]
        workers: usize,
        /// Only this many key ranges, picked at random.
        #[arg(long)]
        sample_ranges: Option<i64>,
    },
    /// Swaps the tables in a few seconds under lock.
    Swap {
        #[arg(long, default_value_t = 30)]
        lock_attempts: u32,
    },
    /// Puts the original table back.
    SwapBack {
        #[arg(long, default_value_t = 30)]
        lock_attempts: u32,
    },
    /// After the swap: writes the saved vias into the own rows that lack
    /// them (rows indexed before the run's `prepare` only; nothing is
    /// overwritten). With --check, counts instead and writes nothing.
    FillVia {
        /// like, repost, follow (comma-separated).
        #[arg(long, value_delimiter = ',', required = true)]
        kinds: Vec<String>,
        /// Count only; write nothing.
        #[arg(long)]
        check: bool,
        /// Only one chunk in this many (a sample; its own pass).
        #[arg(long, default_value_t = 1)]
        every: i64,
        #[arg(long, default_value_t = 4)]
        workers: usize,
        /// Pages of the via table per chunk, when a pass starts.
        #[arg(long, default_value_t = 1024)]
        chunk_pages: i64,
        /// Stop after the chunks in progress once this file exists.
        #[arg(long)]
        stop_file: Option<PathBuf>,
        /// Do at most this many chunks in this run.
        #[arg(long)]
        max_chunks: Option<usize>,
        /// Start the pass over.
        #[arg(long)]
        restart: bool,
    },
    /// Drops the original table after the safety window. Can't be undone.
    DropOld {
        #[arg(long)]
        confirm: bool,
        #[arg(long, default_value_t = 14)]
        window_days: i32,
        #[arg(long, default_value_t = 30)]
        lock_attempts: u32,
    },
    /// Removes the new table, the triggers and the helper tables (before the
    /// swap, or after a swap back).
    Abort {
        #[arg(long)]
        confirm: bool,
        #[arg(long, default_value_t = 30)]
        lock_attempts: u32,
    },
    /// After drop-old: removes the remaining helper tables.
    Cleanup {
        /// Also drop the via table (only after a complete
        /// `fill-via --check --kinds like,repost,follow` found nothing missing).
        #[arg(long)]
        drop_via: bool,
    },
    /// Shows where the run stands.
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    color_eyre::install()?;
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();
    let url = args.database_url.as_str();
    let c = connect(url).await?;
    let t = Target::resolve(&c, &args.table).await?;
    info!("table {}", t.source());

    match args.command {
        Command::DryRun {
            mode,
            via_from,
            fillfactor,
            workers,
            chunk_pages,
            every,
            zstd_level,
        } => match Mode::parse(&mode) {
            Some(Mode::DropDuplicates) => {
                if via_from.is_some() || fillfactor.is_some() {
                    bail!("--via-from and --fillfactor are for --mode keep-all");
                }
                let o = DryRunOpts {
                    workers,
                    chunk_pages,
                    every,
                    level: zstd_level,
                };
                print_dry_run(&rewrite::dry_run(url, &t, &o).await?);
            }
            Some(Mode::KeepAll) => {
                let o = MoveDryRunOpts {
                    workers,
                    chunk_pages,
                    every,
                    fillfactor,
                    via_from,
                };
                print_move_dry_run(&rewrite::dry_run_move(url, &t, &o).await?);
            }
            None => bail!("--mode is drop-duplicates or keep-all"),
        },
        Command::Prepare {
            mode,
            tablespace,
            chunk_pages,
            slice_chars,
            fillfactor,
            lock_attempts,
            via_from,
        } => {
            let Some(mode) = Mode::parse(&mode) else {
                bail!("--mode is drop-duplicates or keep-all");
            };
            let o = PrepareOpts {
                mode,
                tablespace,
                chunk_pages,
                slice_chars,
                fillfactor,
                lock_attempts,
                via_from,
            };
            rewrite::prepare(url, &t, &o).await?;
        }
        Command::Copy {
            workers,
            archive_dir,
            segment_mb,
            max_pending_gb,
            zstd_level,
            stop_file,
            max_chunks,
        } => {
            let archive = archive_dir.map(|dir| ArchiveOpts {
                dir,
                segment_bytes: segment_mb << 20,
                max_pending_bytes: max_pending_gb << 30,
                level: zstd_level,
            });
            let stop = Arc::new(AtomicBool::new(false));
            let on_signal = Arc::clone(&stop);
            tokio::spawn(async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    warn!("copy: stopping after the chunks in progress");
                    on_signal.store(true, Ordering::SeqCst);
                }
            });
            let o = CopyOpts {
                workers,
                archive,
                stop_file,
                max_chunks,
            };
            let r = rewrite::copy(url, &t, &o, stop).await?;
            println!(
                "chunks {} rows {} kept {} dropped {} via {}; {}",
                r.chunks,
                r.rows,
                r.kept,
                r.dropped,
                r.via,
                if r.finished {
                    "every chunk is done"
                } else {
                    "chunks left: run copy again"
                }
            );
        }
        Command::BuildIndexes {
            maintenance_work_mem,
        } => {
            rewrite::build_indexes(url, &t, maintenance_work_mem.as_deref()).await?;
        }
        Command::Freeze {
            cost_limit,
            cost_delay_ms,
        } => {
            rewrite::freeze(
                url,
                &t,
                &FreezeOpts {
                    cost_limit,
                    cost_delay_ms,
                },
            )
            .await?;
        }
        Command::CatchUp => {
            let n = rewrite::catch_up(url, &t).await?;
            println!("applied {n} logged changes");
        }
        Command::Verify {
            workers,
            sample_ranges,
        } => {
            let r = rewrite::verify(
                url,
                &t,
                &VerifyOpts {
                    workers,
                    sample_ranges,
                },
            )
            .await?;
            println!(
                "key ranges {}: original {} rows, rewritten {} rows, dropped correctly {} (with via saved {}), problems {}",
                r.ranges,
                r.original_rows,
                r.rewritten_rows,
                r.dropped,
                r.dropped_with_via,
                r.problem_count
            );
            for p in &r.problems {
                println!("  {p}");
            }
            if !r.ok() {
                bail!("verify found {} problems", r.problem_count);
            }
        }
        Command::Swap { lock_attempts } => rewrite::swap(url, &t, lock_attempts).await?,
        Command::SwapBack { lock_attempts } => rewrite::swap_back(url, &t, lock_attempts).await?,
        Command::FillVia {
            kinds,
            check,
            every,
            workers,
            chunk_pages,
            stop_file,
            max_chunks,
            restart,
        } => {
            let stop = Arc::new(AtomicBool::new(false));
            let on_signal = Arc::clone(&stop);
            tokio::spawn(async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    warn!("fill-via: stopping after the chunks in progress");
                    on_signal.store(true, Ordering::SeqCst);
                }
            });
            let o = FillViaOpts {
                kinds: rewrite::parse_kinds(&kinds)?,
                check,
                every,
                workers,
                chunk_pages,
                stop_file,
                max_chunks,
                restart,
            };
            let r = rewrite::fill_via(url, &t, &o, stop).await?;
            let k = r.totals;
            println!(
                "{}: {} chunks in this run, {} left; saved vias {}, filled {}, same {}, other {}, \
                 missing {}, newer {}, no own row {}",
                r.pass,
                r.chunks,
                r.left,
                k.rows,
                k.filled,
                k.same,
                k.other,
                k.missing,
                k.newer,
                k.no_own_row
            );
        }
        Command::DropOld {
            confirm,
            window_days,
            lock_attempts,
        } => {
            if !confirm {
                bail!("dropping {} can't be undone: pass --confirm", t.old_name());
            }
            rewrite::drop_old(url, &t, window_days, lock_attempts).await?;
        }
        Command::Abort {
            confirm,
            lock_attempts,
        } => {
            if !confirm {
                bail!(
                    "abort drops {} and the helper tables: pass --confirm",
                    t.new_name()
                );
            }
            rewrite::abort(url, &t, lock_attempts).await?;
        }
        Command::Cleanup { drop_via } => rewrite::cleanup(url, &t, drop_via).await?,
        Command::Status => print!("{}", rewrite::status(&c, &t).await?),
    }
    Ok(())
}

fn print_dry_run(r: &rewrite::DryRunReport) {
    let scale = r.scale();
    #[allow(clippy::cast_precision_loss)]
    let est = |n: u64| n as f64 * scale;
    println!(
        "sample: {} chunks, {} of {} pages (scale x{scale:.1}), {} rows, {} of other collections",
        r.chunks, r.pages_read, r.pages_total, r.rows, r.other_rows
    );
    println!("type\trows\tdropped\tdropped with via\tkept, by reason");
    for (kind, k) in &r.kinds {
        let kept: Vec<String> = k
            .kept
            .iter()
            .map(|(reason, n)| format!("{reason} {n}"))
            .collect();
        println!(
            "{kind}\t{}\t{}\t{}\t{}",
            k.rows,
            k.dropped,
            k.dropped_with_via,
            kept.join(", ")
        );
    }
    let dropped: u64 = r.kinds.values().map(|k| k.dropped).sum();
    let via: u64 = r.kinds.values().map(|k| k.dropped_with_via).sum();
    println!(
        "whole table, estimated: {:.2}B rows, {:.2}B dropped ({:.2}B with via), {:.2}B kept",
        est(r.rows) / 1e9,
        est(dropped) / 1e9,
        est(via) / 1e9,
        est(r.rows - dropped) / 1e9
    );
    println!(
        "values: {:.2} TB kept, {:.2} TB dropped; archive {:.2} TB as CSV, {:.2} TB compressed",
        est(r.bytes_kept) / 1e12,
        est(r.bytes_dropped) / 1e12,
        est(r.csv_bytes) / 1e12,
        est(r.zstd_bytes) / 1e12
    );
    #[allow(clippy::cast_precision_loss)]
    let per_second = |n: u64, s: f64| if s > 0.0 { n as f64 / s } else { 0.0 };
    println!(
        "own-table lookups: {} in {:.1} s summed over the workers ({:.0} per second per worker); \
         reading the chunks {:.1} s",
        r.lookups,
        r.lookup_seconds,
        per_second(r.lookups, r.lookup_seconds),
        r.read_seconds
    );
    println!(
        "{} workers, {:.1} s wall clock ({:.0} lookups per second together); \
         whole table at this pace: {:.2}B lookups, {:.1} days",
        r.workers,
        r.wall_seconds,
        per_second(r.lookups, r.wall_seconds),
        est(r.lookups) / 1e9,
        r.wall_seconds * scale / 86_400.0
    );
}

fn print_move_dry_run(r: &rewrite::MoveDryRunReport) {
    let scale = r.scale();
    #[allow(clippy::cast_precision_loss)]
    let est = |n: u64| n as f64 * scale;
    println!(
        "sample: {} chunks, {} of {} pages (scale x{scale:.1}), {} rows",
        r.chunks, r.pages_read, r.pages_total, r.rows
    );
    #[allow(clippy::cast_precision_loss)]
    let heap_now = r.pages_total as f64 * 8192.0;
    println!(
        "heap now {:.2} TB; new heap at fill factor {}, estimated: {:.2} TB as the rows are, {:.2} TB with the vias",
        heap_now / 1e12,
        r.fillfactor,
        r.heap_bytes(false) * scale / 1e12,
        r.heap_bytes(true) * scale / 1e12
    );
    if let Some((from, cutoff)) = &r.via {
        println!("vias {from} saved, for rows indexed before {cutoff}:");
        println!("month\tmay take one\thave one");
        for (month, m) in &r.months {
            println!("{month}\t{}\t{}", m.eligible, m.filled);
        }
        println!(
            "whole table, estimated: {:.2}B rows may take a via, {:.1}M would get one ({:.2} GB more)",
            est(r.eligible()) / 1e9,
            est(r.filled()) / 1e6,
            est(r.via_bytes) / 1e9
        );
    }
    println!(
        "reading the chunks {:.1} s, again with the via lookups {:.1} s (summed over the workers)",
        r.read_seconds, r.lookup_seconds
    );
    println!(
        "{} workers, {:.1} s wall clock; whole table at this pace: {:.1} hours of reading",
        r.workers,
        r.wall_seconds,
        r.wall_seconds * scale / 3600.0
    );
}
