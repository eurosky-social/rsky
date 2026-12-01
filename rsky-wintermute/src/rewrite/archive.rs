//! The archive of dropped rows: zstd-compressed CSV segments of about 1 GB.
//!
//! Each worker appends one zstd frame per chunk to its open segment,
//! `<prefix>-<run>-<seq>.csv.zst.part`, and syncs it before the chunk
//! commits; the chunk's row records the file and the end offset. `<run>` is
//! the start time of the copy run to the microsecond, so no two runs ever
//! write the same name and the uploader never overwrites a file. A segment
//! that reaches its size is closed: its checksum goes into the database,
//! then it is renamed to `<prefix>-<run>-<seq>.csv.zst`, which is the signal
//! for the uploader (`rclone move`) to take it. After a crash, a `.part`
//! file is cut back to the end of its last committed chunk, so the archive
//! holds every dropped row of every committed chunk exactly once.
//!
//! The CSV has the columns of `record` in table order and loads back with
//! `zstd -dc <file> | psql -c "COPY record (uri, cid, did, json,
//! \"indexedAt\", \"takedownRef\", tags, rev) FROM STDIN WITH (FORMAT csv)"`:
//! every value is quoted, and a SQL NULL is an empty, unquoted field.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use sha2::{Digest, Sha256};

pub const PART: &str = ".part";
pub const SUFFIX: &str = ".csv.zst";

/// Appends one CSV line: every value quoted, a `None` as an empty field.
pub fn csv_line(buf: &mut Vec<u8>, fields: &[Option<&str>]) {
    for (i, field) in fields.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        if let Some(value) = field {
            buf.push(b'"');
            for &b in value.as_bytes() {
                if b == b'"' {
                    buf.push(b'"');
                }
                buf.push(b);
            }
            buf.push(b'"');
        }
    }
    buf.push(b'\n');
}

/// The segment file name for a run and a sequence number.
#[must_use]
pub fn segment_name(prefix: &str, run: &str, seq: u64) -> String {
    format!("{prefix}-{run}-{seq:06}{SUFFIX}")
}

/// Whether a file name (with or without `.part`) is a segment of `prefix`.
#[must_use]
pub fn is_segment(prefix: &str, file: &str) -> bool {
    let base = file.strip_suffix(PART).unwrap_or(file);
    base.ends_with(SUFFIX) && base.starts_with(&format!("{prefix}-"))
}

/// Names (without `.part`) of this prefix's unfinished segments.
pub fn part_files(dir: &Path, prefix: &str) -> io::Result<Vec<String>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let base = name.to_str().and_then(|n| n.strip_suffix(PART));
        if let Some(base) = base.filter(|b| is_segment(prefix, b)) {
            out.push(base.to_owned());
        }
    }
    out.sort();
    Ok(out)
}

/// Bytes in finished segments still waiting in `dir` for the uploader.
pub fn pending_bytes(dir: &Path, prefix: &str) -> io::Result<u64> {
    let mut total = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if name
            .to_str()
            .is_some_and(|n| n.ends_with(SUFFIX) && is_segment(prefix, n))
        {
            total += entry.metadata()?.len();
        }
    }
    Ok(total)
}

fn part_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}{PART}"))
}

/// Cuts an unfinished segment back to `len` bytes. Fails if it is shorter:
/// then frames of committed chunks are missing.
pub fn truncate_part(dir: &Path, name: &str, len: u64) -> io::Result<()> {
    let file = OpenOptions::new().write(true).open(part_path(dir, name))?;
    let have = file.metadata()?.len();
    if have < len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{name}.part has {have} bytes, but its committed chunks end at {len}"),
        ));
    }
    file.set_len(len)?;
    file.sync_all()
}

pub fn remove_part(dir: &Path, name: &str) -> io::Result<()> {
    fs::remove_file(part_path(dir, name))
}

/// Size and SHA-256 (hex) of an unfinished segment.
pub fn checksum_part(dir: &Path, name: &str) -> io::Result<(u64, String)> {
    let mut file = File::open(part_path(dir, name))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0_u8; 1 << 20];
    let mut len = 0_u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        len += n as u64;
    }
    let hex = hasher
        .finalize()
        .iter()
        .fold(String::with_capacity(64), |mut s, b| {
            use std::fmt::Write as _;
            let _ = write!(s, "{b:02x}");
            s
        });
    Ok((len, hex))
}

/// Renames a closed segment to its final name, which hands it to the uploader.
pub fn publish(dir: &Path, name: &str) -> io::Result<()> {
    fs::rename(part_path(dir, name), dir.join(name))?;
    File::open(dir)?.sync_all()
}

/// One worker's open segment.
pub struct Writer {
    dir: PathBuf,
    prefix: String,
    run: String,
    segment_bytes: u64,
    level: i32,
    seq: Arc<AtomicU64>,
    open: Option<(String, File, u64)>,
}

impl Writer {
    /// `seq` is shared by the run's workers and holds the last number handed out.
    #[must_use]
    pub const fn new(
        dir: PathBuf,
        prefix: String,
        run: String,
        segment_bytes: u64,
        level: i32,
        seq: Arc<AtomicU64>,
    ) -> Self {
        Self {
            dir,
            prefix,
            run,
            segment_bytes,
            level,
            seq,
            open: None,
        }
    }

    /// Compresses `csv` into one frame, appends it and syncs. Returns the
    /// segment name and its length before and after the frame.
    pub fn append(&mut self, csv: &[u8]) -> io::Result<(String, u64, u64)> {
        if self.open.is_none() {
            let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
            let name = segment_name(&self.prefix, &self.run, seq);
            let file = OpenOptions::new()
                .create_new(true)
                .append(true)
                .open(part_path(&self.dir, &name))?;
            self.open = Some((name, file, 0));
        }
        let frame = zstd::bulk::compress(csv, self.level)?;
        let Some((name, file, len)) = self.open.as_mut() else {
            return Err(io::Error::other("no open segment"));
        };
        let before = *len;
        file.write_all(&frame)?;
        file.sync_data()?;
        *len += frame.len() as u64;
        Ok((name.clone(), before, *len))
    }

    /// The open segment's name if it has reached its size, closing it.
    pub fn take_full(&mut self) -> Option<String> {
        if self
            .open
            .as_ref()
            .is_some_and(|(_, _, len)| *len >= self.segment_bytes)
        {
            return self.open.take().map(|(name, _, _)| name);
        }
        None
    }

    /// Closes the open segment, if any, and returns its name.
    pub fn take(&mut self) -> Option<String> {
        self.open.take().map(|(name, _, _)| name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csv_quotes_every_value_and_leaves_nulls_empty() {
        let mut buf = Vec::new();
        csv_line(
            &mut buf,
            &[
                Some("a"),
                None,
                Some(""),
                Some(r#"{"k":"v,\"w\""}"#),
                Some("x\ny"),
            ],
        );
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "\"a\",,\"\",\"{\"\"k\"\":\"\"v,\\\"\"w\\\"\"\"\"}\",\"x\ny\"\n"
        );
    }

    #[test]
    fn segments_append_frames_that_decompress_as_one_stream() {
        let dir = tempfile::tempdir().unwrap();
        let seq = Arc::new(AtomicU64::new(0));
        let mut writer = Writer::new(
            dir.path().to_owned(),
            "record-dropped".to_owned(),
            "run1".to_owned(),
            10,
            3,
            seq,
        );
        let (name, start, first_end) = writer.append(b"one\n").unwrap();
        assert_eq!(
            (name.as_str(), start),
            ("record-dropped-run1-000001.csv.zst", 0)
        );
        let (_, second_start, end) = writer.append(b"two\n").unwrap();
        assert_eq!(second_start, first_end);
        assert_eq!(
            writer.take_full().as_deref(),
            Some("record-dropped-run1-000001.csv.zst")
        );
        assert_eq!(
            part_files(dir.path(), "record-dropped").unwrap(),
            vec![name.clone()]
        );
        assert!(
            truncate_part(dir.path(), &name, end + 1).is_err(),
            "never pads a short file"
        );
        let (len, sha) = checksum_part(dir.path(), &name).unwrap();
        assert_eq!((len, sha.len()), (end, 64));
        publish(dir.path(), &name).unwrap();
        let data = zstd::decode_all(File::open(dir.path().join(&name)).unwrap()).unwrap();
        assert_eq!(data, b"one\ntwo\n");
        assert_eq!(pending_bytes(dir.path(), "record-dropped").unwrap(), end);
        let (next, _, _) = writer.append(b"x\n").unwrap();
        assert_eq!(next, "record-dropped-run1-000002.csv.zst");
        assert_eq!(pending_bytes(dir.path(), "other").unwrap(), 0);
        assert!(is_segment(
            "record-dropped",
            "record-dropped-run1-000002.csv.zst.part"
        ));
        assert!(!is_segment("record-dropped", "record-dropped-manifest.tsv"));
    }
}
