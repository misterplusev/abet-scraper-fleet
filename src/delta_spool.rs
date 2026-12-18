//! Lossless local NDJSON delta spool (Space #3 archive feed).
//!
//! Why: the live broadcast bus (`broadcast(4096)` behind `/api/telemetry/stream`) drops frames whenever a
//! subscriber lags, and one Bovada / Altenar / deep-FanDuel cycle sends more than 4,096 deltas at once. An
//! archive fed from that bus can never be complete. This spool takes EVERY delta through an unbounded
//! channel to a dedicated writer thread that appends the exact stream-frame JSON line to a local file.
//!
//! Layout under `$ABET_DELTA_SPOOL_DIR`:
//!   - `open/<run_id>-<opened_ms>.jsonl`   the segment being written (one at a time)
//!   - `ready/<run_id>-<seq_min:020>-<seq_max:020>-<lines>.jsonl`   closed segments, immutable
//!
//! An uploader (Space #3 Python) reads `ready/`, persists, then deletes the files it persisted. Every line
//! carries `seq` (contiguous per process run, `1..=total_deltas_emitted`); `run_id` is in the file name,
//! so `(run_id, seq)` is unique across restarts and an archive can prove it has zero gaps.
//!
//! Disabled unless `ABET_DELTA_SPOOL_DIR` is set. If `ready/` grows past `ABET_DELTA_SPOOL_MAX_READY_MB`
//! (no uploader running), the oldest segments are deleted and counted in `evicted_*`: loss is reported,
//! never silent.

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;

#[derive(Default)]
pub struct SpoolStats {
    pub lines_written: AtomicU64,
    pub bytes_written: AtomicU64,
    pub lost_lines: AtomicU64,
    pub write_errors: AtomicU64,
    pub segments_closed: AtomicU64,
    pub last_seq_written: AtomicU64,
    pub ready_files: AtomicU64,
    pub ready_bytes: AtomicU64,
    pub evicted_files: AtomicU64,
    pub evicted_bytes: AtomicU64,
    pub recovered_files: AtomicU64,
}

pub struct SpoolLine {
    pub seq: u64,
    pub line: String,
}

#[derive(Clone)]
pub struct DeltaSpool {
    tx: Sender<Vec<SpoolLine>>,
    pub stats: Arc<SpoolStats>,
    pub dir: Arc<PathBuf>,
    pub run_id: u64,
    pub rotate_secs: u64,
    pub max_ready_bytes: u64,
}

struct OpenSegment {
    out: BufWriter<File>,
    path: PathBuf,
    opened: Instant,
    seq_min: u64,
    seq_max: u64,
    lines: u64,
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(default)
}

impl DeltaSpool {
    pub fn from_env() -> Option<Self> {
        let dir = std::env::var("ABET_DELTA_SPOOL_DIR").ok()?.trim().to_string();
        if dir.is_empty() {
            return None;
        }
        let rotate_secs = env_u64("ABET_DELTA_SPOOL_ROTATE_SEC", 60).clamp(5, 3600);
        let max_ready_mb = env_u64("ABET_DELTA_SPOOL_MAX_READY_MB", 4096).max(64);
        Some(Self::start(PathBuf::from(dir), rotate_secs, max_ready_mb * 1024 * 1024))
    }

    pub fn start(dir: PathBuf, rotate_secs: u64, max_ready_bytes: u64) -> Self {
        let run_id = Utc::now().timestamp_millis().max(0) as u64;
        let stats = Arc::new(SpoolStats::default());
        let _ = fs::create_dir_all(dir.join("open"));
        let _ = fs::create_dir_all(dir.join("ready"));
        recover_open_segments(&dir, &stats);
        let (tx, rx) = channel::<Vec<SpoolLine>>();
        let (d, st) = (dir.clone(), stats.clone());
        let spawned = std::thread::Builder::new()
            .name("delta-spool".to_string())
            .spawn(move || writer_loop(rx, d, st, run_id, rotate_secs, max_ready_bytes));
        if spawned.is_err() {
            stats.write_errors.fetch_add(1, Ordering::Relaxed);
        }
        Self { tx, stats, dir: Arc::new(dir), run_id, rotate_secs, max_ready_bytes }
    }

    /// Non-blocking hand-off; the writer thread owns all disk I/O.
    pub fn send(&self, batch: Vec<SpoolLine>) {
        if batch.is_empty() {
            return;
        }
        let n = batch.len() as u64;
        if self.tx.send(batch).is_err() {
            self.stats.lost_lines.fetch_add(n, Ordering::Relaxed);
        }
    }

    pub fn status_json(&self) -> serde_json::Value {
        let s = &self.stats;
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        serde_json::json!({
            "enabled": true,
            "dir": self.dir.display().to_string(),
            "run_id": self.run_id,
            "rotate_secs": self.rotate_secs,
            "max_ready_mb": self.max_ready_bytes / (1024 * 1024),
            "lines_written": g(&s.lines_written),
            "bytes_written": g(&s.bytes_written),
            "last_seq_written": g(&s.last_seq_written),
            "lost_lines": g(&s.lost_lines),
            "write_errors": g(&s.write_errors),
            "segments_closed": g(&s.segments_closed),
            "ready_files": g(&s.ready_files),
            "ready_bytes": g(&s.ready_bytes),
            "evicted_files": g(&s.evicted_files),
            "evicted_bytes": g(&s.evicted_bytes),
            "recovered_files": g(&s.recovered_files),
        })
    }
}

/// A previous process in the same container (supervisor restart) may have left an open segment.
/// Move it to `ready/` untouched so its lines are uploaded rather than lost.
fn recover_open_segments(dir: &Path, st: &SpoolStats) {
    let Ok(rd) = fs::read_dir(dir.join("open")) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        if p.extension().and_then(|x| x.to_str()) != Some("jsonl") {
            continue;
        }
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("x.jsonl").to_string();
        if fs::rename(&p, dir.join("ready").join(format!("recovered-{name}"))).is_ok() {
            st.recovered_files.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn open_segment(dir: &Path, run_id: u64) -> std::io::Result<OpenSegment> {
    let path = dir.join("open").join(format!("{run_id}-{}.jsonl", Utc::now().timestamp_millis()));
    let f = File::create(&path)?;
    Ok(OpenSegment {
        out: BufWriter::with_capacity(1 << 20, f),
        path,
        opened: Instant::now(),
        seq_min: u64::MAX,
        seq_max: 0,
        lines: 0,
    })
}

fn close_segment(dir: &Path, run_id: u64, mut seg: OpenSegment, st: &SpoolStats) {
    if seg.out.flush().is_err() {
        st.write_errors.fetch_add(1, Ordering::Relaxed);
    }
    drop(seg.out);
    if seg.lines == 0 {
        let _ = fs::remove_file(&seg.path);
        return;
    }
    let name = format!("{run_id}-{:020}-{:020}-{}.jsonl", seg.seq_min, seg.seq_max, seg.lines);
    if fs::rename(&seg.path, dir.join("ready").join(name)).is_err() {
        st.write_errors.fetch_add(1, Ordering::Relaxed);
    } else {
        st.segments_closed.fetch_add(1, Ordering::Relaxed);
    }
}

/// Recount `ready/` and evict oldest segments beyond the cap (reported in `evicted_*`).
fn enforce_ready_cap(dir: &Path, st: &SpoolStats, max_ready_bytes: u64) {
    let Ok(rd) = fs::read_dir(dir.join("ready")) else {
        return;
    };
    let mut files: Vec<(PathBuf, u64)> = rd
        .flatten()
        .filter_map(|e| e.metadata().ok().map(|m| (e.path(), m.len())))
        .collect();
    files.sort();
    let mut total: u64 = files.iter().map(|(_, l)| *l).sum();
    let mut idx = 0;
    while total > max_ready_bytes && idx < files.len() {
        let (p, len) = &files[idx];
        if fs::remove_file(p).is_ok() {
            total = total.saturating_sub(*len);
            st.evicted_files.fetch_add(1, Ordering::Relaxed);
            st.evicted_bytes.fetch_add(*len, Ordering::Relaxed);
        }
        idx += 1;
    }
    st.ready_files.store((files.len() - idx) as u64, Ordering::Relaxed);
    st.ready_bytes.store(total, Ordering::Relaxed);
}

fn writer_loop(
    rx: Receiver<Vec<SpoolLine>>,
    dir: PathBuf,
    st: Arc<SpoolStats>,
    run_id: u64,
    rotate_secs: u64,
    max_ready_bytes: u64,
) {
    let rotate = Duration::from_secs(rotate_secs);
    let mut cur: Option<OpenSegment> = None;
    let mut last_recount = Instant::now();
    loop {
        let msg = rx.recv_timeout(Duration::from_millis(500));
        let disconnected = matches!(msg, Err(RecvTimeoutError::Disconnected));
        if let Ok(batch) = msg {
            if cur.is_none() {
                match open_segment(&dir, run_id) {
                    Ok(s) => cur = Some(s),
                    Err(_) => {
                        st.write_errors.fetch_add(1, Ordering::Relaxed);
                        st.lost_lines.fetch_add(batch.len() as u64, Ordering::Relaxed);
                        continue;
                    }
                }
            }
            if let Some(seg) = cur.as_mut() {
                for l in batch {
                    let ok = seg.out.write_all(l.line.as_bytes()).is_ok() && seg.out.write_all(b"\n").is_ok();
                    if ok {
                        seg.lines += 1;
                        seg.seq_min = seg.seq_min.min(l.seq);
                        seg.seq_max = seg.seq_max.max(l.seq);
                        st.lines_written.fetch_add(1, Ordering::Relaxed);
                        st.bytes_written.fetch_add(l.line.len() as u64 + 1, Ordering::Relaxed);
                        st.last_seq_written.fetch_max(l.seq, Ordering::Relaxed);
                    } else {
                        st.write_errors.fetch_add(1, Ordering::Relaxed);
                        st.lost_lines.fetch_add(1, Ordering::Relaxed);
                    }
                }
                // Write-through per batch: `open/` on disk is always current, so a shutdown hook
                // can upload the open segment too (restart loss ~ seconds, not a rotation period).
                if seg.out.flush().is_err() {
                    st.write_errors.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let rotate_now = disconnected || cur.as_ref().map_or(false, |s| s.opened.elapsed() >= rotate || s.lines >= 250_000);
        if rotate_now {
            if let Some(seg) = cur.take() {
                close_segment(&dir, run_id, seg, &st);
            }
            enforce_ready_cap(&dir, &st, max_ready_bytes);
            last_recount = Instant::now();
        } else if last_recount.elapsed() >= Duration::from_secs(15) {
            // Keep ready_* fresh while the uploader deletes persisted segments.
            enforce_ready_cap(&dir, &st, max_ready_bytes);
            last_recount = Instant::now();
        }
        if disconnected {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spool_writes_every_line_and_names_ready_segment_by_seq_range() {
        let dir = std::env::temp_dir().join(format!("abet-spool-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sp = DeltaSpool::start(dir.clone(), 5, 64 * 1024 * 1024);
        sp.send(vec![
            SpoolLine { seq: 2, line: "{\"seq\":2}".to_string() },
            SpoolLine { seq: 1, line: "{\"seq\":1}".to_string() },
        ]);
        sp.send(vec![SpoolLine { seq: 3, line: "{\"seq\":3}".to_string() }]);
        let run_id = sp.run_id;
        let stats = sp.stats.clone();
        drop(sp); // disconnect -> writer closes the open segment
        let deadline = Instant::now() + Duration::from_secs(10);
        while stats.segments_closed.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(stats.lines_written.load(Ordering::Relaxed), 3);
        assert_eq!(stats.lost_lines.load(Ordering::Relaxed), 0);
        assert_eq!(stats.last_seq_written.load(Ordering::Relaxed), 3);
        let names: Vec<String> = fs::read_dir(dir.join("ready"))
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        let want = format!("{run_id}-{:020}-{:020}-3.jsonl", 1, 3);
        assert_eq!(names, vec![want.clone()]);
        let body = fs::read_to_string(dir.join("ready").join(want)).unwrap();
        assert_eq!(body.lines().count(), 3);
        let _ = fs::remove_dir_all(&dir);
    }
}
