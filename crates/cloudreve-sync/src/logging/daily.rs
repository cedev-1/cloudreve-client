//! One log file per UTC day, `{prefix}.YYYY-MM-DD.log` (the names the
//! previous `tracing_appender` rotation used, so its files are picked up).
//!
//! Every limit is measured on disk, not counted in memory, so it holds
//! across restarts: an app restarting in a loop does not start a fresh
//! budget each time.
//!
//! - A day's file stops growing at `daily_cap`: a loop logging the same
//!   failure over and over must not fill the disk. The rest of the day is
//!   dropped, after one line saying so.
//! - Files older than the retention are removed.
//! - The whole folder stays under `directory_cap`, oldest days first,
//!   whatever the retention.
//!
//! Only files with this exact name pattern are ever removed.
use chrono::NaiveDate;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Upper bound on one day's log file.
pub(super) const DAILY_CAP_BYTES: u64 = 64 * 1024 * 1024;

/// Upper bound on the whole log folder.
pub(super) const DIRECTORY_CAP_BYTES: u64 = 256 * 1024 * 1024;

const CAP_NOTICE: &[u8] = b"--- daily log size limit reached, dropping further lines until tomorrow ---\n";

struct Today {
    date: NaiveDate,
    file: File,
    len: u64,
    announced: bool,
}

pub(super) struct DailyWriter<C> {
    dir: PathBuf,
    prefix: String,
    retention_days: u64,
    daily_cap: u64,
    directory_cap: u64,
    today: C,
    current: Option<Today>,
}

impl<C: Fn() -> NaiveDate> DailyWriter<C> {
    pub(super) fn new(dir: PathBuf, prefix: String, retention_days: usize, today: C) -> io::Result<Self> {
        Self::with_caps(dir, prefix, retention_days, today, DAILY_CAP_BYTES, DIRECTORY_CAP_BYTES)
    }

    fn with_caps(
        dir: PathBuf,
        prefix: String,
        retention_days: usize,
        today: C,
        daily_cap: u64,
        directory_cap: u64,
    ) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut writer = Self {
            dir,
            prefix,
            retention_days: retention_days.max(1) as u64,
            daily_cap,
            directory_cap,
            today,
            current: None,
        };
        // Open today's file now: a log folder that cannot be written to is
        // found at startup, not on the first line.
        writer.open((writer.today)())?;
        Ok(writer)
    }

    fn path_for(&self, date: NaiveDate) -> PathBuf {
        self.dir.join(format!("{}.{}.log", self.prefix, date.format("%Y-%m-%d")))
    }

    fn open(&mut self, date: NaiveDate) -> io::Result<()> {
        let file = OpenOptions::new().create(true).append(true).open(self.path_for(date))?;
        // The size already on disk: a restart keeps counting from there.
        let len = file.metadata()?.len();
        self.current = Some(Today { date, file, len, announced: false });
        self.prune(date);
        Ok(())
    }

    /// Removes the days past the retention, then the oldest days while the
    /// folder is over its cap. Today's file is never removed. Failures are
    /// ignored: a file that cannot be removed now is tried again tomorrow,
    /// and logging goes on.
    fn prune(&self, today: NaiveDate) {
        let Ok(mut days) = log_files(&self.dir, &self.prefix) else {
            return;
        };
        days.sort_by_key(|(date, _, _)| *date);
        let oldest_kept = today
            .checked_sub_days(chrono::Days::new(self.retention_days - 1))
            .unwrap_or(NaiveDate::MIN);
        let mut total: u64 = days.iter().map(|(_, _, len)| len).sum();
        for (date, path, len) in days {
            if date == today {
                continue;
            }
            if (date < oldest_kept || total > self.directory_cap) && remove(&path) {
                total = total.saturating_sub(len);
            }
        }
    }
}

/// The log files of `prefix` in `dir`: date, path, size.
fn log_files(dir: &Path, prefix: &str) -> io::Result<Vec<(NaiveDate, PathBuf, u64)>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)?.flatten() {
        let Some(date) = entry.file_name().to_str().and_then(|name| parse_name(name, prefix)) else {
            continue;
        };
        // Not followed: a symlink or a folder with a log's name is left alone.
        let Ok(meta) = fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if meta.is_file() {
            files.push((date, entry.path(), meta.len()));
        }
    }
    Ok(files)
}

fn parse_name(name: &str, prefix: &str) -> Option<NaiveDate> {
    let date = name.strip_prefix(prefix)?.strip_prefix('.')?.strip_suffix(".log")?;
    // `%Y` alone would also accept a sign or more digits.
    if date.len() != 10 {
        return None;
    }
    NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()
}

fn remove(path: &Path) -> bool {
    match fs::remove_file(path) {
        Ok(()) => true,
        Err(e) => e.kind() == io::ErrorKind::NotFound,
    }
}

impl<C: Fn() -> NaiveDate> Write for DailyWriter<C> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let date = (self.today)();
        if self.current.as_ref().is_none_or(|c| c.date != date) {
            self.current = None;
            self.open(date)?;
        }
        let cap = self.daily_cap;
        let current = self.current.as_mut().expect("opened above");
        if current.len >= cap {
            if !current.announced {
                current.announced = true;
                current.file.write_all(CAP_NOTICE)?;
                current.len += CAP_NOTICE.len() as u64;
            }
            // Report success: the logging pipeline must never fail over this.
            return Ok(buf.len());
        }
        current.file.write_all(buf)?;
        current.len += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.current {
            Some(current) => current.file.flush(),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    fn date(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    struct Clock(Arc<Mutex<NaiveDate>>);
    impl Clock {
        fn at(day: &str) -> Self {
            Self(Arc::new(Mutex::new(date(day))))
        }
        fn set(&self, day: &str) {
            *self.0.lock().unwrap() = date(day);
        }
        fn source(&self) -> impl Fn() -> NaiveDate + use<> {
            let now = self.0.clone();
            move || *now.lock().unwrap()
        }
    }

    fn writer(dir: &Path, clock: &Clock, retention: usize, daily: u64, total: u64) -> DailyWriter<impl Fn() -> NaiveDate> {
        DailyWriter::with_caps(dir.to_owned(), "test".into(), retention, clock.source(), daily, total).unwrap()
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> =
            fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        names.sort();
        names
    }

    fn read(dir: &Path, name: &str) -> String {
        fs::read_to_string(dir.join(name)).unwrap()
    }

    #[test]
    fn writes_one_file_per_day() {
        let dir = tempfile::tempdir().unwrap();
        let clock = Clock::at("2026-12-01");
        let mut w = writer(dir.path(), &clock, 7, 1000, 10_000);
        w.write_all(b"first\n").unwrap();
        clock.set("2026-12-02");
        w.write_all(b"second\n").unwrap();
        assert_eq!(names(dir.path()), ["test.2026-12-01.log", "test.2026-12-02.log"]);
        assert_eq!(read(dir.path(), "test.2026-12-02.log"), "second\n");
    }

    /// A runaway loop logging the same failure must not fill the disk: past
    /// the daily cap, lines are dropped (after one line saying so) until the
    /// next day's file starts.
    #[test]
    fn a_day_of_logs_stops_growing_past_its_cap() {
        let dir = tempfile::tempdir().unwrap();
        let clock = Clock::at("2026-12-01");
        let mut w = writer(dir.path(), &clock, 7, 1000, 10_000);
        let line = [b'x'; 99];
        for _ in 0..50 {
            w.write_all(&line).unwrap();
            w.write_all(b"\n").unwrap();
        }
        let first_day = read(dir.path(), "test.2026-12-01.log");
        assert!(first_day.len() < 1200, "wrote {} bytes on a 1000-byte cap", first_day.len());
        assert_eq!(first_day.matches("log size limit").count(), 1, "the cut is announced once");

        clock.set("2026-12-02");
        w.write_all(b"next day\n").unwrap();
        assert_eq!(read(dir.path(), "test.2026-12-02.log"), "next day\n");
    }

    /// The bug of the in-memory count: each restart started a fresh daily
    /// budget, so an app restarting in a loop grew the file without bound.
    #[test]
    fn a_restart_keeps_counting_from_the_size_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let clock = Clock::at("2026-12-01");
        for _ in 0..20 {
            let mut w = writer(dir.path(), &clock, 7, 1000, 10_000);
            w.write_all(&[b'x'; 300]).unwrap();
        }
        let len = read(dir.path(), "test.2026-12-01.log").len();
        // The cap, one line past it, and one notice per restart past it.
        assert!(len < 1300 + 20 * CAP_NOTICE.len(), "{len} bytes on a 1000-byte cap");
    }

    #[test]
    fn days_past_the_retention_are_removed() {
        let dir = tempfile::tempdir().unwrap();
        for day in ["2026-11-20", "2026-11-24", "2026-11-25", "2026-11-30"] {
            fs::write(dir.path().join(format!("test.{day}.log")), b"old\n").unwrap();
        }
        let clock = Clock::at("2026-12-01");
        // 7 days: today and the 6 before it, back to 2026-11-25.
        let mut w = writer(dir.path(), &clock, 7, 1000, 10_000);
        assert_eq!(names(dir.path()), ["test.2026-11-25.log", "test.2026-11-30.log", "test.2026-12-01.log"]);

        // Checked again when the day changes, without a restart.
        clock.set("2026-12-02");
        w.write_all(b"x").unwrap();
        assert_eq!(names(dir.path()), ["test.2026-11-30.log", "test.2026-12-01.log", "test.2026-12-02.log"]);
    }

    #[test]
    fn the_folder_stays_under_its_cap_oldest_days_first() {
        let dir = tempfile::tempdir().unwrap();
        for day in ["2026-11-28", "2026-11-29", "2026-11-30"] {
            fs::write(dir.path().join(format!("test.{day}.log")), [b'x'; 400]).unwrap();
        }
        let clock = Clock::at("2026-12-01");
        let mut w = writer(dir.path(), &clock, 30, 1000, 1000);
        assert_eq!(names(dir.path()), ["test.2026-11-29.log", "test.2026-11-30.log", "test.2026-12-01.log"]);

        w.write_all(&[b'y'; 900]).unwrap();
        clock.set("2026-12-02");
        w.write_all(b"z").unwrap();
        assert_eq!(names(dir.path()), ["test.2026-12-01.log", "test.2026-12-02.log"]);
    }

    #[test]
    fn other_files_are_never_removed() {
        let dir = tempfile::tempdir().unwrap();
        let keep = [
            "other.2020-01-01.log",
            "test.2020-01-01.log.bak",
            "test.2020-01-01.000001.log",
            "test.+2020-01-01.log",
            "notes.txt",
        ];
        for name in keep {
            fs::write(dir.path().join(name), b"keep").unwrap();
        }
        fs::create_dir(dir.path().join("test.2020-01-02.log")).unwrap();
        let clock = Clock::at("2026-12-01");
        writer(dir.path(), &clock, 1, 1000, 1);
        for name in keep {
            assert!(dir.path().join(name).exists(), "{name} was removed");
        }
        assert!(dir.path().join("test.2020-01-02.log").is_dir());
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_with_a_log_name_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("precious.txt");
        fs::write(&target, b"keep").unwrap();
        let link = dir.path().join("test.2020-01-01.log");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let clock = Clock::at("2026-12-01");
        writer(dir.path(), &clock, 1, 1000, 10_000);
        assert!(fs::symlink_metadata(&link).is_ok());
        assert_eq!(fs::read(&target).unwrap(), b"keep");
    }
}
