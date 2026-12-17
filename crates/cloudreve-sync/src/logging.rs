use anyhow::{Context, Result};
use std::path::PathBuf;
use std::sync::OnceLock;

mod daily;
use tracing_subscriber::{
    EnvFilter,
    fmt,
    layer::SubscriberExt,
    util::SubscriberInitExt,
};

use crate::config::{ConfigManager, LogLevel};

/// Configuration for the logging system
pub struct LogConfig {
    /// Directory where log files will be stored
    pub log_dir: PathBuf,
    /// Prefix for log file names
    pub file_prefix: String,
    /// Number of days of log files to keep (one file per day)
    pub retention_days: usize,
    /// Whether to write logs to file
    pub log_to_file: bool,
    /// Log level filter string
    pub log_level: String,
}

impl Default for LogConfig {
    fn default() -> Self {
        let log_dir = crate::utils::app_dir::app_data_root()
            .unwrap_or_else(|_| PathBuf::from(".cloudreve"))
            .join("logs");

        Self {
            log_dir,
            file_prefix: "cloudreve-sync".to_string(),
            retention_days: 7,
            log_to_file: true,
            log_level: "info".to_string(),
        }
    }
}

impl LogConfig {
    /// Create LogConfig from ConfigManager settings
    pub fn from_config_manager() -> Self {
        if let Some(config_manager) = ConfigManager::try_get() {
            let config = config_manager.get_config();
            Self {
                log_dir: ConfigManager::get_log_dir(),
                file_prefix: "cloudreve-sync".to_string(),
                retention_days: config.log_retention_days,
                log_to_file: config.log_to_file,
                log_level: config.log_level.as_str().to_string(),
            }
        } else {
            Self::default()
        }
    }
}

/// Global flag for whether file logging is enabled
static FILE_LOGGING_ENABLED: OnceLock<std::sync::RwLock<bool>> = OnceLock::new();

/// Initialize the logging system with both file and stdout output
///
/// This sets up:
/// - File logging, one file per day, kept `retention_days` days (see `daily`)
/// - Stdout logging with colors
/// - Component-specific log targets (api, drive, events, sync)
/// - Configurable log levels via RUST_LOG environment variable
///
/// # Log Targets
/// - `api` - API requests and responses
/// - `api::health` - Health check endpoints
/// - `api::drives` - Drive management operations
/// - `api::sync` - Sync operations
/// - `api::sse` - Server-Sent Events
/// - `api::error` - API error responses
/// - `drive` - DriveManager operations
/// - `events` - Event broadcasting
/// - `main` - Application lifecycle
///
/// # Example
/// ```bash
/// # Set log level for all components
/// RUST_LOG=debug cargo run
///
/// # Set different levels for different components
/// RUST_LOG=api=debug,drive=info,events=trace cargo run
///
/// # Show only specific component
/// RUST_LOG=api::drives=debug cargo run
/// ```
pub fn init_logging(config: LogConfig) -> Result<LogGuard> {
    // RUST_LOG, when set, replaces the whole filter (dependency caps included).
    let rust_log_set = std::env::var_os("RUST_LOG").is_some();
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(filter_directives(&config.log_level)));

    // The file is what users send with a bug report: plain text, no color
    // escapes. A log folder that cannot be written to must not keep the app
    // from starting: the logs then go to stdout.
    let file_writer = if config.log_to_file {
        match daily::DailyWriter::new(
            config.log_dir.clone(),
            config.file_prefix.clone(),
            config.retention_days,
            || chrono::Utc::now().date_naive(),
        ) {
            Ok(writer) => Some(writer),
            Err(error) => {
                eprintln!("Cannot write logs to {}, using stdout: {error}", config.log_dir.display());
                None
            }
        }
    } else {
        None
    };
    let log_to_file = file_writer.is_some();
    FILE_LOGGING_ENABLED.get_or_init(|| std::sync::RwLock::new(log_to_file));

    let (file_layer, worker_guard) = if let Some(file_writer) = file_writer {
        let (non_blocking_file, worker_guard) = tracing_appender::non_blocking(file_writer);
        let layer = fmt::layer()
            .compact()
            .with_writer(non_blocking_file)
            .with_target(true)
            .with_thread_ids(true)
            .with_thread_names(true)
            .with_ansi(false);
        (Some(layer), worker_guard)
    } else {
        // A guard is still needed for `LogGuard`'s shape.
        let (non_blocking_sink, worker_guard) = tracing_appender::non_blocking(std::io::sink());
        drop(non_blocking_sink);
        (None, worker_guard)
    };

    // Nobody reads the stdout of a GUI app launched from the Dock or a
    // desktop entry: only a development build, or someone who asked for
    // logs on the terminal with RUST_LOG, gets them there.
    let stdout_layer = (cfg!(debug_assertions) || rust_log_set || !log_to_file).then(|| {
        fmt::layer()
            .compact()
            .with_target(true)
            .with_thread_ids(false)
            .with_line_number(true)
            .with_ansi(true)
    });

    // `try_init` also installs the `log` -> `tracing` bridge (the default
    // `tracing-log` feature of tracing-subscriber), so crates logging
    // through the `log` facade (fuser) reach these same layers.
    tracing_subscriber::registry()
        .with(env_filter)
        .with(file_layer)
        .with(stdout_layer)
        .try_init()
        .context("Failed to install the logging subscriber")?;

    tracing::info!(
        target: "main",
        log_dir = %config.log_dir.display(),
        retention_days = config.retention_days,
        log_to_file,
        log_level = %config.log_level,
        "Logging system initialized"
    );

    Ok(LogGuard {
        _worker_guard: worker_guard,
    })
}

/// The filter used when RUST_LOG is not set: the user's level for the app,
/// with the dependencies that log every request capped. `nfs3_server` logs
/// each NFS call at debug and each MOUNT call at info; `hyper`/`reqwest`
/// each connection; `globset` each compiled pattern; the Tauri runtime each
/// window event.
fn filter_directives(user_level: &str) -> String {
    format!(
        "{user_level},nfs3_server=warn,nfs3_server::mount_handlers=error,hyper_util=warn,hyper=warn,\
         reqwest=warn,globset=warn,tauri_runtime_wry=warn,fuser=warn"
    )
}

/// Update the log level setting (note: requires restart to take effect)
pub fn set_log_level(level: LogLevel) -> Result<()> {
    // The log level change is persisted to config but requires restart
    // because tracing-subscriber doesn't support runtime filter changes easily
    // when combined with multiple layers
    tracing::info!(target: "config", level = level.as_str(), "Log level setting updated (restart required)");
    Ok(())
}

/// Get the current file logging enabled state
pub fn is_file_logging_enabled() -> bool {
    FILE_LOGGING_ENABLED
        .get()
        .and_then(|lock| lock.read().ok())
        .map(|v| *v)
        .unwrap_or(true)
}

/// Guard that ensures logs are flushed before exit
/// This wraps the WorkerGuard from tracing_appender which MUST be kept alive
/// for the entire application lifetime to ensure file logging works properly
pub struct LogGuard {
    _worker_guard: tracing_appender::non_blocking::WorkerGuard,
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        tracing::info!(target: "main", "Flushing logs before shutdown");
        // WorkerGuard will be dropped here, flushing remaining logs
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    #[test]
    fn test_default_log_config() {
        let config = LogConfig::default();
        assert_eq!(config.file_prefix, "cloudreve-sync");
        assert_eq!(config.retention_days, 7);
        assert!(config.log_to_file);
        assert_eq!(config.log_level, "info");
    }

    #[derive(Clone)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl Buf {
        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
        }
    }

    /// What a subscriber built on `filter` lets through.
    fn emitted_under(filter: &str, emit: impl FnOnce()) -> String {
        let buf = Buf(Arc::new(Mutex::new(Vec::new())));
        let writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::new(filter))
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, emit);
        buf.text()
    }

    /// Even at debug, the per-request chatter of the NFS server and the HTTP
    /// stack stays out: a single Finder window listing a folder produced
    /// thousands of such lines and drowned everything the app itself said.
    #[test]
    fn dependency_chatter_is_kept_out_even_at_debug() {
        let out = emitted_under(&filter_directives("debug"), || {
            tracing::debug!(target: "nfs3_server::rpcwire", "nfs request");
            tracing::warn!(target: "nfs3_server::mount_handlers", "mount request");
            tracing::debug!(target: "hyper_util::client", "pooled connection");
            tracing::debug!(target: "reqwest::connect", "connecting");
            tracing::debug!(target: "drive::sync", "app debug line");
            tracing::warn!(target: "nfs3_server::rpcwire", "nfs warning");
        });
        assert!(out.contains("app debug line"), "{out}");
        assert!(out.contains("nfs warning"), "a dependency's warnings still get through: {out}");
        for noise in ["nfs request", "mount request", "pooled connection", "connecting"] {
            assert!(!out.contains(noise), "{noise:?} leaked: {out}");
        }
    }

    #[test]
    fn the_chosen_level_still_applies_to_the_app() {
        let out = emitted_under(&filter_directives("warn"), || {
            tracing::info!(target: "drive::sync", "routine");
            tracing::warn!(target: "drive::sync", "trouble");
        });
        assert!(!out.contains("routine") && out.contains("trouble"), "{out}");
    }
}
