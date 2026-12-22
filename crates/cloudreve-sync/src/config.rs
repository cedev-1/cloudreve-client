use crate::utils::secure_fs::{Loaded, load_or_recover};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;
use std::sync::{OnceLock, RwLock};

/// Global config manager instance
static CONFIG_MANAGER: OnceLock<ConfigManager> = OnceLock::new();

/// Log level configuration
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Trace,
    Debug,
    #[default]
    Info,
    Warn,
    Error,
}

impl LogLevel {
    pub fn as_str(&self) -> &'static str {
        match self {
            LogLevel::Trace => "trace",
            LogLevel::Debug => "debug",
            LogLevel::Info => "info",
            LogLevel::Warn => "warn",
            LogLevel::Error => "error",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "trace" => LogLevel::Trace,
            "debug" => LogLevel::Debug,
            "info" => LogLevel::Info,
            "warn" => LogLevel::Warn,
            "error" => LogLevel::Error,
            _ => LogLevel::Info,
        }
    }
}

/// Application configuration stored as JSON
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    /// Whether to automatically start the application when the system boots
    pub auto_start: bool,
    /// Whether to show notifications when credentials expire
    pub notify_credential_expired: bool,
    /// Whether to show notifications when file conflicts occur
    pub notify_file_conflict: bool,
    /// Whether to show notifications when connection status changes
    pub notify_connection_status: bool,
    /// Whether to keep the popup window alive (hide instead of close) for faster launch
    pub fast_popup_launch: bool,
    /// Whether to write logs to file
    pub log_to_file: bool,
    /// Log level (trace, debug, info, warn, error)
    pub log_level: LogLevel,
    /// Number of days of log files to keep (one file per day)
    pub log_retention_days: usize,
    /// Language/locale setting (e.g., "en-US", "zh-CN"). None means use system default.
    pub language: Option<String>,
    /// Heartbeat interval in seconds for checking server connectivity (10-120)
    pub heartbeat_interval_secs: u64,
    /// Whether to automatically check for updates on startup
    pub check_updates_on_startup: bool,
    /// Whether to automatically download and install updates
    pub auto_install_updates: bool,
    /// Which one-time migrations of saved defaults this file has been
    /// through (see `migrate_defaults`). Field-level default: a file written
    /// before it existed reads as 0, not as `AppConfig::default()`'s value.
    #[serde(default)]
    pub defaults_version: u32,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            auto_start: true,
            notify_credential_expired: true,
            notify_file_conflict: true,
            notify_connection_status: true,
            fast_popup_launch: true,
            log_to_file: true,
            log_level: LogLevel::Info,
            log_retention_days: 7,
            language: None,
            heartbeat_interval_secs: 15,
            check_updates_on_startup: true,
            auto_install_updates: false,
            defaults_version: CURRENT_DEFAULTS_VERSION,
        }
    }
}

/// See `AppConfig::defaults_version`.
const CURRENT_DEFAULTS_VERSION: u32 = 1;

/// Brings a config written by an older version up to date. Returns whether
/// anything changed (the caller then saves it).
///
/// 1: versions up to 0.3.x defaulted `log_level` to debug, and every save
/// of any setting wrote that default into the file — so a stored "debug"
/// cannot be told apart from one the user picked. It is moved to info once:
/// debug logs every path touched (hundreds of MB a day on a busy drive),
/// and the few who chose it on purpose can pick it again in settings,
/// where it then sticks.
fn migrate_defaults(config: &mut AppConfig) -> bool {
    if config.defaults_version >= CURRENT_DEFAULTS_VERSION {
        return false;
    }
    if config.defaults_version < 1 && config.log_level == LogLevel::Debug {
        config.log_level = LogLevel::Info;
    }
    config.defaults_version = CURRENT_DEFAULTS_VERSION;
    true
}

/// Keys renamed since an older version, read under their new name.
///
/// `log_max_files` counted daily log files, so it already was a number of
/// days: it becomes `log_retention_days` unless the file has that key too
/// (the Nix modules can write the new key next to the old one the app saved).
fn rename_legacy_keys(value: &mut serde_json::Value) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    if let Some(old) = object.remove("log_max_files") {
        object.entry("log_retention_days").or_insert(old);
    }
}

/// Thread-safe configuration manager that persists settings to JSON
pub struct ConfigManager {
    config: RwLock<AppConfig>,
    config_path: PathBuf,
}

impl ConfigManager {
    /// Initialize the global config manager.
    /// This should be called once at application startup.
    pub fn init() -> Result<&'static ConfigManager> {
        let config_path = Self::get_config_path()?;
        let config = Self::load_from_path(&config_path)?;

        let manager = ConfigManager {
            config: RwLock::new(config),
            config_path,
        };

        Ok(CONFIG_MANAGER.get_or_init(|| manager))
    }

    /// Get the global config manager instance.
    /// Panics if `init()` has not been called.
    pub fn get() -> &'static ConfigManager {
        CONFIG_MANAGER
            .get()
            .expect("ConfigManager::init() must be called before ConfigManager::get()")
    }

    /// Try to get the global config manager instance.
    /// Returns None if `init()` has not been called.
    pub fn try_get() -> Option<&'static ConfigManager> {
        CONFIG_MANAGER.get()
    }

    /// Get the config file path (~/.cloudreve/config.json)
    fn get_config_path() -> Result<PathBuf> {
        Ok(crate::utils::app_dir::app_data_root()?.join("config.json"))
    }

    /// Load configuration from the specified path, using defaults for missing fields
    fn load_from_path(path: &PathBuf) -> Result<AppConfig> {
        let parse = |content: &str| -> Result<AppConfig> {
            // serde's #[serde(default)] handles missing fields automatically
            let mut value: serde_json::Value =
                serde_json::from_str(content).context("Failed to parse config file")?;
            rename_legacy_keys(&mut value);
            serde_json::from_value(value).context("Failed to parse config file")
        };
        // A damaged file must not take the app down with it: every window
        // reads the settings.
        let mut config = match load_or_recover(path, parse) {
            Loaded::Intact(config) | Loaded::Restored(config) => config,
            Loaded::Missing | Loaded::Lost => {
                tracing::info!(target: "config", path = %path.display(), "No usable config file, using defaults");
                return Ok(AppConfig::default());
            }
        };
        if migrate_defaults(&mut config) {
            tracing::info!(target: "config", log_level = config.log_level.as_str(), "Migrated saved defaults");
        }

        tracing::info!(target: "config", path = %path.display(), "Loaded configuration from file");

        Ok(config)
    }

    /// Save the current configuration to disk
    fn save(&self) -> Result<()> {
        // Ensure parent directory exists
        if let Some(parent) = self.config_path.parent() {
            if !parent.exists() {
                fs::create_dir_all(parent).context("Failed to create config directory")?;
            }
            // Tighten even a pre-existing directory that predates this hardening.
            crate::utils::secure_fs::restrict_dir(parent)?;
        }

        let config = self.config.read().map_err(|e| {
            anyhow::anyhow!("Failed to acquire read lock on config: {}", e)
        })?;

        let content =
            serde_json::to_string_pretty(&*config).context("Failed to serialize config")?;

        crate::utils::secure_fs::write_with_backup(&self.config_path, &content)
            .context("Failed to write config file")?;

        tracing::debug!(target: "config", path = %self.config_path.display(), "Configuration saved");

        Ok(())
    }

    /// Get the current configuration (cloned)
    pub fn get_config(&self) -> AppConfig {
        self.config
            .read()
            .map(|c| c.clone())
            .unwrap_or_else(|_| AppConfig::default())
    }

    /// Update the configuration with a closure and persist to disk
    pub fn update<F>(&self, f: F) -> Result<()>
    where
        F: FnOnce(&mut AppConfig),
    {
        {
            let mut config = self.config.write().map_err(|e| {
                anyhow::anyhow!("Failed to acquire write lock on config: {}", e)
            })?;
            f(&mut config);
        }
        self.save()
    }

    /// Get whether auto-start is enabled
    pub fn auto_start(&self) -> bool {
        self.config
            .read()
            .map(|c| c.auto_start)
            .unwrap_or(true)
    }

    /// Set whether auto-start is enabled
    pub fn set_auto_start(&self, enabled: bool) -> Result<()> {
        self.update(|config| {
            config.auto_start = enabled;
        })
    }

    /// Get whether credential expired notifications are enabled
    pub fn notify_credential_expired(&self) -> bool {
        self.config
            .read()
            .map(|c| c.notify_credential_expired)
            .unwrap_or(true)
    }

    /// Set whether credential expired notifications are enabled
    pub fn set_notify_credential_expired(&self, enabled: bool) -> Result<()> {
        self.update(|config| {
            config.notify_credential_expired = enabled;
        })
    }

    /// Get whether file conflict notifications are enabled
    pub fn notify_file_conflict(&self) -> bool {
        self.config
            .read()
            .map(|c| c.notify_file_conflict)
            .unwrap_or(true)
    }

    /// Set whether file conflict notifications are enabled
    pub fn set_notify_file_conflict(&self, enabled: bool) -> Result<()> {
        self.update(|config| {
            config.notify_file_conflict = enabled;
        })
    }

    /// Get whether connection status notifications are enabled
    pub fn notify_connection_status(&self) -> bool {
        self.config
            .read()
            .map(|c| c.notify_connection_status)
            .unwrap_or(true)
    }

    /// Set whether connection status notifications are enabled
    pub fn set_notify_connection_status(&self, enabled: bool) -> Result<()> {
        self.update(|config| {
            config.notify_connection_status = enabled;
        })
    }

    /// Get whether fast popup launch is enabled
    pub fn fast_popup_launch(&self) -> bool {
        self.config
            .read()
            .map(|c| c.fast_popup_launch)
            .unwrap_or(true)
    }

    /// Set whether fast popup launch is enabled
    pub fn set_fast_popup_launch(&self, enabled: bool) -> Result<()> {
        self.update(|config| {
            config.fast_popup_launch = enabled;
        })
    }

    /// Get whether log to file is enabled
    pub fn log_to_file(&self) -> bool {
        self.config
            .read()
            .map(|c| c.log_to_file)
            .unwrap_or(true)
    }

    /// Set whether log to file is enabled
    pub fn set_log_to_file(&self, enabled: bool) -> Result<()> {
        self.update(|config| {
            config.log_to_file = enabled;
        })
    }

    /// Get the log level
    pub fn log_level(&self) -> LogLevel {
        self.config
            .read()
            .map(|c| c.log_level)
            .unwrap_or(LogLevel::Info)
    }

    /// Set the log level
    pub fn set_log_level(&self, level: LogLevel) -> Result<()> {
        self.update(|config| {
            config.log_level = level;
        })
    }

    /// Get the number of days of logs to keep
    pub fn log_retention_days(&self) -> usize {
        self.config
            .read()
            .map(|c| c.log_retention_days)
            .unwrap_or(7)
    }

    /// Set the number of days of logs to keep
    pub fn set_log_retention_days(&self, days: usize) -> Result<()> {
        anyhow::ensure!(days > 0, "Logs must be kept for at least one day");
        self.update(|config| {
            config.log_retention_days = days;
        })
    }

    /// Get the language setting
    pub fn language(&self) -> Option<String> {
        self.config.read().ok().and_then(|c| c.language.clone())
    }

    /// Set the language setting
    pub fn set_language(&self, language: Option<String>) -> Result<()> {
        self.update(|config| {
            config.language = language;
        })
    }

    /// Get the heartbeat interval in seconds
    pub fn heartbeat_interval_secs(&self) -> u64 {
        self.config
            .read()
            .map(|c| c.heartbeat_interval_secs)
            .unwrap_or(20)
    }

    /// Set the heartbeat interval in seconds (clamped to 10-120)
    pub fn set_heartbeat_interval_secs(&self, secs: u64) -> Result<()> {
        let clamped = secs.clamp(10, 120);
        self.update(|config| {
            config.heartbeat_interval_secs = clamped;
        })
    }

    /// Get whether to check for updates on startup
    pub fn check_updates_on_startup(&self) -> bool {
        self.config
            .read()
            .map(|c| c.check_updates_on_startup)
            .unwrap_or(true)
    }

    /// Set whether to check for updates on startup
    pub fn set_check_updates_on_startup(&self, enabled: bool) -> Result<()> {
        self.update(|config| {
            config.check_updates_on_startup = enabled;
        })
    }

    /// Get whether to automatically install updates
    pub fn auto_install_updates(&self) -> bool {
        self.config
            .read()
            .map(|c| c.auto_install_updates)
            .unwrap_or(false)
    }

    /// Set whether to automatically install updates
    pub fn set_auto_install_updates(&self, enabled: bool) -> Result<()> {
        self.update(|config| {
            config.auto_install_updates = enabled;
        })
    }

    /// Get the log directory path
    pub fn get_log_dir() -> PathBuf {
        crate::utils::app_dir::app_data_root()
            .unwrap_or_else(|_| PathBuf::from(".cloudreve"))
            .join("logs")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = AppConfig::default();
        assert!(config.auto_start);
    }

    #[test]
    fn test_load_with_missing_fields() {
        // Partial config (missing auto_start)
        assert!(load("{}").auto_start); // Should use default (true)
    }

    #[test]
    fn test_load_with_all_fields() {
        assert!(!load(r#"{"auto_start": false}"#).auto_start);
    }

    fn load(json: &str) -> AppConfig {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        fs::write(&path, json).unwrap();
        ConfigManager::load_from_path(&path).unwrap()
    }

    fn manager(path: &std::path::Path) -> ConfigManager {
        let config_path = path.to_path_buf();
        ConfigManager { config: RwLock::new(ConfigManager::load_from_path(&config_path).unwrap()), config_path }
    }

    /// A settings file cut short by a crash: the last saved settings are
    /// used; without any, the defaults. The app starts either way.
    #[test]
    fn damaged_settings_fall_back_to_the_last_good_ones_then_to_the_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        manager(&path).set_heartbeat_interval_secs(77).unwrap();

        fs::write(&path, r#"{"auto_start": tr"#).unwrap();
        assert_eq!(manager(&path).heartbeat_interval_secs(), 77);

        fs::write(&path, b"").unwrap();
        fs::write(dir.path().join("config.json.bak"), b"{").unwrap();
        let fresh = manager(&path);
        assert_eq!(fresh.heartbeat_interval_secs(), 15);
        fresh.set_heartbeat_interval_secs(33).expect("settings can be saved again");
        assert_eq!(manager(&path).heartbeat_interval_secs(), 33);
    }

    /// Debug logging writes every path the user touches, several hundred
    /// MB a day on a busy drive: it is not a default.
    #[test]
    fn a_fresh_install_logs_at_info() {
        assert_eq!(AppConfig::default().log_level, LogLevel::Info);
        assert_eq!(load("{}").log_level, LogLevel::Info);
    }

    /// Versions up to 0.3.x defaulted to debug, and saving any setting wrote
    /// that default into config.json as if the user had picked it. Such a
    /// file is moved to info once.
    #[test]
    fn a_config_saved_with_the_old_debug_default_moves_to_info_once() {
        let migrated = load(r#"{"auto_start": false, "log_level": "debug", "log_max_files": 5}"#);
        assert_eq!(migrated.log_level, LogLevel::Info);
        assert!(!migrated.auto_start, "the rest of the file is untouched");
    }

    /// After that one migration, debug is a choice the user made in
    /// settings, and it sticks.
    #[test]
    fn debug_chosen_after_the_migration_is_kept() {
        let mut config = load(r#"{"log_level": "debug"}"#);
        config.log_level = LogLevel::Debug;
        let saved = serde_json::to_string(&config).unwrap();
        assert_eq!(load(&saved).log_level, LogLevel::Debug);
    }

    /// The Nix modules merge a managed `log_level` into config.json together
    /// with `defaults_version: 1` (nix/merge-config.sh), so a debug picked in
    /// Nix is not taken for the old default.
    #[test]
    fn debug_managed_by_the_nix_modules_is_kept() {
        let config = load(r#"{"language": "de", "log_level": "debug", "defaults_version": 1}"#);
        assert_eq!(config.log_level, LogLevel::Debug);
    }

    /// `log_max_files` counted one file per day: the number carries over.
    #[test]
    fn the_old_log_file_count_becomes_the_retention_in_days() {
        assert_eq!(load(r#"{"log_max_files": 3}"#).log_retention_days, 3);
        assert_eq!(load(r#"{"log_retention_days": 14}"#).log_retention_days, 14);
        assert_eq!(load("{}").log_retention_days, 7);
    }

    /// Both keys can be in the file when the Nix modules manage the new one:
    /// the new one wins, and the file still parses.
    #[test]
    fn the_new_retention_key_wins_over_the_old_one() {
        let config = load(r#"{"log_max_files": 5, "log_retention_days": 30}"#);
        assert_eq!(config.log_retention_days, 30);
        let saved = serde_json::to_string(&config).unwrap();
        assert!(!saved.contains("log_max_files"), "{saved}");
    }

    #[test]
    fn a_level_other_than_the_old_default_is_never_touched() {
        assert_eq!(load(r#"{"log_level": "trace"}"#).log_level, LogLevel::Trace);
        assert_eq!(load(r#"{"log_level": "warn"}"#).log_level, LogLevel::Warn);
    }

    #[test]
    fn test_load_nonexistent_file() {
        let path = PathBuf::from("/nonexistent/path/config.json");
        let config = ConfigManager::load_from_path(&path).unwrap();
        assert!(config.auto_start); // Should use default (true)
    }
}
