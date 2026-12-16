//! A log folder that cannot be written to must not keep the app from
//! starting: logging falls back to stdout.
//!
//! Own binary: logging is process-global.

use cloudreve_sync::LogConfig;

#[test]
fn an_unusable_log_folder_falls_back_to_stdout() {
    let dir = tempfile::tempdir().unwrap();
    let not_a_folder = dir.path().join("logs");
    std::fs::write(&not_a_folder, b"a file where the folder should be").unwrap();

    let guard = cloudreve_sync::logging::init_logging(LogConfig {
        log_dir: not_a_folder,
        file_prefix: "test".to_string(),
        retention_days: 7,
        log_to_file: true,
        log_level: "info".to_string(),
    })
    .expect("logging initializes without its folder");

    assert!(!cloudreve_sync::logging::is_file_logging_enabled());
    drop(guard);
}
