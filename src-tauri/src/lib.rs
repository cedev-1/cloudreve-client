use anyhow::Context;
use cloudreve_sync::{ConfigManager, DriveManager, EventBroadcaster, LogConfig, LogGuard};
use std::sync::Arc;
use tauri::{
    async_runtime::spawn,
    menu::{Menu, MenuItem},
    tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent},
    AppHandle, Emitter, Manager, RunEvent,
};
use tauri_plugin_deep_link::DeepLinkExt;
use tauri_plugin_notification::NotificationExt;
use tauri_plugin_updater::UpdaterExt;
use tokio::sync::OnceCell;

use crate::commands::{show_add_drive_window_impl, show_main_window, show_settings_window_impl};
mod commands;
mod event_handler;
mod packaging;
#[cfg(unix)]
mod termination;

#[macro_use]
extern crate rust_i18n;

// English for any locale without a translation (en-GB, pt-BR, ...),
// instead of showing raw message keys.
i18n!("../locales", fallback = "en-US");

fn init_i18n() {
    use rust_i18n::set_locale;
    use sys_locale::get_locale;

    let locale = ConfigManager::try_get()
        .and_then(|cm| cm.language())
        .unwrap_or_else(|| get_locale().unwrap_or_else(|| String::from("en-US")));
    set_locale(locale.as_str());
}

pub fn get_effective_locale() -> String {
    use sys_locale::get_locale;
    ConfigManager::try_get()
        .and_then(|cm| cm.language())
        .unwrap_or_else(|| get_locale().unwrap_or_else(|| String::from("en-US")))
}

pub struct AppState {
    pub drive_manager: Arc<DriveManager>,
    pub event_broadcaster: Arc<EventBroadcaster>,
    #[allow(dead_code)]
    log_guard: LogGuard,
}

static APP_STATE: OnceCell<AppState> = OnceCell::const_new();

async fn init_sync_service(app: AppHandle) -> anyhow::Result<()> {
    let log_guard = cloudreve_sync::logging::init_logging(LogConfig::from_config_manager())
        .context("Failed to initialize logging system")?;

    // No explicit `log` -> `tracing` bridge here: `init_logging` installs
    // one (tracing-subscriber's default `tracing-log` feature), which is
    // how `fuser`, logging through the `log` facade, reaches the log file.
    // A second `LogTracer::init()` only ever failed.

    tracing::info!(target: "main", "Starting Cloudreve Sync Service...");

    let event_broadcaster = Arc::new(EventBroadcaster::new(100));
    spawn_event_bridge(app.clone(), &event_broadcaster);

    let drive_manager = Arc::new(
        DriveManager::new(event_broadcaster.clone()).context("Failed to create DriveManager")?,
    );

    drive_manager.spawn_command_processor().await;

    drive_manager
        .load()
        .await
        .context("Failed to load drive configurations")?;

    event_broadcaster.connection_status_changed(true);

    let state = AppState { drive_manager, event_broadcaster, log_guard };

    APP_STATE
        .set(state)
        .map_err(|_| anyhow::anyhow!("App state already initialized"))?;

    app.manage(AppStateHandle);

    tracing::info!(target: "main", "Sync service started");

    // Spawn auto-update check after a delay
    let app_handle_clone = app.clone();
    spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        spawn_auto_update_check(app_handle_clone).await;
    });

    Ok(())
}

/// Check for available updates
async fn check_for_updates(app_handle: &AppHandle) -> anyhow::Result<Option<tauri_plugin_updater::Update>> {
    let updater = app_handle
        .updater()
        .map_err(|e| anyhow::anyhow!("Failed to get updater: {}", e))?;
    updater
        .check()
        .await
        .map_err(|e| anyhow::anyhow!("Update check failed: {}", e))
}

/// Send a system notification about an update
fn send_update_notification(app_handle: &AppHandle, title: &str, body: &str) {
    if let Err(e) = app_handle.notification().builder()
        .title(title)
        .body(body)
        .show()
    {
        tracing::error!(target: "updater", "Failed to send notification: {}", e);
    }
}

/// Spawn the automatic update check on startup
async fn spawn_auto_update_check(app_handle: AppHandle) {
    let package_managed = packaging::package_managed();
    if !packaging::should_check_for_updates(package_managed, ConfigManager::get().check_updates_on_startup()) {
        tracing::info!(target: "updater", package_managed, "Auto update check disabled");
        return;
    }

    tracing::info!(target: "updater", "Checking for updates...");
    match check_for_updates(&app_handle).await {
        Ok(Some(update)) => {
            tracing::info!(target: "updater", "Update available: {}", update.version);
            if ConfigManager::get().auto_install_updates() {
                let mut downloaded = 0u64;
                if let Err(e) = update
                    .download_and_install(
                        |chunk_length, content_length| {
                            downloaded += chunk_length as u64;
                            if let Some(total) = content_length {
                                tracing::debug!(target: "updater", "Downloaded {} / {} bytes", downloaded, total);
                            }
                        },
                        || {
                            tracing::info!(target: "updater", "Update download finished");
                        },
                    )
                    .await
                {
                    tracing::error!(target: "updater", "Failed to auto-install update: {}", e);
                    send_update_notification(
                        &app_handle,
                        "Update failed",
                        &format!("Failed to install update: {}", e),
                    );
                } else {
                    tracing::info!(target: "updater", "Update installed successfully");
                    send_update_notification(
                        &app_handle,
                        "Update ready",
                        "Click to restart and apply the update.",
                    );
                }
            } else {
                send_update_notification(
                    &app_handle,
                    "Update available",
                    &format!("Version {} is available. Open Settings → About to install.", update.version),
                );
            }
        }
        Ok(None) => {
            tracing::info!(target: "updater", "No update available");
        }
        Err(e) => {
            tracing::error!(target: "updater", "Failed to check for updates: {}", e);
        }
    }
}

pub struct AppStateHandle;

impl AppStateHandle {
    pub fn get(&self) -> Option<&'static AppState> {
        APP_STATE.get()
    }
}

fn spawn_event_bridge(app_handle: AppHandle, event_broadcaster: &EventBroadcaster) {
    let mut receiver = event_broadcaster.subscribe();
    spawn(async move {
        loop {
            match receiver.recv().await {
                Ok(event) => {
                    event_handler::handle_event(&app_handle, &event);
                    event_handler::emit_event(&app_handle, &event);
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(target: "events", skipped = n, "Event receiver lagged");
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    break;
                }
            }
        }
    });
}

async fn shutdown() {
    tracing::info!(target: "main", "Initiating shutdown...");
    if let Some(state) = APP_STATE.get() {
        state.event_broadcaster.connection_status_changed(false);
        state.drive_manager.shutdown().await;
        if let Err(e) = state.drive_manager.persist().await {
            tracing::error!(target: "main", error = %format_args!("{e:#}"), "Failed to persist drive configurations");
        }
    }
    tracing::info!(target: "main", "Shutdown complete");
}

fn setup_tray(app: &tauri::App) -> anyhow::Result<()> {
    let show_i = MenuItem::with_id(app, "show", t!("show").as_ref(), true, None::<&str>)?;
    let add_drive_i = MenuItem::with_id(app, "add_drive", t!("addNewDrive").as_ref(), true, None::<&str>)?;
    let settings_i = MenuItem::with_id(app, "settings", t!("settings").as_ref(), true, None::<&str>)?;
    let quit_i = MenuItem::with_id(app, "quit", t!("quit").as_ref(), true, None::<&str>)?;
    let menu = Menu::with_items(app, &[&show_i, &add_drive_i, &settings_i, &quit_i])?;

    TrayIconBuilder::new()
        .icon(app.default_window_icon().unwrap().clone())
        .menu(&menu)
        .show_menu_on_left_click(false)
        .on_menu_event(|app, event| match event.id.as_ref() {
            "show" => show_main_window(app),
            "add_drive" => show_add_drive_window_impl(app),
            "settings" => show_settings_window_impl(app),
            "quit" => app.exit(0),
            _ => {}
        })
        .on_tray_icon_event(|tray, event| {
            tauri_plugin_positioner::on_tray_event(tray.app_handle(), &event);
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                show_main_window(tray.app_handle());
            }
        })
        .build(app)?;

    Ok(())
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    if let Err(e) = ConfigManager::init() {
        eprintln!("Failed to initialize config manager: {}", e);
    }

    init_i18n();

    tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(|app, argv, _cwd| {
            if argv.len() > 1 {
                let _ = app.emit("deeplink", argv[1].clone());
                show_add_drive_window_impl(app);
            }
        }))
        .plugin(tauri_plugin_autostart::init(tauri_plugin_autostart::MacosLauncher::LaunchAgent, Some(vec![])))
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_http::init())
        .plugin(tauri_plugin_frame::init())
        .plugin(tauri_plugin_deep_link::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_os::init())
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_updater::Builder::new().build())
        .plugin(tauri_plugin_process::init())
        .plugin(tauri_plugin_prevent_default::debug())
        .setup(|app| {
            #[cfg(desktop)]
            let _ = app.handle().plugin(tauri_plugin_positioner::init());

            if let Err(e) = setup_tray(app) {
                tracing::error!(target: "main", error = %format_args!("{e:#}"), "Failed to setup tray (continuing)");
            }

            #[cfg(desktop)]
            {
                // A package-managed Linux build ships a .desktop entry that
                // already declares `x-scheme-handler/cloudreve`; registering
                // again would point the handler at the unwrapped store binary.
                // See `packaging`.
                if cfg!(target_os = "linux") && packaging::package_managed() {
                    tracing::info!(target: "main", "Package-managed build, deep link handled by the packaged .desktop entry");
                } else if let Err(e) = app.deep_link().register("cloudreve") {
                    tracing::warn!(target: "main", error = %format_args!("{e:#}"), "Failed to register deep link scheme via plugin, trying lsregister");
                    // On macOS in dev mode, try registering via lsregister directly
                    #[cfg(target_os = "macos")]
                    if let Ok(exe) = std::env::current_exe() {
                        let lsregister = "/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister";
                        let _ = std::process::Command::new(lsregister)
                            .arg("-f")
                            .arg(&exe)
                            .output();
                        tracing::info!(target: "main", path = %exe.display(), "Ran lsregister for deep link");
                    }
                }

                let handle = app.handle().clone();
                app.deep_link().on_open_url(move |event| {
                    for url in event.urls() {
                        // The query carries the OAuth code, state and user id: never log it.
                        tracing::info!(target: "main", url = %cloudreve_api::redact::redact_url(url.as_str()), "Deep link received");
                        let _ = handle.emit("deeplink", url.to_string());
                        show_add_drive_window_impl(&handle);
                    }
                });
            }

            // Spin up the OS notification listener before the sync service so
            // toast calls made during drive initialization are delivered.
            let (notif_tx, mut notif_rx) =
                tokio::sync::mpsc::unbounded_channel::<(String, String)>();
            cloudreve_sync::utils::toast::init_os_notifier(notif_tx);
            let notif_handle = app.handle().clone();
            spawn(async move {
                use tauri_plugin_notification::NotificationExt;
                while let Some((title, body)) = notif_rx.recv().await {
                    if let Err(e) = notif_handle
                        .notification()
                        .builder()
                        .title(&title)
                        .body(&body)
                        .show()
                    {
                        tracing::warn!(target: "toast", error = %format_args!("{e:#}"), "Failed to send OS notification");
                    }
                }
            });

            // `exit` goes through `RunEvent::Exit`, hence `shutdown`.
            #[cfg(unix)]
            {
                let app_handle = app.handle().clone();
                spawn(termination::quit_on_termination(move || app_handle.exit(0)));
            }

            let app_handle = app.handle().clone();
            spawn(async move {
                if let Err(e) = init_sync_service(app_handle).await {
                    tracing::error!(target: "main", error = %format_args!("{e:#}"), "Failed to initialize sync service");
                }
            });

            if let Some(window) = app.get_webview_window("main") {
                let _ = window.destroy();
            }

            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::is_dir_empty,
            commands::add_drive,
            commands::remove_drive,
            commands::get_ignore_patterns,
            commands::get_default_ignore_patterns,
            commands::set_ignore_patterns,
            commands::get_drive_max_file_size,
            commands::set_drive_max_file_size,
            commands::get_drive_propagate_deletes,
            commands::set_drive_propagate_deletes,
            commands::get_drive_sidebar,
            commands::set_drive_sidebar,
            commands::get_sync_status,
            commands::get_status_summary,
            commands::resolve_conflict,
            commands::get_drives_info,
            commands::pause_sync,
            commands::resume_sync,
            commands::show_file_in_explorer,
            commands::show_add_drive_window,
            commands::show_reauthorize_window,
            commands::show_settings_window,
            commands::get_auto_start_enabled,
            commands::set_auto_start,
            commands::set_notify_credential_expired,
            commands::close_window,
            commands::open_folder_and_close_window,
            commands::set_notify_file_conflict,
            commands::set_fast_popup_launch,
            commands::get_general_settings,
            commands::set_heartbeat_interval,
            commands::set_check_updates_on_startup,
            commands::set_auto_install_updates,
            commands::set_log_to_file,
            commands::set_log_level,
            commands::set_log_retention_days,
            commands::set_language,
            commands::open_log_folder,
            commands::get_user_profile,
        ])
        .build(tauri::generate_context!())
        .expect("error while building tauri application")
        .run(|_app_handle, event| match event {
            RunEvent::ExitRequested { api, code, .. } => {
                if code.is_none() {
                    api.prevent_exit();
                }
            }
            RunEvent::Exit => {
                tauri::async_runtime::block_on(shutdown());
            }
            _ => {}
        });
}
