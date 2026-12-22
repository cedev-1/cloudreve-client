use crate::AppStateHandle;
use chrono::{Duration, Utc};
use cloudreve_api::api::UserApi;
use cloudreve_sync::{
    config::LogLevel, ConfigManager, ConflictResolution, Credentials, DriveConfig, DriveInfo, DriveMode, DriveSummary,
    RemoveDriveError, StatusSummary,
};
#[cfg(target_os = "macos")]
use tauri::TitleBarStyle;
use tauri::{
    utils::{config::WindowEffectsConfig, WindowEffect},
    webview::WebviewWindowBuilder,
    AppHandle, Manager, State, WebviewUrl,
};
use tauri_plugin_autostart::ManagerExt;
use tauri_plugin_frame::WebviewWindowExt;
use tauri_plugin_positioner::{Position, WindowExt};

/// Safely move a window, catching panics from tauri-plugin-positioner on Wayland
/// where `current_monitor()` returns None and the plugin's internal unwrap() panics.
/// Falls back to just showing the window at its current position if positioning fails.
fn safe_move_window(window: &impl Manager<tauri::Wry>, label: &str, position: Position) {
    if let Some(w) = window.get_webview_window(label) {
        let pos_str = format!("{:?}", position);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = w.move_window(position);
        }));
        if result.is_err() {
            tracing::warn!(
                target: "window",
                "move_window({pos_str}) failed on this platform (likely Wayland), skipping positioning"
            );
        }
    }
}

/// Same as safe_move_window but operates on an already-obtained Window reference.
fn safe_move_window_direct(
    window: &tauri::WebviewWindow<tauri::Wry>,
    position: Position,
) {
    let pos_str = format!("{:?}", position);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = window.move_window(position);
    }));
    if result.is_err() {
        tracing::warn!(
            target: "window",
            "move_window({pos_str}) failed on this platform (likely Wayland), skipping positioning"
        );
    }
}
use uuid::Uuid;

type CommandResult<T> = Result<T, String>;

fn is_root_drive(_path: &str) -> bool {
    // On macOS/Linux, root drive is "/"
    _path.trim() == "/"
}

fn get_url_with_lang(base_path: &str) -> String {
    let locale = crate::get_effective_locale();
    if base_path.contains('?') {
        format!("{}&lng={}", base_path, locale)
    } else {
        format!("{}?lng={}", base_path, locale)
    }
}

#[tauri::command]
pub async fn is_dir_empty(path: String) -> CommandResult<bool> {
    let p = std::path::Path::new(&path);
    if !p.exists() || !p.is_dir() {
        return Ok(true);
    }
    // The same rule as mounting an on-demand drive there.
    Ok(cloudreve_sync::drive::vfs_mode::is_empty_but_for_os_junk(p).unwrap_or(true))
}

#[derive(serde::Deserialize)]
pub struct AddDriveArgs {
    pub site_url: String,
    pub access_token: String,
    pub refresh_token: String,
    pub access_token_expires: u64,
    pub refresh_token_expires: u64,
    pub drive_name: String,
    pub remote_path: String,
    pub local_path: String,
    pub user_id: String,
    pub drive_id: Option<String>,
    /// Full mirror vs. on-demand (D1/D9). Defaults to `FullMirror` so a
    /// caller that predates this field (or simply omits it) keeps today's
    /// behavior unchanged.
    #[serde(default)]
    pub mode: DriveMode,
    /// Mirror drives: send local deletes and renames to the server. On
    /// when absent: a new drive gets what users expect from a sync client
    /// (the add-drive window shows the switch, on). Existing drives never
    /// come through here.
    #[serde(default = "default_true")]
    pub propagate_deletes: bool,
}

fn default_true() -> bool {
    true
}

/// Builds the `DriveConfig` for a brand-new drive from the command's args.
/// Factored out of `add_drive` so the mode-threading behavior is exercised
/// by a unit test through the exact same code the command runs.
fn build_drive_config(
    drive_id: String,
    sse_client_id: String,
    config: AddDriveArgs,
    credentials: Credentials,
) -> DriveConfig {
    DriveConfig {
        id: drive_id,
        name: config.drive_name,
        instance_url: config.site_url,
        remote_path: config.remote_path,
        credentials,
        sync_path: config.local_path.into(),
        icon_path: None,
        raw_icon_path: None,
        enabled: true,
        user_id: config.user_id,
        ignore_patterns: Vec::new(),
        max_file_size_mb: 3072,
        sse_client_id,
        mode: config.mode,
        // On by default, not added yet: `Mount::start` adds it.
        sidebar: Default::default(),
        // Meaningless for an on-demand drive: never stored on there.
        propagate_deletes: config.mode == DriveMode::FullMirror && config.propagate_deletes,
        sync_root_id: None,
        paused: false,
        extra: Default::default(),
    }
}

#[tauri::command]
pub async fn add_drive(
    state: State<'_, AppStateHandle>,
    config: AddDriveArgs,
) -> CommandResult<String> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;

    if config.drive_id.is_none() && is_root_drive(&config.local_path) {
        return Err(t!("localPathCannotBeRootDrive").to_string());
    }

    let now = Utc::now();
    let access_expires = (now + Duration::seconds(config.access_token_expires as i64)).to_rfc3339();
    let refresh_expires = (now + Duration::seconds(config.refresh_token_expires as i64)).to_rfc3339();

    // `build_drive_config` below takes `config` by whole-struct value, so no
    // field of it can be moved out beforehand — clone the few fields the
    // reauthorize branch needs instead of moving them.
    let credentials = Credentials {
        access_token: Some(config.access_token.clone()),
        refresh_token: config.refresh_token.clone(),
        access_expires: Some(access_expires),
        refresh_expires,
    };

    if let Some(drive_id) = config.drive_id.clone() {
        app_state.drive_manager
            .update_drive_credentials(&drive_id, config.drive_name.clone(), config.site_url.clone(), credentials, &config.user_id)
            .await
            .map_err(|e| e.to_string())?;
        app_state.drive_manager.persist().await.map_err(|e| e.to_string())?;
        return Ok(drive_id);
    }

    let drive_id = Uuid::new_v4().to_string();
    let sse_client_id = Uuid::new_v4().to_string();
    let drive_config = build_drive_config(drive_id, sse_client_id, config, credentials);

    let id = app_state.drive_manager.add_drive(drive_config).await.map_err(|e| e.to_string())?;
    app_state.drive_manager.persist().await.map_err(|e| e.to_string())?;
    Ok(id)
}

/// `force`: the user accepted to lose the changes not uploaded yet. Without
/// it, a drive that has some answers `RemoveDriveError::UnsyncedChanges`.
#[tauri::command]
pub async fn remove_drive(
    state: State<'_, AppStateHandle>,
    drive_id: String,
    force: Option<bool>,
) -> Result<Option<DriveSummary>, RemoveDriveError> {
    let failed = |message: String| RemoveDriveError::Failed { message };
    let app_state = state.get().ok_or_else(|| failed("App not yet initialized".to_string()))?;
    // The removed drive as the UI knows it: never its tokens.
    let result = app_state
        .drive_manager
        .remove_drive_checked(&drive_id, force.unwrap_or(false))
        .await?
        .as_ref()
        .map(DriveSummary::from);
    app_state.drive_manager.persist().await.map_err(|e| failed(e.to_string()))?;
    Ok(result)
}

#[tauri::command]
pub async fn get_ignore_patterns(
    state: State<'_, AppStateHandle>,
    drive_id: String,
) -> CommandResult<Vec<String>> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.get_ignore_patterns(&drive_id).await.map_err(|e| e.to_string())
}

/// The junk patterns applied to every drive on top of the user's own list.
/// They are not stored in the drive config, so the UI has no other way to show
/// them — and a file silently not syncing with no visible rule looks like a bug.
#[tauri::command]
pub fn get_default_ignore_patterns() -> Vec<String> {
    cloudreve_sync::drive::ignore::default_patterns()
}

#[tauri::command]
pub async fn set_ignore_patterns(
    state: State<'_, AppStateHandle>,
    drive_id: String,
    patterns: Vec<String>,
) -> CommandResult<()> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.update_ignore_patterns(&drive_id, patterns).await.map_err(|e| e.to_string())?;
    app_state.drive_manager.persist().await.map_err(|e| e.to_string())?;
    Ok(())
}

#[tauri::command]
pub async fn get_drive_max_file_size(
    state: State<'_, AppStateHandle>,
    drive_id: String,
) -> CommandResult<u64> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.get_drive_max_file_size(&drive_id).await.map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn set_drive_max_file_size(
    state: State<'_, AppStateHandle>,
    drive_id: String,
    max_mb: u64,
) -> CommandResult<()> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.set_drive_max_file_size(&drive_id, max_mb).await.map_err(|e| e.to_string())
}

/// The "delete and rename in the cloud too" switch of a mirror drive.
#[tauri::command]
pub async fn get_drive_propagate_deletes(
    state: State<'_, AppStateHandle>,
    drive_id: String,
) -> CommandResult<bool> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.get_drive_propagate_deletes(&drive_id).await.map_err(|e| e.to_string())
}

/// Applied at once, no restart, and persisted.
#[tauri::command]
pub async fn set_drive_propagate_deletes(
    state: State<'_, AppStateHandle>,
    drive_id: String,
    enabled: bool,
) -> CommandResult<()> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.set_drive_propagate_deletes(&drive_id, enabled).await.map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn get_drive_sidebar(
    state: State<'_, AppStateHandle>,
    drive_id: String,
) -> CommandResult<bool> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.get_drive_sidebar(&drive_id).await.map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn set_drive_sidebar(
    state: State<'_, AppStateHandle>,
    drive_id: String,
    enabled: bool,
) -> CommandResult<()> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state
        .drive_manager
        .set_drive_sidebar(&drive_id, enabled)
        .await
        .map_err(|e| t!("sidebarUpdateFailed", error = format!("{e:#}")).to_string())
}

#[tauri::command]
pub async fn get_sync_status(
    state: State<'_, AppStateHandle>,
    drive_id: String,
) -> CommandResult<serde_json::Value> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.get_sync_status(&drive_id).await.map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn get_status_summary(
    state: State<'_, AppStateHandle>,
    drive_id: Option<String>,
) -> CommandResult<StatusSummary> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.get_status_summary(drive_id.as_deref()).await.map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn resolve_conflict(
    state: State<'_, AppStateHandle>,
    drive_id: String,
    local_path: String,
    resolution: ConflictResolution,
) -> CommandResult<()> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state
        .drive_manager
        .resolve_conflict(&drive_id, &local_path, resolution)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn get_drives_info(state: State<'_, AppStateHandle>) -> CommandResult<Vec<DriveInfo>> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.get_drives_info().await.map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn pause_sync(
    state: State<'_, AppStateHandle>,
    drive_id: String,
) -> CommandResult<()> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.pause_drive(&drive_id).await.map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn resume_sync(
    state: State<'_, AppStateHandle>,
    drive_id: String,
) -> CommandResult<()> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    app_state.drive_manager.resume_drive(&drive_id).await.map_err(|e| e.to_string())
}

pub fn show_main_window(app: &AppHandle) {
    show_main_window_at_position(app, Position::TrayCenter);
}

pub fn show_main_window_center(app: &AppHandle) {
    show_main_window_at_position(app, Position::Center);
}

fn show_main_window_at_position(app: &AppHandle, position: Position) {
    if let Some(window) = app.get_webview_window("main_popup") {
        if window.is_visible().unwrap_or(false) {
            let _ = window.hide();
            return;
        }
        safe_move_window(app, "main_popup", position);
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
        return;
    }

    match WebviewWindowBuilder::new(app, "main_popup", WebviewUrl::App(get_url_with_lang("index.html/#/popup").into()))
        .title("Cloudreve")
        .inner_size(370.0, 530.0)
        .resizable(false)
        .visible(false)
        .decorations(false)
        .skip_taskbar(true)
        .minimizable(false)
        .build()
    {
        Ok(window) => {
            let window_clone = window.clone();
            window.on_window_event(move |event| {
                if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                    if ConfigManager::get().fast_popup_launch() {
                        api.prevent_close();
                        let _ = window_clone.hide();
                    }
                }
            });
            safe_move_window(app, "main_popup", position);
            let _ = window.show();
            let _ = window.set_focus();
        }
        Err(e) => {
            tracing::error!(target: "main_popup", error = %format_args!("{e:#}"), "Failed to create main window");
        }
    }
}

#[tauri::command]
pub async fn show_file_in_explorer(path: String) -> CommandResult<()> {
    showfile::show_path_in_file_manager(&path);
    Ok(())
}

#[tauri::command]
pub async fn show_add_drive_window(app: AppHandle) -> CommandResult<()> {
    show_add_drive_window_impl(&app);
    Ok(())
}

#[tauri::command]
pub async fn show_reauthorize_window(
    app: AppHandle,
    drive_id: String,
    site_url: String,
    drive_name: String,
) -> CommandResult<()> {
    show_reauthorize_window_impl(&app, &drive_id, &site_url, &drive_name);
    Ok(())
}

pub fn show_add_drive_window_impl(app: &AppHandle) {
    show_drive_window_internal(app, "Add Drive", &get_url_with_lang("index.html/#/add-drive"), false);
}

pub fn show_reauthorize_window_impl(app: &AppHandle, drive_id: &str, site_url: &str, drive_name: &str) {
    let encoded_site_url = urlencoding::encode(site_url);
    let encoded_drive_name = urlencoding::encode(drive_name);
    let url_path = format!("index.html/#/reauthorize/{}/{}/{}", drive_id, encoded_site_url, encoded_drive_name);
    // `n`: a request of its own each time, or asking twice for the same drive
    // would be the same address, and the page would stay where it was.
    let url_path = format!("{}&n={}", get_url_with_lang(&url_path), Utc::now().timestamp_millis());
    show_drive_window_internal(app, "Reauthorize Drive", &url_path, true);
}

/// `current`, the address of an open window, at the `#` route of `url_path`.
fn at_route_of(mut current: tauri::Url, url_path: &str) -> tauri::Url {
    current.set_fragment(url_path.split_once('#').map(|(_, route)| route));
    current
}

/// `navigate`: whether a window already open leaves what it was showing for
/// `url_path`. Not for "add drive": the browser sign-in comes back through it
/// (deep link), to whichever page started it.
fn show_drive_window_internal(app: &AppHandle, title: &str, url_path: &str, navigate: bool) {
    if let Some(window) = app.get_webview_window("add-drive") {
        if navigate {
            let _ = window.set_title(title);
            if let Err(e) = window.url().and_then(|current| window.navigate(at_route_of(current, url_path))) {
                tracing::error!(target: "main", error = %format_args!("{e:#}"), "Failed to navigate the drive window");
            }
        }
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
        return;
    }

    let effects = WindowEffectsConfig {
        effects: vec![WindowEffect::Blur],
        state: None,
        radius: None,
        color: None,
        ..Default::default()
    };

    let builder = WebviewWindowBuilder::new(app, "add-drive", WebviewUrl::App(url_path.into()))
        .title(title)
        .inner_size(470.0, 630.0)
        .resizable(false)
        .visible(false)
        .effects(effects)
        .decorations(false)
        .minimizable(false);

    #[cfg(target_os = "macos")]
    let builder = builder
        .hidden_title(true)
        .title_bar_style(TitleBarStyle::Overlay);

    match builder.build() {
        Ok(window) => {
            safe_move_window_direct(&window, Position::Center);
            let _ = window.create_overlay_titlebar();
            let _ = window.show();
            let _ = window.set_focus();
        }
        Err(e) => {
            tracing::error!(target: "main", error = %format_args!("{e:#}"), "Failed to create window: {}", title);
        }
    }
}

#[tauri::command]
pub async fn show_settings_window(app: AppHandle) -> CommandResult<()> {
    show_settings_window_impl(&app);
    Ok(())
}

pub fn show_settings_window_impl(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("settings") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
        return;
    }

    let builder = WebviewWindowBuilder::new(app, "settings", WebviewUrl::App(get_url_with_lang("index.html/#/settings").into()))
        .title("Settings")
        .inner_size(700.0, 500.0)
        .min_inner_size(600.0, 400.0)
        .visible(false)
        .resizable(true)
        .decorations(false)
        .minimizable(true);

    #[cfg(target_os = "macos")]
    let builder = builder
        .hidden_title(true)
        .title_bar_style(TitleBarStyle::Overlay);

    match builder.build() {
        Ok(window) => {
            safe_move_window_direct(&window, Position::Center);
            let _ = window.create_overlay_titlebar();
            let _ = window.show();
            let _ = window.set_focus();
        }
        Err(e) => {
            tracing::error!(target: "main", error = %format_args!("{e:#}"), "Failed to create settings window");
        }
    }
}

/// Get whether auto-start is enabled using tauri-plugin-autostart
#[tauri::command]
pub async fn get_auto_start_enabled(app: AppHandle) -> CommandResult<bool> {
    app.autolaunch()
        .is_enabled()
        .map_err(|e| format!("Failed to get autostart state: {}", e))
}

/// Set auto-start using tauri-plugin-autostart
#[tauri::command]
pub async fn set_auto_start(app: AppHandle, enabled: bool) -> CommandResult<bool> {
    let autolaunch = app.autolaunch();
    if enabled {
        autolaunch.enable().map_err(|e| format!("Failed to enable autostart: {}", e))?;
    } else {
        autolaunch.disable().map_err(|e| format!("Failed to disable autostart: {}", e))?;
    }
    autolaunch.is_enabled().map_err(|e| format!("Failed to verify autostart: {}", e))
}

#[tauri::command]
pub async fn set_notify_credential_expired(enabled: bool) -> CommandResult<()> {
    ConfigManager::get().set_notify_credential_expired(enabled).map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn close_window(app: AppHandle, label: String) {
    if let Some(window) = app.get_webview_window(&label) {
        let _ = window.close();
    }
}

#[tauri::command]
pub async fn open_folder_and_close_window(app: AppHandle, path: String, label: String) {
    showfile::show_path_in_file_manager(&path);
    if let Some(window) = app.get_webview_window(&label) {
        let _ = window.close();
    }
}

#[tauri::command]
pub async fn set_notify_file_conflict(enabled: bool) -> CommandResult<()> {
    ConfigManager::get().set_notify_file_conflict(enabled).map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn set_fast_popup_launch(enabled: bool) -> CommandResult<()> {
    ConfigManager::get().set_fast_popup_launch(enabled).map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn get_general_settings() -> CommandResult<GeneralSettings> {
    let config = ConfigManager::get().get_config();
    Ok(GeneralSettings {
        notify_credential_expired: config.notify_credential_expired,
        notify_file_conflict: config.notify_file_conflict,
        fast_popup_launch: config.fast_popup_launch,
        log_to_file: config.log_to_file,
        log_level: config.log_level.as_str().to_string(),
        log_retention_days: config.log_retention_days,
        log_dir: ConfigManager::get_log_dir().display().to_string(),
        language: config.language,
        heartbeat_interval: config.heartbeat_interval_secs,
        check_updates_on_startup: config.check_updates_on_startup,
        auto_install_updates: config.auto_install_updates,
        package_managed: crate::packaging::package_managed(),
    })
}

#[derive(serde::Serialize)]
pub struct GeneralSettings {
    pub notify_credential_expired: bool,
    pub notify_file_conflict: bool,
    pub fast_popup_launch: bool,
    pub log_to_file: bool,
    pub log_level: String,
    pub log_retention_days: usize,
    pub log_dir: String,
    pub language: Option<String>,
    pub heartbeat_interval: u64,
    pub check_updates_on_startup: bool,
    pub auto_install_updates: bool,
    /// Built for a package manager: the UI hides the updater and the
    /// autostart toggle, both owned by the package (see `packaging`).
    pub package_managed: bool,
}

#[tauri::command]
pub async fn set_heartbeat_interval(secs: u64) -> CommandResult<()> {
    ConfigManager::get().set_heartbeat_interval_secs(secs).map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn set_log_to_file(enabled: bool) -> CommandResult<()> {
    ConfigManager::get().set_log_to_file(enabled).map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn set_log_level(level: String) -> CommandResult<()> {
    let log_level = LogLevel::from_str(&level);
    ConfigManager::get().set_log_level(log_level).map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn set_log_retention_days(days: usize) -> CommandResult<()> {
    ConfigManager::get().set_log_retention_days(days).map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn set_language(app: AppHandle, language: Option<String>) -> CommandResult<()> {
    ConfigManager::get().set_language(language.clone()).map_err(|e| e.to_string())?;

    let locale = language.unwrap_or_else(|| sys_locale::get_locale().unwrap_or_else(|| String::from("en-US")));
    rust_i18n::set_locale(&locale);

    if let Some(window) = app.get_webview_window("main_popup") {
        let _ = window.close();
        let _ = window.destroy();
    }
    Ok(())
}

#[tauri::command]
pub async fn set_check_updates_on_startup(enabled: bool) -> CommandResult<()> {
    ConfigManager::get()
        .set_check_updates_on_startup(enabled)
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn set_auto_install_updates(enabled: bool) -> CommandResult<()> {
    ConfigManager::get()
        .set_auto_install_updates(enabled)
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn open_log_folder() -> CommandResult<()> {
    let log_dir = ConfigManager::get_log_dir();
    if !log_dir.exists() {
        std::fs::create_dir_all(&log_dir).map_err(|e| e.to_string())?;
    }
    showfile::show_path_in_file_manager(log_dir.display().to_string());
    Ok(())
}

#[derive(serde::Serialize)]
pub struct UserProfile {
    pub user: cloudreve_api::models::user::User,
    pub avatar_url: String,
    pub profile_url: String,
}

#[tauri::command]
pub async fn get_user_profile(state: State<'_, AppStateHandle>) -> CommandResult<Option<UserProfile>> {
    let app_state = state.get().ok_or_else(|| "App not yet initialized".to_string())?;
    let drives = app_state.drive_manager.get_drives_info().await.map_err(|e| e.to_string())?;
    let first = match drives.first() {
        Some(d) => d,
        None => return Ok(None),
    };
    let mount = app_state.drive_manager.get_drive(&first.id).await
        .ok_or_else(|| "Drive not found".to_string())?;
    let user = mount.cr_client.get_user_me().await.map_err(|e| e.to_string())?;
    let avatar_url = format!("{}/api/v4/user/avatar/{}", first.instance_url, user.id);
    let profile_url = format!("{}/profile/{}", first.instance_url, user.id);
    Ok(Some(UserProfile {
        user,
        avatar_url,
        profile_url,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The settings window and the popup read these exact field names and
    /// values (`ui/src/pages/settings/types.ts`, `ui/src/pages/popup/types.ts`):
    /// a drive that could not be mounted must reach them as
    /// `status: "mount_failed"` with its explanation, plus the count of
    /// changes not uploaded yet that the remove dialog warns about.
    #[test]
    fn a_drive_that_failed_to_mount_reaches_the_ui_with_its_reason() {
        let info = DriveInfo {
            id: "d1".into(),
            name: "Work".into(),
            instance_url: "https://cloud.example".into(),
            sync_path: "/home/ana/Cloud".into(),
            icon_path: None,
            remote_path: "cloudreve://my".into(),
            raw_icon_path: None,
            enabled: true,
            paused: false,
            user_id: "u".into(),
            status: cloudreve_sync::DriveInfoStatus::MountFailed,
            capacity: None,
            mode: DriveMode::OnDemand,
            mount_error: Some("Files on demand needs FUSE".into()),
            unsynced_files: 3,
        };
        let json = serde_json::to_value(&info).unwrap();
        assert_eq!(json["status"], "mount_failed");
        assert_eq!(json["mode"], "on_demand");
        assert_eq!(json["mount_error"], "Files on demand needs FUSE");
        assert_eq!(json["unsynced_files"], 3);

        let summary = StatusSummary {
            drives: vec![],
            active_tasks: vec![],
            finished_tasks: vec![],
            has_ever_synced: true,
            conflicts: vec![],
            paused_drives: vec![],
            pending_uploads: [("d1".to_string(), 2u64)].into_iter().collect(),
            mount_errors: [("d1".to_string(), "reason".to_string())].into_iter().collect(),
            upload_problems: [("d1".to_string(), "storage full".to_string())].into_iter().collect(),
            expired_drives: vec!["d2".into()],
            online: false,
        };
        let json = serde_json::to_value(&summary).unwrap();
        assert_eq!(json["mount_errors"]["d1"], "reason");
        assert_eq!(json["pending_uploads"]["d1"], 2);
        assert_eq!(json["upload_problems"]["d1"], "storage full");
        assert_eq!(json["expired_drives"][0], "d2");
        assert_eq!(json["online"], false);
    }

    /// The settings window tells "changes would be lost" (it asks) from any
    /// other failure (it shows the message) by these exact fields
    /// (`RemoveDriveError` in `ui/src/pages/settings/types.ts`).
    #[test]
    fn the_ui_can_tell_changes_not_uploaded_from_a_failed_removal() {
        let json = |e: RemoveDriveError| serde_json::to_value(e).unwrap();
        assert_eq!(
            json(RemoveDriveError::UnsyncedChanges { count: 3 }),
            serde_json::json!({ "kind": "unsynced_changes", "count": 3 })
        );
        assert_eq!(
            json(RemoveDriveError::Failed { message: "disk full".into() }),
            serde_json::json!({ "kind": "failed", "message": "disk full" })
        );
    }

    /// "Reauthorize" while the add-drive window is open sends that window to
    /// the reauthorize page: same document, only the route changes, and the
    /// site and drive name reach it still encoded (they are path segments).
    #[test]
    fn an_open_drive_window_is_sent_to_the_reauthorize_route() {
        let open = tauri::Url::parse("tauri://localhost/index.html/#/add-drive?lng=fr").unwrap();
        let next = at_route_of(
            open,
            "index.html/#/reauthorize/d1/https%3A%2F%2Fcloud.example/My%20Drive%20%231?lng=fr&n=7",
        );
        assert_eq!(
            next.as_str(),
            "tauri://localhost/index.html/#/reauthorize/d1/https%3A%2F%2Fcloud.example/My%20Drive%20%231?lng=fr&n=7"
        );
    }

    /// `AddDriveArgs.mode` must default to `FullMirror` when the field is
    /// absent (old/naive callers, and today's actual `AddDrive.tsx` before
    /// this task wires the selector) and must carry `OnDemand` through when
    /// present. Exercises `build_drive_config`, the exact helper `add_drive`
    /// calls, so this cannot pass while the command still hardcodes the mode.
    #[test]
    fn add_drive_args_mode_defaults_to_full_mirror_and_threads_on_demand() {
        let with_mode: AddDriveArgs = serde_json::from_str(
            r#"{
                "site_url": "https://example.com",
                "access_token": "at",
                "refresh_token": "rt",
                "access_token_expires": 3600,
                "refresh_token_expires": 3600,
                "drive_name": "My Drive",
                "remote_path": "/",
                "local_path": "/tmp/drive",
                "user_id": "u1",
                "mode": "on_demand"
            }"#,
        )
        .expect("valid AddDriveArgs JSON with mode");
        assert_eq!(with_mode.mode, DriveMode::OnDemand);

        let without_mode: AddDriveArgs = serde_json::from_str(
            r#"{
                "site_url": "https://example.com",
                "access_token": "at",
                "refresh_token": "rt",
                "access_token_expires": 3600,
                "refresh_token_expires": 3600,
                "drive_name": "My Drive",
                "remote_path": "/",
                "local_path": "/tmp/drive",
                "user_id": "u1"
            }"#,
        )
        .expect("valid AddDriveArgs JSON without mode");
        assert_eq!(without_mode.mode, DriveMode::FullMirror);

        let credentials = Credentials {
            access_token: Some("at".into()),
            refresh_token: "rt".into(),
            access_expires: Some("2030-01-01T00:00:00Z".into()),
            refresh_expires: "2030-01-01T00:00:00Z".into(),
        };

        let on_demand_config = build_drive_config(
            "drive-1".into(),
            "sse-1".into(),
            with_mode,
            credentials.clone(),
        );
        assert_eq!(on_demand_config.mode, DriveMode::OnDemand);

        let mirror_config = build_drive_config(
            "drive-2".into(),
            "sse-2".into(),
            without_mode,
            credentials,
        );
        assert_eq!(mirror_config.mode, DriveMode::FullMirror);
        // Every new drive shows in the sidebar until the user says otherwise.
        assert!(mirror_config.sidebar.enabled && !mirror_config.sidebar.added);
        assert!(on_demand_config.sidebar.enabled && !on_demand_config.sidebar.added);
    }

    fn add_args(extra: &str) -> AddDriveArgs {
        serde_json::from_str(&format!(
            r#"{{
                "site_url": "https://example.com",
                "access_token": "at",
                "refresh_token": "rt",
                "access_token_expires": 3600,
                "refresh_token_expires": 3600,
                "drive_name": "My Drive",
                "remote_path": "/",
                "local_path": "/tmp/drive",
                "user_id": "u1"{extra}
            }}"#
        ))
        .expect("valid AddDriveArgs JSON")
    }

    fn some_credentials() -> Credentials {
        Credentials {
            access_token: Some("at".into()),
            refresh_token: "rt".into(),
            access_expires: Some("2030-01-01T00:00:00Z".into()),
            refresh_expires: "2030-01-01T00:00:00Z".into(),
        }
    }

    /// A new mirror drive sends local deletes and renames to the server
    /// unless the user switched it off in the add-drive window; an
    /// on-demand drive has no such switch (its volume always does), so it
    /// never stores it on. Existing drives are covered in `cloudreve-sync`
    /// (`propagate_switch.rs`): a saved drive without the key loads off.
    #[test]
    fn a_new_mirror_drive_propagates_deletes_unless_switched_off_in_the_add_window() {
        let build = |args| build_drive_config("d".into(), "s".into(), args, some_credentials());

        assert!(build(add_args("")).propagate_deletes, "a caller that does not say must get the default: on");
        assert!(build(add_args(r#", "propagate_deletes": true"#)).propagate_deletes);
        assert!(!build(add_args(r#", "propagate_deletes": false"#)).propagate_deletes);
        assert!(!build(add_args(r#", "mode": "on_demand", "propagate_deletes": true"#)).propagate_deletes);
    }

    /// The Settings dialog displays whatever this command returns, and nothing
    /// else describes the built-in rules. Wiring it to the drive's own list, or
    /// to an empty vector, would put the defaults back out of sight — a file
    /// that stops syncing then has no visible cause anywhere in the app.
    ///
    /// That the list is complete and faithful to what the engine applies is
    /// pinned in `cloudreve_sync::drive::ignore`; what is checked here is that
    /// this boundary hands that list over at all.
    #[test]
    fn the_settings_dialog_is_given_the_built_in_rules() {
        let shown = super::get_default_ignore_patterns();

        for expected in [".DS_Store", "Thumbs.db", ".Spotlight-V100"] {
            assert!(
                shown.iter().any(|p| p == expected),
                "the dialog is never told about `{expected}`: {shown:?}"
            );
        }
    }
}
