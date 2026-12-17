import {
  Box,
  Typography,
  Switch,
  Divider,
  Link,
  Select,
  MenuItem,
  FormControl,
  TextField,
} from "@mui/material";
import { useEffect, useState } from "react";
import { useTranslation } from "react-i18next";
import { invoke } from "@tauri-apps/api/core";
import { languages } from "../../i18n";

interface SettingItemProps {
  title: string;
  description?: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
  disabled?: boolean;
  isLast?: boolean;
}

function SettingItem({
  title,
  description,
  checked,
  onChange,
  disabled,
  isLast,
}: SettingItemProps) {
  return (
    <>
      <Box
        sx={{
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          py: 1.5,
          px: 2,
        }}
      >
        <Box sx={{ flex: 1, minWidth: 0, mr: 2 }}>
          <Typography variant="body2">{title}</Typography>
          {description && (
            <Typography variant="caption" color="text.secondary">
              {description}
            </Typography>
          )}
        </Box>
        <Switch
          checked={checked}
          onChange={(e) => onChange(e.target.checked)}
          disabled={disabled}
        />
      </Box>
      {!isLast && <Divider />}
    </>
  );
}

interface SettingSelectItemProps {
  title: string;
  description?: string;
  value: string;
  options: { value: string; label: string }[];
  onChange: (value: string) => void;
  disabled?: boolean;
  isLast?: boolean;
}

function SettingSelectItem({
  title,
  description,
  value,
  options,
  onChange,
  disabled,
  isLast,
}: SettingSelectItemProps) {
  return (
    <>
      <Box
        sx={{
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          py: 1.5,
          px: 2,
        }}
      >
        <Box sx={{ flex: 1, minWidth: 0, mr: 2 }}>
          <Typography variant="body2">{title}</Typography>
          {description && (
            <Typography variant="caption" color="text.secondary">
              {description}
            </Typography>
          )}
        </Box>
        <FormControl size="small" sx={{ minWidth: 100 }}>
          <Select
            value={value}
            onChange={(e) => onChange(e.target.value)}
            disabled={disabled}
            size="small"
          >
            {options.map((option) => (
              <MenuItem key={option.value} value={option.value}>
                {option.label}
              </MenuItem>
            ))}
          </Select>
        </FormControl>
      </Box>
      {!isLast && <Divider />}
    </>
  );
}

interface SettingActionItemProps {
  title: string;
  description?: string;
  actionLabel: string;
  onAction: () => void;
  disabled?: boolean;
  isLast?: boolean;
}

function SettingActionItem({
  title,
  description,
  actionLabel,
  onAction,
  disabled,
  isLast,
}: SettingActionItemProps) {
  return (
    <>
      <Box
        sx={{
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          py: 1.5,
          px: 2,
        }}
      >
        <Box sx={{ flex: 1, minWidth: 0, mr: 2 }}>
          <Typography variant="body2">{title}</Typography>
          {description && (
            <Typography variant="caption" color="text.secondary">
              {description}
            </Typography>
          )}
        </Box>
        <Link
          component="button"
          variant="body2"
          onClick={onAction}
          disabled={disabled}
          sx={{ whiteSpace: "nowrap" }}
        >
          {actionLabel}
        </Link>
      </Box>
      {!isLast && <Divider />}
    </>
  );
}

interface SettingsGroupProps {
  title: string;
  children: React.ReactNode;
}

function SettingsGroup({ title, children }: SettingsGroupProps) {
  return (
    <Box sx={{ mb: 3 }}>
      <Typography
        variant="caption"
        color="text.secondary"
        sx={{ mb: 1, display: "block", px: 0.5 }}
      >
        {title}
      </Typography>
      <Box
        sx={{
          borderRadius: 1,
          overflow: "hidden",
          border: 1,
          borderColor: "divider",
          bgcolor: (theme) =>
            theme.palette.mode === "light"
              ? theme.palette.grey[50]
              : theme.palette.grey[900],
        }}
      >
        {children}
      </Box>
    </Box>
  );
}

interface GeneralSettings {
  notify_credential_expired: boolean;
  notify_file_conflict: boolean;
  fast_popup_launch: boolean;
  log_to_file: boolean;
  log_level: string;
  log_retention_days: number;
  log_dir: string;
  language: string | null;
  heartbeat_interval: number;
  check_updates_on_startup: boolean;
  auto_install_updates: boolean;
  package_managed: boolean;
}

const LOG_LEVELS = [
  { value: "trace", label: "Trace" },
  { value: "debug", label: "Debug" },
  { value: "info", label: "Info" },
  { value: "warn", label: "Warn" },
  { value: "error", label: "Error" },
];

// Includes 5 and 10, the old "max log files" choices a migrated config can hold.
const RETENTION_DAYS_OPTIONS = ["3", "5", "7", "10", "14", "30"].map((value) => ({ value, label: value }));

export default function GeneralSection() {
  const { t, i18n } = useTranslation();
  const [autoStart, setAutoStart] = useState(true);
  const [notifyCredentialExpired, setNotifyCredentialExpired] = useState(true);
  const [notifyFileConflict, setNotifyFileConflict] = useState(true);
  const [fastPopupLaunch, setFastPopupLaunch] = useState(true);
  const [logToFile, setLogToFile] = useState(true);
  const [logLevel, setLogLevel] = useState("info");
  const [logRetentionDays, setLogRetentionDays] = useState(7);
  const [logDir, setLogDir] = useState("");
  const [language, setLanguage] = useState<string | null>(null);
  const [heartbeatInterval, setHeartbeatInterval] = useState(15);
  const [checkUpdatesOnStartup, setCheckUpdatesOnStartup] = useState(true);
  const [autoInstallUpdates, setAutoInstallUpdates] = useState(false);
  const [packageManaged, setPackageManaged] = useState(false);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    const loadSettings = async () => {
      try {
        const [enabled, settings] = await Promise.all([
          invoke<boolean>("get_auto_start_enabled"),
          invoke<GeneralSettings>("get_general_settings"),
        ]);
        setAutoStart(enabled);
        setNotifyCredentialExpired(settings.notify_credential_expired);
        setNotifyFileConflict(settings.notify_file_conflict);
        setFastPopupLaunch(settings.fast_popup_launch);
        setLogToFile(settings.log_to_file);
        setLogLevel(settings.log_level);
        setLogRetentionDays(settings.log_retention_days);
        setLogDir(settings.log_dir);
        setLanguage(settings.language);
        setHeartbeatInterval(settings.heartbeat_interval);
        setCheckUpdatesOnStartup(settings.check_updates_on_startup);
        setAutoInstallUpdates(settings.auto_install_updates);
        setPackageManaged(settings.package_managed);
      } catch (error) {
        console.error("Failed to load settings:", error);
      } finally {
        setLoading(false);
      }
    };
    loadSettings();
  }, []);

  const handleAutoStartChange = async (checked: boolean) => {
    const previousValue = autoStart;
    setAutoStart(checked);
    try {
      // set_auto_start returns the actual state after the operation
      // (may differ from requested if user denies permission)
      const actualState = await invoke<boolean>("set_auto_start", { enabled: checked });
      setAutoStart(actualState);
    } catch (error) {
      console.error("Failed to change autostart setting:", error);
      setAutoStart(previousValue);
    }
  };

  const handleNotifyCredentialExpiredChange = async (checked: boolean) => {
    const previousValue = notifyCredentialExpired;
    setNotifyCredentialExpired(checked);
    try {
      await invoke("set_notify_credential_expired", { enabled: checked });
    } catch (error) {
      console.error("Failed to change notification setting:", error);
      setNotifyCredentialExpired(previousValue);
    }
  };

  const handleNotifyFileConflictChange = async (checked: boolean) => {
    const previousValue = notifyFileConflict;
    setNotifyFileConflict(checked);
    try {
      await invoke("set_notify_file_conflict", { enabled: checked });
    } catch (error) {
      console.error("Failed to change notification setting:", error);
      setNotifyFileConflict(previousValue);
    }
  };

  const handleFastPopupLaunchChange = async (checked: boolean) => {
    const previousValue = fastPopupLaunch;
    setFastPopupLaunch(checked);
    try {
      await invoke("set_fast_popup_launch", { enabled: checked });
    } catch (error) {
      console.error("Failed to change fast popup setting:", error);
      setFastPopupLaunch(previousValue);
    }
  };

  const handleLogToFileChange = async (checked: boolean) => {
    const previousValue = logToFile;
    setLogToFile(checked);
    try {
      await invoke("set_log_to_file", { enabled: checked });
    } catch (error) {
      console.error("Failed to change log to file setting:", error);
      setLogToFile(previousValue);
    }
  };

  const handleLogLevelChange = async (value: string) => {
    const previousValue = logLevel;
    setLogLevel(value);
    try {
      await invoke("set_log_level", { level: value });
    } catch (error) {
      console.error("Failed to change log level:", error);
      setLogLevel(previousValue);
    }
  };

  const handleLogRetentionDaysChange = async (value: string) => {
    const numValue = parseInt(value, 10);
    const previousValue = logRetentionDays;
    setLogRetentionDays(numValue);
    try {
      await invoke("set_log_retention_days", { days: numValue });
    } catch (error) {
      console.error("Failed to change log retention:", error);
      setLogRetentionDays(previousValue);
    }
  };

  const handleOpenLogFolder = async () => {
    try {
      await invoke("open_log_folder");
    } catch (error) {
      console.error("Failed to open log folder:", error);
    }
  };

  const handleLanguageChange = async (value: string) => {
    // "auto" means use system default (null in config)
    const newLanguage = value === "auto" ? null : value;
    const previousValue = language;
    setLanguage(newLanguage);
    try {
      // Update backend config and rust_i18n
      await invoke("set_language", { language: newLanguage });
      // Update frontend i18n without refresh
      const effectiveLanguage = newLanguage ?? navigator.language;
      await i18n.changeLanguage(effectiveLanguage);
    } catch (error) {
      console.error("Failed to change language:", error);
      setLanguage(previousValue);
    }
  };

  // Get the current language value for the select, "auto" if null
  const currentLanguageValue = language ?? "auto";

  const handleCheckUpdatesOnStartupChange = async (checked: boolean) => {
    const previousValue = checkUpdatesOnStartup;
    setCheckUpdatesOnStartup(checked);
    try {
      await invoke("set_check_updates_on_startup", { enabled: checked });
    } catch (error) {
      console.error("Failed to change auto update check setting:", error);
      setCheckUpdatesOnStartup(previousValue);
    }
  };

  const handleAutoInstallUpdatesChange = async (checked: boolean) => {
    const previousValue = autoInstallUpdates;
    setAutoInstallUpdates(checked);
    try {
      await invoke("set_auto_install_updates", { enabled: checked });
    } catch (error) {
      console.error("Failed to change auto install setting:", error);
      setAutoInstallUpdates(previousValue);
    }
  };

  const handleHeartbeatIntervalChange = async (value: string) => {
    const numValue = parseInt(value, 10);
    if (isNaN(numValue)) return;
    const clamped = Math.max(10, Math.min(120, numValue));
    const previousValue = heartbeatInterval;
    setHeartbeatInterval(clamped);
    try {
      await invoke("set_heartbeat_interval", { secs: clamped });
    } catch (error) {
      console.error("Failed to change heartbeat interval:", error);
      setHeartbeatInterval(previousValue);
    }
  };

  return (
    <Box>
      <SettingsGroup title={t("settings.launchSettings")}>
        {/* Package-managed builds (Nix...) start through their package, see packaging.rs */}
        {!packageManaged && (
          <SettingItem
            title={t("settings.autoStart")}
            description={t("settings.autoStartDescription")}
            checked={autoStart}
            onChange={handleAutoStartChange}
            disabled={loading}
            isLast={false}
          />
        )}
        <SettingItem
          title={t("settings.fastPopupLaunch")}
          description={t("settings.fastPopupLaunchDescription")}
          checked={fastPopupLaunch}
          onChange={handleFastPopupLaunchChange}
          disabled={loading}
          isLast={true}
        />
      </SettingsGroup>

      {!packageManaged && (
        <SettingsGroup title={t("settings.updateSettings")}>
          <SettingItem
            title={t("settings.checkUpdatesOnStartup")}
            description={t("settings.checkUpdatesOnStartupDescription")}
            checked={checkUpdatesOnStartup}
            onChange={handleCheckUpdatesOnStartupChange}
            disabled={loading}
            isLast={false}
          />
          <SettingItem
            title={t("settings.autoInstallUpdates")}
            description={t("settings.autoInstallUpdatesDescription")}
            checked={autoInstallUpdates}
            onChange={handleAutoInstallUpdatesChange}
            disabled={loading || !checkUpdatesOnStartup}
            isLast={true}
          />
        </SettingsGroup>
      )}

      <SettingsGroup title={t("settings.languageSettings")}>
        <SettingSelectItem
          title={t("settings.language")}
          description={t("settings.languageDescription")}
          value={currentLanguageValue}
          options={[
            { value: "auto", label: t("settings.languageAuto") },
            ...languages.map((lang) => ({
              value: lang.code,
              label: lang.displayName,
            })),
          ]}
          onChange={handleLanguageChange}
          disabled={loading}
          isLast={true}
        />
      </SettingsGroup>

      <SettingsGroup title={t("settings.notificationSettings")}>
        <SettingItem
          title={t("settings.notifyCredentialExpired")}
          description={t("settings.notifyCredentialExpiredDescription")}
          checked={notifyCredentialExpired}
          onChange={handleNotifyCredentialExpiredChange}
          disabled={loading}
          isLast={false}
        />
        <SettingItem
          title={t("settings.notifyFileConflict")}
          description={t("settings.notifyFileConflictDescription")}
          checked={notifyFileConflict}
          onChange={handleNotifyFileConflictChange}
          disabled={loading}
          isLast={true}
        />
      </SettingsGroup>

      <SettingsGroup title={t("settings.networkSettings")}>
        <Box
          sx={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            py: 1.5,
            px: 2,
          }}
        >
          <Box sx={{ flex: 1, minWidth: 0, mr: 2 }}>
            <Typography variant="body2">
              {t("settings.heartbeatInterval")}
            </Typography>
            <Typography variant="caption" color="text.secondary">
              {t("settings.heartbeatIntervalDescription")}
            </Typography>
          </Box>
          <TextField
            type="number"
            size="small"
            value={heartbeatInterval}
            onChange={(e) => handleHeartbeatIntervalChange(e.target.value)}
            slotProps={{ htmlInput: { min: 10, max: 120 } }}
            sx={{ width: 80 }}
            disabled={loading}
          />
        </Box>
      </SettingsGroup>

      <SettingsGroup title={t("settings.logSettings")}>
        <SettingActionItem
          title={t("settings.logFolder")}
          description={logDir}
          actionLabel={t("settings.openFolder")}
          onAction={handleOpenLogFolder}
          disabled={loading}
          isLast={false}
        />
        <SettingItem
          title={t("settings.logToFile")}
          description={t("settings.logToFileDescription")}
          checked={logToFile}
          onChange={handleLogToFileChange}
          disabled={loading}
          isLast={false}
        />
        <SettingSelectItem
          title={t("settings.logLevel")}
          description={t("settings.logLevelDescription")}
          value={logLevel}
          options={LOG_LEVELS}
          onChange={handleLogLevelChange}
          disabled={loading}
          isLast={false}
        />
        <SettingSelectItem
          title={t("settings.logRetentionDays")}
          description={t("settings.logRetentionDaysDescription")}
          value={logRetentionDays.toString()}
          options={RETENTION_DAYS_OPTIONS}
          onChange={handleLogRetentionDaysChange}
          disabled={loading}
          isLast={true}
        />
      </SettingsGroup>
    </Box>
  );
}
