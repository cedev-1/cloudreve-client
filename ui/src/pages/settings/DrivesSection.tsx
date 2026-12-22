import {
  Alert,
  Box,
  Button,
  Card,
  CardContent,
  Chip,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  Typography,
  LinearProgress,
  Stack,
  TextField,
  Tooltip,
  Link,
  Divider,
  FormControlLabel,
  Switch,
} from "@mui/material";
import {
  FolderOpen as FolderOpenIcon,
  LanguageRounded,
  FolderOpenRounded,
  Add as AddIcon,
  DeleteOutlineRounded,
  RefreshRounded,
  FilterListRounded,
  SyncRounded,
  CloudQueueRounded,
} from "@mui/icons-material";
import { useCallback, useEffect, useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import { invoke } from "@tauri-apps/api/core";
import { convertFileSrc } from "@tauri-apps/api/core";
import { openUrl } from "@tauri-apps/plugin-opener";
import { getCurrentWindow } from "@tauri-apps/api/window";
import type { DriveInfo, DriveMode, RemoveDriveError } from "./types";
import {  SecondaryButton, SecondaryErrorButton } from "../../common/StyledComponent";
import { ask } from '@tauri-apps/plugin-dialog';
import { platform } from "@tauri-apps/plugin-os";
import { displayRemotePath } from "../../utils/remotePath";

interface DriveInfoResponse {
  id: string;
  name: string;
  instance_url: string;
  sync_path: string;
  icon_path?: string;
  raw_icon_path?: string;
  remote_path: string;
  enabled: boolean;
  user_id: string;
  status: string;
  capacity?: {
    total: number;
    used: number;
    label: string;
  };
  mode: DriveMode;
  mount_error?: string | null;
  unsynced_files?: number;
}

export default function DrivesSection() {
  const { t } = useTranslation();
  const [drives, setDrives] = useState<DriveInfo[]>([]);
  const [loading, setLoading] = useState(true);
  // Why the drives could not be read last time: not the same as having none.
  const [loadError, setLoadError] = useState<string | null>(null);
  const isFetchingRef = useRef(false);
  const [editingDriveId, setEditingDriveId] = useState<string | null>(null);
  const [patternsText, setPatternsText] = useState("");
  const [maxFileSize, setMaxFileSize] = useState<number>(3072);
  // Drive folder in the Finder / file manager sidebar, per drive: a switch
  // on each drive card, for mirror and on-demand drives alike (the drive
  // settings dialog only exists for mirror drives).
  const [sidebarShown, setSidebarShown] = useState<Record<string, boolean>>({});
  // Already localized by the backend (`sidebarUpdateFailed`).
  const [sidebarErrors, setSidebarErrors] = useState<Record<string, string>>({});
  // Mirror drives: whether a local delete or rename is sent to the server.
  const [propagate, setPropagate] = useState<Record<string, boolean>>({});
  const [propagateErrors, setPropagateErrors] = useState<Record<string, string>>({});
  const [saving, setSaving] = useState(false);
  const [patternsError, setPatternsError] = useState<string | null>(null);
  const [defaultPatterns, setDefaultPatterns] = useState<string[]>([]);

  const loadDrives = useCallback(async () => {
    const result = await invoke<DriveInfoResponse[]>("get_drives_info");
    const loaded = result.map((drive) => ({
      ...drive,
      status: drive.status as DriveInfo["status"],
    }));
    setDrives(loaded);
    setLoadError(null);
    return loaded;
  }, []);

  const fetchDrives = useCallback(async () => {
    if (isFetchingRef.current) return;

    isFetchingRef.current = true;
    try {
      await loadDrives();
    } catch (error) {
      setLoadError(String(error));
    } finally {
      isFetchingRef.current = false;
      setLoading(false);
    }
  }, [loadDrives]);

  // Again each time the window gets the focus back (from the browser after
  // signing in again, from the drive folder...): it can stay open for hours.
  useEffect(() => {
    fetchDrives();
    const unlisten = getCurrentWindow().onFocusChanged(({ payload: focused }) => {
      if (focused) fetchDrives();
    });
    return () => {
      unlisten.then((fn) => fn());
    };
  }, [fetchDrives]);

  useEffect(() => {
    const unknown = drives.filter((d) => !(d.id in sidebarShown));
    if (unknown.length === 0) return;
    Promise.all(
      unknown.map((d) =>
        invoke<boolean>("get_drive_sidebar", { driveId: d.id })
          .catch(() => true)
          .then((shown) => [d.id, shown] as const)
      )
    ).then((entries) =>
      setSidebarShown((prev) => ({ ...prev, ...Object.fromEntries(entries) }))
    );
  }, [drives, sidebarShown]);

  useEffect(() => {
    const unknown = drives.filter((d) => d.mode !== "on_demand" && !(d.id in propagate));
    if (unknown.length === 0) return;
    Promise.all(
      unknown.map((d) =>
        invoke<boolean>("get_drive_propagate_deletes", { driveId: d.id })
          .catch(() => false)
          .then((on) => [d.id, on] as const)
      )
    ).then((entries) =>
      setPropagate((prev) => ({ ...prev, ...Object.fromEntries(entries) }))
    );
  }, [drives, propagate]);

  const handleTogglePropagate = async (driveId: string, enabled: boolean) => {
    setPropagate((prev) => ({ ...prev, [driveId]: enabled }));
    setPropagateErrors((prev) => {
      const rest = { ...prev };
      delete rest[driveId];
      return rest;
    });
    try {
      await invoke("set_drive_propagate_deletes", { driveId, enabled });
    } catch (error) {
      setPropagate((prev) => ({ ...prev, [driveId]: !enabled }));
      setPropagateErrors((prev) => ({ ...prev, [driveId]: String(error) }));
    }
  };

  const handleToggleSidebar = async (driveId: string, enabled: boolean) => {
    setSidebarShown((prev) => ({ ...prev, [driveId]: enabled }));
    setSidebarErrors((prev) => {
      const rest = { ...prev };
      delete rest[driveId];
      return rest;
    });
    try {
      await invoke("set_drive_sidebar", { driveId, enabled });
    } catch (error) {
      setSidebarShown((prev) => ({ ...prev, [driveId]: !enabled }));
      setSidebarErrors((prev) => ({ ...prev, [driveId]: String(error) }));
    }
  };

  // The drive being removed (the backend gives uploads under way up to 20 s),
  // and why the last removal or Retry failed. Not on the drive's card: a drive
  // whose removal failed half-way has none anymore.
  const [removing, setRemoving] = useState<string | null>(null);
  const [actionError, setActionError] = useState<{ text: string; reason: string } | null>(null);

  const handleDelete = async (listed: DriveInfo) => {
    setActionError(null);
    let drive: DriveInfo | undefined = listed;
    try {
      drive = (await loadDrives()).find((d) => d.id === listed.id);
    } catch {
      // Go on with what is on screen: the backend counts again anyway.
    }
    if (!drive) return;
    const { id, name } = drive;
    const unsynced = drive.unsynced_files ?? 0;
    // On-demand: say what happens to the files (they stay in the cloud, the
    // folder empties) and warn loudly about changes not uploaded yet.
    let message =
      drive.mode !== "on_demand"
        ? t("settings.deleteDriveConfirm", { name: drive.name })
        : unsynced > 0
          ? t("settings.deleteOnDemandDriveUnsynced", { name: drive.name, count: unsynced })
          : t("settings.deleteOnDemandDriveConfirm", { name: drive.name });
    // Accepted only by answering the question that says so.
    let force = unsynced > 0;
    let done = false;
    while (!done) {
      const confirmed = await ask(message, {
        title: t("settings.deleteDrive"),
        kind: "warning",
      });
      if (!confirmed) return;

      setRemoving(id);
      done = true;
      try {
        await invoke("remove_drive", { driveId: id, force });
      } catch (e) {
        const error = e as RemoveDriveError;
        if (error?.kind === "unsynced_changes") {
          // Changed since the question was asked: ask the right one.
          message = t("settings.deleteOnDemandDriveUnsynced", { name, count: error.count });
          force = true;
          done = false;
        } else {
          const reason = error?.kind === "failed" ? error.message : String(e);
          setActionError({ reason, text: t("settings.deleteDriveFailed", { name, message: reason }) });
        }
      } finally {
        setRemoving(null);
      }
    }
    await fetchDrives();
  };

  // "Retry" for an on-demand drive that could not be mounted. The backend
  // answers with the same plain-language explanation when it fails again.
  const [retrying, setRetrying] = useState<string | null>(null);
  const handleRetryMount = async ({ id, name }: DriveInfo) => {
    setRetrying(id);
    setActionError(null);
    try {
      await invoke("resume_sync", { driveId: id });
    } catch (error) {
      const reason = String(error);
      setActionError({ reason, text: t("popup.resumeFailed", { name, message: reason }) });
    } finally {
      setRetrying(null);
      await fetchDrives();
    }
  };

  const handleReauthorize = async (drive: DriveInfo) => {
    try {
      await invoke("show_reauthorize_window", {
        driveId: drive.id,
        siteUrl: drive.instance_url,
        driveName: drive.name,
      });
    } catch (error) {
      console.error("Failed to open reauthorize window:", error);
    }
  };

  const handleOpenFolder = async (path: string) => {
    try {
      await invoke("show_file_in_explorer", { path });
    } catch (error) {
      console.error("Failed to open folder:", error);
    }
  };

  const handleOpenSite = async (url: string) => {
    try {
      await openUrl(url);
    } catch (error) {
      console.error("Failed to open site:", error);
    }
  };

  const handleAddDrive = async () => {
    try {
      await invoke("show_add_drive_window");
    } catch (error) {
      console.error("Failed to open add drive window:", error);
    }
  };

  const handleEditIgnorePatterns = async (driveId: string) => {
    try {
      const [patterns, maxMb] = await Promise.all([
        invoke<string[]>("get_ignore_patterns", { driveId }),
        invoke<number>("get_drive_max_file_size", { driveId }),
      ]);
      // The built-in list is informational: failing to fetch it must not
      // keep the dialog from opening.
      invoke<string[]>("get_default_ignore_patterns")
        .then(setDefaultPatterns)
        .catch(() => setDefaultPatterns([]));
      setPatternsText(patterns.join("\n"));
      setMaxFileSize(Number(maxMb) || 3072);
      setPatternsError(null);
      setEditingDriveId(driveId);
    } catch (error) {
      console.error("Failed to get ignore patterns:", error);
    }
  };

  const handleSavePatterns = async () => {
    if (!editingDriveId) return;
    setSaving(true);
    setPatternsError(null);
    try {
      const patterns = patternsText
        .split("\n")
        .map((line) => line.trimEnd())
        .filter((line) => line.length > 0);
      await invoke("set_ignore_patterns", {
        driveId: editingDriveId,
        patterns,
      });
      await invoke("set_drive_max_file_size", {
        driveId: editingDriveId,
        maxMb: Math.max(0, Math.floor(maxFileSize)),
      });
      setEditingDriveId(null);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      setPatternsError(message);
    } finally {
      setSaving(false);
    }
  };

  const handleCloseDialog = () => {
    setEditingDriveId(null);
    setPatternsText("");
    setPatternsError(null);
    setSaving(false);
  };

  const getStatusColor = (status: DriveInfo["status"]) => {
    switch (status) {
      case "active":
        return "#4caf50"; // green
      case "event_push_lost":
        return "#ff9800"; // orange
      case "offline":
        return "#ff9800"; // orange
      case "credential_expired":
        return "#f44336"; // red
      case "mount_failed":
        return "#f44336"; // red
      default:
        return "#9e9e9e"; // grey
    }
  };

  const getFolderName = (path: string) => {
    const parts = path.replace(/\\/g, "/").split("/");
    return parts[parts.length - 1] || path;
  };

  const getModeLabel = (mode: DriveMode) =>
    mode === "on_demand"
      ? t("settings.driveMode.onDemand")
      : t("settings.driveMode.mirror");

  const getStatusLabel = (status: DriveInfo["status"]) => {
    switch (status) {
      case "active":
        return t("settings.driveStatus.active");
      case "paused":
        return t("settings.driveStatus.paused");
      case "event_push_lost":
        return t("settings.driveStatus.eventPushLost");
      case "offline":
        return t("settings.driveStatus.offline");
      case "credential_expired":
        return t("settings.driveStatus.credentialExpired");
      case "mount_failed":
        return t("settings.driveStatus.mountFailed");
      default:
        return status;
    }
  };

  if (loading) {
    return (
      <Box>
      </Box>
    );
  }

  return (
    <Box>
      {/* Not when a card already gives that reason (a Retry that failed). */}
      {actionError && !drives.some((d) => d.mount_error === actionError.reason) && (
        <Alert severity="error" sx={{ mb: 2 }} onClose={() => setActionError(null)}>
          {actionError.text}
        </Alert>
      )}
      {loadError && (
        <Alert
          severity="error"
          sx={{ mb: 2 }}
          action={
            <Button color="inherit" size="small" onClick={fetchDrives}>
              {t("settings.retryMount")}
            </Button>
          }
        >
          {t("settings.drivesLoadFailed", { message: loadError })}
        </Alert>
      )}
      {drives.length === 0 ? (
        !loadError && (
          <Typography variant="body2" color="text.secondary">
            {t("settings.noDrives")}
          </Typography>
        )
      ) : (
        <Stack spacing={2}>
          {drives.map((drive) => (
            <Card key={drive.id} variant="outlined">
              <CardContent sx={{ pb: "16px!important" }}>
                <Box
                  sx={{
                    display: "flex",
                    alignItems: "flex-start",
                    gap: 2,
                  }}
                >
                  {/* Drive Icon */}
                  <Box
                    sx={{
                      width: 48,
                      height: 48,
                      borderRadius: 1,
                      overflow: "hidden",
                      flexShrink: 0,
                      bgcolor: "action.hover",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center",
                    }}
                  >
                    {drive.raw_icon_path ? (
                      <img
                        src={convertFileSrc(drive.raw_icon_path)}
                        alt=""
                        style={{ width: 40, height: 40, objectFit: "contain" }}
                      />
                    ) : (
                      <FolderOpenIcon sx={{ fontSize: 32, color: "text.secondary" }} />
                    )}
                  </Box>

                  {/* Drive Info */}
                  <Box sx={{ flex: 1, minWidth: 0 }}>
                    {/* Name and Status */}
                    <Box
                      sx={{
                        display: "flex",
                        alignItems: "center",
                        justifyContent: "space-between",
                        gap: 1,
                        mb: 1,
                      }}
                    >
                      <Typography variant="body1" noWrap sx={{ fontWeight: 600 }}>
                        {drive.name}
                      </Typography>
                      <Box
                        sx={{
                          display: "flex",
                          alignItems: "center",
                          gap: 0.5,
                        }}
                      >
                        <Box
                          sx={{
                            width: 8,
                            height: 8,
                            borderRadius: "50%",
                            bgcolor: getStatusColor(drive.status),
                          }}
                        />
                        <Typography
                          variant="caption"
                          sx={{ color: getStatusColor(drive.status) }}
                        >
                          {getStatusLabel(drive.status)}
                        </Typography>
                      </Box>
                    </Box>

                    {/* Site URL */}
                    <Tooltip title={displayRemotePath(drive.remote_path)} placement="bottom-start">
                      <Box
                        sx={{
                          display: "flex",
                          alignItems: "center",
                          gap: 0.75,
                          mb: 0.5,
                        }}
                      >
                        <LanguageRounded
                          sx={{ fontSize: 16, color: "text.secondary" }}
                        />
                        <Link
                          component="button"
                          variant="caption"
                          color="text.secondary"
                          underline="hover"
                          onClick={() => handleOpenSite(drive.instance_url)}
                          sx={{
                            textAlign: "left",
                            overflow: "hidden",
                            textOverflow: "ellipsis",
                            whiteSpace: "nowrap",
                          }}
                        >
                          {drive.instance_url}
                        </Link>
                      </Box>
                    </Tooltip>

                    {/* Folder Path */}
                    <Tooltip title={drive.sync_path} placement="bottom-start">
                      <Box
                        sx={{
                          display: "flex",
                          alignItems: "center",
                          gap: 0.75,
                          mb: 1.5,
                        }}
                      >
                        <FolderOpenRounded
                          sx={{ fontSize: 16, color: "text.secondary" }}
                        />
                        <Link
                          component="button"
                          variant="caption"
                          color="text.secondary"
                          underline="hover"
                          onClick={() => handleOpenFolder(drive.sync_path)}
                          sx={{
                            textAlign: "left",
                            overflow: "hidden",
                            textOverflow: "ellipsis",
                            whiteSpace: "nowrap",
                          }}
                        >
                          {getFolderName(drive.sync_path)}
                        </Link>
                      </Box>
                    </Tooltip>

                    {/* Sync Mode */}
                    <Box
                      sx={{
                        display: "flex",
                        alignItems: "center",
                        gap: 0.75,
                        mb: 1.5,
                      }}
                    >
                      {drive.mode === "on_demand" ? (
                        <CloudQueueRounded sx={{ fontSize: 16, color: "text.secondary" }} />
                      ) : (
                        <SyncRounded sx={{ fontSize: 16, color: "text.secondary" }} />
                      )}
                      <Typography variant="caption" color="text.secondary">
                        {getModeLabel(drive.mode)}
                        {" · "}
                        {drive.mode === "on_demand"
                          ? t("settings.driveMode.onDemandHint")
                          : t("settings.driveMode.mirrorHint")}
                      </Typography>
                      {drive.mode === "on_demand" && (
                        <Chip
                          label={t("settings.driveMode.beta")}
                          size="small"
                          color="warning"
                          variant="outlined"
                          sx={{ height: 18, fontSize: 10 }}
                        />
                      )}
                    </Box>

                    {drive.mount_error && (
                      <Alert
                        severity="error"
                        sx={{ mb: 1.5 }}
                        action={
                          <Button
                            color="inherit"
                            size="small"
                            disabled={retrying === drive.id}
                            onClick={() => handleRetryMount(drive)}
                          >
                            {t("settings.retryMount")}
                          </Button>
                        }
                      >
                        {drive.mount_error}
                      </Alert>
                    )}

                    {/* Storage Usage */}
                    {drive.capacity && (
                      <Box sx={{ mb: 1 }}>
                        <Box
                          sx={{
                            display: "flex",
                            justifyContent: "space-between",
                            mb: 0.5,
                          }}
                        >
                          <Typography variant="caption" color="text.secondary">
                            {t("settings.storage")}
                          </Typography>
                          <Typography variant="caption" color="text.secondary">
                            {drive.capacity.label}
                          </Typography>
                        </Box>
                        <LinearProgress
                          variant="determinate"
                          value={
                            drive.capacity.total > 0
                              ? (drive.capacity.used / drive.capacity.total) * 100
                              : 0
                          }
                          sx={{ height: 6, borderRadius: 1 }}
                        />
                      </Box>
                    )}

                  </Box>
                </Box>

                {/* Show in the Finder / file manager sidebar */}
                <Box sx={{ mt: 1.5 }}>
                  <FormControlLabel
                    control={
                      <Switch
                        size="small"
                        checked={sidebarShown[drive.id] ?? true}
                        onChange={(e) => handleToggleSidebar(drive.id, e.target.checked)}
                      />
                    }
                    label={
                      <Typography variant="body2">
                        {platform() === "macos"
                          ? t("settings.showInFinderSidebar", "Show in Finder sidebar")
                          : t("settings.showInFileManagerSidebar", "Show in file manager sidebar")}
                      </Typography>
                    }
                  />
                  <Typography variant="caption" color="text.secondary" component="div">
                    {t("settings.showInSidebarDescription")}
                  </Typography>
                  {sidebarErrors[drive.id] && (
                    <Alert severity="error" sx={{ mt: 1 }}>
                      {sidebarErrors[drive.id]}
                    </Alert>
                  )}
                </Box>

                {/* Mirror only: send local deletes and renames to the server */}
                {drive.mode !== "on_demand" && (
                  <Box sx={{ mt: 1.5 }}>
                    <FormControlLabel
                      control={
                        <Switch
                          size="small"
                          checked={propagate[drive.id] ?? false}
                          onChange={(e) => handleTogglePropagate(drive.id, e.target.checked)}
                        />
                      }
                      label={
                        <Typography variant="body2">
                          {t("settings.propagateDeletes")}
                        </Typography>
                      }
                    />
                    <Typography variant="caption" color="text.secondary" component="div">
                      {t("settings.propagateDeletesDescription")}
                    </Typography>
                    {propagateErrors[drive.id] && (
                      <Alert severity="error" sx={{ mt: 1 }}>
                        {propagateErrors[drive.id]}
                      </Alert>
                    )}
                  </Box>
                )}

                {/* Action Footer */}
                <Divider sx={{ my: 2, mx: -2 }} />
                <Box
                  sx={{
                    display: "flex",
                    alignItems: "center",
                    gap: 1,
                  }}
                >
                  {drive.status === "credential_expired" && (
                    <SecondaryButton
                      size="small"
                      startIcon={<RefreshRounded />}
                      onClick={() => handleReauthorize(drive)}
                    >
                      {t("settings.reauthorize")}
                    </SecondaryButton>
                  )}

                  {drive.mode !== "on_demand" && (
                    <SecondaryButton
                      size="small"
                      startIcon={<FilterListRounded />}
                      onClick={() => handleEditIgnorePatterns(drive.id)}
                    >
                      {t("settings.ignorePatterns")}
                    </SecondaryButton>
                  )}

                  <Box sx={{ flex: 1 }} />

                  <SecondaryErrorButton
                    size="small"
                    color="error"
                    startIcon={<DeleteOutlineRounded />}
                    disabled={removing !== null}
                    onClick={() => handleDelete(drive)}
                  >
                    {t("settings.deleteDrive")}
                  </SecondaryErrorButton>
                </Box>
                {removing === drive.id && (
                  <Box sx={{ mt: 1.5 }}>
                    <LinearProgress sx={{ borderRadius: 1, mb: 0.5 }} />
                    <Typography variant="caption" color="text.secondary">
                      {t("settings.removingDrive")}
                    </Typography>
                  </Box>
                )}
              </CardContent>
            </Card>
          ))}
        </Stack>
      )}

      <SecondaryButton
        startIcon={<AddIcon />}
        onClick={handleAddDrive}
        sx={{ mt: 2 }}
      >
        {t("popup.newDrive")}
      </SecondaryButton>

      <Dialog
        open={editingDriveId !== null}
        onClose={handleCloseDialog}
        maxWidth="sm"
        fullWidth
      >
        <DialogTitle>{t("settings.driveSettingsTitle", "Drive Settings")}</DialogTitle>
        <DialogContent>
          <Typography variant="body2" color="text.secondary" sx={{ mb: 2 }}>
            {t("settings.ignorePatternsDescription")}
          </Typography>
          {patternsError && (
            <Alert severity="error" sx={{ mb: 2 }}>
              {t("settings.ignorePatternsError", { message: patternsError })}
            </Alert>
          )}
          <TextField
            multiline
            fullWidth
            rows={6}
            value={patternsText}
            onChange={(e) => setPatternsText(e.target.value)}
            placeholder={t("settings.ignorePatternsPlaceholder")}
            variant="outlined"
            sx={{ mb: 2 }}
            slotProps={{
              input: {
                sx: { fontFamily: "monospace", fontSize: 13 },
              },
            }}
          />
          {defaultPatterns.length > 0 && (
            <Box sx={{ mb: 2 }}>
              <Typography variant="body2" color="text.secondary" sx={{ mb: 1 }}>
                {t("settings.ignorePatternsBuiltIn")}
              </Typography>
              <Box
                sx={{
                  display: "flex",
                  flexWrap: "wrap",
                  gap: 0.5,
                  p: 1,
                  borderRadius: 1,
                  bgcolor: "action.hover",
                  fontFamily: "monospace",
                  fontSize: 12,
                  color: "text.secondary",
                }}
              >
                {defaultPatterns.map((pattern) => (
                  <Box key={pattern} component="span" sx={{ px: 0.5 }}>
                    {pattern}
                  </Box>
                ))}
              </Box>
            </Box>
          )}
          <TextField
            type="number"
            fullWidth
            label={t("settings.maxFileSize", "Max file size (MB)")}
            value={maxFileSize}
            onChange={(e) => setMaxFileSize(Number(e.target.value))}
            helperText={t("settings.maxFileSizeDescription", "0 = unlimited. Files larger than this will not be synced.")}
            variant="outlined"
            slotProps={{
              htmlInput: { min: 0 },
            }}
          />
        </DialogContent>
        <DialogActions>
          <Button onClick={handleCloseDialog}>
            {t("settings.cancel")}
          </Button>
          <Button
            onClick={handleSavePatterns}
            disabled={saving}
            variant="contained"
          >
            {t("settings.save")}
          </Button>
        </DialogActions>
      </Dialog>
    </Box>
  );
}
