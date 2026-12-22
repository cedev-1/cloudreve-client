import {
  Alert,
  Box,
  Button,
  IconButton,
  List,
  Typography,
  Divider,
} from "@mui/material";
import {
  Folder as FolderIcon,
  CheckCircle as CheckCircleIcon,
  Refresh as RefreshIcon,
  CloudOff as CloudOffIcon,
  CloudUpload as CloudUploadIcon,
  ErrorOutlined as ErrorIcon,
  Sync as SyncIcon,
  PauseCircleOutlined as PauseIcon,
  PlayCircleOutlined as PlayIcon,
  PauseCircle as PausedStatusIcon,
} from "@mui/icons-material";
import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { getCurrentWindow } from "@tauri-apps/api/window";
import { useTranslation } from "react-i18next";
import Settings from "../../common/icons/Settings";
import CloudreveLogo from "../../common/CloudreveLogo";
import { Warning as WarningIcon } from "@mui/icons-material";
import type { DriveConfig, StatusSummary } from "./types";
import DriveChips from "./DriveChips";
import TaskItem from "./TaskItem";
import ConflictItem from "./ConflictItem";

// How long to wait before asking again after the app could not answer.
const RETRY_INTERVAL_MS = 2000;

function StatusLine({ icon, children }: { icon: ReactNode; children: ReactNode }) {
  return (
    <>
      {icon}
      <Typography variant="caption" color="text.secondary">
        {children}
      </Typography>
    </>
  );
}

export default function Popup() {
  const { t } = useTranslation();
  const [summary, setSummary] = useState<StatusSummary | null>(null);
  const [selectedDrive, setSelectedDrive] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [connected, setConnected] = useState(true);
  // The last request for the summary failed: what is on screen may be old.
  const [unavailable, setUnavailable] = useState(false);
  // What the last pause, resume or Retry could not do.
  const [actionErrors, setActionErrors] = useState<{ text: string; reason: string }[]>([]);
  const [acting, setActing] = useState(false);
  const isFetchingRef = useRef(false);
  const refetchQueuedRef = useRef(false);

  // Listen for connection status changes
  useEffect(() => {
    const unlisten = listen<{ type: string; data: { connected: boolean } }>("ConnectionStatusChanged", (event) => {
      setConnected(event.payload.data?.connected ?? true);
    });
    return () => {
      unlisten.then((fn) => fn());
    };
  }, []);

  // Close window on blur (when it loses focus)
  useEffect(() => {
    let unlisten: () => void;
    const currentWindow = getCurrentWindow();

    currentWindow
      .onFocusChanged(({ payload: focused }) => {
        if (!focused) {
          currentWindow.close();
        }
      })
      .then((fn) => {
        unlisten = fn;
      });

    return () => {
      if (unlisten) {
        unlisten();
      }
    };
  }, []);

  // Fetch status summary
  const fetchSummary = useCallback(async () => {
    // Coalesce bursts: if a fetch is in flight, queue a single refetch so the
    // latest state is never missed.
    if (isFetchingRef.current) {
      refetchQueuedRef.current = true;
      return;
    }

    isFetchingRef.current = true;
    // Loop instead of calling itself again: a callback that refers to itself
    // defeats the React Compiler's memoization.
    do {
      refetchQueuedRef.current = false;
      await invoke<StatusSummary>("get_status_summary", {
        driveId: selectedDrive,
      }).then(
        (next) => {
          setSummary(next);
          setConnected(next.online);
          setUnavailable(false);
        },
        () => setUnavailable(true)
      );
      setLoading(false);
    } while (refetchQueuedRef.current);
    isFetchingRef.current = false;
  }, [selectedDrive]);

  // Initial fetch, then refetch whenever the backend signals a change, and
  // each time the popup is shown: with "fast popup launch" it is hidden, not
  // closed, and comes back over whatever it last knew.
  useEffect(() => {
    fetchSummary();

    const unlisten = listen("SummaryChanged", () => {
      fetchSummary();
    });
    const unlistenFocus = getCurrentWindow().onFocusChanged(({ payload: focused }) => {
      if (focused) fetchSummary();
    });
    const handleVisibility = () => {
      if (!document.hidden) fetchSummary();
    };
    document.addEventListener("visibilitychange", handleVisibility);

    return () => {
      unlisten.then((fn) => fn());
      unlistenFocus.then((fn) => fn());
      document.removeEventListener("visibilitychange", handleVisibility);
    };
  }, [fetchSummary]);

  // Nothing signals that the app can answer again (at launch, it cannot
  // until its drives are loaded).
  useEffect(() => {
    if (!unavailable) return;
    const timer = setInterval(fetchSummary, RETRY_INTERVAL_MS);
    return () => clearInterval(timer);
  }, [unavailable, fetchSummary]);

  const handleDriveSelect = (driveId: string | null) => {
    setSelectedDrive(driveId);
  };

  const handleAddDrive = async () => {
    try {
      await invoke("show_add_drive_window");
    } catch (error) {
      console.error("Failed to open add drive window:", error);
    }
  };

  const handleReauthorize = async (drive: DriveConfig) => {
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

  const handleSettings = async () => {
    try {
      await invoke("show_settings_window");
    } catch (error) {
      console.error("Failed to open settings window:", error);
    }
  };

  // A drive is paused if it appears in paused_drives.
  // When "All" is selected, paused means ALL drives are paused.
  const isPaused = (() => {
    const paused = summary?.paused_drives ?? [];
    if (paused.length === 0) return false;
    if (selectedDrive) return paused.includes(selectedDrive);
    return (summary?.drives.length ?? 0) > 0 && paused.length >= (summary?.drives.length ?? 0);
  })();

  // One drive at a time; one that fails does not keep the others from it.
  const runOnDrives = async (command: "pause_sync" | "resume_sync", drives: DriveConfig[]) => {
    setActing(true);
    const failures: { text: string; reason: string }[] = [];
    for (const { id, name } of drives) {
      try {
        await invoke(command, { driveId: id });
      } catch (error) {
        const reason = String(error);
        failures.push({
          reason,
          text:
            command === "pause_sync"
              ? t("popup.pauseFailed", { name, message: reason })
              : t("popup.resumeFailed", { name, message: reason }),
        });
      }
    }
    setActionErrors(failures);
    setActing(false);
    fetchSummary();
  };

  const handleTogglePause = () =>
    runOnDrives(
      isPaused ? "resume_sync" : "pause_sync",
      (summary?.drives ?? []).filter((drive) => !selectedDrive || drive.id === selectedDrive)
    );

  const hasActiveTasks =
    summary?.active_tasks && summary.active_tasks.length > 0;
  const hasFinishedTasks =
    summary?.finished_tasks && summary.finished_tasks.length > 0;
  const hasConflicts = summary?.conflicts && summary.conflicts.length > 0;

  // The footer speaks of the selected drive, or of all of them. The backend
  // filters tasks and conflicts; the per-drive states below it does not.
  const inView = (driveId: string) => !selectedDrive || driveId === selectedDrive;
  const unmountedCount = Object.keys(summary?.mount_errors ?? {}).filter(inView).length;
  const expiredCount = (summary?.expired_drives ?? []).filter(inView).length;
  const pausedCount = (summary?.paused_drives ?? []).filter(inView).length;
  const hasUploadProblem = Object.keys(summary?.upload_problems ?? {}).some(inView);
  const pendingUploadCount = Object.entries(summary?.pending_uploads ?? {})
    .filter(([driveId]) => inView(driveId))
    .reduce((sum, [, count]) => sum + count, 0);

  return (
    <Box
      sx={{
        height: "100vh",
        display: "flex",
        flexDirection: "column",
        bgcolor: "background.paper",
        overflow: "hidden",
      }}
    >
      {/* Header */}
      <Box
        sx={{
          px: 2,
          pt: 1.5,
          pb: 1,
          borderBottom: 1,
          borderColor: "divider",
          backgroundColor: (theme) =>
            theme.palette.mode === "light" ? theme.palette.grey[100] : theme.palette.grey[900],
        }}
      >
        {/* Top row: Logo and Settings */}
        <Box
          sx={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            mb: 1.5,
          }}
        >
          <Box sx={{ display: "flex", alignItems: "center", gap: 1 }}>
            <CloudreveLogo height={28} />
          </Box>
          <Box sx={{ display: "flex", alignItems: "center", gap: 0.5 }}>
            {(summary?.drives.length ?? 0) > 0 && (
              <IconButton
                size="small"
                onClick={handleTogglePause}
                disabled={acting}
                title={isPaused
                  ? t("popup.resume", "Resume sync")
                  : t("popup.pause", "Pause sync")}
              >
                {isPaused ? (
                  <PlayIcon fontSize="small" color="primary" />
                ) : (
                  <PauseIcon fontSize="small" />
                )}
              </IconButton>
            )}
            <IconButton size="small" onClick={handleSettings}>
              <Settings fontSize="small" />
            </IconButton>
          </Box>
        </Box>

        {/* Drive filter chips */}
        <DriveChips
          drives={summary?.drives ?? []}
          selectedDrive={selectedDrive}
          onDriveSelect={handleDriveSelect}
          onAddDrive={handleAddDrive}
          pendingUploads={summary?.pending_uploads}
        />

        {/* A pause, resume or Retry that failed, unless the reason is already
            shown below as why the drive is not mounted. */}
        {actionErrors
          .filter(({ reason }) => !Object.values(summary?.mount_errors ?? {}).includes(reason))
          .map(({ text }) => (
            <Alert
              key={text}
              severity="error"
              sx={{ mt: 1, py: 0, "& .MuiAlert-message": { fontSize: 12 } }}
              onClose={() => setActionErrors((errors) => errors.filter((e) => e.text !== text))}
            >
              {text}
            </Alert>
          ))}

        {/* On-demand drives whose folder could not be mounted: the reason and
            a Retry, right where the user looks first. */}
        {Object.entries(summary?.mount_errors ?? {}).map(([driveId, message]) => {
          const name = summary?.drives.find((d) => d.id === driveId)?.name ?? "";
          return (
            <Alert
              key={driveId}
              severity="error"
              sx={{ mt: 1, py: 0, "& .MuiAlert-message": { fontSize: 12 } }}
              action={
                <Button
                  color="inherit"
                  size="small"
                  disabled={acting}
                  onClick={() =>
                    runOnDrives("resume_sync", (summary?.drives ?? []).filter((d) => d.id === driveId))
                  }
                >
                  {t("popup.retry")}
                </Button>
              }
            >
              <strong>{t("popup.mountFailed", { name })}</strong>
              <br />
              {message}
            </Alert>
          );
        })}

        {/* Drives whose sign-in expired: nothing goes through until the user
            signs in again. */}
        {(summary?.drives ?? [])
          .filter((drive) => summary?.expired_drives?.includes(drive.id))
          .map((drive) => (
            <Alert
              key={`expired-${drive.id}`}
              severity="error"
              sx={{ mt: 1, py: 0, "& .MuiAlert-message": { fontSize: 12 } }}
              action={
                <Button color="inherit" size="small" onClick={() => handleReauthorize(drive)}>
                  {t("settings.reauthorize")}
                </Button>
              }
            >
              {t("popup.credentialExpired", { name: drive.name })}
            </Alert>
          ))}

        {/* Uploads the server keeps refusing (full account, file too large,
            no write access, or failing again and again): why, in words the
            user can act on. The changes are safe on this computer. */}
        {Object.entries(summary?.upload_problems ?? {}).map(([driveId, message]) => {
          const name = summary?.drives.find((d) => d.id === driveId)?.name ?? "";
          return (
            <Alert
              key={`upload-${driveId}`}
              severity="warning"
              sx={{ mt: 1, py: 0, "& .MuiAlert-message": { fontSize: 12 } }}
            >
              <strong>{t("popup.uploadProblem", { name })}</strong>
              <br />
              {message}
            </Alert>
          );
        })}
      </Box>

      {/* Task List */}
      <Box sx={{ flex: 1, overflow: "auto" }}>
        {loading ? (
          <Box
            sx={{
              display: "flex",
              justifyContent: "center",
              alignItems: "center",
              height: "100%",
            }}
          >
            <Typography variant="body2" color="text.secondary">
              {t("popup.loading", "Loading...")}
            </Typography>
          </Box>
        ) : !hasActiveTasks && !hasFinishedTasks && !hasConflicts ? (
          <Box
            sx={{
              display: "flex",
              flexDirection: "column",
              justifyContent: "center",
              alignItems: "center",
              height: "100%",
              gap: 1,
            }}
          >
            <FolderIcon sx={{ fontSize: 48, color: "text.disabled" }} />
            <Typography variant="body2" color="text.secondary">
              {t("popup.noActivity", "No recent activity")}
            </Typography>
          </Box>
        ) : (
          <List disablePadding>
            {/* Conflicts */}
            {hasConflicts && (
              <>
                <Typography
                  variant="caption"
                  color="warning.main"
                  sx={{
                    px: 2,
                    py: 1,
                    pb: 0,
                    display: "block",
                    fontWeight: 600,
                    textTransform: "uppercase",
                  }}
                >
                  {t("popup.conflicts", "Conflicts")}
                </Typography>
                {summary?.conflicts.map((conflict) => (
                  <ConflictItem
                    key={conflict.id}
                    conflict={conflict}
                    onResolved={fetchSummary}
                  />
                ))}
                {(hasActiveTasks || hasFinishedTasks) && <Divider sx={{ my: 1 }} />}
              </>
            )}

            {/* Active Tasks */}
            {hasActiveTasks && (
              <>
                <Typography
                  variant="caption"
                  color="text.secondary"
                  sx={{
                    px: 2,
                    py: 1,
                    pb:0,
                    display: "block",
                    fontWeight: 600,
                    textTransform: "uppercase",
                  }}
                >
                  {t("popup.syncing", "Syncing")}
                </Typography>
                {summary?.active_tasks.map((task) => (
                  <TaskItem key={task.id} task={task} isActive />
                ))}
              </>
            )}

            {/* Divider between active and finished */}
            {hasActiveTasks && hasFinishedTasks && (
              <Divider sx={{ my: 1 }} />
            )}

            {/* Finished Tasks */}
            {hasFinishedTasks && (
              <>
                <Typography
                  variant="caption"
                  color="text.secondary"
                  sx={{
                    px: 2,
                    py: 1,
                    pb:0,
                    display: "block",
                    fontWeight: 600,
                    textTransform: "uppercase",
                  }}
                >
                  {t("popup.recent", "Recent")}
                </Typography>
                {summary?.finished_tasks.map((task) => (
                  <TaskItem key={task.id} task={task} />
                ))}
              </>
            )}
          </List>
        )}
      </Box>

      {/* Footer Status */}
      <Box
        sx={{
          px: 2,
          py: 1,
          borderTop: 1,
          borderColor: "divider",
          display: "flex",
          alignItems: "center",
          gap: 1,
        }}
      >
        {unavailable ? (
          <StatusLine icon={<ErrorIcon sx={{ fontSize: 18, color: "error.main" }} />}>
            {t("popup.statusUnavailable")}
          </StatusLine>
        ) : loading ? (
          <StatusLine icon={<SyncIcon sx={{ fontSize: 18, color: "text.secondary" }} />}>
            {t("popup.loading", "Loading...")}
          </StatusLine>
        ) : isPaused ? (
          <StatusLine icon={<PausedStatusIcon sx={{ fontSize: 18, color: "text.secondary" }} />}>
            {t("popup.pausedStatus", "Sync paused")}
          </StatusLine>
        ) : unmountedCount > 0 ? (
          <StatusLine icon={<ErrorIcon sx={{ fontSize: 18, color: "error.main" }} />}>
            {t("popup.drivesUnavailable", { count: unmountedCount })}
          </StatusLine>
        ) : expiredCount > 0 ? (
          <StatusLine icon={<ErrorIcon sx={{ fontSize: 18, color: "error.main" }} />}>
            {t("popup.signInAgainStatus", { count: expiredCount })}
          </StatusLine>
        ) : !connected ? (
          <StatusLine icon={<CloudOffIcon sx={{ fontSize: 18, color: "warning.main" }} />}>
            {t("popup.offline", "Offline — pending changes will sync when reconnected")}
          </StatusLine>
        ) : hasConflicts ? (
          <StatusLine icon={<WarningIcon sx={{ fontSize: 18, color: "warning.main" }} />}>
            {t("popup.conflictsStatus", "{{count}} file(s) need your attention", {
              count: summary?.conflicts.length ?? 0,
            })}
          </StatusLine>
        ) : hasUploadProblem ? (
          <StatusLine icon={<WarningIcon sx={{ fontSize: 18, color: "warning.main" }} />}>
            {t("popup.uploadProblemStatus")}
          </StatusLine>
        ) : hasActiveTasks ? (
          <StatusLine
            icon={
              <RefreshIcon
                sx={{
                  fontSize: 18,
                  color: "primary.main",
                  animation: "spin 1s linear infinite",
                  "@keyframes spin": {
                    "0%": { transform: "rotate(0deg)" },
                    "100%": { transform: "rotate(360deg)" },
                  },
                }}
              />
            }
          >
            {t("popup.syncingStatus", "Syncing {{count}} file(s)...", {
              count: summary?.active_tasks.length ?? 0,
            })}
          </StatusLine>
        ) : pendingUploadCount > 0 ? (
          <StatusLine icon={<CloudUploadIcon sx={{ fontSize: 18, color: "primary.main" }} />}>
            {t("popup.pendingUploads", { count: pendingUploadCount })}
          </StatusLine>
        ) : !summary?.has_ever_synced && (summary?.drives.length ?? 0) > 0 ? (
          <StatusLine icon={<SyncIcon sx={{ fontSize: 18, color: "text.secondary" }} />}>
            {t("popup.preparingSync", "Preparing sync...")}
          </StatusLine>
        ) : pausedCount > 0 ? (
          <StatusLine icon={<PausedStatusIcon sx={{ fontSize: 18, color: "text.secondary" }} />}>
            {t("popup.somePausedStatus", { count: pausedCount })}
          </StatusLine>
        ) : (
          <StatusLine icon={<CheckCircleIcon sx={{ fontSize: 18, color: "success.main" }} />}>
            {t("popup.upToDate", "Your files are up to date")}
          </StatusLine>
        )}
      </Box>
    </Box>
  );
}
