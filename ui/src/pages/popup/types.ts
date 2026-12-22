export interface DriveConfig {
  id: string;
  name: string;
  instance_url: string;
  sync_path: string;
  icon_path?: string;
  mode: DriveMode;
}

// Must match `DriveMode`'s serde snake_case wire format exactly
// (crates/cloudreve-sync/src/drive/mounts.rs).
export type DriveMode = "full_mirror" | "on_demand";

export interface TaskProgress {
  task_id: string;
  kind: "Upload" | "Download";
  local_path: string;
  progress: number;
  processed_bytes?: number;
  total_bytes?: number;
  speed_bytes_per_sec: number;
  eta_seconds?: number;
}

export interface TaskRecord {
  id: string;
  drive_id: string;
  task_type: string;
  local_path: string;
  status: "Pending" | "Running" | "Completed" | "Failed" | "Cancelled";
  progress: number;
  total_bytes: number;
  processed_bytes: number;
  error?: string;
  custom_state?: Record<string, unknown>;
  created_at: number;
  updated_at: number;
}

export interface TaskWithProgress extends TaskRecord {
  live_progress?: TaskProgress;
}

export interface ConflictInfo {
  id: number;
  drive_id: string;
  drive_name: string;
  local_path: string;
  synced_size: number;
  local_size?: number;
  local_modified_at?: number;
}

export type ConflictResolution = "keep_local" | "keep_remote" | "keep_both";

export interface StatusSummary {
  drives: DriveConfig[];
  active_tasks: TaskWithProgress[];
  finished_tasks: TaskRecord[];
  has_ever_synced?: boolean;
  conflicts: ConflictInfo[];
  paused_drives: string[];
  // D7: pending on-demand upload count per drive id. Only present for
  // `DriveMode::OnDemand` drives (see `StatusSummary::pending_uploads` in
  // crates/cloudreve-sync/src/drive/manager/types.rs).
  pending_uploads?: Record<string, number>;
  // On-demand drives whose folder is not mounted: drive id -> localized,
  // plain-language reason (`StatusSummary::mount_errors`).
  mount_errors?: Record<string, string>;
  // On-demand drives whose uploads keep failing: drive id -> localized,
  // plain-language reason (`StatusSummary::upload_problems`).
  upload_problems?: Record<string, string>;
  // Drives to sign in again, and whether the server answers
  // (`StatusSummary::expired_drives`, `StatusSummary::online`).
  expired_drives: string[];
  online: boolean;
}

export interface FileIconResponse {
  data: string; // Base64 encoded RGBA pixel data
  width: number;
  height: number;
}
