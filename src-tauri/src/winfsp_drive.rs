//! Bidirectional, file-level WinFsp filesystem for TeleDrive.
//!
//! Reads are resolved from the authenticated TeleDrive catalog. Writes are
//! staged durably under the application's local-data directory and handed to
//! the existing TeleDrive upload queue. The staging copy is retained until the
//! Telegram upload and catalog commit both succeed. This is a file-level
//! write-back cache, not a block device; keep the active WSL VHDX local.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Mutex;
use std::time::Duration;
use tauri::Emitter;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WinFspRequest {
    pub request_id: u64,
    pub operation: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub length: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_path: Option<String>,
    #[serde(default)]
    pub replace_if_exists: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_path: Option<String>,
    #[serde(default)]
    pub rename_replace_if_exists: bool,
    #[serde(default = "default_stage_ready")]
    pub ready_for_upload: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WinFspStagedWrite {
    pub stage_id: String,
    pub relative_path: String,
    pub local_path: String,
    pub size: u64,
    pub updated_at: u64,
    /// The Telegram storage channel chosen when the stage was created.
    /// Older stage records deserialize as unbound and are not auto-uploaded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    /// Original remote catalog path for an existing file being edited.
    /// A mismatch with relative_path means a catalog rename must be reconciled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_path: Option<String>,
    #[serde(default)]
    pub rename_replace_if_exists: bool,
    /// Existing files are not uploadable until their initial remote copy finishes.
    #[serde(default = "default_stage_ready")]
    pub ready_for_upload: bool,
    /// True once an existing remote file has been fully materialized locally.
    #[serde(default = "default_stage_materialized")]
    pub materialization_complete: bool,
    /// PID that owns an active writable handle for this stage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_pid: Option<u32>,
}

fn default_stage_ready() -> bool { true }
fn default_stage_materialized() -> bool { true }

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WinFspDriveStatus {
    pub platform_supported: bool,
    pub driver_installed: bool,
    pub runtime_initialized: bool,
    pub mounted: bool,
    pub mount_point: Option<String>,
    pub read_only: bool,
    pub phase: &'static str,
}

fn application_staging_root(app: &tauri::AppHandle) -> Result<std::path::PathBuf, String> {
    use tauri::Manager;
    let root = app
        .path()
        .app_local_data_dir()
        .map_err(|error| format!("Could not resolve TeleDrive local data directory: {error}"))?
        .join("winfsp-staging");
    std::fs::create_dir_all(&root)
        .map_err(|error| format!("Could not create T: write-back staging directory: {error}"))?;
    Ok(root)
}

fn valid_stage_id(stage_id: &str) -> bool {
    !stage_id.is_empty()
        && stage_id.len() <= 100
        && stage_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

#[tauri::command]
pub fn list_winfsp_pending_writes(
    app: tauri::AppHandle,
) -> Result<Vec<WinFspStagedWrite>, String> {
    let root = application_staging_root(&app)?;
    let mut pending = Vec::new();
    for entry in std::fs::read_dir(&root)
        .map_err(|error| format!("Could not inspect T: staging directory: {error}"))?
    {
        let entry = entry.map_err(|error| error.to_string())?;
        let path = entry.path();
        if path.extension().and_then(|value| value.to_str()) != Some("json") {
            continue;
        }
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(_) => continue,
        };
        let mut record: WinFspStagedWrite = match serde_json::from_slice::<WinFspStagedWrite>(&bytes) {
            Ok(record) => record,
            Err(_) => continue,
        };
        if !valid_stage_id(&record.stage_id) {
            continue;
        }
        let staged_path = root.join(format!("{}.stage", record.stage_id));
        if !staged_path.is_file() {
            let _ = std::fs::remove_file(path);
            continue;
        }
        let canonical_root = std::fs::canonicalize(&root).unwrap_or(root.clone());
        let canonical_stage = std::fs::canonicalize(&staged_path)
            .map_err(|error| format!("Could not validate staged file: {error}"))?;
        if !canonical_stage.starts_with(&canonical_root) {
            continue;
        }
        #[cfg(target_os = "windows")]
        {
            let current_pid = std::process::id();
            if record.writer_pid == Some(current_pid) {
                // The current process still owns a write handle. Never enqueue
                // bytes while Explorer may still be modifying the local stage.
                continue;
            }
            if !record.materialization_complete {
                // The previous process stopped during the initial copy of a
                // remote file. Drop only this partial cache; the cloud original
                // remains untouched and can be materialized again on next open.
                let _ = std::fs::remove_file(&staged_path);
                let _ = std::fs::remove_file(&path);
                continue;
            }
            if !record.ready_for_upload || record.writer_pid.is_some() {
                record.ready_for_upload = true;
                record.writer_pid = None;
                record.updated_at = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                windows_host::persist_stage_record_file(&root, &record)
                    .map_err(|_| "Could not recover durable T: write-back journal".to_string())?;
            }
        }
        #[cfg(not(target_os = "windows"))]
        if !record.ready_for_upload || !record.materialization_complete {
            continue;
        }

        record.local_path = canonical_stage.to_string_lossy().into_owned();
        record.size = std::fs::metadata(&canonical_stage)
            .map(|metadata| metadata.len())
            .unwrap_or(record.size);
        if record.ready_for_upload {
            pending.push(record);
        }
    }
    pending.sort_by(|left, right| left.updated_at.cmp(&right.updated_at));
    Ok(pending)
}

#[tauri::command]
pub fn bind_winfsp_staged_write_channel(
    app: tauri::AppHandle,
    stage_id: String,
    channel_id: String,
) -> Result<(), String> {
    if !valid_stage_id(&stage_id) {
        return Err("Invalid T: staging identifier".to_string());
    }
    let channel_id = channel_id.trim();
    if channel_id.is_empty()
        || channel_id.len() > 128
        || channel_id.chars().any(char::is_control)
    {
        return Err("Invalid Telegram storage channel identifier".to_string());
    }

    #[cfg(target_os = "windows")]
    {
        return windows_host::bind_staged_write_channel(&app, &stage_id, channel_id);
    }

    #[cfg(not(target_os = "windows"))]
    {
        let _ = (app, stage_id, channel_id);
        Err("WinFsp staging is supported only on Windows".to_string())
    }
}

#[tauri::command]
pub fn complete_winfsp_staged_rename(
    app: tauri::AppHandle,
    stage_id: String,
    expected_remote_path: String,
) -> Result<(), String> {
    if !valid_stage_id(&stage_id) {
        return Err("Invalid T: staging identifier".to_string());
    }
    #[cfg(target_os = "windows")]
    {
        return windows_host::complete_staged_rename(&app, &stage_id, &expected_remote_path);
    }
    #[cfg(not(target_os = "windows"))]
    {
        let _ = (app, stage_id, expected_remote_path);
        Err("WinFsp staging is supported only on Windows".to_string())
    }
}

#[tauri::command]
pub fn complete_winfsp_staged_write(
    app: tauri::AppHandle,
    stage_id: String,
) -> Result<(), String> {
    if !valid_stage_id(&stage_id) {
        return Err("Invalid T: staging identifier".to_string());
    }
    let root = application_staging_root(&app)?;
    for path in [
        root.join(format!("{stage_id}.stage")),
        root.join(format!("{stage_id}.json")),
    ] {
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("Could not finalize T: staged write: {error}")),
        }
    }
    let _ = app.emit("winfsp-writeback-complete", &stage_id);
    Ok(())
}

#[cfg(target_os = "windows")]
mod windows_host {
    use super::{valid_stage_id, WinFspRequest, WinFspStagedWrite, REQUEST_TIMEOUT};
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
    use serde_json::Value;
    use std::collections::HashMap;
    use std::ffi::OsStr;
    use std::fs::{self, File, OpenOptions};
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{mpsc, Arc, Mutex};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tauri::{AppHandle, Emitter};
    use windows::Win32::Foundation::{
        STATUS_ACCESS_DENIED, STATUS_NOT_A_DIRECTORY, STATUS_OBJECT_NAME_NOT_FOUND,
        STATUS_SHARING_VIOLATION,
    };
    use winfsp::filesystem::{
        DirBuffer, DirInfo, DirMarker, FileInfo, FileSecurity, FileSystemContext, OpenFileInfo,
        VolumeInfo, WideNameInfo,
    };
    use winfsp::host::{CoarseGuard, FileSystemHost, VolumeParams};
    use winfsp::FspError;
    use winfsp::U16CStr;

    const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x10;
    const FILE_ATTRIBUTE_ARCHIVE: u32 = 0x20;
    const STATUS_ACCESS_DENIED_I32: i32 = STATUS_ACCESS_DENIED.0;
    const STATUS_SHARING_VIOLATION_I32: i32 = STATUS_SHARING_VIOLATION.0;
    const READ_CHUNK_BYTES: usize = 512 * 1024;
    const WRITE_ACCESS_MASK: u32 = 0x0000_0002 | 0x0000_0004 | 0x0000_0100
        | 0x4000_0000 | 0x1000_0000;
    static NEXT_STAGE_ID: AtomicU64 = AtomicU64::new(1);

    #[cfg(test)]
    mod staging_record_tests {
        use super::{persist_stage_record_file, WinFspStagedWrite};
        use std::fs;
        use std::time::{SystemTime, UNIX_EPOCH};

        #[test]
        fn replaces_existing_record_and_preserves_channel_binding() {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let root = std::env::temp_dir().join(format!("teledrive-winfsp-stage-{nonce}"));
            fs::create_dir_all(&root).unwrap();

            let first = WinFspStagedWrite {
                stage_id: "stage-test-atomic".to_string(),
                relative_path: "Projects/TRACEVEIL-X/a.txt".to_string(),
                local_path: root.join("stage-test-atomic.stage").to_string_lossy().into_owned(),
                size: 10,
                updated_at: 1,
                channel_id: Some("-100123456".to_string()),
                remote_path: Some("Projects/TRACEVEIL-X/a.txt".to_string()),
                rename_replace_if_exists: false,
                ready_for_upload: true,
                materialization_complete: true,
                writer_pid: None,
            };
            persist_stage_record_file(&root, &first).unwrap();

            let replacement = WinFspStagedWrite {
                relative_path: "Projects/MULTIVERSE/a.txt".to_string(),
                size: 25,
                updated_at: 2,
                ..first
            };
            persist_stage_record_file(&root, &replacement).unwrap();

            let bytes = fs::read(root.join("stage-test-atomic.json")).unwrap();
            let stored: WinFspStagedWrite = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(stored.relative_path, "Projects/MULTIVERSE/a.txt");
            assert_eq!(stored.size, 25);
            assert_eq!(stored.channel_id.as_deref(), Some("-100123456"));

            fs::remove_dir_all(root).unwrap();
        }
    }

    pub(super) fn persist_stage_record_file(
        staging_root: &Path,
        record: &WinFspStagedWrite,
    ) -> winfsp::Result<()> {
        use std::os::windows::ffi::OsStrExt;
        use windows::core::PCWSTR;
        use windows::Win32::Storage::FileSystem::{
            MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
        };

        let target = staging_root.join(format!("{}.json", record.stage_id));
        let temp = staging_root.join(format!(
            "{}.json.tmp-{}",
            record.stage_id,
            NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed),
        ));
        let bytes = serde_json::to_vec(record)
            .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;

        // Flush the complete replacement record before swapping it into place.
        // MoveFileExW replaces an existing destination atomically on Windows.
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)
            .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
        drop(file);

        let source_wide: Vec<u16> = temp.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
        let target_wide: Vec<u16> = target.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
        let moved = unsafe {
            MoveFileExW(
                PCWSTR(source_wide.as_ptr()),
                PCWSTR(target_wide.as_ptr()),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if moved.is_err() {
            let _ = fs::remove_file(&temp);
            return Err(FspError::NTSTATUS(0xC00000E5u32 as i32));
        }
        Ok(())
    }

    pub fn complete_staged_rename(
        app: &AppHandle,
        stage_id: &str,
        expected_remote_path: &str,
    ) -> Result<(), String> {
        let root = super::application_staging_root(app)?;
        let path = root.join(format!("{stage_id}.json"));
        let bytes = fs::read(&path)
            .map_err(|error| format!("Could not load T: staging record: {error}"))?;
        let mut record: WinFspStagedWrite = serde_json::from_slice(&bytes)
            .map_err(|error| format!("T: staging record is invalid: {error}"))?;
        if record.stage_id != stage_id {
            return Err("T: staging record identifier mismatch".to_string());
        }
        if record.remote_path.as_deref() != Some(expected_remote_path) {
            return Err("T: staged rename state changed; refusing to overwrite newer metadata".to_string());
        }
        record.remote_path = Some(record.relative_path.clone());
        record.rename_replace_if_exists = false;
        record.updated_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        persist_stage_record_file(&root, &record)
            .map_err(|_| "Could not persist completed T: rename state".to_string())
    }

    pub fn bind_staged_write_channel(
        app: &AppHandle,
        stage_id: &str,
        channel_id: &str,
    ) -> Result<(), String> {
        let root = super::application_staging_root(app)?;
        let path = root.join(format!("{stage_id}.json"));
        let bytes = fs::read(&path)
            .map_err(|error| format!("Could not load T: staging record: {error}"))?;
        let mut record: WinFspStagedWrite = serde_json::from_slice(&bytes)
            .map_err(|error| format!("T: staging record is invalid: {error}"))?;
        if record.stage_id != stage_id {
            return Err("T: staging record identifier mismatch".to_string());
        }
        if let Some(existing) = record.channel_id.as_deref() {
            if existing != channel_id {
                return Err("T: staged write belongs to a different Telegram storage channel".to_string());
            }
        }
        record.channel_id = Some(channel_id.to_string());
        record.updated_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        persist_stage_record_file(&root, &record)
            .map_err(|_| "Could not durably bind T: staging record to the Telegram storage channel".to_string())
    }

    type PendingResponse = Result<Value, String>;

    pub struct RequestBroker {
        app: AppHandle,
        next_id: AtomicU64,
        pending: Mutex<HashMap<u64, mpsc::Sender<PendingResponse>>>,
    }

    impl RequestBroker {
        pub fn new(app: AppHandle) -> Self {
            Self {
                app,
                next_id: AtomicU64::new(1),
                pending: Mutex::new(HashMap::new()),
            }
        }

        fn request_payload(
            &self,
            operation: &str,
            path: &str,
            offset: Option<u64>,
            length: Option<u32>,
            new_path: Option<&str>,
            replace_if_exists: bool,
            staged: Option<&WinFspStagedWrite>,
        ) -> winfsp::Result<Value> {
            let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let (tx, rx) = mpsc::channel();
            self.pending
                .lock()
                .map_err(|_| FspError::NTSTATUS(0xC0000184u32 as i32))?
                .insert(request_id, tx);

            let request = WinFspRequest {
                request_id,
                operation: operation.to_string(),
                path: path.to_string(),
                offset,
                length,
                stage_id: staged.map(|value| value.stage_id.clone()),
                local_path: staged.map(|value| value.local_path.clone()),
                size: staged.map(|value| value.size),
                new_path: new_path.map(str::to_string),
                replace_if_exists,
                remote_path: staged.and_then(|value| value.remote_path.clone()),
                rename_replace_if_exists: staged.map(|value| value.rename_replace_if_exists).unwrap_or(false),
                ready_for_upload: staged.map(|value| value.ready_for_upload).unwrap_or(true),
            };

            if self.app.emit("winfsp-request", &request).is_err() {
                if let Ok(mut pending) = self.pending.lock() {
                    pending.remove(&request_id);
                }
                return Err(FspError::NTSTATUS(0xC00000E5u32 as i32));
            }

            match rx.recv_timeout(REQUEST_TIMEOUT) {
                Ok(Ok(value)) => Ok(value),
                Ok(Err(message)) => {
                    if message.contains("not found") {
                        Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND.0))
                    } else if message.contains("denied") {
                        Err(FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32))
                    } else {
                        Err(FspError::NTSTATUS(0xC00000E5u32 as i32))
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Ok(mut pending) = self.pending.lock() {
                        pending.remove(&request_id);
                    }
                    Err(FspError::NTSTATUS(0xC00000B5u32 as i32))
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    if let Ok(mut pending) = self.pending.lock() {
                        pending.remove(&request_id);
                    }
                    Err(FspError::NTSTATUS(0xC00000E5u32 as i32))
                }
            }
        }

        pub fn request(
            &self,
            operation: &str,
            path: &str,
            offset: Option<u64>,
            length: Option<u32>,
        ) -> winfsp::Result<Value> {
            self.request_payload(operation, path, offset, length, None, false, None)
        }

        pub fn request_rename(
            &self,
            old_path: &str,
            new_path: &str,
            replace_if_exists: bool,
            staged: Option<&WinFspStagedWrite>,
        ) -> winfsp::Result<Value> {
            self.request_payload(
                "rename",
                old_path,
                None,
                None,
                Some(new_path),
                replace_if_exists,
                staged,
            )
        }

        pub fn bind_stage(&self, staged: &WinFspStagedWrite) -> winfsp::Result<Value> {
            self.request_payload(
                "bind_stage",
                &staged.relative_path,
                None,
                None,
                None,
                false,
                Some(staged),
            )
        }

        pub fn request_delete(
            &self,
            path: &str,
            staged: Option<&WinFspStagedWrite>,
        ) -> winfsp::Result<Value> {
            self.request_payload("delete", path, None, None, None, false, staged)
        }

        pub fn report_writeback_error(&self, staged: &WinFspStagedWrite, message: String) {
            let _ = self.app.emit(
                "winfsp-writeback-error",
                serde_json::json!({
                    "stageId": staged.stage_id,
                    "path": staged.relative_path,
                    "error": message,
                }),
            );
        }

        pub fn notify(&self, operation: &str, path: &str) {
            let request = WinFspRequest {
                request_id: 0,
                operation: operation.to_string(),
                path: path.to_string(),
                offset: None,
                length: None,
                stage_id: None,
                local_path: None,
                size: None,
                new_path: None,
                replace_if_exists: false,
                remote_path: None,
                rename_replace_if_exists: false,
                ready_for_upload: true,
            };
            let _ = self.app.emit("winfsp-request", &request);
        }

        pub fn stage(&self, staged: &WinFspStagedWrite) -> winfsp::Result<Value> {
            self.request_payload("stage", &staged.relative_path, None, None, None, false, Some(staged))
        }

        pub fn respond(
            &self,
            request_id: u64,
            result: Option<Value>,
            error: Option<String>,
        ) -> Result<(), String> {
            let sender = self
                .pending
                .lock()
                .map_err(|_| "WinFsp response map is unavailable".to_string())?
                .remove(&request_id)
                .ok_or_else(|| "WinFsp request expired or was already answered".to_string())?;

            let response = if let Some(error) = error {
                Err(error)
            } else {
                result.ok_or_else(|| "WinFsp response has no result".to_string())
            };
            sender
                .send(response)
                .map_err(|_| "WinFsp request was cancelled".to_string())
        }
    }

    #[derive(Debug, Clone)]
    pub struct StagedFile {
        pub record: WinFspStagedWrite,
    }

    pub struct RemoteHandle {
        path: String,
        directory_buffer: DirBuffer,
        staged: Option<StagedFile>,
        is_directory: bool,
        delete_pending: AtomicBool,
        renamed_path: Mutex<Option<String>>,
    }

    pub struct TeleDriveFileSystem {
        broker: Arc<RequestBroker>,
        staging_root: PathBuf,
    }

    impl TeleDriveFileSystem {
        fn relative_path(file_name: &U16CStr) -> winfsp::Result<String> {
            let raw = file_name.to_string_lossy();
            let relative = raw.trim_start_matches('\\');
            super::normalize_catalog_path(relative)
                .map_err(|_| FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32))
        }

        fn request(&self, operation: &str, path: &str) -> winfsp::Result<Value> {
            self.broker.request(operation, path, None, None)
        }

        fn current_path(&self, context: &RemoteHandle) -> String {
            context
                .renamed_path
                .lock()
                .ok()
                .and_then(|path| path.clone())
                .unwrap_or_else(|| context.path.clone())
        }

        fn file_info_from_value(value: &Value) -> winfsp::Result<FileInfo> {
            if value.get("exists").and_then(Value::as_bool) == Some(false) {
                return Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND.0));
            }
            let is_directory = value
                .get("isDirectory")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let size = value.get("size").and_then(Value::as_u64).unwrap_or(0);
            Ok(FileInfo {
                file_attributes: if is_directory {
                    FILE_ATTRIBUTE_DIRECTORY
                } else {
                    FILE_ATTRIBUTE_ARCHIVE
                },
                allocation_size: size,
                file_size: size,
                index_number: value
                    .get("indexNumber")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                ..Default::default()
            })
        }

        fn staged_file_info(path: &Path) -> winfsp::Result<FileInfo> {
            let size = fs::metadata(path)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?
                .len();
            Ok(FileInfo {
                file_attributes: FILE_ATTRIBUTE_ARCHIVE,
                allocation_size: size,
                file_size: size,
                ..Default::default()
            })
        }

        fn file_info(&self, path: &str) -> winfsp::Result<FileInfo> {
            if let Some(staged) = self.find_staged_for_path(path)? {
                return Self::staged_file_info(Path::new(&staged.record.local_path));
            }
            let value = self.request("stat", path)?;
            Self::file_info_from_value(&value)
        }

        fn update_staged_path(
            &self,
            staged: &StagedFile,
            new_relative_path: &str,
            replace_if_exists: bool,
        ) -> winfsp::Result<StagedFile> {
            let mut record = staged.record.clone();
            record.relative_path = new_relative_path.to_string();
            record.rename_replace_if_exists = record
                .remote_path
                .as_deref()
                .is_some_and(|remote_path| remote_path != new_relative_path)
                && replace_if_exists;
            record.updated_at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            // Persist the destination and replace policy together. A crash
            // immediately after this write still leaves enough information
            // to reconcile the exact Explorer rename.
            self.persist_stage_record(&record)?;
            Ok(StagedFile { record })
        }

        fn staged_children(&self, parent_relative_path: &str) -> winfsp::Result<Vec<(String, u64)>> {
            let parent = parent_relative_path
                .replace('\\', "/")
                .trim_matches('/')
                .to_ascii_lowercase();
            let mut children = Vec::new();
            let entries = fs::read_dir(&self.staging_root)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            for entry in entries {
                let entry = entry.map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
                let metadata_path = entry.path();
                if metadata_path.extension().and_then(|value| value.to_str()) != Some("json") {
                    continue;
                }
                let bytes = match fs::read(&metadata_path) {
                    Ok(bytes) => bytes,
                    Err(_) => continue,
                };
                let record: WinFspStagedWrite = match serde_json::from_slice::<WinFspStagedWrite>(&bytes) {
                    Ok(record) if valid_stage_id(&record.stage_id) => record,
                    _ => continue,
                };
                if !record.materialization_complete {
                    // Never enumerate a partial copy of the original remote file.
                    continue;
                }
                let relative = record.relative_path.replace('\\', "/");
                let (candidate_parent, name) = match relative.rsplit_once('/') {
                    Some((candidate_parent, name)) => (candidate_parent, name),
                    None => ("", relative.as_str()),
                };
                if candidate_parent.to_ascii_lowercase() != parent
                    || !self.stage_data_path(&record.stage_id).is_file()
                {
                    continue;
                }
                let size = fs::metadata(self.stage_data_path(&record.stage_id))
                    .map(|metadata| metadata.len())
                    .unwrap_or(record.size);
                children.push((name.to_string(), size));
            }
            Ok(children)
        }

        fn make_stage_id() -> String {
            let epoch = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis();
            format!("stage-{epoch}-{}", NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed))
        }

        fn stage_record_path(&self, stage_id: &str) -> PathBuf {
            self.staging_root.join(format!("{stage_id}.json"))
        }

        fn stage_data_path(&self, stage_id: &str) -> PathBuf {
            self.staging_root.join(format!("{stage_id}.stage"))
        }

        fn persist_stage_record(&self, record: &WinFspStagedWrite) -> winfsp::Result<()> {
            persist_stage_record_file(&self.staging_root, record)
        }

        fn create_stage(
            &self,
            relative_path: &str,
            remote_path: Option<&str>,
            ready_for_upload: bool,
        ) -> winfsp::Result<StagedFile> {
            let stage_id = Self::make_stage_id();
            let staged_path = self.stage_data_path(&stage_id);
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&staged_path)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let record = WinFspStagedWrite {
                stage_id,
                relative_path: relative_path.to_string(),
                local_path: staged_path.to_string_lossy().into_owned(),
                size: 0,
                updated_at: now,
                channel_id: None,
                remote_path: remote_path.map(str::to_string),
                rename_replace_if_exists: false,
                ready_for_upload,
                materialization_complete: ready_for_upload || remote_path.is_none(),
                writer_pid: Some(std::process::id()),
            };
            if let Err(error) = self.persist_stage_record(&record) {
                let _ = fs::remove_file(&staged_path);
                return Err(error);
            }
            Ok(StagedFile { record })
        }

        fn begin_staged_write(&self, staged: &StagedFile) -> winfsp::Result<StagedFile> {
            if !staged.record.materialization_complete {
                return Err(FspError::NTSTATUS(STATUS_SHARING_VIOLATION_I32));
            }
            let mut record = staged.record.clone();
            record.ready_for_upload = true;
            record.writer_pid = Some(std::process::id());
            record.updated_at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            self.persist_stage_record(&record)?;
            Ok(StagedFile { record })
        }

        fn find_staged_for_path(&self, relative_path: &str) -> winfsp::Result<Option<StagedFile>> {
            let entries = fs::read_dir(&self.staging_root)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            let mut found: Option<StagedFile> = None;
            for entry in entries {
                let entry = entry.map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
                let path = entry.path();
                if path.extension().and_then(|value| value.to_str()) != Some("json") {
                    continue;
                }
                let bytes = match fs::read(&path) {
                    Ok(bytes) => bytes,
                    Err(_) => continue,
                };
                let record: WinFspStagedWrite = match serde_json::from_slice(&bytes) {
                    Ok(record) => record,
                    Err(_) => continue,
                };
                if !record.materialization_complete {
                    if record.writer_pid == Some(std::process::id()) {
                        return Err(FspError::NTSTATUS(STATUS_SHARING_VIOLATION_I32));
                    }
                    // The previous process stopped during initial materialization.
                    // Discard only this partial cache; the cloud original remains safe.
                    let _ = fs::remove_file(self.stage_data_path(&record.stage_id));
                    let _ = fs::remove_file(self.stage_record_path(&record.stage_id));
                    continue;
                }
                if record.relative_path.eq_ignore_ascii_case(relative_path)
                    && valid_stage_id(&record.stage_id)
                {
                    let staged_path = self.stage_data_path(&record.stage_id);
                    if !staged_path.is_file() {
                        continue;
                    }
                    found = Some(StagedFile {
                        record: WinFspStagedWrite {
                            local_path: staged_path.to_string_lossy().into_owned(),
                            size: fs::metadata(&staged_path).map(|m| m.len()).unwrap_or(record.size),
                            ..record
                        },
                    });
                }
            }
            Ok(found)
        }

        fn load_staged_by_id(&self, stage_id: &str) -> winfsp::Result<Option<StagedFile>> {
            if !valid_stage_id(stage_id) {
                return Err(FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32));
            }
            let record_path = self.stage_record_path(stage_id);
            let bytes = match fs::read(&record_path) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(_) => return Err(FspError::NTSTATUS(0xC00000E5u32 as i32)),
            };
            let mut record: WinFspStagedWrite = serde_json::from_slice(&bytes)
                .map_err(|_| FspError::NTSTATUS(0xC000003Eu32 as i32))?;
            if record.stage_id != stage_id {
                return Err(FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32));
            }
            let staged_path = self.stage_data_path(stage_id);
            if !staged_path.is_file() {
                return Ok(None);
            }
            record.local_path = staged_path.to_string_lossy().into_owned();
            record.size = fs::metadata(&staged_path)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?
                .len();
            Ok(Some(StagedFile { record }))
        }

        fn stage_existing(&self, relative_path: &str, size: u64) -> winfsp::Result<StagedFile> {
            let staged = self.create_stage(relative_path, Some(relative_path), false)?;
            let staged_id = staged.record.stage_id.clone();
            let staged_path = PathBuf::from(&staged.record.local_path);
            let result = (|| {
                let mut output = OpenOptions::new()
                    .write(true)
                    .truncate(true)
                    .open(&staged_path)
                    .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
                let mut offset = 0u64;
                while offset < size {
                    let length = (size - offset).min(READ_CHUNK_BYTES as u64) as u32;
                    let response = self.broker.request("read", relative_path, Some(offset), Some(length))?;
                    let encoded = response
                        .get("dataBase64")
                        .and_then(Value::as_str)
                        .ok_or_else(|| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
                    let bytes = BASE64
                        .decode(encoded)
                        .map_err(|_| FspError::NTSTATUS(0xC000003Eu32 as i32))?;
                    if bytes.is_empty() {
                        return Err(FspError::NTSTATUS(0xC00000E5u32 as i32));
                    }
                    output.write_all(&bytes)
                        .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
                    offset += bytes.len() as u64;
                }
                output.set_len(size)
                    .and_then(|_| output.sync_all())
                    .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;

                let mut record = staged.record.clone();
                record.materialization_complete = true;
                record.ready_for_upload = true;
                record.writer_pid = Some(std::process::id());
                record.updated_at = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                self.persist_stage_record(&record)?;
                Ok(StagedFile { record })
            })();

            if result.is_err() {
                // A failed network read must not leave a poisoned incomplete
                // stage that blocks a same-session retry. The remote source is
                // still authoritative, so this partial local cache is disposable.
                let _ = fs::remove_file(&staged_path);
                let _ = fs::remove_file(self.stage_record_path(&staged_id));
            }
            result
        }

        fn refresh_stage_record(&self, staged: &StagedFile) -> winfsp::Result<WinFspStagedWrite> {
            let size = fs::metadata(&staged.record.local_path)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?
                .len();
            let updated = WinFspStagedWrite {
                size,
                updated_at: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64,
                ..staged.record.clone()
            };
            self.persist_stage_record(&updated)?;
            Ok(updated)
        }

        fn read_staged(
            staged: &StagedFile,
            buffer: &mut [u8],
            offset: u64,
        ) -> winfsp::Result<u32> {
            let mut file = File::open(&staged.record.local_path)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            file.seek(SeekFrom::Start(offset))
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            let count = file
                .read(buffer)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            Ok(count as u32)
        }
    }

    impl FileSystemContext for TeleDriveFileSystem {
        type FileContext = RemoteHandle;

        fn get_security_by_name(
            &self,
            file_name: &U16CStr,
            _security_descriptor: Option<&mut [std::ffi::c_void]>,
            _reparse_point_resolver: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
        ) -> winfsp::Result<FileSecurity> {
            let path = Self::relative_path(file_name)?;
            let info = self.file_info(&path)?;
            Ok(FileSecurity {
                reparse: false,
                sz_security_descriptor: 0,
                attributes: info.file_attributes,
            })
        }

        fn open(
            &self,
            file_name: &U16CStr,
            _create_options: u32,
            granted_access: u32,
            file_info: &mut OpenFileInfo,
        ) -> winfsp::Result<Self::FileContext> {
            let path = Self::relative_path(file_name)?;
            let existing_stage = self.find_staged_for_path(&path)?;
            let remote_info = match &existing_stage {
                Some(stage) => Self::staged_file_info(Path::new(&stage.record.local_path))?,
                None => self.file_info(&path)?,
            };
            let is_directory = remote_info.file_attributes & FILE_ATTRIBUTE_DIRECTORY != 0;
            let writable = granted_access & WRITE_ACCESS_MASK != 0;
            let staged = if !is_directory && writable {
                let stage = match existing_stage {
                    Some(stage) => stage,
                    None => self.stage_existing(&path, remote_info.file_size)?,
                };
                // Withdraw a pending job and bind the stage before exposing a
                // writable handle. The process lease prevents startup recovery
                // from uploading bytes while Explorer still has this file open.
                self.broker.bind_stage(&stage.record)?;
                Some(self.begin_staged_write(&stage)?)
            } else {
                existing_stage
            };
            *file_info.as_mut() = match &staged {
                Some(stage) => Self::staged_file_info(Path::new(&stage.record.local_path))?,
                None => remote_info,
            };
            Ok(RemoteHandle {
                path,
                directory_buffer: DirBuffer::new(),
                staged,
                is_directory,
                delete_pending: AtomicBool::new(false),
                renamed_path: Mutex::new(None),
            })
        }

        fn create(
            &self,
            file_name: &U16CStr,
            _create_options: u32,
            _granted_access: u32,
            file_attributes: u32,
            _security_descriptor: Option<&[std::ffi::c_void]>,
            _allocation_size: u64,
            _extra_buffer: Option<&[u8]>,
            _extra_buffer_is_reparse_point: bool,
            file_info: &mut OpenFileInfo,
        ) -> winfsp::Result<Self::FileContext> {
            let path = Self::relative_path(file_name)?;
            let is_directory = file_attributes & FILE_ATTRIBUTE_DIRECTORY != 0;
            if is_directory {
                self.request("mkdir", &path)?;
                *file_info.as_mut() = self.file_info(&path)?;
                return Ok(RemoteHandle {
                    path,
                    directory_buffer: DirBuffer::new(),
                    staged: None,
                    is_directory: true,
                    delete_pending: AtomicBool::new(false),
                    renamed_path: Mutex::new(None),
                });
            }

            let staged = self.create_stage(&path, None, true)?;
            self.broker.bind_stage(&staged.record)?;
            let staged = self.begin_staged_write(&staged)?;
            *file_info.as_mut() = Self::staged_file_info(Path::new(&staged.record.local_path))?;
            Ok(RemoteHandle {
                path,
                directory_buffer: DirBuffer::new(),
                staged: Some(staged),
                is_directory: false,
                delete_pending: AtomicBool::new(false),
                renamed_path: Mutex::new(None),
            })
        }

        fn close(&self, _context: Self::FileContext) {
            // WinFsp cleanup is the point at which the file object has no more
            // handles. The durable local stage remains until cloud/index commit.
        }

        fn cleanup(
            &self,
            context: &Self::FileContext,
            _file_name: Option<&U16CStr>,
            _flags: u32,
        ) {
            if context.delete_pending.swap(false, Ordering::AcqRel) {
                if let Some(staged) = &context.staged {
                    let _ = fs::remove_file(&staged.record.local_path);
                    let _ = fs::remove_file(self.stage_record_path(&staged.record.stage_id));
                }
                // set_delete() has already received an acknowledgement from the
                // frontend after the catalog mutation committed. cleanup only
                // releases the local write-back stage.
                return;
            }

            if let Some(staged) = &context.staged {
                // Rename updates the durable record while the handle still owns
                // an older in-memory StagedFile. Reload by stable stage ID so
                // closing a renamed file cannot publish its old destination.
                let authoritative = match self.load_staged_by_id(&staged.record.stage_id) {
                    Ok(Some(authoritative)) => authoritative,
                    Ok(None) => return,
                    Err(error) => {
                        self.broker.report_writeback_error(
                            &staged.record,
                            format!("Could not reload staged write-back metadata: {error:?}"),
                        );
                        return;
                    }
                };
                match self.refresh_stage_record(&authoritative) {
                    Ok(updated) => {
                        let sync_result = OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&updated.local_path)
                            .and_then(|file| file.sync_all());
                        if let Err(error) = sync_result {
                            self.broker.report_writeback_error(
                                &updated,
                                format!("Could not flush staged bytes: {error}"),
                            );
                            return;
                        }
                        if !updated.materialization_complete {
                            self.broker.report_writeback_error(
                                &updated,
                                "Existing remote file is not fully materialized; local stage retained.".to_string(),
                            );
                            return;
                        }
                        if updated.remote_path.as_deref()
                            .is_some_and(|remote_path| remote_path != updated.relative_path)
                        {
                            self.broker.report_writeback_error(
                                &updated,
                                "Remote rename is pending reconciliation; the local staged copy was retained.".to_string(),
                            );
                            return;
                        }
                        // Cleanup releases the process lease only after the
                        // local bytes are flushed. If the Telegram upload fails,
                        // startup can safely restore this finalized stage.
                        let mut completed = updated.clone();
                        completed.ready_for_upload = true;
                        completed.writer_pid = None;
                        completed.materialization_complete = true;
                        if let Err(error) = self.persist_stage_record(&completed) {
                            self.broker.report_writeback_error(
                                &updated,
                                format!("Could not finalize staged write-back journal: {error:?}"),
                            );
                            return;
                        }
                        if let Err(error) = self.broker.stage(&completed) {
                            self.broker.report_writeback_error(
                                &completed,
                                format!("Could not enqueue staged write-back: {error:?}"),
                            );
                        }
                    }
                    Err(error) => self.broker.report_writeback_error(
                        &authoritative.record,
                        format!("Could not persist staged write-back metadata: {error:?}"),
                    ),
                }
            }
        }

        fn get_file_info(
            &self,
            context: &Self::FileContext,
            file_info: &mut FileInfo,
        ) -> winfsp::Result<()> {
            *file_info = match &context.staged {
                Some(staged) if Path::new(&staged.record.local_path).is_file() => {
                    Self::staged_file_info(Path::new(&staged.record.local_path))?
                }
                _ => self.file_info(&self.current_path(context))?,
            };
            Ok(())
        }

        fn read(
            &self,
            context: &Self::FileContext,
            buffer: &mut [u8],
            offset: u64,
        ) -> winfsp::Result<u32> {
            if let Some(staged) = &context.staged {
                if Path::new(&staged.record.local_path).is_file() {
                    return Self::read_staged(staged, buffer, offset);
                }
            }
            let max_len = buffer.len().min(READ_CHUNK_BYTES);
            if max_len == 0 {
                return Ok(0);
            }
            let response = self
                .broker
                .request("read", &self.current_path(context), Some(offset), Some(max_len as u32))?;
            let encoded = response
                .get("dataBase64")
                .and_then(Value::as_str)
                .ok_or_else(|| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            let bytes = BASE64
                .decode(encoded)
                .map_err(|_| FspError::NTSTATUS(0xC000003Eu32 as i32))?;
            let count = bytes.len().min(buffer.len());
            buffer[..count].copy_from_slice(&bytes[..count]);
            Ok(count as u32)
        }

        fn write(
            &self,
            context: &Self::FileContext,
            buffer: &[u8],
            offset: u64,
            write_to_eof: bool,
            constrained_io: bool,
            file_info: &mut FileInfo,
        ) -> winfsp::Result<u32> {
            let staged = context
                .staged
                .as_ref()
                .ok_or_else(|| FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32))?;
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&staged.record.local_path)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            let current_size = file
                .metadata()
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?
                .len();
            let write_offset = if write_to_eof {
                current_size
            } else {
                offset
            };
            let write_len = if constrained_io {
                current_size.saturating_sub(write_offset).min(buffer.len() as u64) as usize
            } else {
                buffer.len()
            };
            if write_len == 0 {
                *file_info = Self::staged_file_info(Path::new(&staged.record.local_path))?;
                return Ok(0);
            }
            file.seek(SeekFrom::Start(write_offset))
                .and_then(|_| file.write_all(&buffer[..write_len]))
                .and_then(|_| file.flush())
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            *file_info = Self::staged_file_info(Path::new(&staged.record.local_path))?;
            Ok(write_len as u32)
        }

        fn set_file_size(
            &self,
            context: &Self::FileContext,
            new_size: u64,
            _set_allocation_size: bool,
            file_info: &mut FileInfo,
        ) -> winfsp::Result<()> {
            let staged = context
                .staged
                .as_ref()
                .ok_or_else(|| FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32))?;
            OpenOptions::new()
                .write(true)
                .open(&staged.record.local_path)
                .and_then(|file| file.set_len(new_size))
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            *file_info = Self::staged_file_info(Path::new(&staged.record.local_path))?;
            Ok(())
        }

        fn overwrite(
            &self,
            context: &Self::FileContext,
            _file_attributes: u32,
            _replace_file_attributes: bool,
            allocation_size: u64,
            _extra_buffer: Option<&[u8]>,
            file_info: &mut FileInfo,
        ) -> winfsp::Result<()> {
            let staged = context
                .staged
                .as_ref()
                .ok_or_else(|| FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32))?;
            OpenOptions::new()
                .write(true)
                .open(&staged.record.local_path)
                .and_then(|file| file.set_len(allocation_size))
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            *file_info = Self::staged_file_info(Path::new(&staged.record.local_path))?;
            Ok(())
        }

        fn flush(
            &self,
            context: Option<&Self::FileContext>,
            file_info: &mut FileInfo,
        ) -> winfsp::Result<()> {
            let Some(context) = context else {
                return Ok(());
            };
            let Some(staged) = &context.staged else {
                *file_info = self.file_info(&self.current_path(context))?;
                return Ok(());
            };
            let updated = self.refresh_stage_record(staged)?;
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&updated.local_path)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            file.sync_all()
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;

            // Flush commits to the durable local write-back cache only.
            // Network upload begins from cleanup after the last writer closes.
            *file_info = Self::staged_file_info(Path::new(&updated.local_path))?;
            Ok(())
        }

        fn rename(
            &self,
            context: &Self::FileContext,
            _file_name: &U16CStr,
            new_file_name: &U16CStr,
            replace_if_exists: bool,
        ) -> winfsp::Result<()> {
            let old_path = self.current_path(context);
            let new_path = Self::relative_path(new_file_name)?;
            if let Some(staged) = &context.staged {
                // Journal destination + Explorer replace policy atomically before
                // the catalog mutation, then bind it to the current Telegram
                // storage channel in the frontend request.
                let updated = self.update_staged_path(staged, &new_path, replace_if_exists)?;
                if let Some(remote_path) = updated.record.remote_path.clone() {
                    if remote_path != new_path {
                        self.broker.request_rename(
                            &remote_path,
                            &new_path,
                            replace_if_exists,
                            Some(&updated.record),
                        )?;
                        let mut committed = updated.record.clone();
                        committed.remote_path = Some(new_path.clone());
                        committed.rename_replace_if_exists = false;
                        self.persist_stage_record(&committed)?;
                    }
                }
            } else {
                self.broker
                    .request_rename(&old_path, &new_path, replace_if_exists, None)?;
            }
            if let Ok(mut renamed) = context.renamed_path.lock() {
                *renamed = Some(new_path);
            }
            Ok(())
        }

        fn set_delete(
            &self,
            context: &Self::FileContext,
            _file_name: &U16CStr,
            delete_file: bool,
        ) -> winfsp::Result<()> {
            if delete_file {
                // WinFsp must not report a successful delete until the shared
                // frontend has committed the catalog tombstone (or safely
                // discarded an uncommitted local-only stage).
                self.broker
                    .request_delete(&self.current_path(context), context.staged.as_ref().map(|value| &value.record))?;
            }
            context.delete_pending.store(delete_file, Ordering::Release);
            Ok(())
        }

        fn read_directory(
            &self,
            context: &Self::FileContext,
            _pattern: Option<&U16CStr>,
            marker: DirMarker,
            buffer: &mut [u8],
        ) -> winfsp::Result<u32> {
            let current_path = self.current_path(context);
            let stat = self.request("stat", &current_path)?;
            if !stat
                .get("isDirectory")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                return Err(FspError::NTSTATUS(STATUS_NOT_A_DIRECTORY.0));
            }

            let lock = context.directory_buffer.acquire(marker.is_none(), None)?;
            if marker.is_none() {
                let response = self.request("list", &current_path)?;
                let entries = response
                    .get("entries")
                    .and_then(Value::as_array)
                    .ok_or_else(|| FspError::NTSTATUS(0xC00000E5u32 as i32))?;

                let mut listed: Vec<(String, bool, u64)> =
                    [(".".to_string(), true, 0u64), ("..".to_string(), true, 0u64)]
                        .into_iter()
                        .chain(entries.iter().filter_map(|entry| {
                            Some((
                                entry.get("name")?.as_str()?.to_string(),
                                entry.get("isDirectory")?.as_bool()?,
                                entry.get("size").and_then(Value::as_u64).unwrap_or(0),
                            ))
                        }))
                        .collect();
                let mut names: std::collections::HashSet<String> =
                    listed.iter().map(|(name, _, _)| name.to_ascii_lowercase()).collect();
                for (name, size) in self.staged_children(&current_path)? {
                    if names.insert(name.to_ascii_lowercase()) {
                        listed.push((name, false, size));
                    }
                }

                for (name, is_directory, size) in listed.into_iter()
                {
                    let mut info = DirInfo::<255>::new();
                    *info.file_info_mut() = FileInfo {
                        file_attributes: if is_directory {
                            FILE_ATTRIBUTE_DIRECTORY
                        } else {
                            FILE_ATTRIBUTE_ARCHIVE
                        },
                        allocation_size: size,
                        file_size: size,
                        ..Default::default()
                    };
                    info.set_name(&name)?;
                    lock.write(&mut info)?;
                }
            }
            drop(lock);
            Ok(context.directory_buffer.read(marker, buffer))
        }

        fn get_volume_info(&self, volume_info: &mut VolumeInfo) -> winfsp::Result<()> {
            // The reported capacity is virtual; staged dirty data consumes local
            // disk space and Telegram's own limits still apply.
            volume_info.total_size = 1u64 << 50;
            volume_info.free_size = volume_info.total_size;
            volume_info.set_volume_label(OsStr::new("TeleDrive"));
            Ok(())
        }
    }

    pub struct MountState {
        pub host: Option<FileSystemHost<TeleDriveFileSystem, CoarseGuard>>,
        pub mount_point: Option<String>,
        pub broker: Option<Arc<RequestBroker>>,
    }

    impl Default for MountState {
        fn default() -> Self {
            Self {
                host: None,
                mount_point: None,
                broker: None,
            }
        }
    }

    pub fn start_mount(
        state: &Mutex<MountState>,
        app: AppHandle,
        requested: Option<String>,
    ) -> Result<String, String> {
        let mount_point = requested.unwrap_or_else(|| "T:".to_string());
        if !mount_point.eq_ignore_ascii_case("T:") {
            return Err("This build supports T: only; choose another unused letter only after the mount-point safety check is implemented.".to_string());
        }

        let mut guard = state
            .lock()
            .map_err(|_| "WinFsp mount state lock poisoned".to_string())?;
        if guard.host.is_some() {
            return Err("A TeleDrive WinFsp mount is already running".to_string());
        }

        let _init =
            winfsp::winfsp_init().map_err(|e| format!("WinFsp initialization failed: {e}"))?;
        let staging_root = super::application_staging_root(&app)?;
        let broker = Arc::new(RequestBroker::new(app));
        let mut volume = VolumeParams::new();
        volume
            .filesystem_name("TeleDrive")
            .read_only_volume(false)
            .unicode_on_disk(true)
            .case_preserved_names(true)
            .case_sensitive_search(false);

        let mut host = FileSystemHost::<TeleDriveFileSystem, CoarseGuard>::new(
            volume,
            TeleDriveFileSystem {
                broker: Arc::clone(&broker),
                staging_root,
            },
        )
        .map_err(|e| format!("Failed to create WinFsp host: {e}"))?;
        host.mount(&mount_point)
            .map_err(|e| format!("Failed to mount {mount_point}: {e}"))?;
        if let Err(error) = host.start() {
            host.unmount();
            return Err(format!("Failed to start WinFsp dispatcher: {error}"));
        }

        guard.host = Some(host);
        guard.mount_point = Some(mount_point.clone());
        guard.broker = Some(broker);
        Ok(mount_point)
    }

    pub fn stop_mount(state: &Mutex<MountState>) -> Result<(), String> {
        let mut guard = state
            .lock()
            .map_err(|_| "WinFsp mount state lock poisoned".to_string())?;
        if let Some(mut host) = guard.host.take() {
            host.stop();
            host.unmount();
        }
        guard.mount_point = None;
        guard.broker = None;
        Ok(())
    }

    pub fn mount_point(state: &Mutex<MountState>) -> Option<String> {
        state
            .lock()
            .ok()
            .and_then(|guard| guard.mount_point.clone())
    }

    pub fn respond(
        state: &Mutex<MountState>,
        request_id: u64,
        result: Option<Value>,
        error: Option<String>,
    ) -> Result<(), String> {
        let broker = state
            .lock()
            .map_err(|_| "WinFsp mount state lock poisoned".to_string())?
            .broker
            .clone()
            .ok_or_else(|| "TeleDrive T: is not mounted".to_string())?;
        broker.respond(request_id, result, error)
    }
}

#[cfg(target_os = "windows")]
pub struct WinFspMountState {
    inner: Mutex<windows_host::MountState>,
}

#[cfg(target_os = "windows")]
impl Default for WinFspMountState {
    fn default() -> Self {
        Self {
            inner: Mutex::new(windows_host::MountState::default()),
        }
    }
}

#[cfg(not(target_os = "windows"))]
#[derive(Default)]
pub struct WinFspMountState;

#[cfg(target_os = "windows")]
fn winfsp_driver_installed() -> bool {
    let roots = [
        std::env::var_os("ProgramFiles(x86)").map(std::path::PathBuf::from),
        std::env::var_os("ProgramFiles").map(std::path::PathBuf::from),
    ];
    roots.into_iter().flatten().any(|root| {
        root.join("WinFsp")
            .join("bin")
            .join("winfsp-x64.dll")
            .is_file()
    })
}

#[tauri::command]
pub fn get_winfsp_drive_status(state: tauri::State<'_, WinFspMountState>) -> WinFspDriveStatus {
    #[cfg(target_os = "windows")]
    {
        let installed = winfsp_driver_installed();
        let runtime_initialized = installed && winfsp::winfsp_init().is_ok();
        let mount_point = windows_host::mount_point(&state.inner);
        let mounted = mount_point.is_some();
        return WinFspDriveStatus {
            platform_supported: true,
            driver_installed: installed,
            runtime_initialized,
            mounted,
            mount_point,
            read_only: false,
            phase: if mounted {
                "read-write-remote-catalog-mounted"
            } else if runtime_initialized {
                "winfsp-ready-remote-not-mounted"
            } else if installed {
                "driver-found-runtime-init-failed"
            } else {
                "winfsp-driver-missing"
            },
        };
    }

    #[cfg(not(target_os = "windows"))]
    {
        let _ = state;
        WinFspDriveStatus {
            platform_supported: false,
            driver_installed: false,
            runtime_initialized: false,
            mounted: false,
            mount_point: None,
            read_only: true,
            phase: "windows-only",
        }
    }
}

#[tauri::command]
pub fn start_winfsp_remote_mount(
    app: tauri::AppHandle,
    state: tauri::State<'_, WinFspMountState>,
    mount_point: Option<String>,
) -> Result<WinFspDriveStatus, String> {
    #[cfg(target_os = "windows")]
    {
        let mounted_at = windows_host::start_mount(&state.inner, app, mount_point)?;
        return Ok(WinFspDriveStatus {
            platform_supported: true,
            driver_installed: winfsp_driver_installed(),
            runtime_initialized: true,
            mounted: true,
            mount_point: Some(mounted_at),
            read_only: false,
            phase: "read-write-writeback-drive-mounted",
        });
    }

    #[cfg(not(target_os = "windows"))]
    {
        let _ = (app, state, mount_point);
        Err("WinFsp mounting is supported only on Windows".to_string())
    }
}

#[tauri::command]
pub fn stop_winfsp_mount(state: tauri::State<'_, WinFspMountState>) -> Result<(), String> {
    #[cfg(target_os = "windows")]
    {
        return windows_host::stop_mount(&state.inner);
    }

    #[cfg(not(target_os = "windows"))]
    {
        let _ = state;
        Err("WinFsp mounting is supported only on Windows".to_string())
    }
}

#[tauri::command]
pub fn respond_winfsp_request(
    state: tauri::State<'_, WinFspMountState>,
    request_id: u64,
    result: Option<Value>,
    error: Option<String>,
) -> Result<(), String> {
    #[cfg(target_os = "windows")]
    {
        return windows_host::respond(&state.inner, request_id, result, error);
    }

    #[cfg(not(target_os = "windows"))]
    {
        let _ = (state, request_id, result, error);
        Err("WinFsp mounting is supported only on Windows".to_string())
    }
}

/// Normalize a catalog-relative path and reject traversal or Windows namespace
/// prefixes before a filesystem request reaches the backend.
pub fn normalize_catalog_path(input: &str) -> Result<String, &'static str> {
    if input.contains('\0') || input.chars().any(char::is_control) {
        return Err("path contains control characters");
    }

    let slash_normalized = input.replace('\\', "/");
    if slash_normalized.starts_with('/')
        || slash_normalized.starts_with("//")
        || slash_normalized.contains(':')
    {
        return Err("absolute, UNC, and drive-prefixed paths are not allowed");
    }

    let mut parts = Vec::new();
    for part in slash_normalized.split('/') {
        match part {
            "" | "." => continue,
            ".." => return Err("parent-directory traversal is not allowed"),
            _ => parts.push(part),
        }
    }

    Ok(parts.join("/"))
}

#[cfg(test)]
mod tests {
    use super::{normalize_catalog_path, valid_stage_id};

    #[test]
    fn normalizes_separators_and_dot_components() {
        assert_eq!(
            normalize_catalog_path(r"Projects\./P101\src").unwrap(),
            "Projects/P101/src"
        );
    }

    #[test]
    fn allows_root_as_empty_relative_path() {
        assert_eq!(normalize_catalog_path("").unwrap(), "");
        assert_eq!(normalize_catalog_path(".").unwrap(), "");
    }

    #[test]
    fn rejects_parent_traversal() {
        assert!(normalize_catalog_path("../secret").is_err());
        assert!(normalize_catalog_path("Projects/../../secret").is_err());
    }

    #[test]
    fn rejects_windows_and_unc_prefixes() {
        assert!(normalize_catalog_path(r"C:\Users\user").is_err());
        assert!(normalize_catalog_path(r"\\server\share").is_err());
        assert!(normalize_catalog_path("/etc/passwd").is_err());
    }

    #[test]
    fn rejects_control_characters() {
        assert!(normalize_catalog_path("folder/\nfile").is_err());
    }

    #[test]
    fn accepts_only_safe_stage_identifiers() {
        assert!(valid_stage_id("stage-123-7"));
        assert!(!valid_stage_id("../stage"));
        assert!(!valid_stage_id("stage/evil"));
    }
}
