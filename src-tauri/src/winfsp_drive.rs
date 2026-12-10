//! TeleDrive file-level WinFsp filesystem bridge.
//!
//! Filesystem callbacks are forwarded to the authenticated TeleDrive UI process
//! through a bounded Tauri event/request-response channel. This module never
//! reads or persists Telegram credentials. The WSL root VHDX must remain local:
//! this is a file-level remote drive, not a block device.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::{Mutex, Arc};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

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
}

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

#[cfg(target_os = "windows")]
mod windows_host {
    use super::{WinFspRequest, REQUEST_TIMEOUT};
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
    use serde_json::Value;
    use std::collections::HashMap;
    use std::ffi::OsStr;
    use std::sync::{mpsc, Arc, Mutex};
    use std::sync::atomic::{AtomicU64, Ordering};
    use tauri::{AppHandle, Emitter};
    use winfsp::U16CStr;
    use windows::Win32::Foundation::{
        STATUS_ACCESS_DENIED, STATUS_END_OF_FILE, STATUS_NOT_A_DIRECTORY,
        STATUS_OBJECT_NAME_NOT_FOUND,
    };
    use winfsp::filesystem::{
        DirBuffer, DirInfo, DirMarker, FileInfo, FileSecurity, FileSystemContext, OpenFileInfo,
        VolumeInfo, WideNameInfo,
    };
    use winfsp::host::{CoarseGuard, FileSystemHost, VolumeParams};
    use winfsp::FspError;

    const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x10;
    const FILE_ATTRIBUTE_ARCHIVE: u32 = 0x20;
    const STATUS_ACCESS_DENIED_I32: i32 = STATUS_ACCESS_DENIED.0;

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

        pub fn request(
            &self,
            operation: &str,
            path: &str,
            offset: Option<u64>,
            length: Option<u32>,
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
            };

            if let Err(error) = self.app.emit("winfsp-request", &request) {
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

    pub struct RemoteHandle {
        path: String,
        directory_buffer: DirBuffer,
    }

    pub struct TeleDriveFileSystem {
        broker: Arc<RequestBroker>,
    }

    impl TeleDriveFileSystem {
        fn relative_path(file_name: &U16CStr) -> winfsp::Result<String> {
            let raw = file_name.to_string_lossy();
            let relative = raw.trim_start_matches('\\');
            super::super::normalize_catalog_path(relative)
                .map_err(|_| FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32))
        }

        fn request(&self, operation: &str, path: &str) -> winfsp::Result<Value> {
            self.broker.request(operation, path, None, None)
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

        fn file_info(&self, path: &str) -> winfsp::Result<FileInfo> {
            let value = self.request("stat", path)?;
            Self::file_info_from_value(&value)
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
            _granted_access: windows::Win32::Storage::FileSystem::FILE_ACCESS_RIGHTS,
            file_info: &mut OpenFileInfo,
        ) -> winfsp::Result<Self::FileContext> {
            let path = Self::relative_path(file_name)?;
            *file_info.as_mut() = self.file_info(&path)?;
            Ok(RemoteHandle {
                path,
                directory_buffer: DirBuffer::new(),
            })
        }

        fn close(&self, _context: Self::FileContext) {}

        fn get_file_info(
            &self,
            context: &Self::FileContext,
            file_info: &mut FileInfo,
        ) -> winfsp::Result<()> {
            *file_info = self.file_info(&context.path)?;
            Ok(())
        }

        fn read(
            &self,
            context: &Self::FileContext,
            buffer: &mut [u8],
            offset: u64,
        ) -> winfsp::Result<u32> {
            let max_len = buffer.len().min(512 * 1024);
            if max_len == 0 {
                return Ok(0);
            }
            let response = self
                .broker
                .request("read", &context.path, Some(offset), Some(max_len as u32))?;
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

        fn read_directory(
            &self,
            context: &Self::FileContext,
            _pattern: Option<&U16CStr>,
            marker: DirMarker,
            buffer: &mut [u8],
        ) -> winfsp::Result<u32> {
            let stat = self.request("stat", &context.path)?;
            if !stat
                .get("isDirectory")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                return Err(FspError::NTSTATUS(STATUS_NOT_A_DIRECTORY.0));
            }

            let lock = context.directory_buffer.acquire(marker.is_none(), None)?;
            if marker.is_none() {
                let response = self.request("list", &context.path)?;
                let entries = response
                    .get("entries")
                    .and_then(Value::as_array)
                    .ok_or_else(|| FspError::NTSTATUS(0xC00000E5u32 as i32))?;

                for (name, is_directory, size) in [
                    (".", true, 0u64),
                    ("..", true, 0u64),
                ]
                .into_iter()
                .chain(entries.iter().filter_map(|entry| {
                    Some((
                        entry.get("name")?.as_str()?,
                        entry.get("isDirectory")?.as_bool()?,
                        entry.get("size").and_then(Value::as_u64).unwrap_or(0),
                    ))
                })) {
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
                    info.set_name(name)?;
                    lock.write(&mut info)?;
                }
            }
            drop(lock);
            Ok(context.directory_buffer.read(marker, buffer))
        }

        fn get_volume_info(&self, volume_info: &mut VolumeInfo) -> winfsp::Result<()> {
            // TeleDrive is unbounded from the UI perspective. Report a large
            // virtual capacity; this is not a block device or local disk quota.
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
        if mount_point.len() != 2
            || !mount_point.ends_with(':')
            || !mount_point.as_bytes()[0].is_ascii_alphabetic()
        {
            return Err("Mount point must be a drive letter such as T:".to_string());
        }

        let mut guard = state
            .lock()
            .map_err(|_| "WinFsp mount state lock poisoned".to_string())?;
        if guard.host.is_some() {
            return Err("A TeleDrive WinFsp mount is already running".to_string());
        }

        let _init =
            winfsp::winfsp_init().map_err(|e| format!("WinFsp initialization failed: {e}"))?;
        let broker = Arc::new(RequestBroker::new(app));
        let mut volume = VolumeParams::new();
        volume
            .filesystem_name("TeleDrive")
            .read_only_volume(true)
            .unicode_on_disk(true)
            .case_preserved_names(true)
            .case_sensitive_search(false);

        let mut host =
            FileSystemHost::<TeleDriveFileSystem, CoarseGuard>::new(
                volume,
                TeleDriveFileSystem {
                    broker: Arc::clone(&broker),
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
            read_only: true,
            phase: if mounted {
                "remote-catalog-mounted"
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
            read_only: true,
            phase: "read-only-fixture-mounted",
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
    use super::normalize_catalog_path;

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
}
