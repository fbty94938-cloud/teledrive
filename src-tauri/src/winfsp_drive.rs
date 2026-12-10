//! Windows WinFsp drive integration.
//!
//! The first host is intentionally read-only and serves a tiny fixture. It
//! proves the WinFsp callback/lifecycle integration without making Telegram
//! writes or claiming the remote catalog is already mounted.

use serde::Serialize;
use std::sync::Mutex;

const FIXTURE_NAME: &str = "README.txt";
const FIXTURE_DATA: &[u8] = b"TeleDrive WinFsp preview drive\r\n\r\nThis is a read-only mount fixture.\r\nThe TeleDrive Telegram catalog is not connected yet.\r\n";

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
    use super::{FIXTURE_DATA, FIXTURE_NAME};
    use std::ffi::OsStr;
    use std::sync::Mutex;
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
    use winfsp::U16CStr;

    const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x10;
    const FILE_ATTRIBUTE_ARCHIVE: u32 = 0x20;
    const STATUS_ACCESS_DENIED_I32: i32 = STATUS_ACCESS_DENIED.0;

    pub struct PreviewHandle {
        path: String,
        directory_buffer: DirBuffer,
    }

    pub struct PreviewFileSystem;

    impl PreviewFileSystem {
        fn file_info(path: &str) -> Result<FileInfo, FspError> {
            match path {
                "" => Ok(FileInfo {
                    file_attributes: FILE_ATTRIBUTE_DIRECTORY,
                    index_number: 1,
                    ..Default::default()
                }),
                FIXTURE_NAME => Ok(FileInfo {
                    file_attributes: FILE_ATTRIBUTE_ARCHIVE,
                    allocation_size: FIXTURE_DATA.len() as u64,
                    file_size: FIXTURE_DATA.len() as u64,
                    index_number: 2,
                    ..Default::default()
                }),
                _ => Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND.0)),
            }
        }

        fn relative_path(file_name: &U16CStr) -> Result<String, FspError> {
            let raw = file_name.to_string_lossy();
            let relative = raw.trim_start_matches('\\');
            super::normalize_catalog_path(relative)
                .map_err(|_| FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32))
        }
    }

    impl FileSystemContext for PreviewFileSystem {
        type FileContext = PreviewHandle;

        fn get_security_by_name(
            &self,
            file_name: &U16CStr,
            _security_descriptor: Option<&mut [std::ffi::c_void]>,
            _reparse_point_resolver: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
        ) -> winfsp::Result<FileSecurity> {
            let path = Self::relative_path(file_name)?;
            let info = Self::file_info(&path)?;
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
            *file_info.as_mut() = Self::file_info(&path)?;
            Ok(PreviewHandle {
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
            *file_info = Self::file_info(&context.path)?;
            Ok(())
        }

        fn read(
            &self,
            context: &Self::FileContext,
            buffer: &mut [u8],
            offset: u64,
        ) -> winfsp::Result<u32> {
            if context.path != FIXTURE_NAME {
                return Err(FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32));
            }
            let start =
                usize::try_from(offset).map_err(|_| FspError::NTSTATUS(STATUS_END_OF_FILE.0))?;
            if start >= FIXTURE_DATA.len() {
                return Ok(0);
            }
            let count = buffer.len().min(FIXTURE_DATA.len() - start);
            buffer[..count].copy_from_slice(&FIXTURE_DATA[start..start + count]);
            Ok(count as u32)
        }

        fn read_directory(
            &self,
            context: &Self::FileContext,
            _pattern: Option<&U16CStr>,
            marker: DirMarker,
            buffer: &mut [u8],
        ) -> winfsp::Result<u32> {
            if !context.path.is_empty() {
                return Err(FspError::NTSTATUS(STATUS_NOT_A_DIRECTORY.0));
            }

            let lock = context
                .directory_buffer
                .acquire(marker.is_none(), Some(3))?;
            if marker.is_none() {
                for (name, path) in [(".", ""), ("..", ""), (FIXTURE_NAME, FIXTURE_NAME)] {
                    let mut entry = DirInfo::<255>::new();
                    *entry.file_info_mut() = Self::file_info(path)?;
                    entry.set_name(name)?;
                    lock.write(&mut entry)?;
                }
            }
            drop(lock);
            Ok(context.directory_buffer.read(marker, buffer))
        }

        fn get_volume_info(&self, volume_info: &mut VolumeInfo) -> winfsp::Result<()> {
            volume_info.total_size = 1024 * 1024 * 1024;
            volume_info.free_size = volume_info.total_size - FIXTURE_DATA.len() as u64;
            volume_info.set_volume_label(OsStr::new("TeleDrive Preview"));
            Ok(())
        }
    }

    pub struct MountState {
        pub host: Option<FileSystemHost<PreviewFileSystem, CoarseGuard>>,
        pub mount_point: Option<String>,
    }

    impl Default for MountState {
        fn default() -> Self {
            Self {
                host: None,
                mount_point: None,
            }
        }
    }

    pub fn start_mount(
        state: &Mutex<MountState>,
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
        let mut volume = VolumeParams::new();
        volume
            .filesystem_name("TeleDrive")
            .read_only_volume(true)
            .unicode_on_disk(true)
            .case_preserved_names(true)
            .case_sensitive_search(false);

        let mut host =
            FileSystemHost::<PreviewFileSystem, CoarseGuard>::new(volume, PreviewFileSystem)
                .map_err(|e| format!("Failed to create WinFsp host: {e}"))?;
        host.mount(&mount_point)
            .map_err(|e| format!("Failed to mount {mount_point}: {e}"))?;
        if let Err(error) = host.start() {
            host.unmount();
            return Err(format!("Failed to start WinFsp dispatcher: {error}"));
        }

        guard.host = Some(host);
        guard.mount_point = Some(mount_point.clone());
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
        Ok(())
    }

    pub fn mount_point(state: &Mutex<MountState>) -> Option<String> {
        state
            .lock()
            .ok()
            .and_then(|guard| guard.mount_point.clone())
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
                "read-only-fixture-mounted"
            } else if runtime_initialized {
                "winfsp-ready-fixture-not-mounted"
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
pub fn start_winfsp_fixture_mount(
    state: tauri::State<'_, WinFspMountState>,
    mount_point: Option<String>,
) -> Result<WinFspDriveStatus, String> {
    #[cfg(target_os = "windows")]
    {
        let mounted_at = windows_host::start_mount(&state.inner, mount_point)?;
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
        let _ = (state, mount_point);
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
