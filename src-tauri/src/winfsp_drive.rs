//! Windows WinFsp drive integration boundary.
//!
//! This module deliberately starts with capability reporting and safe catalog
//! path normalization. The actual WinFsp host is added in the next phase; this
//! command must not claim a drive is mounted until a real FileSystemHost exists.

use serde::Serialize;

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

/// Reports what the current build can actually do. Driver presence is not
/// confused with a mounted TeleDrive volume.
#[tauri::command]
pub fn get_winfsp_drive_status() -> WinFspDriveStatus {
    #[cfg(target_os = "windows")]
    let (driver_installed, runtime_initialized) = {
        let roots = [
            std::env::var_os("ProgramFiles(x86)").map(std::path::PathBuf::from),
            std::env::var_os("ProgramFiles").map(std::path::PathBuf::from),
        ];
        let installed = roots.into_iter().flatten().any(|root| {
            root.join("WinFsp")
                .join("bin")
                .join("winfsp-x64.dll")
                .is_file()
        });
        let initialized = installed && winfsp::winfsp_init().is_ok();
        (installed, initialized)
    };

    #[cfg(not(target_os = "windows"))]
    let (driver_installed, runtime_initialized) = (false, false);

    WinFspDriveStatus {
        platform_supported: cfg!(target_os = "windows"),
        driver_installed,
        runtime_initialized,
        mounted: false,
        mount_point: None,
        read_only: true,
        phase: if cfg!(target_os = "windows") && runtime_initialized {
            "winfsp-runtime-ready-host-not-implemented"
        } else if cfg!(target_os = "windows") && driver_installed {
            "driver-found-runtime-init-failed"
        } else if cfg!(target_os = "windows") {
            "winfsp-driver-missing"
        } else {
            "windows-only"
        },
    }
}

/// Normalize a catalog-relative path and reject traversal or Windows
/// namespace/drive prefixes before a filesystem request reaches the backend.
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
