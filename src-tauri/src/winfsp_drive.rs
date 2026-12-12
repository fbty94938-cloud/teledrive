//! Bidirectional, file-level WinFsp filesystem for TeleDrive.
//!
//! Reads are resolved from the authenticated TeleDrive catalog. Writes are
//! staged durably under the application's local-data directory and handed to
//! the existing TeleDrive upload queue. The staging copy is retained until the
//! Telegram upload and catalog commit both succeed. This is a file-level
//! write-back cache, not a block device; keep the active WSL VHDX local.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::Write;
use std::sync::Mutex;
use std::time::Duration;
use tauri::Emitter;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

fn legacy_stage_is_ready() -> bool {
    // Older sidecars were only written after cleanup/close. Treat them as
    // uploadable so upgrading does not strand valid completed write-backs.
    true
}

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
    pub operation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<u64>,
    #[serde(default)]
    pub was_remote: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ready_to_upload: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_path: Option<String>,
    #[serde(default)]
    pub replace_if_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WinFspStagedWrite {
    pub stage_id: String,
    pub relative_path: String,
    pub local_path: String,
    pub size: u64,
    pub updated_at: u64,
    #[serde(default)]
    pub was_remote: bool,
    #[serde(default = "legacy_stage_is_ready")]
    pub ready_to_upload: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WinFspPendingOperation {
    pub operation_id: String,
    pub operation: String,
    pub relative_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_path: Option<String>,
    #[serde(default)]
    pub replace_if_exists: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage_id: Option<String>,
    #[serde(default)]
    pub stage_was_remote: bool,
    pub updated_at: u64,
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

fn application_data_root(app: &tauri::AppHandle) -> Result<std::path::PathBuf, String> {
    use tauri::Manager;
    app.path()
        .app_local_data_dir()
        .map_err(|error| format!("Could not resolve TeleDrive local data directory: {error}"))
}

fn default_application_staging_root(app: &tauri::AppHandle) -> Result<std::path::PathBuf, String> {
    Ok(application_data_root(app)?.join("winfsp-staging"))
}

fn staging_location_config_paths(
    app: &tauri::AppHandle,
) -> Result<(std::path::PathBuf, std::path::PathBuf), String> {
    let data_root = application_data_root(app)?;
    Ok((
        data_root.join("winfsp-staging-location.json"),
        data_root.join("winfsp-staging-location.json.bak"),
    ))
}

/// Validate a user-selected local Windows volume. In particular, never allow
/// T: itself or a UNC/mapped network share to become the write-back backing
/// store; doing so would create a recursive or non-durable filesystem.
#[cfg(target_os = "windows")]
fn validate_staging_override(input: &str) -> Result<std::path::PathBuf, String> {
    let trimmed = input.trim();
    if trimmed.is_empty()
        || trimmed.contains('\0')
        || trimmed.contains('\r')
        || trimmed.contains('\n')
    {
        return Err("Choose a valid local folder for T: write-back staging.".to_string());
    }

    let normalized = trimmed.replace('/', "\\");
    if normalized.starts_with("\\\\")
        || normalized.starts_with("\\\\?\\")
        || normalized.len() < 3
        || !normalized.as_bytes()[0].is_ascii_alphabetic()
        || normalized.as_bytes()[1] != b':'
        || normalized.as_bytes()[2] != b'\\'
    {
        return Err(
            "T: staging must be an absolute local drive folder, not a UNC/network path."
                .to_string(),
        );
    }
    if normalized[..2].eq_ignore_ascii_case("T:") {
        return Err(
            "T: cannot stage its own write-back data. Choose a different local drive.".to_string(),
        );
    }

    use windows::core::PCWSTR;
    use windows::Win32::Storage::FileSystem::GetDriveTypeW;

    // Win32 GetDriveTypeW return values are stable API constants but are not
    // exported by the windows-rs version pinned in this project.
    const DRIVE_REMOVABLE: u32 = 2;
    const DRIVE_FIXED: u32 = 3;
    let drive_root = format!("{}\\", &normalized[..2]);
    let wide: Vec<u16> = drive_root
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();
    let drive_type = unsafe { GetDriveTypeW(PCWSTR(wide.as_ptr())) };
    if drive_type != DRIVE_FIXED && drive_type != DRIVE_REMOVABLE {
        return Err(
            "T: staging must be on a local fixed or removable disk, not a mapped network drive."
                .to_string(),
        );
    }

    Ok(std::path::PathBuf::from(normalized))
}

#[cfg(not(target_os = "windows"))]
fn validate_staging_override(_input: &str) -> Result<std::path::PathBuf, String> {
    Err("T: write-back staging location can only be configured on Windows.".to_string())
}

fn configured_application_staging_root(
    app: &tauri::AppHandle,
) -> Result<std::path::PathBuf, String> {
    let (primary, backup) = staging_location_config_paths(app)?;

    // The primary config is authoritative when valid. If its target disk is
    // temporarily missing, fail closed rather than silently falling back to an
    // older folder and hiding newer staged writes. The backup is used only when
    // the primary pointer is absent or malformed (for example, a crash between
    // replacing the pointer file).
    if primary.is_file() {
        let primary_result = (|| {
            let bytes = std::fs::read(&primary)
                .map_err(|error| format!("Could not read T: staging location: {error}"))?;
            let raw: String = serde_json::from_slice(&bytes)
                .map_err(|error| format!("T: staging location is invalid: {error}"))?;
            let root = validate_staging_override(&raw)?;
            if !root.is_dir() {
                return Err(format!(
                    "Configured T: staging disk is unavailable: {}. Reconnect that local disk; pending write-back data remains there.",
                    root.display()
                ));
            }
            Ok(root)
        })();
        match primary_result {
            Ok(root) => return Ok(root),
            Err(error) if error.starts_with("Configured T: staging disk is unavailable:") => {
                return Err(error);
            }
            Err(primary_error) => {
                if backup.is_file() {
                    let bytes = std::fs::read(&backup).map_err(|error| {
                        format!("Primary T: staging setting is invalid ({primary_error}); backup could not be read: {error}")
                    })?;
                    let raw: String = serde_json::from_slice(&bytes).map_err(|error| {
                        format!("Primary and backup T: staging settings are invalid: {error}")
                    })?;
                    let root = validate_staging_override(&raw)?;
                    if !root.is_dir() {
                        return Err(format!(
                            "Previous T: staging disk is unavailable: {}. Reconnect it before recovering pending writes.",
                            root.display()
                        ));
                    }
                    return Ok(root);
                }
                return Err(primary_error);
            }
        }
    }

    if backup.is_file() {
        let bytes = std::fs::read(&backup)
            .map_err(|error| format!("Could not read backup T: staging location: {error}"))?;
        let raw: String = serde_json::from_slice(&bytes)
            .map_err(|error| format!("Backup T: staging location is invalid: {error}"))?;
        let root = validate_staging_override(&raw)?;
        if !root.is_dir() {
            return Err(format!(
                "Previous T: staging disk is unavailable: {}. Reconnect it before recovering pending writes.",
                root.display()
            ));
        }
        return Ok(root);
    }

    default_application_staging_root(app)
}

fn application_staging_root(app: &tauri::AppHandle) -> Result<std::path::PathBuf, String> {
    let root = configured_application_staging_root(app)?;
    std::fs::create_dir_all(&root)
        .map_err(|error| format!("Could not create T: write-back staging directory: {error}"))?;
    Ok(root)
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WinFspStagingInfo {
    pub path: String,
    pub is_default: bool,
    pub free_bytes: u64,
    pub total_bytes: u64,
}

#[cfg(target_os = "windows")]
fn staging_volume_space(path: &std::path::Path) -> (u64, u64) {
    use std::os::windows::ffi::OsStrExt;
    use windows::core::PCWSTR;

    let wide_path: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut available_to_caller = 0u64;
    let mut total_bytes = 0u64;
    let result = unsafe {
        windows::Win32::Storage::FileSystem::GetDiskFreeSpaceExW(
            PCWSTR(wide_path.as_ptr()),
            Some(&mut available_to_caller as *mut u64),
            Some(&mut total_bytes as *mut u64),
            None,
        )
    };
    if result.is_ok() {
        (available_to_caller, total_bytes)
    } else {
        (0, 0)
    }
}

#[cfg(not(target_os = "windows"))]
fn staging_volume_space(_path: &std::path::Path) -> (u64, u64) {
    (0, 0)
}

#[tauri::command]
pub fn get_winfsp_staging_directory(app: tauri::AppHandle) -> Result<WinFspStagingInfo, String> {
    let path = application_staging_root(&app)?;
    let default = default_application_staging_root(&app)?;
    let (free_bytes, total_bytes) = staging_volume_space(&path);
    Ok(WinFspStagingInfo {
        is_default: path == default,
        path: path.to_string_lossy().into_owned(),
        free_bytes,
        total_bytes,
    })
}

fn staged_sidecar_record(path: &std::path::Path) -> Result<Option<WinFspStagedWrite>, String> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) => {
            return Err(format!(
                "Could not read T: stage metadata {}: {error}",
                path.display()
            ))
        }
    };
    Ok(serde_json::from_slice::<WinFspStagedWrite>(&bytes).ok())
}

fn rewrite_staged_sidecar_location(
    sidecar: &std::path::Path,
    staging_root: &std::path::Path,
) -> Result<(), String> {
    let Some(mut record) = staged_sidecar_record(sidecar)? else {
        return Ok(());
    };
    if !valid_stage_id(&record.stage_id) {
        return Err(format!("Invalid stage identifier in {}", sidecar.display()));
    }
    record.local_path = staging_root
        .join(format!("{}.stage", record.stage_id))
        .to_string_lossy()
        .into_owned();
    let encoded = serde_json::to_vec(&record)
        .map_err(|error| format!("Could not encode T: stage metadata: {error}"))?;
    let temporary = staging_root.join(format!(".teledrive-sidecar-{}.tmp", record.stage_id));
    {
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| format!("Could not create migrated T: sidecar: {error}"))?;
        file.write_all(&encoded)
            .and_then(|_| file.sync_all())
            .map_err(|error| format!("Could not flush migrated T: sidecar: {error}"))?;
    }
    if sidecar.exists() {
        std::fs::remove_file(sidecar)
            .map_err(|error| format!("Could not replace migrated T: sidecar: {error}"))?;
    }
    std::fs::rename(&temporary, sidecar)
        .map_err(|error| format!("Could not finalize migrated T: sidecar: {error}"))?;
    Ok(())
}

fn files_match(left: &std::path::Path, right: &std::path::Path) -> Result<bool, String> {
    use sha2::{Digest, Sha256};
    fn digest(path: &std::path::Path) -> Result<[u8; 32], String> {
        use std::io::Read as _;
        let mut file = std::fs::File::open(path)
            .map_err(|error| format!("Could not read staging file {}: {error}", path.display()))?;
        let mut hasher = Sha256::new();
        let mut buffer = [0u8; 128 * 1024];
        loop {
            let count = file.read(&mut buffer).map_err(|error| {
                format!("Could not hash staging file {}: {error}", path.display())
            })?;
            if count == 0 {
                break;
            }
            hasher.update(&buffer[..count]);
        }
        Ok(hasher.finalize().into())
    }
    if std::fs::metadata(left)
        .map_err(|error| error.to_string())?
        .len()
        != std::fs::metadata(right)
            .map_err(|error| error.to_string())?
            .len()
    {
        return Ok(false);
    }
    Ok(digest(left)? == digest(right)?)
}

fn migrate_staging_files(
    old_root: &std::path::Path,
    new_root: &std::path::Path,
) -> Result<(), String> {
    if old_root == new_root {
        return Ok(());
    }
    std::fs::create_dir_all(new_root)
        .map_err(|error| format!("Could not create selected T: staging folder: {error}"))?;

    for entry in std::fs::read_dir(old_root)
        .map_err(|error| format!("Could not inspect previous T: staging folder: {error}"))?
    {
        let entry = entry.map_err(|error| error.to_string())?;
        let file_type = entry.file_type().map_err(|error| error.to_string())?;
        if !file_type.is_file() {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !(name.ends_with(".stage") || name.ends_with(".json") || name.ends_with(".tmp")) {
            continue;
        }

        let source = entry.path();
        let destination = new_root.join(name.as_ref());

        if destination.exists() {
            if let (Some(old_record), Some(new_record)) = (
                staged_sidecar_record(&source)?,
                staged_sidecar_record(&destination)?,
            ) {
                let mut normalized_old = old_record.clone();
                let mut normalized_new = new_record.clone();
                normalized_old.local_path.clear();
                normalized_new.local_path.clear();
                if normalized_old != normalized_new {
                    return Err(format!(
                        "The selected staging folder already contains different metadata for stage {}; no staging location was changed.",
                        old_record.stage_id
                    ));
                }
                rewrite_staged_sidecar_location(&destination, new_root)?;
            } else if !files_match(&source, &destination)? {
                return Err(format!(
                    "The selected staging folder already contains a different file named {name}; no staging location was changed."
                ));
            }
            continue;
        }

        let temporary = new_root.join(format!(".teledrive-migrate-{name}"));
        std::fs::copy(&source, &temporary)
            .map_err(|error| format!("Could not copy pending T: stage {name}: {error}"))?;
        if !files_match(&source, &temporary)? {
            let _ = std::fs::remove_file(&temporary);
            return Err(format!(
                "Integrity check failed while copying T: stage {name}; previous staging folder remains active."
            ));
        }
        std::fs::rename(&temporary, &destination)
            .map_err(|error| format!("Could not finalize copied T: stage {name}: {error}"))?;
        if name.ends_with(".json") {
            rewrite_staged_sidecar_location(&destination, new_root)?;
        }
    }
    Ok(())
}

#[tauri::command]
pub fn set_winfsp_staging_directory(
    app: tauri::AppHandle,
    state: tauri::State<'_, WinFspMountState>,
    directory: String,
) -> Result<WinFspStagingInfo, String> {
    #[cfg(not(target_os = "windows"))]
    {
        let _ = (app, state, directory);
        Err("T: write-back staging location can only be configured on Windows.".to_string())
    }

    #[cfg(target_os = "windows")]
    {
        if windows_host::mount_point(&state.inner).is_some() {
            return Err(
                "Unmount T: before changing its local write-back staging folder.".to_string(),
            );
        }

        let selected = validate_staging_override(&directory)?;
        std::fs::create_dir_all(&selected)
            .map_err(|error| format!("Could not create selected T: staging folder: {error}"))?;
        let selected = std::fs::canonicalize(&selected)
            .map_err(|error| format!("Could not resolve selected T: staging folder: {error}"))?;
        // Windows canonicalize can return an extended-length local path. Store
        // the ordinary drive path so it can be validated again on the next run.
        let selected_text = selected.to_string_lossy();
        let selected_text = selected_text
            .strip_prefix(r"\\?\")
            .unwrap_or(&selected_text);
        let selected = validate_staging_override(selected_text)?;

        // Prove that this folder is writable before copying or changing config.
        let probe = selected.join(format!(".teledrive-write-test-{}.tmp", std::process::id()));
        {
            let mut file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&probe)
                .map_err(|error| format!("Selected T: staging folder is not writable: {error}"))?;
            use std::io::Write as _;
            file.write_all(b"teledrive")
                .and_then(|_| file.sync_all())
                .map_err(|error| format!("Could not flush T: staging write test: {error}"))?;
        }
        let _ = std::fs::remove_file(&probe);

        let old_root = application_staging_root(&app)?;
        migrate_staging_files(&old_root, &selected)?;

        let (config_path, backup_path) = staging_location_config_paths(&app)?;
        if config_path.is_file() {
            // Keep the previous pointer as a recovery fallback before replacing
            // it. If the process exits between remove and rename, startup can
            // still locate the prior folder and all pending sidecars.
            std::fs::copy(&config_path, &backup_path).map_err(|error| {
                format!("Could not back up the previous T: staging setting: {error}")
            })?;
        }
        let temporary = config_path.with_extension("json.tmp");
        let encoded = serde_json::to_vec(&selected.to_string_lossy().to_string())
            .map_err(|error| format!("Could not encode T: staging location: {error}"))?;
        {
            use std::io::Write as _;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&temporary)
                .map_err(|error| format!("Could not create T: staging setting: {error}"))?;
            file.write_all(&encoded)
                .and_then(|_| file.sync_all())
                .map_err(|error| format!("Could not flush T: staging setting: {error}"))?;
        }
        if config_path.exists() {
            std::fs::remove_file(&config_path)
                .map_err(|error| format!("Could not replace T: staging setting: {error}"))?;
        }
        std::fs::rename(&temporary, &config_path)
            .map_err(|error| format!("Could not activate T: staging folder: {error}"))?;

        let (free_bytes, total_bytes) = staging_volume_space(&selected);
        Ok(WinFspStagingInfo {
            path: selected.to_string_lossy().into_owned(),
            is_default: selected == default_application_staging_root(&app)?,
            free_bytes,
            total_bytes,
        })
    }
}

fn valid_stage_id(stage_id: &str) -> bool {
    !stage_id.is_empty()
        && stage_id.len() <= 100
        && stage_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

fn list_winfsp_staged_writes_from_app(
    app: &tauri::AppHandle,
) -> Result<Vec<WinFspStagedWrite>, String> {
    let root = application_staging_root(app)?;
    let mut staged = Vec::new();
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
        let mut record: WinFspStagedWrite =
            match serde_json::from_slice::<WinFspStagedWrite>(&bytes) {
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
        record.local_path = canonical_stage.to_string_lossy().into_owned();
        record.size = std::fs::metadata(&canonical_stage)
            .map(|metadata| metadata.len())
            .unwrap_or(record.size);
        staged.push(record);
    }
    staged.sort_by(|left, right| left.updated_at.cmp(&right.updated_at));
    Ok(staged)
}

/// All local stages, including unfinished writes that must remain visible on T:
/// but must never enter the remote upload queue until the final writer closes.
#[tauri::command]
pub fn list_winfsp_staged_writes(app: tauri::AppHandle) -> Result<Vec<WinFspStagedWrite>, String> {
    list_winfsp_staged_writes_from_app(&app)
}

fn recover_interrupted_stage_at_root(
    root: &std::path::Path,
    record: &mut WinFspStagedWrite,
) -> Result<(), String> {
    let staged_path = root.join(format!("{}.stage", record.stage_id));
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&staged_path)
        .map_err(|error| format!("Could not open local stage: {error}"))?;
    file.sync_all()
        .map_err(|error| format!("Could not sync local stage: {error}"))?;
    drop(file);

    record.ready_to_upload = true;
    record.updated_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let sidecar = root.join(format!("{}.json", record.stage_id));
    let temporary = root.join(format!("{}.json.recover.tmp", record.stage_id));
    let bytes = serde_json::to_vec(record)
        .map_err(|error| format!("Could not serialize recovery marker: {error}"))?;
    let mut output = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| format!("Could not open recovery marker: {error}"))?;
    output
        .write_all(&bytes)
        .and_then(|_| output.sync_all())
        .map_err(|error| format!("Could not sync recovery marker: {error}"))?;
    drop(output);
    std::fs::rename(&temporary, &sidecar)
        .map_err(|error| format!("Could not activate recovery marker: {error}"))?;
    Ok(())
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WinFspInterruptedStageRecovery {
    pub recovered: Vec<WinFspStagedWrite>,
    pub failures: Vec<String>,
}

/// Reconcile write leases left by a previous TeleDrive process. No Windows
/// handles survive the process restart, so sync the durable local bytes and
/// promote interrupted stages back to the normal resumable upload queue.
/// One bad/locked sidecar must not block recovery of unrelated project files.
#[tauri::command]
pub fn recover_winfsp_interrupted_stages(
    app: tauri::AppHandle,
) -> Result<WinFspInterruptedStageRecovery, String> {
    let root = application_staging_root(&app)?;
    let mut recovered = Vec::new();
    let mut failures = Vec::new();
    for mut record in list_winfsp_staged_writes_from_app(&app)? {
        if record.ready_to_upload {
            continue;
        }
        match recover_interrupted_stage_at_root(&root, &mut record) {
            Ok(()) => recovered.push(record),
            Err(error) => {
                failures.push(format!("{}: {error}", record.relative_path));
                let _ = std::fs::remove_file(
                    root.join(format!("{}.json.recover.tmp", record.stage_id)),
                );
            }
        }
    }
    Ok(WinFspInterruptedStageRecovery {
        recovered,
        failures,
    })
}

/// Only stages whose final writer closed and whose bytes were synced are
/// eligible for upload/recovery.
#[tauri::command]
pub fn list_winfsp_pending_writes(app: tauri::AppHandle) -> Result<Vec<WinFspStagedWrite>, String> {
    Ok(list_winfsp_staged_writes_from_app(&app)?
        .into_iter()
        .filter(|record| record.ready_to_upload)
        .collect())
}

#[tauri::command]
pub fn complete_winfsp_staged_write(app: tauri::AppHandle, stage_id: String) -> Result<(), String> {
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

#[tauri::command]
pub fn list_winfsp_pending_operations(
    app: tauri::AppHandle,
) -> Result<Vec<WinFspPendingOperation>, String> {
    let root = application_staging_root(&app)?;
    let mut pending = Vec::new();
    for entry in std::fs::read_dir(&root)
        .map_err(|error| format!("Could not inspect T: operation journal: {error}"))?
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
        let operation: WinFspPendingOperation =
            match serde_json::from_slice::<WinFspPendingOperation>(&bytes) {
                Ok(operation) if valid_stage_id(&operation.operation_id) => operation,
                _ => continue,
            };
        if !matches!(operation.operation.as_str(), "rename" | "delete" | "mkdir") {
            continue;
        }
        if normalize_catalog_path(&operation.relative_path).is_err() {
            continue;
        }
        if let Some(new_path) = operation.new_path.as_deref() {
            if normalize_catalog_path(new_path).is_err() {
                continue;
            }
        }
        pending.push(operation);
    }
    pending.sort_by(|left, right| left.updated_at.cmp(&right.updated_at));
    Ok(pending)
}

#[tauri::command]
pub fn complete_winfsp_pending_operation(
    app: tauri::AppHandle,
    operation_id: String,
) -> Result<(), String> {
    if !valid_stage_id(&operation_id) {
        return Err("Invalid T: operation identifier".to_string());
    }
    let root = application_staging_root(&app)?;
    let operation_path = root.join(format!("op-{operation_id}.json"));
    let operation: WinFspPendingOperation = match std::fs::read(&operation_path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|error| format!("Could not read T: pending operation: {error}"))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("Could not read T: pending operation: {error}")),
    };

    if operation.operation == "rename" {
        if let (Some(stage_id), Some(new_path)) =
            (operation.stage_id.as_deref(), operation.new_path.as_deref())
        {
            if !valid_stage_id(stage_id) {
                return Err("Invalid T: staged-write identifier in rename operation".to_string());
            }
            normalize_catalog_path(new_path)
                .map_err(|error| format!("Invalid T: rename destination: {error}"))?;
            let stage_record_path = root.join(format!("{stage_id}.json"));
            if let Ok(bytes) = std::fs::read(&stage_record_path) {
                let mut record: WinFspStagedWrite = serde_json::from_slice(&bytes)
                    .map_err(|error| format!("Could not read renamed T: stage: {error}"))?;
                record.relative_path = new_path.to_string();
                record.updated_at = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let temp = root.join(format!("{stage_id}.json.tmp"));
                let encoded = serde_json::to_vec(&record)
                    .map_err(|error| format!("Could not encode renamed T: stage: {error}"))?;
                std::fs::write(&temp, encoded)
                    .map_err(|error| format!("Could not persist renamed T: stage: {error}"))?;
                std::fs::rename(&temp, &stage_record_path)
                    .map_err(|error| format!("Could not finalize renamed T: stage: {error}"))?;
            }
        }
    } else if operation.operation == "delete" {
        if let Some(stage_id) = operation.stage_id.as_deref() {
            if !valid_stage_id(stage_id) {
                return Err("Invalid T: staged-write identifier in delete operation".to_string());
            }
            for staged_path in [
                root.join(format!("{stage_id}.stage")),
                root.join(format!("{stage_id}.json")),
            ] {
                match std::fs::remove_file(&staged_path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(format!("Could not finalize deleted T: stage: {error}"))
                    }
                }
            }
            let _ = app.emit("winfsp-writeback-complete", stage_id);
        }
    } else if operation.operation != "mkdir" {
        return Err("Unsupported T: operation type".to_string());
    }

    match std::fs::remove_file(&operation_path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("Could not clear T: operation journal: {error}")),
    }
    let _ = app.emit("winfsp-operation-complete", &operation);
    Ok(())
}

fn is_remote_catalog_entry(
    staged_remote: Option<bool>,
    pending_local_overlay: bool,
) -> bool {
    staged_remote.unwrap_or(!pending_local_overlay)
}

#[cfg(target_os = "windows")]
mod windows_host {
    use super::{
        is_remote_catalog_entry, valid_stage_id, WinFspPendingOperation, WinFspRequest,
        WinFspStagedWrite, REQUEST_TIMEOUT,
    };
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
    use serde_json::Value;
    use std::collections::{HashMap, HashSet};
    use std::ffi::OsStr;
    use std::fs::{self, File, OpenOptions};
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{mpsc, Arc, Mutex};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tauri::{AppHandle, Emitter};
    use windows::core::PCWSTR;
    use windows::Win32::Foundation::{
        STATUS_ACCESS_DENIED, STATUS_NOT_A_DIRECTORY, STATUS_OBJECT_NAME_NOT_FOUND,
    };
    use windows::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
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
    const READ_CHUNK_BYTES: usize = 512 * 1024;
    const WRITE_ACCESS_MASK: u32 =
        0x0000_0002 | 0x0000_0004 | 0x0000_0100 | 0x4000_0000 | 0x1000_0000;
    static NEXT_STAGE_ID: AtomicU64 = AtomicU64::new(1);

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
                operation_id: None,
                local_path: staged.map(|value| value.local_path.clone()),
                size: staged.map(|value| value.size),
                updated_at: staged.map(|value| value.updated_at),
                was_remote: staged.map(|value| value.was_remote).unwrap_or(false),
                ready_to_upload: staged.map(|value| value.ready_to_upload),
                new_path: new_path.map(str::to_string),
                replace_if_exists,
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
        ) -> winfsp::Result<Value> {
            self.request_payload(
                "rename",
                old_path,
                None,
                None,
                Some(new_path),
                replace_if_exists,
                None,
            )
        }

        pub fn notify_pending_operation(&self, operation: &WinFspPendingOperation) {
            let request = WinFspRequest {
                request_id: 0,
                operation: operation.operation.clone(),
                path: operation.relative_path.clone(),
                offset: None,
                length: None,
                stage_id: operation.stage_id.clone(),
                operation_id: Some(operation.operation_id.clone()),
                local_path: None,
                size: None,
                updated_at: None,
                was_remote: operation.stage_was_remote,
                ready_to_upload: None,
                new_path: operation.new_path.clone(),
                replace_if_exists: operation.replace_if_exists,
            };
            let _ = self.app.emit("winfsp-request", &request);
        }

        pub fn stage(&self, staged: &WinFspStagedWrite) -> winfsp::Result<Value> {
            self.request_payload(
                "stage",
                &staged.relative_path,
                None,
                None,
                None,
                false,
                Some(staged),
            )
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
        // Preserve whether an unstaged handle refers to an existing remote
        // catalog item. WinFsp often opens rename/delete handles without write
        // access, so such handles have no local stage sidecar.
        was_remote: bool,
        is_directory: bool,
        write_handle: bool,
        delete_pending: AtomicBool,
        renamed_path: Mutex<Option<String>>,
    }

    pub struct TeleDriveFileSystem {
        broker: Arc<RequestBroker>,
        staging_root: PathBuf,
        // Multiple Windows handles can write the same file at once. Do not
        // publish a stage as uploadable until the final writer is cleaned up.
        active_writer_handles: Mutex<HashMap<String, usize>>,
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
        ) -> winfsp::Result<StagedFile> {
            let mut record = staged.record.clone();
            record.relative_path = new_relative_path.to_string();
            record.updated_at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            self.persist_stage_record(&record)?;
            Ok(StagedFile { record })
        }

        fn staged_children(
            &self,
            parent_relative_path: &str,
        ) -> winfsp::Result<Vec<(String, u64)>> {
            let parent = parent_relative_path
                .replace('\\', "/")
                .trim_matches('/')
                .to_ascii_lowercase();
            let mut children = Vec::new();
            let mut pending_delete_paths = HashSet::new();
            for entry in fs::read_dir(&self.staging_root)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?
            {
                let entry = entry.map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
                let path = entry.path();
                if path
                    .file_name()
                    .and_then(|value| value.to_str())
                    .map(|name| name.starts_with("op-"))
                    != Some(true)
                {
                    continue;
                }
                let bytes = match fs::read(&path) {
                    Ok(bytes) => bytes,
                    Err(_) => continue,
                };
                if let Ok(operation) = serde_json::from_slice::<WinFspPendingOperation>(&bytes) {
                    if operation.operation == "delete" {
                        pending_delete_paths.insert(
                            operation
                                .relative_path
                                .replace('\\', "/")
                                .trim_matches('/')
                                .to_ascii_lowercase(),
                        );
                    }
                }
            }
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
                let record: WinFspStagedWrite =
                    match serde_json::from_slice::<WinFspStagedWrite>(&bytes) {
                        Ok(record) if valid_stage_id(&record.stage_id) => record,
                        _ => continue,
                    };
                let relative = record.relative_path.replace('\\', "/");
                let relative_key = relative.trim_matches('/').to_ascii_lowercase();
                if pending_delete_paths.iter().any(|deleted| {
                    relative_key == *deleted || relative_key.starts_with(&format!("{deleted}/"))
                }) {
                    continue;
                }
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
            format!(
                "stage-{epoch}-{}",
                NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed)
            )
        }

        fn stage_record_path(&self, stage_id: &str) -> PathBuf {
            self.staging_root.join(format!("{stage_id}.json"))
        }

        fn stage_data_path(&self, stage_id: &str) -> PathBuf {
            self.staging_root.join(format!("{stage_id}.stage"))
        }

        fn operation_record_path(&self, operation_id: &str) -> PathBuf {
            self.staging_root.join(format!("op-{operation_id}.json"))
        }

        fn persist_pending_operation(
            &self,
            operation: &str,
            relative_path: &str,
            new_path: Option<&str>,
            replace_if_exists: bool,
            stage_id: Option<String>,
            stage_was_remote: bool,
        ) -> winfsp::Result<WinFspPendingOperation> {
            if !matches!(operation, "rename" | "delete" | "mkdir") {
                return Err(FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32));
            }
            super::normalize_catalog_path(relative_path)
                .map_err(|_| FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32))?;
            if let Some(new_path) = new_path {
                super::normalize_catalog_path(new_path)
                    .map_err(|_| FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32))?;
            }
            if let Some(stage_id) = stage_id.as_deref() {
                if !valid_stage_id(stage_id) {
                    return Err(FspError::NTSTATUS(STATUS_ACCESS_DENIED_I32));
                }
            }
            let epoch = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis();
            let operation_id = format!(
                "op-{epoch}-{}",
                NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed)
            );
            let record = WinFspPendingOperation {
                operation_id: operation_id.clone(),
                operation: operation.to_string(),
                relative_path: relative_path.to_string(),
                new_path: new_path.map(str::to_string),
                replace_if_exists,
                stage_id,
                stage_was_remote,
                updated_at: epoch as u64,
            };
            let target = self.operation_record_path(&operation_id);
            let temp = self
                .staging_root
                .join(format!("op-{operation_id}.json.tmp"));
            let bytes = serde_json::to_vec(&record)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            Self::write_synced_atomic(&temp, &target, &bytes)?;
            Ok(record)
        }

        fn write_synced_atomic(
            temporary: &Path,
            target: &Path,
            bytes: &[u8],
        ) -> winfsp::Result<()> {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(temporary)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            file.write_all(bytes)
                .and_then(|_| file.sync_all())
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            drop(file);
            fs::rename(temporary, target).map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            Ok(())
        }

        fn persist_stage_record(&self, record: &WinFspStagedWrite) -> winfsp::Result<()> {
            let target = self.stage_record_path(&record.stage_id);
            let temp = self
                .staging_root
                .join(format!("{}.json.tmp", record.stage_id));
            let bytes =
                serde_json::to_vec(record).map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
            Self::write_synced_atomic(&temp, &target, &bytes)
        }

        fn create_stage(
            &self,
            relative_path: &str,
            was_remote: bool,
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
                was_remote,
                ready_to_upload: false,
            };
            if let Err(error) = self.persist_stage_record(&record) {
                let _ = fs::remove_file(&staged_path);
                let _ = fs::remove_file(
                    self.staging_root
                        .join(format!("{}.json.tmp", record.stage_id)),
                );
                return Err(error);
            }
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
                let record: WinFspStagedWrite =
                    match serde_json::from_slice::<WinFspStagedWrite>(&bytes) {
                        Ok(record) => record,
                        Err(_) => continue,
                    };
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
                            size: fs::metadata(&staged_path)
                                .map(|m| m.len())
                                .unwrap_or(record.size),
                            ..record
                        },
                    });
                }
            }
            Ok(found)
        }

        fn stage_existing(&self, relative_path: &str, size: u64) -> winfsp::Result<StagedFile> {
            // Stage remote bytes privately first. Do not publish a JSON sidecar
            // until the full file has been downloaded and durably flushed, or
            // a retry after a network interruption could mistake a partial
            // local copy for a complete writable file.
            let stage_id = Self::make_stage_id();
            let staged_path = self.stage_data_path(&stage_id);
            let result = (|| {
                let mut output = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(&staged_path)
                    .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;

                let mut offset = 0u64;
                while offset < size {
                    let length = (size - offset).min(READ_CHUNK_BYTES as u64) as u32;
                    let response =
                        self.broker
                            .request("read", relative_path, Some(offset), Some(length))?;
                    let encoded = response
                        .get("dataBase64")
                        .and_then(Value::as_str)
                        .ok_or_else(|| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
                    let bytes = BASE64
                        .decode(encoded)
                        .map_err(|_| FspError::NTSTATUS(0xC000003Eu32 as i32))?;
                    if bytes.is_empty() || bytes.len() != length as usize {
                        return Err(FspError::NTSTATUS(0xC00000E5u32 as i32));
                    }
                    output
                        .write_all(&bytes)
                        .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;
                    offset += bytes.len() as u64;
                }

                output
                    .set_len(size)
                    .and_then(|_| output.sync_all())
                    .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?;

                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let record = WinFspStagedWrite {
                    stage_id: stage_id.clone(),
                    relative_path: relative_path.to_string(),
                    local_path: staged_path.to_string_lossy().into_owned(),
                    size,
                    updated_at: now,
                    was_remote: true,
                    ready_to_upload: false,
                };
                self.persist_stage_record(&record)?;
                Ok(StagedFile { record })
            })();

            if result.is_err() {
                // A failed copy has no committed sidecar and is not resumable.
                // Delete its incomplete bytes; the remote original is untouched.
                let _ = fs::remove_file(&staged_path);
                let _ = fs::remove_file(self.stage_record_path(&stage_id));
                let _ = fs::remove_file(self.staging_root.join(format!("{stage_id}.json.tmp")));
            }
            result
        }

        fn current_path(&self, context: &RemoteHandle) -> String {
            context
                .renamed_path
                .lock()
                .ok()
                .and_then(|path| path.clone())
                .unwrap_or_else(|| context.path.clone())
        }

        fn refresh_stage_record(
            &self,
            staged: &StagedFile,
            ready_to_upload: Option<bool>,
        ) -> winfsp::Result<WinFspStagedWrite> {
            let mut base = fs::read(self.stage_record_path(&staged.record.stage_id))
                .ok()
                .and_then(|bytes| serde_json::from_slice::<WinFspStagedWrite>(&bytes).ok())
                .unwrap_or_else(|| staged.record.clone());
            let size = fs::metadata(&staged.record.local_path)
                .map_err(|_| FspError::NTSTATUS(0xC00000E5u32 as i32))?
                .len();
            base.local_path = staged.record.local_path.clone();
            base.size = size;
            base.updated_at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            if let Some(ready) = ready_to_upload {
                base.ready_to_upload = ready;
            }
            self.persist_stage_record(&base)?;
            Ok(base)
        }

        fn begin_write_handle(&self, staged: &StagedFile) -> winfsp::Result<StagedFile> {
            // Persist the non-uploadable state before Windows can modify bytes.
            let updated = self.refresh_stage_record(staged, Some(false))?;
            self.broker.stage(&updated)?;
            let mut active = self
                .active_writer_handles
                .lock()
                .map_err(|_| FspError::NTSTATUS(0xC0000184u32 as i32))?;
            *active.entry(updated.stage_id.clone()).or_insert(0) += 1;
            Ok(StagedFile { record: updated })
        }

        fn release_write_handle(&self, stage_id: &str) -> bool {
            let Ok(mut active) = self.active_writer_handles.lock() else {
                return false;
            };
            match active.get_mut(stage_id) {
                Some(count) if *count > 1 => {
                    *count -= 1;
                    false
                }
                Some(_) => {
                    active.remove(stage_id);
                    true
                }
                None => false,
            }
        }

        fn read_staged(staged: &StagedFile, buffer: &mut [u8], offset: u64) -> winfsp::Result<u32> {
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
            let (remote_info, was_remote) = match &existing_stage {
                Some(stage) => (
                    Self::staged_file_info(Path::new(&stage.record.local_path))?,
                    is_remote_catalog_entry(Some(stage.record.was_remote), false),
                ),
                None => {
                    let stat = self.request("stat", &path)?;
                    let pending_local_overlay =
                        stat.get("pending").and_then(Value::as_bool) == Some(true)
                            || stat.get("staged").and_then(Value::as_bool) == Some(true);
                    (
                        Self::file_info_from_value(&stat)?,
                        is_remote_catalog_entry(None, pending_local_overlay),
                    )
                }
            };
            let is_directory = remote_info.file_attributes & FILE_ATTRIBUTE_DIRECTORY != 0;
            let writable = granted_access & WRITE_ACCESS_MASK != 0;
            let staged = if !is_directory && writable {
                let candidate = match existing_stage {
                    Some(stage) => stage,
                    None => self.stage_existing(&path, remote_info.file_size)?,
                };
                Some(self.begin_write_handle(&candidate)?)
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
                was_remote,
                is_directory,
                write_handle: !is_directory && writable,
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
                // Persist the directory operation locally before acknowledging
                // the Windows create. The WebView commits it to the Telegram
                // catalog when online and replays the journal after restart.
                let operation =
                    self.persist_pending_operation("mkdir", &path, None, false, None, false)?;
                self.broker.notify_pending_operation(&operation);
                *file_info.as_mut() = FileInfo {
                    file_attributes: FILE_ATTRIBUTE_DIRECTORY,
                    ..Default::default()
                };
                return Ok(RemoteHandle {
                    path,
                    directory_buffer: DirBuffer::new(),
                    staged: None,
                    was_remote: false,
                    is_directory: true,
                    write_handle: false,
                    delete_pending: AtomicBool::new(false),
                    renamed_path: Mutex::new(None),
                });
            }

            let staged = self.create_stage(&path, false)?;
            let staged = self.begin_write_handle(&staged)?;
            *file_info.as_mut() = Self::staged_file_info(Path::new(&staged.record.local_path))?;
            Ok(RemoteHandle {
                path,
                directory_buffer: DirBuffer::new(),
                staged: Some(staged),
                was_remote: false,
                is_directory: false,
                write_handle: true,
                delete_pending: AtomicBool::new(false),
                renamed_path: Mutex::new(None),
            })
        }

        fn close(&self, _context: Self::FileContext) {
            // WinFsp cleanup is the point at which the file object has no more
            // handles. The durable local stage remains until cloud/index commit.
        }

        fn cleanup(&self, context: &Self::FileContext, _file_name: Option<&U16CStr>, _flags: u32) {
            if context.delete_pending.swap(false, Ordering::AcqRel) {
                if context.write_handle {
                    if let Some(staged) = &context.staged {
                        let _ = self.release_write_handle(&staged.record.stage_id);
                    }
                }
                let mut delete_path = self.current_path(context);
                let mut stage_id = None;
                let mut stage_was_remote = context.was_remote;
                if let Some(staged) = &context.staged {
                    if let Ok(bytes) = fs::read(self.stage_record_path(&staged.record.stage_id)) {
                        if let Ok(record) = serde_json::from_slice::<WinFspStagedWrite>(&bytes) {
                            delete_path = record.relative_path;
                            stage_was_remote = record.was_remote;
                        }
                    }
                    // Always journal staged deletes, including files not yet
                    // uploaded. The WebView can cancel pending jobs or defer a
                    // delete until an in-flight upload has committed.
                    stage_id = Some(staged.record.stage_id.clone());
                }
                // Write the delete intent durably before notifying the WebView.
                // If the process/network disappears, the intent is replayed on
                // the next T: mount; staged bytes are retained until Trash commits.
                if let Ok(operation) = self.persist_pending_operation(
                    "delete",
                    &delete_path,
                    None,
                    false,
                    stage_id,
                    stage_was_remote,
                ) {
                    self.broker.notify_pending_operation(&operation);
                }
                return;
            }

            let Some(staged) = &context.staged else {
                return;
            };
            if !context.write_handle || !self.release_write_handle(&staged.record.stage_id) {
                return;
            }

            // Only the final writer can publish the stage. A crash while any
            // writer remains open leaves readyToUpload=false on disk, so startup
            // recovery keeps the bytes local and never uploads a partial file.
            let synced = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&staged.record.local_path)
                .and_then(|file| file.sync_all());
            if synced.is_err() {
                return;
            }
            if let Ok(updated) = self.refresh_stage_record(staged, Some(true)) {
                let _ = self.broker.stage(&updated);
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
            let response = self.broker.request(
                "read",
                &self.current_path(context),
                Some(offset),
                Some(max_len as u32),
            )?;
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
            let write_offset = if write_to_eof { current_size } else { offset };
            let write_len = if constrained_io {
                current_size
                    .saturating_sub(write_offset)
                    .min(buffer.len() as u64) as usize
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
            let updated = self.refresh_stage_record(staged, None)?;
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
            let staged = context.staged.as_ref();
            let stage_id = staged.map(|value| value.record.stage_id.clone());
            let stage_was_remote = staged
                .map(|value| value.record.was_remote)
                .unwrap_or(context.was_remote);
            let operation = self.persist_pending_operation(
                "rename",
                &old_path,
                Some(&new_path),
                replace_if_exists,
                stage_id,
                stage_was_remote,
            )?;
            if let Some(staged) = staged {
                // Move the durable stage immediately so T: enumeration sees
                // the new path even while the cloud catalog operation retries.
                let _ = self.update_staged_path(staged, &new_path)?;
            }
            self.broker.notify_pending_operation(&operation);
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

                let mut listed: Vec<(String, bool, u64)> = [
                    (".".to_string(), true, 0u64),
                    ("..".to_string(), true, 0u64),
                ]
                .into_iter()
                .chain(entries.iter().filter_map(|entry| {
                    Some((
                        entry.get("name")?.as_str()?.to_string(),
                        entry.get("isDirectory")?.as_bool()?,
                        entry.get("size").and_then(Value::as_u64).unwrap_or(0),
                    ))
                }))
                .collect();
                let mut names: std::collections::HashSet<String> = listed
                    .iter()
                    .map(|(name, _, _)| name.to_ascii_lowercase())
                    .collect();
                for (name, size) in self.staged_children(&current_path)? {
                    if names.insert(name.to_ascii_lowercase()) {
                        listed.push((name, false, size));
                    }
                }

                for (name, is_directory, size) in listed.into_iter() {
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
            // T: is a file-level write-back volume. Every dirty byte first lands
            // in this local staging directory, so report the capacity that the
            // current Windows user can actually allocate rather than inventing
            // a 1 TiB local free-space figure from Telegram's cloud quota.
            use std::os::windows::ffi::OsStrExt;
            let wide_path: Vec<u16> = self
                .staging_root
                .as_os_str()
                .encode_wide()
                .chain(std::iter::once(0))
                .collect();
            let mut available_to_caller = 0u64;
            let mut total_bytes = 0u64;
            let space = unsafe {
                GetDiskFreeSpaceExW(
                    PCWSTR(wide_path.as_ptr()),
                    Some(&mut available_to_caller as *mut u64),
                    Some(&mut total_bytes as *mut u64),
                    None,
                )
            };
            if space.is_ok() {
                volume_info.total_size = total_bytes;
                volume_info.free_size = available_to_caller;
            } else {
                // Conservative fallback: never advertise writable free space if
                // the OS could not verify the backing staging volume.
                volume_info.total_size = 0;
                volume_info.free_size = 0;
            }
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
                active_writer_handles: Mutex::new(HashMap::new()),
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
    use super::{
        migrate_staging_files, normalize_catalog_path, recover_interrupted_stage_at_root,
        is_remote_catalog_entry, valid_stage_id, WinFspStagedWrite,
    };
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TestStagingRoots {
        old: std::path::PathBuf,
        new: std::path::PathBuf,
    }

    impl TestStagingRoots {
        fn new() -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let base = std::env::temp_dir().join(format!(
                "teledrive-winfsp-migration-{}-{nonce}",
                std::process::id()
            ));
            let old = base.join("old");
            let new = base.join("new");
            std::fs::create_dir_all(&old).unwrap();
            std::fs::create_dir_all(&new).unwrap();
            Self { old, new }
        }
    }

    impl Drop for TestStagingRoots {
        fn drop(&mut self) {
            if let Some(parent) = self.old.parent() {
                let _ = std::fs::remove_dir_all(parent);
            }
        }
    }

    #[test]
    fn migrates_staged_bytes_and_rewrites_sidecar_to_new_location() {
        let roots = TestStagingRoots::new();
        let stage_id = "stage-migration-123";
        let bytes = b"durable pending write-back bytes";
        std::fs::write(roots.old.join(format!("{stage_id}.stage")), bytes).unwrap();
        let record = WinFspStagedWrite {
            stage_id: stage_id.to_string(),
            relative_path: "Projects/TraceVeil/config.json".to_string(),
            local_path: roots
                .old
                .join(format!("{stage_id}.stage"))
                .to_string_lossy()
                .into_owned(),
            size: bytes.len() as u64,
            updated_at: 123,
            was_remote: true,
            ready_to_upload: true,
        };
        std::fs::write(
            roots.old.join(format!("{stage_id}.json")),
            serde_json::to_vec(&record).unwrap(),
        )
        .unwrap();

        migrate_staging_files(&roots.old, &roots.new).unwrap();

        let migrated_bytes = std::fs::read(roots.new.join(format!("{stage_id}.stage"))).unwrap();
        assert_eq!(migrated_bytes.as_slice(), bytes);
        let migrated: WinFspStagedWrite = serde_json::from_slice(
            &std::fs::read(roots.new.join(format!("{stage_id}.json"))).unwrap(),
        )
        .unwrap();
        let expected_local_path = roots
            .new
            .join(format!("{stage_id}.stage"))
            .to_string_lossy()
            .into_owned();
        assert_eq!(migrated.local_path, expected_local_path);
        // The old folder remains intact until the new location is activated.
        let original_bytes = std::fs::read(roots.old.join(format!("{stage_id}.stage"))).unwrap();
        assert_eq!(original_bytes.as_slice(), bytes);
    }

    #[test]
    fn refuses_conflicting_stage_data_without_touching_the_previous_copy() {
        let roots = TestStagingRoots::new();
        let stage_id = "stage-collision-456";
        let original = b"original staged bytes";
        std::fs::write(roots.old.join(format!("{stage_id}.stage")), original).unwrap();
        std::fs::write(
            roots.new.join(format!("{stage_id}.stage")),
            b"different bytes",
        )
        .unwrap();

        assert!(migrate_staging_files(&roots.old, &roots.new).is_err());
        let original_bytes = std::fs::read(roots.old.join(format!("{stage_id}.stage"))).unwrap();
        assert_eq!(original_bytes.as_slice(), original);
    }

    #[test]
    fn interrupted_stage_is_synced_and_promoted_to_uploadable() {
        let roots = TestStagingRoots::new();
        let stage_id = "stage-interrupted-123";
        let bytes = b"durable local write-back bytes";
        let staged_path = roots.new.join(format!("{stage_id}.stage"));
        let sidecar_path = roots.new.join(format!("{stage_id}.json"));
        std::fs::write(&staged_path, bytes).unwrap();
        let mut record = WinFspStagedWrite {
            stage_id: stage_id.to_string(),
            relative_path: "Projects/TraceVeil/config.json".to_string(),
            local_path: staged_path.to_string_lossy().into_owned(),
            size: bytes.len() as u64,
            updated_at: 123,
            was_remote: true,
            ready_to_upload: false,
        };
        std::fs::write(&sidecar_path, serde_json::to_vec(&record).unwrap()).unwrap();

        recover_interrupted_stage_at_root(&roots.new, &mut record).unwrap();

        assert!(record.ready_to_upload);
        let persisted: WinFspStagedWrite =
            serde_json::from_slice(&std::fs::read(sidecar_path).unwrap()).unwrap();
        assert!(persisted.ready_to_upload);
        assert_eq!(std::fs::read(staged_path).unwrap(), bytes);
    }

    #[test]
    fn missing_interrupted_stage_is_not_promoted() {
        let roots = TestStagingRoots::new();
        let mut record = WinFspStagedWrite {
            stage_id: "stage-missing-123".to_string(),
            relative_path: "Projects/TraceVeil/missing.json".to_string(),
            local_path: roots
                .new
                .join("stage-missing-123.stage")
                .to_string_lossy()
                .into_owned(),
            size: 10,
            updated_at: 123,
            was_remote: false,
            ready_to_upload: false,
        };

        assert!(recover_interrupted_stage_at_root(&roots.new, &mut record).is_err());
        assert!(!record.ready_to_upload);
    }

    #[test]
    fn legacy_stage_sidecars_default_to_uploadable() {
        let record: WinFspStagedWrite = serde_json::from_value(serde_json::json!({
            "stageId": "stage-legacy-1",
            "relativePath": "Projects/TraceVeil/config.json",
            "localPath": "C:/TeleDrive/stage-legacy-1.stage",
            "size": 12,
            "updatedAt": 123,
            "wasRemote": true
        }))
        .unwrap();
        assert!(record.ready_to_upload);
    }

    #[test]
    fn unfinished_stage_sidecars_remain_not_uploadable_after_round_trip() {
        let record = WinFspStagedWrite {
            stage_id: "stage-open-1".to_string(),
            relative_path: "Projects/TraceVeil/config.json".to_string(),
            local_path: "C:/TeleDrive/stage-open-1.stage".to_string(),
            size: 12,
            updated_at: 123,
            was_remote: true,
            ready_to_upload: false,
        };
        let value = serde_json::to_value(&record).unwrap();
        assert_eq!(
            value
                .get("readyToUpload")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
        let restored: WinFspStagedWrite = serde_json::from_value(value).unwrap();
        assert!(!restored.ready_to_upload);
    }

    #[test]
    fn normalizes_separators_and_dot_components() {
        assert_eq!(
            normalize_catalog_path(r"Projects\./P101\src").unwrap(),
            "Projects/P101/src"
        );
    }

    #[test]
    fn remote_origin_survives_open_without_a_write_stage() {
        assert!(is_remote_catalog_entry(None, false));
        assert!(!is_remote_catalog_entry(None, true));
    }

    #[test]
    fn stage_origin_overrides_the_unstaged_catalog_default() {
        assert!(is_remote_catalog_entry(Some(true), false));
        assert!(!is_remote_catalog_entry(Some(false), false));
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
