# TeleDrive Bidirectional WinFsp Drive (T:)

## Current status

The PR branch implements a **read/write, file-level Windows drive** backed by the active TeleDrive Telegram catalog.

- T: reads catalogued remote files on demand.
- New files and directories are staged locally and journaled before the Windows operation is acknowledged.
- Writes to existing remote files first create a complete local copy. The stage is published only after every remote range has been read, the expected byte count is verified, and the local file is flushed.
- Writes are uploaded through TeleDrive's existing upload manager and shared Telegram transfer scheduler.
- A staged file is not removed until its Telegram upload and catalog/index commit succeed.
- Rename, delete and directory-create operations are recorded in a durable native journal and replayed after recovery.
- Startup auto-mount is enabled by default on supported Windows installations. It can be disabled in Settings → Storage. An explicit unmount suppresses auto-remount for the rest of the current app session.

This is a candidate implementation. CI compilation/tests and real Windows acceptance are separate requirements; a green build is not proof that every filesystem workload works on every PC.

## Windows prerequisite

The TeleDrive NSIS installer does **not** bundle the WinFsp driver. Install the WinFsp 2.2 x64 runtime separately:

- Official WinFsp 2.2 release: https://github.com/winfsp/winfsp/releases/tag/v2.2
- The verified MSI used by CI: `winfsp-2.2.26323.msi`
- CI verifies MSI SHA-256: `36CE01F9EEDBBE6842B7FB4BEDC79D7D4F71983E8ACEB6877B46A07B331C7E19`

After WinFsp installation, restart TeleDrive. Settings → Storage reports the driver status and offers the auto-mount preference and manual mount/unmount controls.

## Filesystem and write-back model

T: is a **file-level remote filesystem with a local write-back staging area**, not a block device.

### Reads

- The frontend maps the loaded catalog into a case-insensitive path index.
- File reads use the authenticated Telegram client and existing segment downloader.
- Read requests are bounded to 512 KiB per range; large files are not downloaded completely for a small random read.
- Multi-segment files and TDE1-encrypted files use the existing segment resolver and random-access decryption path.
- A previously loaded catalog snapshot remains browseable while a later remote refresh is incomplete. Actual remote content reads still require a working Telegram connection unless the file is already staged locally.

### Writes and creates

- Creating a file writes to a local `.stage` file and persists its JSON sidecar in the application's local staging directory.
- Opening an existing remote file for write first downloads the complete original into a private stage. The stage record is committed only after byte-count validation and `sync_all`; an interrupted/partial download is discarded and never presented as a valid writable copy.
- Windows flush/cleanup updates the durable sidecar. Upload begins after the file handles close, so Explorer is not uploading a file while an application is still writing it.
- New directories, renames and deletes are persisted as operation-journal records before the native callback acknowledges the operation.
- If Telegram/index operations fail, the local stage or journal remains. The frontend retries pending metadata operations with capped exponential backoff and replays them after app startup/mount.
- The stage is removed only after its upload and catalog transaction succeed. A newer local revision supersedes the old revision after the in-flight upload is reconciled.

### Scheduler and network recovery

Device Backup, ordinary native-path uploads and T: write-back retain their own job/manifest state, but they use the same low-level Telegram uploader and adaptive transfer-permit scheduler. T: write-back and interactive uploads have foreground priority; Device Backup yields to them. Part checkpoints are retained across transient errors and path-based manual upload jobs are saved in a native disk-backed queue between restarts.

Telegram FloodWait responses are server-enforced cooldowns; the application must honor them. Adaptive concurrency and persistent checkpoints reduce unnecessary rework but cannot bypass Telegram limits or guarantee a fixed transfer speed.

## Durability boundary and disk requirements

- T: stages bytes on the local Windows volume under TeleDrive's application data directory. Writes therefore require sufficient local free disk space, even when Telegram cloud storage has unlimited quota.
- The Windows capacity reported by T: reflects the local staging volume's actual free space, not Telegram's cloud quota.
- The application uses sidecars and an operation journal to recover from app/network interruptions. A successful local write is staged first; remote visibility in other TeleDrive clients follows after upload and index commit.
- On the next app start, T: recovery syncs any write sidecars left open by the previous process, promotes them to the resumable upload queue, and replays rename/delete/mkdir operations. This recovery runs even when automatic T: mounting is disabled; mounting only controls whether Explorer sees the drive.
- Recovery is per-stage: one unreadable or locked local stage is retained and reported without blocking unrelated project write-backs.
- Keep active WSL2 `ext4.vhdx` files on a local filesystem. T: is **not** a block device and is not suitable for booting WSL or hosting a live virtual disk.
- The implementation does not claim full POSIX filesystem semantics or transactional guarantees for every application workload. Test applications against the real Windows mount before placing critical workloads on it.

## Existing TeleDrive components reused

- `src/lib/telegram/client.ts`: authenticated GramJS client lifecycle.
- `src/lib/telegram/downloader.ts` and `src/lib/telegram/uploader.ts`: range reads, multipart upload, checkpoints and retries.
- `src/lib/telegram/networkTuning.ts`: fair interactive/background request scheduling and adaptive transfer concurrency.
- `src/lib/storage/indexQueue.ts`: serialized, resumable catalog transactions.
- `src/lib/upload/uploadManager.ts`: standard and T: path-based upload queue, retry and native queue persistence.
- `src/lib/winfspBridge.ts`: catalog overlays, staged-write queueing and operation replay.
- `src-tauri/src/winfsp_drive.rs`: Windows WinFsp host, local stage files, path validation and native operation journal.
- `src/components/settings/StorageSection.tsx`: auto-mount preference and manual mount/unmount controls.

The adapter uses the existing Telegram storage channel and catalog format. It does not create a second cloud storage format.

## Verification status

CI should verify:
- Rust formatting and Windows native backend compilation/tests.
- Frontend typecheck, build and Vitest suite.
- Windows installer packaging.
- Shared uploader retry classification and T: queue priorities.

CI does **not** provide a live Explorer/Telegram acceptance test. Before declaring the feature production-ready, run the real-machine checks below on a Windows x64 installation with WinFsp 2.2 and a populated TeleDrive account.

## Real-machine acceptance checklist

Use a disposable test folder and non-sensitive files.

1. Install WinFsp 2.2 x64 and the TeleDrive installer.
2. Sign in and wait for a usable catalog snapshot.
3. Confirm T: auto-mounts, or use Settings → Storage → Mount T:.
4. In Explorer, browse existing folders and open representative small, large, multi-segment and (when available) TDE1-encrypted files.
5. Create a directory and a new file on T:. Edit the new file, close all handles, and confirm it appears in My Drive after upload/index commit.
6. Open an existing remote file for writing, change a few bytes, close it, then confirm the updated remote version can be downloaded and matches the local SHA-256.
7. Rename a remote file and a directory. Confirm T: shows the new path immediately and My Drive converges after the catalog transaction.
8. Delete a disposable test file/directory. Confirm it is moved to TeleDrive Trash, not irreversibly deleted.
9. With only test data, interrupt connectivity during a staged write. Confirm T: retains the local staged file, reconnects, retries and commits it without duplicating the final file.
10. Exit/reopen TeleDrive with pending staged writes and verify the operation journal is replayed and auto-mount recovers the work.
11. Explicitly unmount T: and confirm it stays unmounted for the rest of the current app session.
12. Optional WSL visibility check after Windows mount succeeds: `ls -la /mnt/t`. Do not put `ext4.vhdx` on T:.

Keep source originals until uploaded files have been independently downloaded and verified.

## Remaining acceptance limitations

- Explorer/Windows applications may use file locking, temporary rename patterns, sparse files, extended attributes or mmap semantics that a file-level cloud drive does not fully emulate. Test target applications before using them on T:.
- Long-running offline operation, very large directories, simultaneous multi-process writes, app termination during every filesystem callback, and account/channel switching while mounted need real-machine stress tests.
- Telegram FloodWait and network outages still limit remote completion. T: local staging is intended to preserve local writes while remote commits retry; it cannot manufacture network availability.
