# TeleDrive Bidirectional WinFsp Drive (T:)

## Current implementation

TeleDrive exposes an explicitly mounted, **read/write, file-level** Windows drive at `T:`, backed by the active authenticated TeleDrive Telegram catalog.

The implementation reuses the existing application paths rather than creating a second storage protocol:

- Remote reads use the existing Telegram downloader, segment resolver, and random-access decryption path.
- New files and edits are written to a durable local staging file first.
- Closed staged files are handed to the existing upload manager.
- Uploads commit their metadata through the same serialized Telegram `IndexQueue` used by manual Drive uploads and Device Backup.
- A stage is retained until the Telegram upload and catalog commit both succeed.
- Startup recovery scans the local staging journal after the Telegram index is ready and requeues unfinished T: writes automatically.
- The Windows Mount T: action also performs an idempotent recovery pass as a safety net.

T: supports file creation, reads, writes, truncation/overwrite, rename, and delete. Rename and delete requests are acknowledged only after the shared catalog operation succeeds. Deleting a staged file that is already uploading is rejected rather than racing the upload.

## How the upload paths cooperate

TeleDrive has different job-level orchestration for Device Backup and user-initiated uploads because they have different semantics (backup manifests and source reconciliation versus interactive queue items). They do **not** open competing Telegram clients or bypass each other's rate limits.

Both use:

1. The same authenticated Telegram client lifecycle.
2. The same `uploadFileToTelegram` multipart uploader and resumable upload checkpoints.
3. The same `TelegramNetworkTuner`, which shares a bounded MTProto request budget and applies adaptive concurrency/backpressure.
4. The same serialized `IndexQueue` for catalog commits.

Device Backup is scheduled as background-priority transfer work. Manual uploads and T: write-back are foreground-priority work, so user-directed operations can progress ahead of background sync while all requests remain inside the common scheduler. FloodWait deadlines are honored; Telegram-mandated cooldowns cannot be bypassed.

## Write-back and recovery

- T: writes are staged under the application's local-data directory in `winfsp-staging`.
- Each stage has a data file and a JSON journal record containing its stable stage ID, relative path, size, update time, Telegram channel binding, materialization state, and owning process ID.
- A writable T: open reserves its stage against the upload queue and binds it to the active Telegram storage channel before the file handle is returned. Opening a stage that is already uploading is rejected; a pending retry is withdrawn until the file is closed again.
- New files and fully materialized existing files keep a process-owner marker while writable handles are open. Startup recovery never queues a stage still owned by the current process.
- Existing remote files are marked materialization-incomplete while their original bytes are being copied into local staging. If the app dies during that copy, recovery discards only the incomplete local cache; the original Telegram object remains untouched and can be fetched again.
- On process restart, fully materialized stages owned by the previous process are finalized and requeued. This also recovers files whose handle was open when the app exited.
- Stage data is flushed to disk before write-back is queued. Journal replacement writes and flushes a temporary record before an atomic Windows file replacement.
- The stage remains in local storage until the uploaded Telegram file is represented in the committed Drive catalog.
- A pending rename is journaled as old remote path + new destination + Explorer replace policy. Startup reconciles the catalog rename idempotently before requeueing the staged bytes.
- A failed local flush, metadata mutation, Telegram upload, or catalog commit retains the stage and reports that it is being kept locally for retry.
- Repeated recovery calls are single-flight and use stable queue IDs. Device Backup, manual uploads, and T: write-back share the authenticated Telegram client, adaptive request scheduler, multipart uploader, and serialized IndexQueue; foreground T: / manual uploads are prioritized over background Device Backup without bypassing Telegram FloodWaits.

Keep enough local disk space for staged edits. Opening an existing remote file for write currently materializes that file into local staging before edits are applied. Very large files can therefore take time and local space before the first write is completed.

## Windows prerequisite

The TeleDrive installer does **not** bundle the WinFsp driver. Install the WinFsp 2.2 x64 runtime before mounting T::

- Official WinFsp 2.2 release: https://github.com/winfsp/winfsp/releases/tag/v2.2
- CI verifies the MSI SHA-256: `36CE01F9EEDBBE6842B7FB4BEDC79D7D4F71983E8ACEB6877B46A07B331C7E19`

After installing WinFsp, open TeleDrive and sign in. Settings → Storage enables Mount T: only after the active Telegram catalog is ready.

## Important storage boundary

T: is a **file-level remote filesystem, not a block device**. Telegram-backed storage has network latency, rate limits, message/chunk boundaries, and commit semantics. Do not place a live WSL2 `ext4.vhdx`, database files that require synchronous random block writes, VM disks, or other block devices on T:. Keep the active Ubuntu WSL root and databases on a local filesystem. Use T: for source trees, documents, archives, exports, and cold project data.

Writes are locally staged before upload, but they are not equivalent to local-disk latency. When the network is unavailable, changes remain in local staging and are queued for later delivery.

## Real-machine acceptance checklist

Run these checks on a Windows 10/11 x64 machine with WinFsp 2.2 installed and a test Telegram storage channel:

1. Install WinFsp 2.2 x64 and the TeleDrive Windows build.
2. Sign in and wait for the initial Telegram index/bootstrap to finish.
3. In Settings → Storage, select **Mount T:**.
4. In Explorer, browse several folders and open small, large, multi-segment, and encrypted files.
5. Create a test folder and a small text file on T:. Write content, close the file, and verify it appears in My Drive.
6. Edit the test file, rename it, close it, and verify the new name/content in My Drive.
7. Delete a separate disposable test file and verify it appears in Trash after the catalog transaction completes.
8. With a disposable test file, interrupt the app or network after a write is staged. Reopen TeleDrive, wait for index readiness, and verify the staged write is automatically requeued and eventually appears in My Drive.
9. Test an upload during a Telegram cooldown and confirm the app respects the server deadline while preserving the local stage.
10. Unmount T: and confirm the Windows drive disappears.

Keep the source copies until each test file can be opened from TeleDrive after write-back. Do not use valuable project data for destructive tests.

## Performance and resilience notes

- The common Telegram scheduler bounds total in-flight RPCs and separates foreground/background transfer priority; raising concurrency without regard to Telegram FloodWaits is not a safe speed optimization.
- Small files and large multipart files use different concurrency limits.
- Multipart uploads persist checkpoints and retry transient failures.
- Device Backup scans configured roots recursively. Selecting a parent such as `Projects` includes its nested project folders; selecting one project alone will not discover sibling projects.
- Folder names visible in My Drive do not prove that every file beneath them has uploaded. Use the backup manifest and file verification/restore checks before deleting source copies.
- Telegram FloodWaits, connection loss, or local disk exhaustion can delay completion. Recovery is designed to preserve staged data and retry; it cannot promise instant delivery during an upstream outage or server-imposed cooldown.
