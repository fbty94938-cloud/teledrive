# TeleDrive WinFsp Drive (T:)

## Objective

Expose the existing TeleDrive Schema v3 catalog as a Windows file-system drive using WinFsp. Reuse the authenticated GramJS client, current catalog/index writer, existing upload/download pipelines, and optional TDE1 encryption. Do not create a second Telegram storage format or require users to paste credentials into a helper process.

## Critical storage boundary

This is a file-level remote filesystem, not a block device. Telegram-backed storage has network latency, rate limits, message/chunk boundaries, and eventual upload commit semantics. Do not place a live WSL2 `ext4.vhdx` on T: or claim that WSL can boot from the remote drive. The first useful goal is an on-demand file drive for cold data and archives. WSL can access files exposed on T:; the active WSL root remains on a local filesystem.

## Existing TeleDrive components to reuse

- `src/lib/telegram/client.ts`: active authenticated GramJS client and connection lifecycle.
- `src/lib/telegram/uploader.ts`: existing 512 KiB chunk uploads, concurrency, retry/FloodWait handling, segmenting, and optional encryption.
- `src/lib/telegram/downloader.ts`: existing chunk/segment resolution, streaming downloads, random-access chunk iteration, and encryption handling.
- `src/lib/storage/indexFormat.ts`: Schema v3 catalog serialization/parsing and `TeleFile` records.
- `src/lib/storage/indexQueue.ts`: serialized per-channel single-writer index commits.
- `src-tauri/src/lib.rs`: Tauri command registration, native file I/O helpers, backup manifests, and filesystem watching.

The adapter must call these paths via an explicit bridge; it must not directly mutate Telegram messages or write an alternate catalog.

## Proposed implementation

1. **Windows WinFsp host:** a Windows-only Rust module owns mount/unmount and implements WinFsp callbacks. Use the WinFsp 2.x Rust bindings or the official C API. Keep all non-Windows/mobile builds unaffected.
2. **Authenticated bridge:** filesystem requests are forwarded to the already-authenticated TeleDrive app process. The mount helper must not read or persist `teledrive_session.json`, Stronghold snapshots, API hashes, or vault keys.
3. **Catalog operations:** path resolution and metadata are performed against the existing Schema v3 catalog. Every mutation is serialized through `IndexQueue`.
4. **Read path:** resolve entry -> fetch requested Telegram chunk/segment(s) -> verify/decrypt -> fill caller buffer at requested offset. Do not download a whole large file for a small read.
5. **Write path:** write to a bounded staging object -> hash -> upload through the existing uploader -> commit catalog metadata through `IndexQueue` -> only then acknowledge durable flush.
6. **Cache:** bounded, configurable LRU chunk cache. Track integrity and encryption state; do not retain plaintext for encrypted files longer than required.
7. **Failure handling:** offline, session switch, FloodWait, timeouts, cancellation, stale metadata and interrupted uploads must return explicit filesystem errors. Never report success for an uncommitted write.
8. **Lifecycle:** mounting is explicit; status and logs are observable; shutdown unmounts cleanly. A missing or disconnected backend must not appear as an empty successful filesystem.

## Phased acceptance criteria

### Phase 0 — isolated Windows mount scaffold
- Add WinFsp only to the Windows target.
- Add an explicit start/stop/status interface.
- Add Windows CI that installs WinFsp and compiles the Windows target.
- No automatic mount at app startup.

### Phase 1 — read-only fixture
- Mount an explicit drive letter (default T:, configurable).
- Enumerate a deterministic fixture catalog.
- Read small files and multi-chunk files by offset.
- All mutation callbacks return access denied.
- Mount/unmount and application restart tests pass.

### Phase 2 — TeleDrive read integration
- Wait for account, channel and catalog bootstrap readiness.
- Use existing downloader and TDE1 decrypt code.
- Support directory pagination, account switching, offline and FloodWait states.
- Verify random reads across chunk/segment boundaries.

### Phase 3 — write integration
- Implement create/write/truncate/flush/rename/delete through staged transfers.
- A successful flush requires completed Telegram upload and successful Schema v3 index commit.
- Recover interrupted staging and orphaned uploaded chunks.

### Phase 4 — WSL access and cold-data offload
- Verify T: visibility from WSL using the supported Windows/WSL bridge.
- Test Linux open/read/write/fsync/rename behavior.
- Offload only selected cold data after restore tests.
- Keep the live WSL VHDX local; do not host it on Telegram.

## Required automated tests

- Path normalization and case-insensitive lookup.
- Directory enumeration and pagination.
- Offset reads across 512 KiB boundaries and multi-segment files.
- Partial writes, append, truncate, flush, rename and delete.
- FloodWait, network loss, duplicate retries and cancellation.
- TDE1 enabled and disabled.
- Cache eviction, process restart, account switching.
- WinFsp Windows CI and integration tests proving catalog mutations pass through the existing single-writer `IndexQueue`.

## Developer-machine status recorded during setup

The development machine has WinFsp 2.2 runtime and developer files installed. A temporary 64 MiB MEMFS T: mount was successfully created, written, read, SHA-256 verified, and unmounted. This validates the WinFsp installation only; it does not imply the TeleDrive adapter has been implemented.

## Using the mounted T: drive inside Ubuntu WSL2

WSL2 normally mounts Windows drive letters below `/mnt`. After TeleDrive has successfully mounted T: in Windows, check from Ubuntu:

```bash
ls -la /mnt/t
```

If `/mnt/t` is not present, mount the Windows drive manually:

```bash
sudo mkdir -p /mnt/t
sudo mount -t drvfs T: /mnt/t
ls -la /mnt/t
```

To disconnect it:

```bash
sudo umount /mnt/t
```

This exposes the **TeleDrive file catalog** to Linux processes. It does not convert Telegram into a block device and does not move or replace the Ubuntu `ext4.vhdx`. Keep the active WSL distribution local. Do not delete the original WSL files just because the T: directory is visible; first verify that every required file can be opened and restored from Telegram.

Microsoft's WSL documentation describes default Windows-drive mount points under `/mnt` and the manual `mount -t drvfs T: /mnt/t` form: https://learn.microsoft.com/windows/wsl/wsl2-mount-disk

## Backing up Ubuntu WSL files to Telegram without duplicating them on C:

The desktop Backup settings now include **Add Ubuntu WSL home**. It configures this source path:

```text
\\wsl.localhost\Ubuntu\home\user
```

The preset excludes credential/key directories (`.ssh`, `.gnupg`, `.aws`, `.azure`, `.kube`, `.docker`), environment/credential files, the TwinMind vault, and common build/cache folders. It also turns the app's global automatic source deletion setting **off**. Review the exclude list before running the backup.

Important limits of the existing native backup scanner:
- It caps each source root at 250,000 entries. The previously inventoried Ubuntu home had roughly 1.5 million files, so a single home-root scan will be truncated.
- It skips symlinks and the default backup excludes include Git `.git` data and `node_modules`.
- A truncated/unreadable scan is not a complete backup. Split the WSL home into smaller top-level source folders; rerun until each source reports complete.
- Use **Run now** explicitly. Adding the preset does not start an upload.
- Do not delete the originals based on the first run. Keep source data until the remote backup is complete and a restore test has opened representative files successfully.

This path-based backup reads each source file in place through Windows/WSL filesystem access and streams it using TeleDrive's existing Telegram uploader; it does not first make a second full copy on C:. It is a file backup, not a WSL disk image and not a way to boot Ubuntu from Telegram.
