# TeleDrive WinFsp Drive (T:)

## Current status

**Implemented today:** an explicitly mounted, read-only Windows file drive backed by the active TeleDrive Telegram catalog.

**Not implemented:** writes, create/truncate, flush/commit, rename, delete, or a production-grade cache. Do not treat T: as a writable disk or place a live WSL virtual disk on it.

The Windows installer and native build have passed GitHub Actions. That proves the code compiles and packages; it does not prove a live Telegram account can mount and browse the drive on every Windows PC. The real-machine acceptance steps below are still required before calling the feature production-ready.

## Windows prerequisite

The TeleDrive NSIS installer does **not** bundle the WinFsp driver. Install the WinFsp 2.2 x64 runtime separately before opening TeleDrive's T: drive controls:

- Official WinFsp 2.2 release: https://github.com/winfsp/winfsp/releases/tag/v2.2
- The verified MSI used by CI: `winfsp-2.2.26323.msi`
- CI verifies MSI SHA-256: `36CE01F9EEDBBE6842B7FB4BEDC79D7D4F71983E8ACEB6877B46A07B331C7E19`

After the WinFsp installation finishes, install TeleDrive and restart it. Settings → Storage should report **WinFsp detected**. The Mount T: control stays disabled until WinFsp is found and the Telegram catalog is ready.

## Implemented path

- The Windows-only Rust WinFsp host provides status, explicit mount, unmount, and a request/response broker.
- The mount point is currently fixed to **T:**. Mounting is user initiated from **Settings → Storage**; it does not auto-mount at app startup.
- The WinFsp host sends `stat`, `list`, and `read` requests to the authenticated Tauri app process. It does not read Telegram sessions, API hashes, or vault keys itself.
- The frontend waits for the initial catalog bootstrap, indexes the active TeleDrive catalog, and excludes trashed/archived entries.
- Directory listing and file metadata are served from the existing catalog.
- File reads use the existing Telegram downloader and segment resolver. Reads are on demand and bounded to 512 KiB per request; they do not require downloading the entire file first.
- Multi-segment files and TDE1 encrypted files use the existing segment and random-access decryption paths.
- WinFsp is configured with a read-only volume. There are no write/flush/rename/delete callbacks, and the UI explicitly tells users that writes are not supported.

## Storage boundary

This is a **file-level remote filesystem**, not a block device. Telegram-backed storage has network latency, rate limits, message/chunk boundaries, and eventual upload commit semantics. Do not place a live WSL2 `ext4.vhdx` on T: or claim that WSL can boot from the remote drive.

The useful current goal is read-only access to cold files and archives. Keep the active WSL root on a local filesystem.

## Existing TeleDrive components reused

- `src/lib/telegram/client.ts`: active authenticated GramJS client and connection lifecycle.
- `src/lib/telegram/downloader.ts`: Telegram chunk/segment resolution and download support.
- `src/lib/telegram/pipelinedDownload.ts`: bounded chunk-range reads.
- `src/lib/secure/e2ee.ts`: TDE1 header parsing, seek planning, and stream decryption.
- `src/lib/storage/indexFormat.ts` and `src/stores/fileStore.ts`: existing catalog model and loaded catalog state.
- `src/lib/winfspBridge.ts`: catalog lookup, stat/list/read handlers, and Tauri event response bridge.
- `src-tauri/src/winfsp_drive.rs`: Windows WinFsp host, path validation, and request broker.
- `src/components/settings/StorageSection.tsx`: readiness-gated mount/unmount controls.

The adapter does not create a second Telegram storage format or directly mutate Telegram messages.

## Verification status

The current Windows workflow verifies the following:

- Verified WinFsp 2.2 MSI download and SHA-256 before installation.
- Rust formatting and Windows native backend compilation.
- Windows Rust library tests.
- Full frontend Vitest suite and the production TypeScript/Vite build.
- Windows NSIS installer generation and artifact upload.

The workflow does **not** yet prove a full live-account mount/read cycle through Explorer or a WSL process. That requires running the application on Windows with a signed-in Telegram account and a populated catalog. It also does not test writes, because the drive is intentionally read-only.

## Real-machine acceptance checklist

Run these checks on a Windows 10/11 x64 machine with WinFsp 2.2 installed:

1. Install WinFsp 2.2 x64 using the official installer linked above.
2. Install the generated TeleDrive x64 NSIS installer.
3. Start TeleDrive and sign in to the Telegram account containing the files to test.
3. Open **Settings → Storage** and wait until the initial index/bootstrap is complete.
4. Select **Mount T:**. Confirm that Windows reports the T: volume.
5. In File Explorer, open `T:\\` and browse several folders. Confirm the names and sizes match the TeleDrive catalog.
6. Open representative small and large files. Include a file larger than one 512 KiB chunk and, when available, a multi-segment file and a TDE1-encrypted file.
7. Close and reopen a file to exercise repeated reads. Disconnect/reconnect Telegram and confirm failures are surfaced rather than being reported as successful reads.
8. Select **Unmount T:** and confirm the drive disappears.
9. Optional WSL visibility check, after Windows mount succeeds: `ls -la /mnt/t`. If needed, use `sudo mount -t drvfs T: /mnt/t` and later `sudo umount /mnt/t`.

Use non-sensitive test files. Keep the original files in Telegram and do not delete them as part of this read-only acceptance test.

## Remaining implementation phases

### Read-only acceptance

The live Telegram-backed read path is implemented in code. Remaining work is real Windows acceptance with a signed-in account, especially large/segmented/encrypted files, reconnect behavior, and WSL visibility.

### Writable drive

Not implemented. A safe writable phase must use bounded staging, upload through the existing uploader, and commit catalog metadata through the existing serialized `IndexQueue`. A successful filesystem flush must not be acknowledged until both upload and index commit succeed. Interrupted uploads and orphaned Telegram chunks also need recovery handling.

### Production hardening

Not yet verified end to end: sustained concurrent Explorer reads, large-directory pagination, account/channel switching while mounted, mount cleanup after app crash, a bounded cache policy, and long-duration network/FloodWait behavior.

### WSL cold-data workflows

WSL can consume files from a mounted Windows drive through DrvFs, but this still needs real-machine testing. It is not a block device and must not host the active Ubuntu `ext4.vhdx`.

## WSL backup cautions

The optional **Add Ubuntu WSL home** backup preset uses:

```text
\\wsl.localhost\Ubuntu\home\user
```

Review its exclusions before running. The native backup scanner caps each source root at 250,000 entries, skips symlinks, and excludes common build/cache folders including Git `.git` data and `node_modules`. Large WSL home directories may need to be split into smaller top-level source folders. Run the backup explicitly and wait for each source to report complete. Keep originals until remote backup completion and a restore test have been verified.

This is a file backup streamed through TeleDrive's existing Telegram uploader. It does not create a WSL disk image, move the WSL VHDX, or make Ubuntu boot from Telegram.
