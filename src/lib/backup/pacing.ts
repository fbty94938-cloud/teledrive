/**
 * Adaptive pacing for large device backups. Healthy transfers pay only a
 * short batch boundary pause; Telegram FLOOD_WAIT responses increase the
 * penalty, which then decays after a sustained clean run.
 */
// A short healthy-network pause after eight completed files avoids
// thousands of tiny sleeps during a large device backup. Congestion/FloodWait
// dynamically increases the pause through AdaptiveBackupPacer below.
export const BACKUP_BATCH_SIZE = 8;
export const BACKUP_BASE_BREATHER_MS = 150;
// Two files at once adds real parallelism for small files while the shared
// Telegram scheduler still caps total MTProto requests and reserves UI slots.
export const BACKUP_FILE_CONCURRENCY = 2;
export const BACKUP_MAX_BREATHER_PENALTY_MS = 5_000;

export class AdaptiveBackupPacer {
  private penaltyMs = 0;
  private cleanFiles = 0;

  noteFloodWait(seconds: number | null): void {
    if (seconds === null || !Number.isFinite(seconds) || seconds <= 0) return;
    const signal = Math.min(
      BACKUP_MAX_BREATHER_PENALTY_MS,
      Math.max(500, Math.round(seconds * 500)),
    );
    this.penaltyMs = Math.min(
      BACKUP_MAX_BREATHER_PENALTY_MS,
      Math.max(signal, Math.round(this.penaltyMs * 1.5)),
    );
    this.cleanFiles = 0;
  }

  noteSuccessfulFile(): void {
    this.cleanFiles += 1;
    if (this.cleanFiles >= 24 && this.penaltyMs > 0) {
      this.penaltyMs = Math.floor(this.penaltyMs / 2);
      this.cleanFiles = 0;
    }
  }

  delayAfterBatch(): number {
    return BACKUP_BASE_BREATHER_MS + this.penaltyMs;
  }
}
