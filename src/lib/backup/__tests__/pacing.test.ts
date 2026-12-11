import { describe, expect, it } from "vitest";
import {
  AdaptiveBackupPacer,
  BACKUP_BATCH_SIZE,
  BACKUP_BASE_BREATHER_MS,
  BACKUP_FILE_CONCURRENCY,
  BACKUP_MAX_BREATHER_PENALTY_MS,
} from "../pacing";

describe("adaptive backup pacing", () => {
  it("waits only after eight files on a healthy backup", () => {
    expect(BACKUP_BATCH_SIZE).toBe(8);
  });

  it("runs two backup files concurrently while the Telegram scheduler caps MTProto slots", () => {
    expect(BACKUP_FILE_CONCURRENCY).toBe(2);
  });

  it("uses a short breather on a healthy network", () => {
    const pacer = new AdaptiveBackupPacer();
    expect(pacer.delayAfterBatch()).toBe(BACKUP_BASE_BREATHER_MS);
  });

  it("backs off after Telegram flood waits and gradually recovers after clean uploads", () => {
    const pacer = new AdaptiveBackupPacer();
    pacer.noteFloodWait(10);
    expect(pacer.delayAfterBatch()).toBe(
      BACKUP_BASE_BREATHER_MS + BACKUP_MAX_BREATHER_PENALTY_MS,
    );

    for (let i = 0; i < 24; i++) pacer.noteSuccessfulFile();
    expect(pacer.delayAfterBatch()).toBe(
      BACKUP_BASE_BREATHER_MS + Math.floor(BACKUP_MAX_BREATHER_PENALTY_MS / 2),
    );
  });

  it("does not penalize ordinary network retries as Telegram flood waits", () => {
    const pacer = new AdaptiveBackupPacer();
    pacer.noteFloodWait(null);
    expect(pacer.delayAfterBatch()).toBe(BACKUP_BASE_BREATHER_MS);
  });
});
