import { getReadyClient } from "../telegram/client";
import { resolveChannelInputPeer } from "../storage/metadataStore";
import { withTelegramRequestPriority } from "../telegram/networkTuning";

/** Delete a set of messages from the storage channel (best-effort caller). */
export async function deleteMessages(
  channelId: string,
  ids: number[],
): Promise<void> {
  const unique = [...new Set(ids.map(Number).filter((id) => id > 0))];
  if (unique.length === 0) return;
  const client = await getReadyClient();
  const peer = await resolveChannelInputPeer(channelId, client, "background");
  await withTelegramRequestPriority("background", () =>
    client.deleteMessages(peer, unique, { revoke: true }),
  );
}
