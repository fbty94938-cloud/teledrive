import { getReadyTelegramClient } from "../telegram/readyClient";
import { resolveChannelInputPeer } from "../storage/metadataStore";
import { withTelegramChannelRequest } from "../telegram/channelRequest";

/** Delete a set of messages from the storage channel (best-effort caller). */
export async function deleteMessages(
  channelId: string,
  ids: number[],
): Promise<void> {
  const unique = [...new Set(ids.map(Number).filter((id) => id > 0))];
  if (unique.length === 0) return;
  const client = await getReadyTelegramClient();
  const peer = await resolveChannelInputPeer(channelId, client, "background");
  await withTelegramChannelRequest(channelId, "background", () =>
    client.deleteMessages(peer, unique, { revoke: true }),
  );
}
