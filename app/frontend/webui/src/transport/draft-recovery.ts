import type { DraftRoomClient } from "./draft";

// Keep only unacknowledged local replicas; the daemon owns saved drafts.
export const recovering = new Map<string, DraftRoomClient>();
export let recoveryEpoch = 0;

export function retainDraft(
  replicas: Map<string, DraftRoomClient>,
  path: string,
  room: DraftRoomClient,
) {
  const replaced = replicas.get(path);
  if (replaced && replaced !== room) replaced.destroy();
  replicas.delete(path);
  replicas.set(path, room);
  if (replicas.size > 8) {
    const oldest = replicas.keys().next().value!;
    replicas.get(oldest)!.destroy();
    replicas.delete(oldest);
  }
}

export function clearRecovery() {
  recoveryEpoch++;
  for (const room of recovering.values()) room.destroy();
  recovering.clear();
}
