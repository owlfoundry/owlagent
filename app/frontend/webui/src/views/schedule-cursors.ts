export type ScheduleMutation = "created" | "enabled-changed" | "deleted";

export function afterScheduleChange(
  cursors: string[],
  mutation: ScheduleMutation,
  pageSize: number,
): string[] {
  if (mutation !== "deleted") return [];
  return pageSize === 1 && cursors.length ? cursors.slice(0, -1) : cursors;
}
