export function configSourceExists(files?: string[]) {
  return !!files?.includes("owlagent.yaml");
}

export function configField(
  record: Record<string, unknown>,
  name: string,
  value: unknown,
) {
  const next = { ...record };
  if (value === undefined || value === "") delete next[name];
  else next[name] = value;
  return Object.keys(next).length ? next : undefined;
}
