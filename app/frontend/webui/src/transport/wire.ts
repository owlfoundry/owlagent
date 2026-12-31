import type { components } from "./api.generated";
export type Api = components["schemas"];
export const csrf = { "X-OwlAgent-Csrf": "1" };
export const idPath = (id: string) => ({ path: { id } });
export const enc = encodeURIComponent;
export function socket(path: string) {
  const url = new URL(path, location.origin);
  url.protocol = location.protocol === "https:" ? "wss:" : "ws:";
  return new WebSocket(url);
}
export function toBase64(data: Uint8Array) {
  let text = "";
  for (let i = 0; i < data.length; i += 8192)
    text += String.fromCharCode(...data.subarray(i, i + 8192));
  return btoa(text);
}
export class HttpError extends Error {
  status: number;
  constructor(response: Response, detail: unknown) {
    super(`${response.status} ${object(detail).code ?? response.statusText}`);
    this.status = response.status;
  }
}
export function object(input: unknown): Record<string, unknown> {
  return typeof input === "object" && input !== null
    ? (input as Record<string, unknown>)
    : {};
}
export async function result<T>(
  request: Promise<{ response: Response; data?: T; error?: unknown }>,
) {
  const { data, response, error } = await request;
  if (!response.ok) throw new HttpError(response, error);
  return data as T;
}
export function boot(url: URL) {
  const shared =
    url.pathname === "/share" || url.pathname.startsWith("/share/");
  const params = new URLSearchParams(url.hash.slice(1));
  const key = params.get(shared ? "key" : "api_key");
  url.hash = "";
  return { shared, key, path: url.pathname + url.search };
}
export class Store<T> {
  private value: T;
  private listeners = new Set<() => void>();
  constructor(value: T) {
    this.value = value;
  }
  read = () => this.value;
  subscribe = (fn: () => void) => {
    this.listeners.add(fn);
    return () => {
      this.listeners.delete(fn);
    };
  };
  set = (value: T) => {
    this.value = value;
    for (const fn of this.listeners) fn();
  };
}
