// Fetch wrapper for the Spindle API. Authentication uses HttpOnly cookies set by
// the API; unsafe requests carry the double-submit X-CSRF-Token header read from
// the readable spindle_csrf cookie. On 401 the session is refreshed once.

const API_BASE = (import.meta.env.VITE_API_URL ?? "").replace(/\/$/, "");

export interface ApiIssue {
  field: string;
  message: string;
}

export class ApiError extends Error {
  status: number;
  code: string;
  issues: ApiIssue[];

  constructor(status: number, code: string, message: string, issues: ApiIssue[] = []) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.issues = issues;
  }
}

export function getCookie(name: string): string {
  const prefix = name + "=";
  for (const part of document.cookie.split(";")) {
    const trimmed = part.trim();
    if (trimmed.startsWith(prefix)) {
      try {
        return decodeURIComponent(trimmed.slice(prefix.length));
      } catch {
        return trimmed.slice(prefix.length);
      }
    }
  }
  return "";
}

export function apiUrl(path: string): string {
  return API_BASE + path;
}

interface RequestOptions {
  method?: string;
  body?: unknown;
  skipRefresh?: boolean;
  signal?: AbortSignal;
  headers?: Record<string, string>;
}

let refreshInFlight: Promise<boolean> | null = null;

export async function refreshSession(): Promise<boolean> {
  if (!refreshInFlight) {
    refreshInFlight = (async () => {
      try {
        const headers: Record<string, string> = { Accept: "application/json" };
        const csrf = getCookie("spindle_csrf");
        if (csrf) headers["X-CSRF-Token"] = csrf;
        const res = await fetch(apiUrl("/api/v1/auth/refresh"), {
          method: "POST",
          credentials: "include",
          headers,
        });
        return res.ok;
      } catch {
        return false;
      } finally {
        // Allow a later refresh attempt after this one settles.
        setTimeout(() => {
          refreshInFlight = null;
        }, 0);
      }
    })();
  }
  return refreshInFlight;
}

const UNSAFE = new Set(["POST", "PUT", "PATCH", "DELETE"]);

export async function apiFetch<T>(path: string, opts: RequestOptions = {}): Promise<T> {
  const method = (opts.method ?? "GET").toUpperCase();
  const attempt = async (): Promise<Response> => {
    const headers: Record<string, string> = { Accept: "application/json" };
    if (opts.body !== undefined) headers["Content-Type"] = "application/json";
    if (UNSAFE.has(method)) {
      const csrf = getCookie("spindle_csrf");
      if (csrf) headers["X-CSRF-Token"] = csrf;
    }
    if (opts.headers) Object.assign(headers, opts.headers);
    return fetch(apiUrl(path), {
      method,
      credentials: "include",
      headers,
      body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
      signal: opts.signal,
    });
  };

  let res = await attempt();
  const isAuthEndpoint = path.startsWith("/api/v1/auth/");
  if (res.status === 401 && !opts.skipRefresh && !isAuthEndpoint) {
    const refreshed = await refreshSession();
    if (refreshed) {
      res = await attempt();
    }
    if (res.status === 401) {
      window.dispatchEvent(new Event("spindle:unauthorized"));
    }
  }

  if (res.status === 204) return undefined as T;

  const text = await res.text();
  let parsed: unknown = undefined;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = undefined;
    }
  }
  if (!res.ok) {
    const envelope = parsed as { error?: { code?: string; message?: string; issues?: ApiIssue[] } } | undefined;
    const err = envelope?.error;
    throw new ApiError(res.status, err?.code ?? "http_error", err?.message ?? (res.statusText || "Request failed"), err?.issues ?? []);
  }
  return parsed as T;
}

export const api = {
  get: <T>(path: string, signal?: AbortSignal) => apiFetch<T>(path, { signal }),
  post: <T>(path: string, body?: unknown, headers?: Record<string, string>) =>
    apiFetch<T>(path, { method: "POST", body, headers }),
  patch: <T>(path: string, body?: unknown) => apiFetch<T>(path, { method: "PATCH", body }),
  delete: <T>(path: string) => apiFetch<T>(path, { method: "DELETE" }),
};
