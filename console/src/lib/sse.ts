import { apiUrl } from "./api";

// SSE payload pushed by GET /api/v1/runs/{id}/stream.
export interface StreamEvent {
  id?: number;
  type: string;
  workflow_run_id?: string;
  task_run_id?: string | null;
  attempt_id?: string | null;
  payload?: Record<string, unknown>;
  occurred_at?: string;
  status?: string;
}

// subscribeRunStream opens an EventSource (cookies are sent automatically for
// same-origin requests) and forwards events. Returns a function that closes it.
export function subscribeRunStream(
  runId: string,
  afterId: number,
  handlers: {
    onEvent: (ev: StreamEvent) => void;
    onEnd: (ev: StreamEvent) => void;
    onError?: () => void;
  },
): () => void {
  const url = apiUrl("/api/v1/runs/" + encodeURIComponent(runId) + "/stream" + (afterId > 0 ? "?after=" + afterId : ""));
  const es = new EventSource(url, { withCredentials: true });
  let closed = false;
  const close = () => {
    if (!closed) {
      closed = true;
      es.close();
    }
  };
  es.onmessage = (msg) => {
    try {
      const ev = JSON.parse(msg.data) as StreamEvent;
      if (ev.type === "stream.end") {
        handlers.onEnd(ev);
        close();
        return;
      }
      handlers.onEvent(ev);
    } catch {
      // Ignore malformed frames; the next refetch reconciles state.
    }
  };
  es.onerror = () => {
    handlers.onError?.();
    // EventSource reconnects automatically with Last-Event-ID; if the browser
    // gave up (readyState CLOSED) close our handle.
    if (es.readyState === EventSource.CLOSED) {
      close();
    }
  };
  return close;
}
