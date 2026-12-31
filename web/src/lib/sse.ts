export interface SseFrame {
  id?: string;
  event?: string;
  data: string;
}

export interface StreamSseOptions {
  headers?: Record<string, string>;
  signal: AbortSignal;
  onOpen?: () => void;
  onMessage: (frame: SseFrame) => void;
  onError?: (err: unknown, fatal: boolean, status?: number) => void;
}

const BACKOFF_MS = [1000, 2000, 5000];

/**
 * Parses an incremental SSE buffer into complete frames and returns leftover bytes.
 * Supports CRLF and LF line endings, multiline `data:` fields, and `:` keep-alive comments.
 */
export function parseSseChunks(buffer: string): { frames: SseFrame[]; rest: string } {
  const normalized = buffer.replace(/\r\n/g, '\n');
  const frames: SseFrame[] = [];
  let cursor = 0;

  while (true) {
    const sepIdx = normalized.indexOf('\n\n', cursor);
    if (sepIdx === -1) break;
    const rawBlock = normalized.slice(cursor, sepIdx);
    cursor = sepIdx + 2;

    if (!rawBlock.trim()) continue;
    let id: string | undefined;
    let event: string | undefined;
    const dataLines: string[] = [];

    for (const line of rawBlock.split('\n')) {
      if (line.startsWith(':')) continue;
      const colonIdx = line.indexOf(':');
      const field = colonIdx === -1 ? line : line.slice(0, colonIdx);
      let value = colonIdx === -1 ? '' : line.slice(colonIdx + 1);
      if (value.startsWith(' ')) value = value.slice(1);
      if (field === 'data') dataLines.push(value);
      else if (field === 'id') id = value;
      else if (field === 'event') event = value;
    }

    if (dataLines.length > 0) {
      frames.push({ id, event, data: dataLines.join('\n') });
    }
  }

  return { frames, rest: normalized.slice(cursor) };
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Fetch-based SSE client supporting custom Authorization headers (Bearer / Basic)
 * and X-Rustflow-Workspace without exposing API keys in URL query strings.
 */
export async function streamSse(url: string, options: StreamSseOptions): Promise<void> {
  const { headers = {}, signal, onOpen, onMessage, onError } = options;
  let attempt = 0;

  while (!signal.aborted) {
    try {
      const resp = await fetch(url, {
        method: 'GET',
        headers: {
          Accept: 'text/event-stream',
          'Cache-Control': 'no-cache',
          ...headers,
        },
        signal,
      });

      if (signal.aborted) return;

      if (resp.status === 401 || resp.status === 403) {
        onError?.(new Error(`SSE auth rejected (${resp.status})`), true, resp.status);
        return;
      }

      if (!resp.ok || !resp.body) {
        throw new Error(`SSE HTTP ${resp.status}`);
      }

      attempt = 0;
      onOpen?.();

      const reader = resp.body.getReader();
      const decoder = new TextDecoder('utf-8');
      let buffer = '';

      while (!signal.aborted) {
        const { value, done } = await reader.read();
        if (signal.aborted) return;
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        const { frames, rest } = parseSseChunks(buffer);
        buffer = rest;
        for (const frame of frames) {
          if (signal.aborted) return;
          onMessage(frame);
        }
      }
      if (signal.aborted) return;
      buffer += decoder.decode();
      if (buffer.trim()) {
        const { frames } = parseSseChunks(`${buffer}\n\n`);
        for (const frame of frames) {
          if (signal.aborted) return;
          onMessage(frame);
        }
      }
      onError?.(new Error('SSE stream closed'), false);
    } catch (err) {
      if (signal.aborted) return;
      onError?.(err, false);
    }

    if (signal.aborted) return;
    const delay = BACKOFF_MS[Math.min(attempt, BACKOFF_MS.length - 1)];
    attempt += 1;
    await sleep(delay, signal);
  }
}
