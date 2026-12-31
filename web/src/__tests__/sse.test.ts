import { describe, expect, it, vi } from 'vitest';
import { buildAuthHeaders } from '../lib/api';
import { parseSseChunks, streamSse } from '../lib/sse';

describe('parseSseChunks', () => {
  it('parses CRLF, multiline data, comments, and leaves incomplete tail in rest', () => {
    const chunk =
      ': ping\r\n\r\n' +
      'id: 1\r\nevent: message\r\ndata: {"a":1}\r\n\r\n' +
      'data: line1\ndata: line2\n\n' +
      'data: {"incomplete":';

    const { frames, rest } = parseSseChunks(chunk);
    expect(frames).toHaveLength(2);
    expect(frames[0]).toEqual({ id: '1', event: 'message', data: '{"a":1}' });
    expect(frames[1]).toEqual({ id: undefined, event: undefined, data: 'line1\nline2' });
    expect(rest).toBe('data: {"incomplete":');
  });
});

describe('streamSse', () => {
  it('forwards Basic/Bearer/Workspace headers via fetch and handles split UTF-8 chunks', async () => {
    const enc = new TextEncoder();
    const full = enc.encode('id: 42\ndata: {"msg":"你好世界"}\n\n');
    const splitAt = full.indexOf(0xe5) + 1; // split inside UTF-8 multibyte character

    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(full.slice(0, splitAt));
        controller.enqueue(full.slice(splitAt));
        controller.close();
      },
    });

    const controller = new AbortController();
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockResolvedValueOnce(
      new Response(stream, {
        status: 200,
        headers: { 'content-type': 'text/event-stream' },
      })
    );

    const headers = buildAuthHeaders({
      mode: 'basic',
      apiKey: '',
      username: 'ops',
      password: 'secret',
      workspace: 'analytics',
    });

    const received: Array<{ id?: string; data: string }> = [];
    const onOpen = vi.fn();

    const p = streamSse('/api/v1/events/stream', {
      headers,
      signal: controller.signal,
      onOpen,
      onMessage: (frame) => {
        received.push(frame);
        controller.abort();
      },
    });

    await p;
    expect(onOpen).toHaveBeenCalledTimes(1);
    expect(received).toEqual([{ id: '42', event: undefined, data: '{"msg":"你好世界"}' }]);
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    const passedHeaders = fetchSpy.mock.calls[0][1]?.headers as Record<string, string>;
    expect(passedHeaders['Authorization']).toBe(`Basic ${btoa('ops:secret')}`);
    expect(passedHeaders['X-Rustflow-Workspace']).toBe('analytics');
    fetchSpy.mockRestore();
  });

  it('stops retrying immediately on HTTP 401 and marks error fatal', async () => {
    const controller = new AbortController();
    const fetchSpy = vi
      .spyOn(globalThis, 'fetch')
      .mockResolvedValueOnce(new Response('unauthorized', { status: 401 }));
    const onError = vi.fn();

    await streamSse('/api/v1/events/stream', {
      signal: controller.signal,
      onMessage: () => {},
      onError,
    });

    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(onError).toHaveBeenCalledWith(expect.any(Error), true, 401);
    fetchSpy.mockRestore();
  });

  it('passes 403 status on fatal rejection and reports non-fatal error on clean EOF', async () => {
    const c403 = new AbortController();
    const fetchSpy = vi
      .spyOn(globalThis, 'fetch')
      .mockResolvedValueOnce(new Response('forbidden', { status: 403 }));
    const onError403 = vi.fn();

    await streamSse('/api/v1/events/stream', {
      signal: c403.signal,
      onMessage: () => {},
      onError: onError403,
    });
    expect(onError403).toHaveBeenCalledWith(expect.any(Error), true, 403);

    const cEof = new AbortController();
    const eofStream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('data: {"ok":true}\n\n'));
        controller.close();
      },
    });
    fetchSpy.mockResolvedValueOnce(
      new Response(eofStream, {
        status: 200,
        headers: { 'content-type': 'text/event-stream' },
      })
    );
    const onErrorEof = vi.fn(() => {
      cEof.abort();
    });
    const received: string[] = [];
    await streamSse('/api/v1/events/stream', {
      signal: cEof.signal,
      onMessage: (f) => received.push(f.data),
      onError: onErrorEof,
    });
    expect(received).toEqual(['{"ok":true}']);
    expect(onErrorEof).toHaveBeenCalledWith(expect.any(Error), false);
    fetchSpy.mockRestore();
  });

  it('suppresses onOpen, onMessage, and onError if aborted while fetch is resolving', async () => {
    const controller = new AbortController();
    let resolveFetch!: (res: Response) => void;
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementationOnce(
      () =>
        new Promise<Response>((resolve) => {
          resolveFetch = resolve;
        })
    );
    const onOpen = vi.fn();
    const onMessage = vi.fn();
    const onError = vi.fn();

    const p = streamSse('/api/v1/events/stream', {
      signal: controller.signal,
      onOpen,
      onMessage,
      onError,
    });
    controller.abort();
    resolveFetch(
      new Response('data: {"late":true}\n\n', {
        status: 200,
        headers: { 'content-type': 'text/event-stream' },
      })
    );
    await p;

    expect(onOpen).not.toHaveBeenCalled();
    expect(onMessage).not.toHaveBeenCalled();
    expect(onError).not.toHaveBeenCalled();
    fetchSpy.mockRestore();
  });
});
