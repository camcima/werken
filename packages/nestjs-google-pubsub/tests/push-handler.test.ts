import { createServer, type IncomingMessage, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { afterEach, describe, expect, test, vi } from 'vitest';
import { toPubSubAttributes } from '@werken/cloudevents';
import {
  PushAuthError,
  createPushRequestHandler,
  statusForResult,
  type PipelineResult,
} from '@werken/nestjs-google-pubsub/internal';

const PATH = '/internal/pubsub/push';
const SUB = 'projects/p/subscriptions/s';

const attrs = toPubSubAttributes({
  specversion: '1.0',
  id: '01931b7c-3f2a-7000-8000-000000000001',
  source: 'https://example.test/service',
  type: 'com.example.thing.happened.v1',
  datacontenttype: 'application/json',
  extensions: {},
});

function wrappedBody(options: { data?: Buffer; subscription?: string | null } = {}): string {
  return JSON.stringify({
    message: {
      data: (options.data ?? Buffer.from('{"a":1}')).toString('base64'),
      attributes: attrs,
      messageId: 'm1',
      publishTime: '2026-12-13T10:00:00.123Z',
    },
    ...(options.subscription === null ? {} : { subscription: options.subscription ?? SUB }),
    deliveryAttempt: 2,
  });
}

type Deps = {
  -readonly [K in keyof Parameters<typeof createPushRequestHandler>[0]]: Parameters<
    typeof createPushRequestHandler
  >[0][K];
};
type Dispatch = Deps['dispatch'];

function makeDeps(overrides: Partial<Deps> = {}) {
  const lines = { log: [] as string[], warn: [] as string[], error: [] as string[] };
  const dispatch = vi.fn<Dispatch>(async () => ({ outcome: 'ack' }));
  const recordRejected = vi.fn();
  const deps: Deps = {
    path: PATH,
    state: () => 'ready',
    maxBodyBytes: 14 * 1024 * 1024,
    handlerTimeoutMs: 5000,
    fallbackSubscription: 'fallback',
    dispatch,
    recordRejected,
    logger: {
      log: (m) => lines.log.push(m),
      warn: (m) => lines.warn.push(m),
      error: (m) => lines.error.push(m),
    },
    ...overrides,
  };
  return { deps, lines, dispatch, recordRejected };
}

const servers: Server[] = [];

async function start(
  deps: Deps,
  options: { next?: boolean; wrap?: (server: Server) => void } = {},
) {
  const handler = createPushRequestHandler(deps);
  const next = vi.fn();
  const server = createServer((req, res) =>
    handler(
      req,
      res,
      options.next
        ? () => {
            next();
            res.statusCode = 299;
            res.end();
          }
        : undefined,
    ),
  );
  options.wrap?.(server);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  servers.push(server);
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  return { url, next, server };
}

function post(
  url: string,
  body: string | Buffer = wrappedBody(),
  headers: Record<string, string> = {},
) {
  return fetch(`${url}${PATH}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body,
  });
}

afterEach(async () => {
  for (const server of servers.splice(0)) {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

describe('statusForResult', () => {
  test('maps outcomes to statuses', () => {
    expect(statusForResult({ outcome: 'ack' })).toBe(204);
    expect(statusForResult({ outcome: 'dead-letter' })).toBe(204);
    expect(statusForResult({ outcome: 'nack', failure: 'invalid-envelope' })).toBe(400);
    expect(statusForResult({ outcome: 'nack', failure: 'undecodable' })).toBe(400);
    for (const failure of [
      'schema-unavailable',
      'idempotency-unavailable',
      'handler-failed',
      'dead-letter-unavailable',
      'unhandled',
    ] as const) {
      expect(statusForResult({ outcome: 'nack', failure })).toBe(500);
    }
    expect(statusForResult({ outcome: 'nack' })).toBe(500);
  });
});

describe('request checks', () => {
  test('a different path falls through to next, or 404', async () => {
    const { deps } = makeDeps();
    const withNext = await start(deps, { next: true });
    expect((await fetch(`${withNext.url}/other`, { method: 'POST' })).status).toBe(299);
    expect(withNext.next).toHaveBeenCalledOnce();

    const bare = await start(deps);
    expect((await fetch(`${bare.url}/other`, { method: 'POST' })).status).toBe(404);
  });

  test('a query string on the path still matches', async () => {
    const { deps, dispatch } = makeDeps();
    const { url } = await start(deps);
    const response = await fetch(`${url}${PATH}?token=x`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: wrappedBody(),
    });
    expect(response.status).toBe(204);
    expect(dispatch).toHaveBeenCalledOnce();
  });

  test('originalUrl wins over url, as under an Express mount', async () => {
    const { deps, dispatch } = makeDeps();
    const handler = createPushRequestHandler(deps);
    const server = createServer((req, res) => {
      (req as { originalUrl?: string }).originalUrl = req.url;
      req.url = '/';
      handler(req, res);
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    servers.push(server);
    const { port } = server.address() as AddressInfo;
    const response = await post(`http://127.0.0.1:${port}`);
    expect(response.status).toBe(204);
    expect(dispatch).toHaveBeenCalledOnce();
  });

  test('GET is 405 with an allow header', async () => {
    const { deps } = makeDeps();
    const { url } = await start(deps);
    const response = await fetch(`${url}${PATH}`);
    expect(response.status).toBe(405);
    expect(response.headers.get('allow')).toBe('POST');
  });

  // Pull mode mounts the same route, and there it must behave exactly like no route at all: a GET
  // reaches whatever the app would otherwise have answered, not a 405 from a handler that is off.
  test('disabled falls through for a GET too, before the method check', async () => {
    const withNext = await start(makeDeps({ state: () => 'disabled' }).deps, { next: true });
    expect((await fetch(`${withNext.url}${PATH}`)).status).toBe(299);
    expect(withNext.next).toHaveBeenCalledOnce();

    const bare = await start(makeDeps({ state: () => 'disabled' }).deps);
    expect((await fetch(`${bare.url}${PATH}`)).status).toBe(404);
  });

  test('disabled falls through, starting and draining are 503', async () => {
    const disabled = await start(makeDeps({ state: () => 'disabled' }).deps, { next: true });
    expect((await post(disabled.url)).status).toBe(299);
    expect(disabled.next).toHaveBeenCalledOnce();

    const bare = await start(makeDeps({ state: () => 'disabled' }).deps);
    expect((await post(bare.url)).status).toBe(404);

    for (const state of ['starting', 'draining'] as const) {
      const { deps, dispatch } = makeDeps({ state: () => state });
      const { url } = await start(deps);
      expect((await post(url)).status).toBe(503);
      expect(dispatch).not.toHaveBeenCalled();
    }
  });

  test('a rejected token is 401 and never dispatches', async () => {
    const { deps, dispatch, recordRejected, lines } = makeDeps({
      authenticate: async () => {
        throw new PushAuthError('invalid-token');
      },
    });
    const { url } = await start(deps);
    const response = await post(url, wrappedBody(), { authorization: 'Bearer eyJSECRET.part.sig' });
    expect(response.status).toBe(401);
    expect(recordRejected).toHaveBeenCalledWith(401, 'invalid-token');
    expect(dispatch).not.toHaveBeenCalled();
    expectNoLeak(lines);
  });

  test('an unavailable verifier is 503, since the token was never judged', async () => {
    const { deps, dispatch, recordRejected } = makeDeps({
      authenticate: async () => {
        throw new PushAuthError('verifier-unavailable');
      },
    });
    const { url } = await start(deps);
    expect((await post(url)).status).toBe(503);
    expect(recordRejected).toHaveBeenCalledWith(503, 'verifier-unavailable');
    expect(dispatch).not.toHaveBeenCalled();
  });

  test('any other rejection is a 401 and its message never reaches the log', async () => {
    const { deps, dispatch, recordRejected, lines } = makeDeps({
      authenticate: async () => {
        throw new Error('Invalid token signature: eyJSECRET.part.sig');
      },
    });
    const { url } = await start(deps);
    const response = await post(url, wrappedBody(), { authorization: 'Bearer eyJSECRET.part.sig' });
    expect(response.status).toBe(401);
    expect(recordRejected).toHaveBeenCalledWith(401, 'invalid-token');
    expect(dispatch).not.toHaveBeenCalled();
    expectNoLeak(lines);
    expect(await response.text()).not.toContain('eyJSECRET');
  });

  test('authentication runs before the size check', async () => {
    const { deps } = makeDeps({
      maxBodyBytes: 10,
      authenticate: async () => {
        throw new PushAuthError('missing-token');
      },
    });
    const { url } = await start(deps);
    expect((await post(url)).status).toBe(401);
  });

  test('the token is passed to authenticate exactly as sent', async () => {
    const authenticate = vi.fn(async () => {});
    const { url } = await start(makeDeps({ authenticate }).deps);
    await post(url, wrappedBody(), { authorization: 'Bearer abc' });
    expect(authenticate).toHaveBeenCalledWith('Bearer abc');
  });

  test('a client that hangs up during authentication is dropped without reading the body', async () => {
    let entered!: () => void;
    const authStarted = new Promise<void>((resolve) => (entered = resolve));
    let release!: () => void;
    const { deps, dispatch, recordRejected } = makeDeps({
      authenticate: () => {
        entered();
        return new Promise<void>((resolve) => (release = resolve));
      },
    });
    let request: IncomingMessage | undefined;
    const { url } = await start(deps, {
      wrap: (server) => server.on('request', (req: IncomingMessage) => (request = req)),
    });

    const controller = new AbortController();
    const response = fetch(`${url}${PATH}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: wrappedBody(),
      signal: controller.signal,
    }).catch(() => undefined);
    await authStarted;
    const closed = new Promise((resolve) => request?.once('close', resolve));
    controller.abort();
    await response;
    await closed;
    expect(request?.destroyed).toBe(true);

    // Verification finishes only after the hang-up, as a slow key fetch would.
    release();
    await new Promise((resolve) => setTimeout(resolve, 20));
    // A body read would have left listeners on a stream that will never emit again.
    expect(request?.listenerCount('end')).toBe(0);
    expect(request?.listenerCount('data')).toBe(0);
    expect(dispatch).not.toHaveBeenCalled();
    expect(recordRejected).not.toHaveBeenCalled();
  });

  test('a declared length over the limit is 413', async () => {
    const { deps, dispatch, recordRejected } = makeDeps({ maxBodyBytes: 100 });
    const { url } = await start(deps);
    const response = await post(url, 'x'.repeat(500));
    expect(response.status).toBe(413);
    expect(recordRejected).toHaveBeenCalledWith(413, 'body-too-large');
    expect(dispatch).not.toHaveBeenCalled();
  });

  test('a chunked body over the limit is 413 and buffering stops', async () => {
    const { deps, dispatch } = makeDeps({ maxBodyBytes: 1000 });
    let seen = 0;
    const { url } = await start(deps, {
      wrap: (server) =>
        server.prependListener('request', (req) => {
          req.on('data', (chunk: Buffer) => {
            seen += chunk.length;
          });
        }),
    });
    const chunk = new Uint8Array(512);
    let sent = 0;
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (sent++ >= 200) return controller.close();
        controller.enqueue(chunk);
      },
    });
    const response = await fetch(`${url}${PATH}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body,
      duplex: 'half',
    });
    expect(response.status).toBe(413);
    expect(dispatch).not.toHaveBeenCalled();
    // Reads happen in socket-sized chunks, so allow generous slack; 200 * 512 would be 102400.
    expect(seen).toBeLessThanOrEqual(1000 + 64 * 1024);
  });

  test('a decode failure is 400 with a fixed warning', async () => {
    const { deps, dispatch, recordRejected, lines } = makeDeps();
    const { url } = await start(deps);
    const response = await fetch(`${url}${PATH}`, {
      method: 'POST',
      headers: { 'content-type': 'text/plain' },
      body: 'eyJSECRET raw body',
    });
    expect(response.status).toBe(400);
    expect(recordRejected).toHaveBeenCalledWith(400, 'unrecognised-format');
    expect(dispatch).not.toHaveBeenCalled();
    expect(lines.warn).toHaveLength(1);
    expect(lines.warn[0]).toContain('unrecognised-format');
    expect(lines.warn[0]).toContain('--push-no-wrapper-write-metadata');
    expectNoLeak(lines);
  });

  test('the allow-list matches the full name or the short name', async () => {
    const blocked = makeDeps({ allowedSubscriptions: ['s'] });
    const { url } = await start(blocked.deps);
    const other = wrappedBody({ subscription: 'projects/p/subscriptions/other' });
    expect((await post(url, other)).status).toBe(403);
    expect(blocked.recordRejected).toHaveBeenCalledWith(403, 'subscription-not-allowed');
    expect(blocked.dispatch).not.toHaveBeenCalled();

    expect((await post(url)).status).toBe(204);

    const full = await start(makeDeps({ allowedSubscriptions: [SUB] }).deps);
    expect((await post(full.url)).status).toBe(204);
  });
});

describe('dispatch', () => {
  test('receives the delivery, the short subscription and an abandon callback', async () => {
    const { deps, dispatch } = makeDeps();
    const { url } = await start(deps);
    await post(url);
    expect(dispatch).toHaveBeenCalledWith(
      expect.objectContaining({ messageId: 'm1', subscription: SUB }),
      's',
      expect.any(Function),
    );
  });

  test('a delivery with no subscription uses the fallback', async () => {
    const { deps, dispatch } = makeDeps();
    const { url } = await start(deps);
    await post(url, wrappedBody({ subscription: null }).replace(',"deliveryAttempt":2', ''));
    expect(dispatch.mock.calls[0]?.[1]).toBe('fallback');
  });

  test('a nack is a 500', async () => {
    const { deps } = makeDeps();
    deps.dispatch = vi.fn(async () => ({ outcome: 'nack', failure: 'handler-failed' }) as const);
    const { url } = await start(deps);
    expect((await post(url)).status).toBe(500);
  });

  test('a dispatch that throws is a 500 and logs only its message', async () => {
    const { deps, lines } = makeDeps();
    deps.dispatch = vi.fn(async () => {
      throw new Error('boom\nforged');
    });
    const { url } = await start(deps);
    expect((await post(url)).status).toBe(500);
    expect(lines.error).toHaveLength(1);
    expect(lines.error[0]).toContain('boom\\u000aforged');
    expect(lines.log[0]).toContain('"status":500');
  });

  test('a dispatch that never answers is cut off by the timeout', async () => {
    const uncaught = vi.fn();
    process.on('uncaughtException', uncaught);
    try {
      const { deps, lines } = makeDeps({ handlerTimeoutMs: 50 });
      let release!: () => void;
      deps.dispatch = vi.fn(
        () =>
          new Promise<PipelineResult>((resolve) => {
            release = () => resolve({ outcome: 'ack' });
          }),
      );
      const { url } = await start(deps);
      const started = Date.now();
      const response = await post(url);
      const elapsed = Date.now() - started;
      expect(response.status).toBe(500);
      expect(elapsed).toBeLessThan(1000);
      expect(lines.error).toHaveLength(1);
      expect(lines.error[0]).toContain('timed out after 50ms');
      expect(lines.log).toHaveLength(1);

      release();
      await new Promise((resolve) => setTimeout(resolve, 30));
      expect(uncaught).not.toHaveBeenCalled();
      expect(lines.log).toHaveLength(1);
    } finally {
      process.off('uncaughtException', uncaught);
    }
  });

  test('abandon answers 503 and a late result does not write', async () => {
    const { deps, lines } = makeDeps();
    let finishLate!: () => void;
    deps.dispatch = vi.fn<Dispatch>(async (_delivery, _subscription, abandon) => {
      abandon();
      await new Promise<void>((resolve) => (finishLate = resolve));
      return { outcome: 'ack' } as const;
    });
    const { url } = await start(deps);
    const response = await post(url);
    expect(response.status).toBe(503);
    finishLate();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(lines.log).toHaveLength(1);
    expect(lines.log[0]).toContain('"status":503');
  });

  test('a client that disconnects mid-dispatch breaks nothing', async () => {
    const unhandled = vi.fn();
    process.on('unhandledRejection', unhandled);
    process.on('uncaughtException', unhandled);
    try {
      const { deps, lines } = makeDeps();
      let started!: () => void;
      const running = new Promise<void>((resolve) => (started = resolve));
      let release!: () => void;
      let completed = false;
      deps.dispatch = vi.fn(async () => {
        started();
        await new Promise<void>((resolve) => (release = resolve));
        completed = true;
        return { outcome: 'ack' } as const;
      });
      const { url } = await start(deps);
      const controller = new AbortController();
      const request = fetch(`${url}${PATH}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: wrappedBody(),
        signal: controller.signal,
      });
      await running;
      controller.abort();
      await expect(request).rejects.toThrow();
      await new Promise((resolve) => setTimeout(resolve, 20));
      release();
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(completed).toBe(true);
      expect(unhandled).not.toHaveBeenCalled();
      expect(lines.log).toHaveLength(1);
    } finally {
      process.off('unhandledRejection', unhandled);
      process.off('uncaughtException', unhandled);
    }
  });

  test('a client that disconnects mid-upload breaks nothing', async () => {
    const { deps, dispatch } = makeDeps();
    const { url } = await start(deps);
    const controller = new AbortController();
    const body = new ReadableStream<Uint8Array>({
      pull(stream) {
        stream.enqueue(new Uint8Array(16));
        return new Promise((resolve) => setTimeout(resolve, 10));
      },
    });
    const request = fetch(`${url}${PATH}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body,
      duplex: 'half',
      signal: controller.signal,
    });
    await new Promise((resolve) => setTimeout(resolve, 50));
    controller.abort();
    await expect(request).rejects.toThrow();
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(dispatch).not.toHaveBeenCalled();
  });
});

describe('logging', () => {
  test('one structured line per dispatched delivery', async () => {
    const { deps, lines } = makeDeps();
    const { url } = await start(deps);
    await post(url);
    expect(lines.log).toHaveLength(1);
    const line = lines.log[0];
    expect(line.startsWith('werken: push delivery ')).toBe(true);
    const fields = JSON.parse(line.slice('werken: push delivery '.length)) as Record<
      string,
      unknown
    >;
    expect(fields).toMatchObject({
      messageId: 'm1',
      ceType: 'com.example.thing.happened.v1',
      subscription: 's',
      deliveryAttempt: 2,
      status: 204,
      outcome: 'ack',
    });
    expect(typeof fields.durationMs).toBe('number');
  });
});

describe('failure of the logger itself', () => {
  test('a throwing logger does not change the status or cause an unhandled rejection', async () => {
    const unhandled = vi.fn();
    process.on('unhandledRejection', unhandled);
    try {
      const { deps } = makeDeps();
      const broken = () => {
        throw new Error('logger down');
      };
      deps.logger = { log: broken, warn: broken, error: broken };
      const { url } = await start(deps);
      // The delivery was acked; a 500 here would make Pub/Sub redeliver it for as long as the
      // logger stays broken.
      expect((await post(url)).status).toBe(204);
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(unhandled).not.toHaveBeenCalled();
    } finally {
      process.off('unhandledRejection', unhandled);
    }
  });

  // The last-guard path: here the logger throws while a rejection is being written, before any
  // status went out, so the request still has to be answered.
  test('a logger that throws before the status is sent still gets a 500 out', async () => {
    const unhandled = vi.fn();
    process.on('unhandledRejection', unhandled);
    try {
      const { deps, dispatch } = makeDeps();
      const broken = () => {
        throw new Error('logger down');
      };
      deps.logger = { log: broken, warn: broken, error: broken };
      const { url } = await start(deps, {
        // As if a body parser ran first, which makes the handler log an error before answering.
        wrap: (server) =>
          server.prependListener('request', (req: IncomingMessage) => {
            (req as { body?: unknown }).body = {};
          }),
      });
      expect((await post(url)).status).toBe(500);
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(unhandled).not.toHaveBeenCalled();
      expect(dispatch).not.toHaveBeenCalled();
    } finally {
      process.off('unhandledRejection', unhandled);
    }
  });

  test('a non-Error rejection from dispatch is still a 500', async () => {
    const { deps, lines } = makeDeps();
    // A non-Error rejection is legal JavaScript and must not take the handler down.
    // oxlint-disable-next-line typescript/prefer-promise-reject-errors
    deps.dispatch = vi.fn<Dispatch>(() => Promise.reject('plain string'));
    const { url } = await start(deps);
    expect((await post(url)).status).toBe(500);
    expect(lines.error[0]).toContain('plain string');
  });
});

describe('payload size', () => {
  test('a 10 MB payload passes the default limit intact', async () => {
    const { deps, dispatch } = makeDeps();
    const { url } = await start(deps);
    const body = wrappedBody({ data: Buffer.alloc(10_000_000, 0x61) });
    expect(body.length).toBeGreaterThan(13_000_000);
    expect((await post(url, body)).status).toBe(204);
    expect(dispatch.mock.calls[0]?.[0].data.length).toBe(10_000_000);
  });
});

function expectNoLeak(lines: { log: string[]; warn: string[]; error: string[] }): void {
  for (const line of [...lines.log, ...lines.warn, ...lines.error]) {
    expect(line).not.toContain('eyJSECRET');
    expect(line.toLowerCase()).not.toContain('authorization');
    expect(line).not.toContain(Buffer.from('{"a":1}').toString('base64'));
  }
}
