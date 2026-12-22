import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import type { CloudEventContext } from '@werken/nestjs-google-pubsub';
import { fakeMessage, fakeTransport } from '@werken/test-support/transport';

/**
 * Concurrent deliveries of one event share a single attempt. Without a deadline, an attempt that
 * never settles captures every later delivery of that event for the life of the process.
 */
describe('handler deadline (pull)', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  /** Hangs on the first call only. */
  function hangsOnce() {
    const contexts: CloudEventContext[] = [];
    const handler = (_data: unknown, ctx: CloudEventContext) => {
      contexts.push(ctx);
      return contexts.length === 1 ? new Promise<void>(() => {}) : undefined;
    };
    return { contexts, handler };
  }

  test('nacks a handler that outlives handlerTimeoutMs', async () => {
    const { handler } = hangsOnce();
    const t = fakeTransport(handler, { handlerTimeoutMs: 1_000 });
    await t.listen();
    const first = fakeMessage('a');

    t.subscription.emit('message', first.message);
    await vi.advanceTimersByTimeAsync(999);
    expect(first.settled).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);

    expect(first.settled).toEqual(['nack']);
    expect(t.logs.error.join()).toMatch(/timed out after 1000ms/);
  });

  test('gives the redelivery a fresh attempt', async () => {
    const { contexts, handler } = hangsOnce();
    const t = fakeTransport(handler, { handlerTimeoutMs: 1_000 });
    await t.listen();

    t.subscription.emit('message', fakeMessage('a').message);
    await vi.advanceTimersByTimeAsync(1_000);
    const redelivery = fakeMessage('a');
    t.subscription.emit('message', redelivery.message);
    await vi.advanceTimersByTimeAsync(0);

    expect(contexts).toHaveLength(2);
    expect(redelivery.settled).toEqual(['ack']);
  });

  test('aborts ctx.signal at the deadline, and not before', async () => {
    const { contexts, handler } = hangsOnce();
    const t = fakeTransport(handler, { handlerTimeoutMs: 1_000 });
    await t.listen();

    t.subscription.emit('message', fakeMessage('a').message);
    await vi.advanceTimersByTimeAsync(999);
    expect(contexts[0].signal?.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(1);

    expect(contexts[0].signal?.aborted).toBe(true);
  });

  test('defaults to ackDeadline.maxExtensionMs, when the SDK stops holding the lease', async () => {
    const { handler } = hangsOnce();
    const t = fakeTransport(handler, { ackDeadline: { maxExtensionMs: 5_000 } });
    await t.listen();
    const first = fakeMessage('a');

    t.subscription.emit('message', first.message);
    await vi.advanceTimersByTimeAsync(4_999);
    expect(first.settled).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);

    expect(first.settled).toEqual(['nack']);
  });

  test('records the marker of a handler that finishes late, so its redelivery is a duplicate', async () => {
    let calls = 0;
    const t = fakeTransport(
      () => {
        calls++;
        return new Promise<void>((resolve) => setTimeout(resolve, 1_500));
      },
      { handlerTimeoutMs: 1_000 },
    );
    await t.listen();

    t.subscription.emit('message', fakeMessage('a').message);
    await vi.advanceTimersByTimeAsync(2_000);
    const redelivery = fakeMessage('a');
    t.subscription.emit('message', redelivery.message);
    await vi.advanceTimersByTimeAsync(0);

    expect(calls).toBe(1);
    expect(redelivery.settled).toEqual(['ack']);
  });
});

describe('handler deadline (push)', () => {
  test('a retry after the 500 reaches the handler again', async () => {
    let calls = 0;
    const t = fakeTransport(() => (++calls === 1 ? new Promise<void>(() => {}) : undefined), {
      delivery: 'push',
      push: { handlerTimeoutMs: 50, auth: { enabled: false } },
    });
    await t.listen();
    const { createServer } = await import('node:http');
    const server = createServer(t.transport.pushRequestHandler());
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const { port } = server.address() as { port: number };
    const post = async () =>
      (
        await fetch(`http://127.0.0.1:${port}${t.transport.pushPath}`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            message: {
              data: 'e30=',
              attributes: fakeMessage('a').message.attributes,
              messageId: '1',
              publishTime: new Date().toISOString(),
            },
          }),
        })
      ).status;

    try {
      expect(await post()).toBe(500);
      // The route's own timer answers first; the attempt is released by the pipeline's, just after.
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(await post()).toBe(204);
      expect(calls).toBe(2);
    } finally {
      server.closeAllConnections();
      server.close();
    }
  });
});
