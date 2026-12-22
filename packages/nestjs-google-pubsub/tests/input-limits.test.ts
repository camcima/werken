import { context, propagation, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { TraceState, W3CTraceContextPropagator } from '@opentelemetry/core';
import { afterAll, describe, expect, test, vi } from 'vitest';
import { createEventPublisher } from '@werken/nestjs-google-pubsub';
import type { PublishRequest, WerkenTransportOptions } from '@werken/nestjs-google-pubsub';
import { assertValidOptions } from '@werken/nestjs-google-pubsub/internal';

describe('startup validation', () => {
  const base: WerkenTransportOptions = { projectId: 'p', subscription: 's' };

  // Above 2^31-1 setTimeout overflows and fires at once, so a "long" drain nacked everything.
  test.each<[string, Partial<WerkenTransportOptions>]>([
    ['shutdownDrainTimeoutMs', { shutdownDrainTimeoutMs: 2 ** 31 }],
    ['handlerTimeoutMs', { handlerTimeoutMs: 2 ** 31 }],
    ['handlerTimeoutMs', { handlerTimeoutMs: 0 }],
    ['projectId', { projectId: undefined }],
    ['subscription', { subscription: ' ' }],
  ])('refuses a bad %s', (path, options) => {
    expect(() => assertValidOptions({ ...base, ...options })).toThrow(`werken: ${path} must`);
  });

  test.each(['/push?token=x', '/push#x'])(
    'refuses push.path %s, which could never match',
    (path) => {
      expect(() =>
        assertValidOptions({ ...base, push: { path, auth: { enabled: false } } }, 'push'),
      ).toThrow(/push\.path must not contain/);
    },
  );
});

describe('publisher', () => {
  function publisher() {
    const publishMessage = vi.fn<(m: { attributes: Record<string, string> }) => Promise<string>>(
      () => Promise.resolve('1'),
    );
    const events = createEventPublisher({
      source: 'svc',
      topicResolver: () => 't',
      client: { subscription: vi.fn(), topic: () => ({ publishMessage }), close: () => {} },
    });
    return { events, publishMessage };
  }

  // Refused here rather than by the broker: a broker rejection also fails every message queued
  // behind this one on its ordering key.
  test.each<[string, Partial<PublishRequest<unknown>>, RegExp]>([
    ['undefined data', { data: undefined }, /PublishRequest\.data .* JSON/],
    ['an oversized value', { extensions: { big: 'é'.repeat(513) } }, /ce-big .* 1026 bytes/],
    ['an oversized name', { extensions: { ['n'.repeat(254)]: 'x' } }, /name .* 257 bytes/],
    [
      'too many attributes',
      { extensions: Object.fromEntries(Array.from({ length: 95 }, (_, i) => [`x${i}`, '1'])) },
      /at most 100/,
    ],
  ])('refuses %s before anything is sent', async (_name, request, message) => {
    const { events, publishMessage } = publisher();
    await expect(events.publish({ type: 'a', data: {}, ...request })).rejects.toThrow(message);
    expect(publishMessage).not.toHaveBeenCalled();
  });

  describe('trace context', () => {
    context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
    propagation.setGlobalPropagator(new W3CTraceContextPropagator());
    afterAll(() => {
      context.disable();
      propagation.disable();
    });

    test('carries tracestate alongside traceparent', async () => {
      const { events, publishMessage } = publisher();
      const active = trace.setSpanContext(context.active(), {
        traceId: '0af7651916cd43dd8448eb211c80319c',
        spanId: 'b7ad6b7169203331',
        traceFlags: 1,
        traceState: new TraceState('vendor=abc'),
      });

      await context.with(active, () => events.publish({ type: 'a', data: {} }));

      expect(publishMessage.mock.calls[0][0].attributes['ce-tracestate']).toBe('vendor=abc');
    });
  });
});
