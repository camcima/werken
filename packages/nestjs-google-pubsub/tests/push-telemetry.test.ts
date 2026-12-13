import { context, propagation, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import {
  AggregationTemporality,
  InMemoryMetricExporter,
  MeterProvider,
  PeriodicExportingMetricReader,
} from '@opentelemetry/sdk-metrics';
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from '@opentelemetry/sdk-trace-base';
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { createTelemetry } from '@werken/nestjs-google-pubsub/internal';

const spanExporter = new InMemorySpanExporter();
let tracerProvider: BasicTracerProvider;
let meterProvider: MeterProvider;
let reader: PeriodicExportingMetricReader;
let metricExporter: InMemoryMetricExporter;

beforeEach(() => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  spanExporter.reset();
  metricExporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
  tracerProvider = new BasicTracerProvider({
    spanProcessors: [new SimpleSpanProcessor(spanExporter)],
  });
  trace.setGlobalTracerProvider(tracerProvider);
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  reader = new PeriodicExportingMetricReader({
    exporter: metricExporter,
    exportIntervalMillis: 60_000,
  });
  meterProvider = new MeterProvider({ readers: [reader] });
  return undefined;
});

afterEach(async () => {
  vi.restoreAllMocks();
  trace.disable();
  propagation.disable();
  context.disable();
  await meterProvider.shutdown();
});

const ROUTE = 'com.example.thing.*';
const TRACEPARENT = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
const envelope = {
  id: '01931b7c-3f2a-7000-8000-000000000001',
  type: 'com.example.thing.happened.v1',
  source: 'https://example.test/service',
};

function make(delivery?: 'pull' | 'push') {
  return createTelemetry({
    enabled: true,
    serviceName: 'orders',
    meterProvider,
    ...(delivery === undefined ? {} : { delivery }),
  });
}

async function points(name: string) {
  await reader.forceFlush();
  const all = metricExporter.getMetrics().flatMap((m) => m.scopeMetrics.flatMap((s) => s.metrics));
  return all.find((m) => m.descriptor.name === name)?.dataPoints ?? [];
}

function exercise(t: ReturnType<typeof make>) {
  t.recordReceived(ROUTE, 'sub');
  t.recordOutcome(ROUTE, 'ack');
  t.recordHandlerDuration(ROUTE, 5);
  t.recordDecodeFailure(ROUTE, 'bad');
  t.addInFlight('sub', 1);
  t.recordLateness(ROUTE, new Date(Date.now() - 1000));
}

const METRICS = [
  'werken.messages.received',
  'werken.messages.outcome',
  'werken.handler.duration',
  'werken.decode.failures',
  'werken.messages.inflight',
  'werken.event.lateness',
];

describe('delivery metric attribute', () => {
  test('push labels every message metric with delivery', async () => {
    exercise(make('push'));
    for (const name of METRICS) {
      const dps = await points(name);
      expect(dps, name).toHaveLength(1);
      expect(dps[0].attributes['delivery'], name).toBe('push');
    }
  });

  test.each([undefined, 'pull' as const])('pull (%s) has no delivery key', async (mode) => {
    exercise(make(mode));
    for (const name of METRICS) {
      const dps = await points(name);
      expect(dps, name).toHaveLength(1);
      expect('delivery' in dps[0].attributes, name).toBe(false);
    }
  });
});

describe('span attributes', () => {
  test('carries messaging semconv attributes and delivery attempt', async () => {
    await make('push').withMessageSpan(
      { envelope, subscription: 'orders-sub', messageId: 'm1', route: ROUTE, deliveryAttempt: 3 },
      async () => 'ack',
    );
    const a = spanExporter.getFinishedSpans()[0].attributes;
    expect(a['messaging.operation.type']).toBe('process');
    expect(a['messaging.destination.subscription.name']).toBe('orders-sub');
    expect(a['messaging.gcp_pubsub.message.delivery_attempt']).toBe(3);
    expect(a['messaging.operation']).toBe('process');
    expect(a['messaging.destination.name']).toBe('orders-sub');
    expect(a['werken.delivery']).toBe('push');
  });

  test('pull has no werken.delivery and no attempt when not given', async () => {
    await make().withMessageSpan(
      { envelope, subscription: 'orders-sub', messageId: 'm1', route: ROUTE },
      async () => 'ack',
    );
    const a = spanExporter.getFinishedSpans()[0].attributes;
    expect('werken.delivery' in a).toBe(false);
    expect('messaging.gcp_pubsub.message.delivery_attempt' in a).toBe(false);
  });
});

describe('parent and link rule', () => {
  const input = (traceparent?: string) => ({
    envelope: traceparent === undefined ? envelope : { ...envelope, traceparent },
    subscription: 'orders-sub',
    messageId: 'm1',
    route: ROUTE,
  });

  async function underActive(traceparent: string | undefined) {
    const p = tracerProvider.getTracer('http').startSpan('POST /push');
    await context.with(trace.setSpan(context.active(), p), () =>
      make('push').withMessageSpan(input(traceparent), async () => 'ack'),
    );
    p.end();
    return {
      p,
      span: spanExporter.getFinishedSpans().find((s) => s.name === 'orders-sub process')!,
    };
  }

  test('active parent, no traceparent: child of the active span, no links', async () => {
    const { p, span } = await underActive(undefined);
    expect(span.parentSpanContext?.spanId).toBe(p.spanContext().spanId);
    expect(span.links).toHaveLength(0);
  });

  test('active parent and traceparent: child of traceparent, linked to active span', async () => {
    const { p, span } = await underActive(TRACEPARENT);
    expect(span.parentSpanContext?.spanId).toBe('00f067aa0ba902b7');
    expect(span.links).toHaveLength(1);
    expect(span.links[0].context.spanId).toBe(p.spanContext().spanId);
  });

  test('no active span, traceparent: child of traceparent, no links', async () => {
    await make('push').withMessageSpan(input(TRACEPARENT), async () => 'ack');
    const span = spanExporter.getFinishedSpans()[0];
    expect(span.parentSpanContext?.spanId).toBe('00f067aa0ba902b7');
    expect(span.links).toHaveLength(0);
  });
});

describe('recordPushRejected', () => {
  test('counts rejections with status, reason and delivery', async () => {
    make('push').recordPushRejected(401, 'invalid-token');
    const dps = await points('werken.push.rejected');
    expect(dps).toHaveLength(1);
    expect(dps[0].attributes).toEqual({ status: 401, reason: 'invalid-token', delivery: 'push' });
  });
});

describe('flush', () => {
  test('force-flushes the meter provider and the tracer provider delegate', async () => {
    const meterSpy = vi.spyOn(meterProvider, 'forceFlush');
    const traceSpy = vi.spyOn(tracerProvider, 'forceFlush');
    await make('push').flush(1000);
    expect(meterSpy).toHaveBeenCalledOnce();
    expect(traceSpy).toHaveBeenCalledOnce();
  });

  test('resolves when forceFlush rejects', async () => {
    vi.spyOn(meterProvider, 'forceFlush').mockRejectedValue(new Error('boom'));
    vi.spyOn(tracerProvider, 'forceFlush').mockRejectedValue(new Error('boom'));
    await expect(make('push').flush(1000)).resolves.toBeUndefined();
  });

  test('resolves within the timeout when forceFlush never settles', async () => {
    vi.spyOn(meterProvider, 'forceFlush').mockReturnValue(new Promise(() => {}));
    vi.spyOn(tracerProvider, 'forceFlush').mockReturnValue(new Promise(() => {}));
    const started = Date.now();
    await make('push').flush(200);
    expect(Date.now() - started).toBeLessThan(1000);
  });

  test('disabled facade: flush resolves and recordPushRejected is a no-op', async () => {
    const t = createTelemetry({ enabled: false, serviceName: 'orders' });
    await expect(t.flush(100)).resolves.toBeUndefined();
    expect(() => t.recordPushRejected(401, 'x')).not.toThrow();
  });
});
