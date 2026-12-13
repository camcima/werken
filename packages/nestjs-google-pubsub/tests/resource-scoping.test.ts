import { EventEmitter } from 'node:events';
import { metrics } from '@opentelemetry/api';
import {
  AggregationTemporality,
  InMemoryMetricExporter,
  MeterProvider,
  PeriodicExportingMetricReader,
} from '@opentelemetry/sdk-metrics';
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { WerkenPubSubTransport } from '@werken/nestjs-google-pubsub';

class FakeSubscription extends EventEmitter {
  close = vi.fn(async () => {});
}

function fakeClient(exists = true) {
  const subscription = new FakeSubscription();
  const names: string[] = [];
  const topicNames: string[] = [];
  return {
    subscription,
    names,
    topicNames,
    client: {
      subscription: vi.fn((name: string) => {
        names.push(name);
        return Object.assign(subscription, { exists: vi.fn(async () => [exists] as [boolean]) });
      }),
      topic: vi.fn((name: string) => {
        topicNames.push(name);
        return { publishMessage: vi.fn(async () => undefined) };
      }),
      close: vi.fn(async () => {}),
    },
  };
}

/**
 * Startup refuses a transport with no handlers, so a test about something else registers one for a
 * type it never sends. A message of any other type is still unmatched.
 */
function withAHandler(transport: WerkenPubSubTransport): WerkenPubSubTransport {
  if (transport.getHandlers().size === 0) {
    transport.addHandler('com.example.never-sent.v1', (() => {}) as never, true);
  }
  return transport;
}

const listen = (transport: WerkenPubSubTransport) =>
  new Promise<unknown>((resolve) =>
    withAHandler(transport).listen((error?: unknown) => resolve(error)),
  );

const originalEnv = process.env.NODE_ENV;
afterEach(() => {
  process.env.NODE_ENV = originalEnv;
});

describe('subscription scoping', () => {
  test('subscribes to the unscoped name when no prefix is set', async () => {
    const { client, names } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      createClient: () => client,
    });

    await listen(transport);

    expect(names[0]).toBe('orders-consumer');
  });

  test('subscribes to the scoped name when a prefix is set', async () => {
    const { client, names } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      createClient: () => client,
    });

    await listen(transport);

    expect(names[0]).toBe('alice-orders-consumer');
  });

  // A scoped consumer reading from an unscoped dead-letter topic would write into the shared one.
  test('scopes the dead-letter topic too', async () => {
    const { client, topicNames, subscription } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      deadLetterTopic: 'orders-dead-letters',
      resourcePrefix: 'alice',
      createClient: () => client,
    });

    await listen(transport);
    subscription.emit('message', {
      id: 'm1',
      attributes: { 'ce-specversion': '1.0' },
      data: Buffer.from('{}'),
      publishTime: new Date(),
      ack: vi.fn(),
      nack: vi.fn(),
    });
    await new Promise((r) => setImmediate(r));
    await new Promise((r) => setImmediate(r));

    expect(topicNames[0]).toBe('alice-orders-dead-letters');
  });

  test('warns at startup that names are being rewritten', async () => {
    const { client } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      createClient: () => client,
    });
    const warnings: string[] = [];
    vi.spyOn(transport['logger'], 'warn').mockImplementation(
      (m: unknown) => void warnings.push(String(m)),
    );

    await listen(transport);

    expect(warnings.join('\n')).toMatch(/resourcePrefix/);
    expect(warnings.join('\n')).toMatch(/subscribing to "alice-orders-consumer"/);
  });

  // Push never subscribes, so the warning must not claim it does.
  test('in push mode the warning names the expected subscription without subscribing', async () => {
    const { client, names } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      delivery: 'push',
      push: { auth: { enabled: false } },
      createClient: () => client,
    });
    const warnings: string[] = [];
    vi.spyOn(transport['logger'], 'warn').mockImplementation(
      (m: unknown) => void warnings.push(String(m)),
    );

    await listen(transport);
    await transport.close();

    const text = warnings.join('\n');
    expect(text).toMatch(/expecting push deliveries for "alice-orders-consumer"/);
    expect(text).not.toMatch(/subscribing to/);
    expect(names).toEqual([]);
  });
});

// The prefix is resolved during startup, but the pipeline was built from the raw option, so a
// handler and the dead-letter provenance both named a subscription that had not delivered anything.
describe('the resolved name is what the pipeline reports', () => {
  const scoped = (client: unknown, extra: Record<string, unknown> = {}) =>
    new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      createClient: () => client as never,
      ...extra,
    });

  const emit = async (subscription: EventEmitter, attributes: Record<string, string>) => {
    subscription.emit('message', {
      id: 'm1',
      attributes,
      data: Buffer.from('{}'),
      publishTime: new Date(),
      ack: vi.fn(),
      nack: vi.fn(),
    });
    await new Promise((r) => setImmediate(r));
    await new Promise((r) => setImmediate(r));
  };

  const VALID = {
    'ce-specversion': '1.0',
    'ce-id': '01931b7c-3f2a-7000-8000-000000000001',
    'ce-source': 'https://example.test/service',
    'ce-type': 'com.example.thing.happened.v1',
  };

  test('gives the handler the subscription it actually read from', async () => {
    const { client, subscription } = fakeClient();
    const transport = scoped(client);
    let seen: string | undefined;
    transport.addHandler(
      VALID['ce-type'],
      ((_data: unknown, ctx: { subscription: string }) => {
        seen = ctx.subscription;
      }) as never,
      true,
    );

    await listen(transport);
    await emit(subscription, VALID);

    expect(seen).toBe('alice-orders-consumer');
  });

  test('names the scoped subscription in dead-letter provenance', async () => {
    const published: Array<Record<string, string>> = [];
    const { client, subscription } = fakeClient();
    client.topic = vi.fn(() => ({
      publishMessage: vi.fn(async (m: { attributes: Record<string, string> }) => {
        published.push(m.attributes);
        return undefined;
      }),
    })) as never;
    const transport = scoped(client, { deadLetterTopic: 'orders-dead-letters' });

    await listen(transport);
    // No ce-id, so this fails envelope validation and is dead-lettered.
    await emit(subscription, { 'ce-specversion': '1.0' });

    expect(published[0]?.['werken-dl-source-subscription']).toBe('alice-orders-consumer');
  });
});

describe('startup failures', () => {
  test('fails when the scoped subscription does not exist, naming it exactly', async () => {
    // The library never provisions resources, so a missing scoped subscription must be a loud
    // startup failure rather than a consumer that sits there receiving nothing.
    const { client } = fakeClient(false);
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      createClient: () => client,
    });

    const error = await listen(transport);

    expect(String(error)).toMatch(/alice-orders-consumer/);
    expect(String(error)).toMatch(/does not exist/i);
  });

  // The client and subscription are created before the existence check, so a failure past that
  // point used to leave the SDK's gRPC channels, retry timers and credentials-backed client alive.
  // Repeated bootstrap attempts — a crash loop, a test suite — then stack them up.
  test('closes what it created when the scoped subscription is missing', async () => {
    const { client, subscription } = fakeClient(false);
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      createClient: () => client,
    });

    expect(String(await listen(transport))).toMatch(/does not exist/i);

    expect(subscription.close).toHaveBeenCalledTimes(1);
    expect(client.close).toHaveBeenCalledTimes(1);
  });

  test('closes the client when the existence check itself throws', async () => {
    const { client, subscription } = fakeClient();
    client.subscription = vi.fn(() =>
      Object.assign(subscription, {
        exists: vi.fn(async () => {
          throw new Error('permission denied');
        }),
      }),
    ) as never;
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      createClient: () => client,
    });

    expect(String(await listen(transport))).toMatch(/permission denied/);

    expect(subscription.close).toHaveBeenCalledTimes(1);
    expect(client.close).toHaveBeenCalledTimes(1);
  });

  test('fails on an invalid prefix rather than at first publish', async () => {
    const { client } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'not valid',
      createClient: () => client,
    });

    expect(String(await listen(transport))).toMatch(/not valid-orders-consumer/);
  });

  test('refuses to scope in production', async () => {
    process.env.NODE_ENV = 'production';
    const { client } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      createClient: () => client,
    });

    expect(String(await listen(transport))).toMatch(/production/i);
  });

  test('allows scoping in production behind the explicit escape hatch', async () => {
    process.env.NODE_ENV = 'production';
    const { client, names } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      allowUnsafeResourcePrefix: true,
      createClient: () => client,
    });

    expect(await listen(transport)).toBeUndefined();
    expect(names[0]).toBe('alice-orders-consumer');
  });

  test('does not check existence when no prefix is set, so production start is unchanged', async () => {
    process.env.NODE_ENV = 'production';
    const { client } = fakeClient(false);
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      createClient: () => client,
    });

    expect(await listen(transport)).toBeUndefined();
  });
});

/**
 * Negative, zero, NaN and non-integer values used to be accepted and only surfaced later as
 * surprising SDK, timer or SQL behaviour — a flow-control limit of NaN, an ack deadline of -1. The
 * option path is named exactly, because "invalid configuration" tells you nothing when a transport
 * has a dozen numbers in it.
 */
describe('numeric option validation', () => {
  const listenTo = async (options: Record<string, unknown>) => {
    const { client } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 's',
      createClient: () => client,
      ...options,
    });
    return String(await listen(transport));
  };

  test.each([
    ['flowControl.maxOutstandingMessages', { flowControl: { maxOutstandingMessages: 0 } }],
    ['flowControl.maxOutstandingBytes', { flowControl: { maxOutstandingBytes: -1 } }],
    ['streaming.maxStreams', { streaming: { maxStreams: 0 } }],
    ['ackDeadline.initialMs', { ackDeadline: { initialMs: Number.NaN } }],
    ['ackDeadline.maxExtensionMs', { ackDeadline: { maxExtensionMs: -5 } }],
    ['shutdownDrainTimeoutMs', { shutdownDrainTimeoutMs: -1 }],
    ['idempotency.ttlMs', { idempotency: { ttlMs: 0 } }],
    [
      'schemaRegistry.cacheTtlMs',
      { schemaRegistry: { readerTypeFor: (): undefined => undefined, cacheTtlMs: -1 } },
    ],
    [
      'schemaRegistry.maxCachedRevisions',
      { schemaRegistry: { readerTypeFor: (): undefined => undefined, maxCachedRevisions: 0 } },
    ],
  ])('rejects an invalid %s, naming it', async (path, options) => {
    expect(await listenTo(options)).toContain(path);
  });

  test('rejects a non-integer count rather than letting the SDK round it', async () => {
    expect(await listenTo({ flowControl: { maxOutstandingMessages: 2.5 } })).toContain(
      'maxOutstandingMessages',
    );
  });

  // The TTL is bound into SQL as `$4::bigint`, which accepts an integer literal only. A fraction,
  // or anything String() renders in exponent form, fails every tryRecord — and the pipeline acks
  // after a failed record, so de-duplication would be silently off rather than visibly broken.
  test.each([[1000.5], [1e21]])(
    'rejects an idempotency.ttlMs of %s that the SQL store cannot bind',
    async (ttlMs) => {
      expect(await listenTo({ idempotency: { consumer: 'c', ttlMs } })).toContain(
        'idempotency.ttlMs',
      );
    },
  );
});

/**
 * The consumer is a third of the idempotency key. A missing or blank one used to fall back to a
 * shared default, so two services that both lost theirs would de-duplicate against each other and
 * each ack events only the other had processed.
 */
describe('idempotency.consumer validation', () => {
  const listenTo = async (idempotency: Record<string, unknown>) => {
    const { client } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 's',
      createClient: () => client as never,
      idempotency,
    } as never);
    transport.addHandler('com.example.thing.v1', (() => {}) as never, true);
    return String(await listen(transport));
  };
  const store = { has: async () => false, tryRecord: async () => true };

  test.each([
    ['missing', { store }],
    ['empty', { consumer: '', store }],
    ['whitespace-only', { consumer: '  ', store }],
    ['not a string', { consumer: 42, store }],
  ])('rejects a %s consumer', async (_label, idempotency) => {
    expect(await listenTo(idempotency)).toContain('idempotency.consumer');
  });

  test('accepts a named consumer', async () => {
    expect(await listenTo({ consumer: 'orders', store })).toBe('undefined');
  });
});

/**
 * Rejection policies are a closed set, but they often arrive from env vars or JSON config where the
 * union type is not enforced. An unknown value used to fall through to dead-letter semantics, so a
 * typo like "acknowledge" quietly dead-lettered (or, with no topic, nacked forever) every message
 * it was meant to drop.
 */
describe('rejection policy validation', () => {
  const listenTo = async (options: Record<string, unknown>) => {
    const { client } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 's',
      createClient: () => client,
      deadLetterTopic: 'dl',
      ...options,
    });
    return String(await listen(transport));
  };

  test.each([
    ['onUnhandledPattern', { onUnhandledPattern: 'acknowledge' }],
    ['validation.onInvalidEnvelope', { validation: { onInvalidEnvelope: 'ACK' } }],
    ['validation.onDecodeFailure', { validation: { onDecodeFailure: 'nak' } }],
    ['validation.onSchemaUnavailable', { validation: { onSchemaUnavailable: 'deadletter' } }],
  ])('rejects an unknown %s, naming it', async (path, options) => {
    expect(await listenTo(options)).toContain(path);
  });

  test.each([['ack'], ['nack'], ['dead-letter']])('accepts %s', async (policy) => {
    expect(
      await listenTo({
        onUnhandledPattern: policy,
        validation: {
          onInvalidEnvelope: policy,
          onDecodeFailure: policy,
          onSchemaUnavailable: policy,
        },
      }),
    ).toBe('undefined');
  });

  // Asking for dead-letter explicitly and supplying nowhere to send it is a contradiction the
  // pipeline can only answer by nacking forever. The defaults are deliberately left alone: without a
  // topic they nack by documented design, and refusing them would break every topic-less consumer.
  test.each([
    ['onUnhandledPattern', { onUnhandledPattern: 'dead-letter' }],
    ['validation.onInvalidEnvelope', { validation: { onInvalidEnvelope: 'dead-letter' } }],
    ['validation.onDecodeFailure', { validation: { onDecodeFailure: 'dead-letter' } }],
    ['validation.onSchemaUnavailable', { validation: { onSchemaUnavailable: 'dead-letter' } }],
  ])('rejects an explicit dead-letter %s with no deadLetterTopic', async (path, options) => {
    const error = await listenTo({ deadLetterTopic: undefined, ...options });
    expect(error).toContain(path);
    expect(error).toContain('deadLetterTopic');
  });

  // A blank env var (`PUBSUB_DEAD_LETTER_TOPIC=`) arrives as "", not undefined. It used to pass this
  // check and build a publisher for a topic with no name, so every dead-letter failed and nacked.
  test.each([[''], ['   ']])('rejects a blank deadLetterTopic %j', async (deadLetterTopic) => {
    const error = await listenTo({ deadLetterTopic });
    expect(error).toContain('deadLetterTopic');
    expect(error).toMatch(/blank/);
  });

  test('still starts with the default policies and no deadLetterTopic', async () => {
    expect(await listenTo({ deadLetterTopic: undefined })).toBe('undefined');
  });

  test('accepts the defaults', async () => {
    const { client } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 's',
      createClient: () => client,
    });

    expect(await listen(transport)).toBeUndefined();
  });
});

/**
 * Everything that names the subscription must name the one that actually delivered the message.
 * `CloudEventContext.subscription`, dead-letter provenance and the received/outcome metrics all
 * already report the resolved name; an in-flight series labelled with the raw one is a gauge that
 * joins to nothing.
 *
 * Asserted through a global MeterProvider rather than a telemetry double, because the thing under
 * test is which string the transport passes — a fake would take that string on trust.
 */
describe('telemetry labelling under a prefix', () => {
  let exporter: InMemoryMetricExporter;
  let reader: PeriodicExportingMetricReader;
  let meterProvider: MeterProvider;

  beforeEach(() => {
    exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
    reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 60_000 });
    meterProvider = new MeterProvider({ readers: [reader] });
    metrics.setGlobalMeterProvider(meterProvider);
  });

  afterEach(async () => {
    metrics.disable();
    await meterProvider.shutdown();
  });

  test('labels in-flight with the resolved subscription name', async () => {
    const { client, subscription } = fakeClient();
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 'orders-consumer',
      resourcePrefix: 'alice',
      createClient: () => client,
    });
    vi.spyOn(transport['logger'], 'warn').mockImplementation(() => {});

    await listen(transport);
    subscription.emit('message', {
      id: 'm1',
      attributes: {
        'ce-specversion': '1.0',
        'ce-id': '01931b7c-3f2a-7000-8000-000000000001',
        'ce-source': 'https://example.test/service',
        'ce-type': 'com.example.thing.happened.v1',
      },
      data: Buffer.from('{}'),
      publishTime: new Date(),
      deliveryAttempt: 1,
      orderingKey: '',
      ack: vi.fn(),
      nack: vi.fn(),
    });
    await new Promise((r) => setImmediate(r));

    await reader.forceFlush();
    const points = exporter
      .getMetrics()
      .flatMap((m) => m.scopeMetrics.flatMap((s) => s.metrics))
      .find((m) => m.descriptor.name === 'werken.messages.inflight')?.dataPoints;

    expect(points?.map((p) => p.attributes.subscription)).toEqual(['alice-orders-consumer']);
  });
});
