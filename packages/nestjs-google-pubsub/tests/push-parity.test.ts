import 'reflect-metadata';
import { context, propagation, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from '@opentelemetry/sdk-trace-base';
import { Controller, Injectable, Module } from '@nestjs/common';
import { Ctx, EventPattern, Payload } from '@nestjs/microservices';
import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from 'vitest';
import { createWerkenTestHarness } from '@werken/nestjs-google-pubsub/testing';
import { TerminalEventError } from '@werken/nestjs-google-pubsub';
import { DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS } from '@werken/nestjs-google-pubsub/internal';
import type { CloudEventContext, PushFormat } from '@werken/nestjs-google-pubsub';
import type { WerkenTestHarness } from '@werken/nestjs-google-pubsub/testing';

/**
 * The promise push delivery makes: a handler cannot tell which mode delivered its event. Every
 * scenario runs once per mode through the published harness — pull through the in-memory
 * subscription, push through real HTTP in both request formats — and the final test asserts that
 * what the handler saw, how each message settled and the spans it produced are identical.
 *
 * The module is copied from tests/harness.test.ts rather than imported, since importing a test file
 * would register its tests here too. The one change: the consumer records every call on entry, so
 * a handler that throws still counts as called.
 */

const TYPE = 'com.example.thing.happened.v1';
// Fixed, so ce-time and the publish time agree across modes and the records can be deep-compared.
const NOW = new Date('2026-12-13T10:00:00.123Z');

/** What a `{ hold: true }` payload's handler waits on, so a test can keep it in flight. */
let held: Promise<void> = Promise.resolve();

@Injectable()
class ThingStore {
  readonly saved: Array<{ data: unknown; ctx: CloudEventContext }> = [];
  save(data: unknown, ctx: CloudEventContext) {
    this.saved.push({ data, ctx });
  }
}

@Controller()
class ThingConsumer {
  constructor(private readonly store: ThingStore) {}

  @EventPattern(TYPE)
  onThingHappened(@Payload() data: unknown, @Ctx() ctx: CloudEventContext) {
    this.store.save(data, ctx);
    if ((data as { hold?: boolean }).hold) return held;
    if ((data as { explode?: boolean }).explode) throw new Error('transient');
    if ((data as { terminal?: boolean }).terminal)
      throw new TerminalEventError('will never resolve');
  }
}

@Module({ controllers: [ThingConsumer], providers: [ThingStore] })
class WorkerModule {}

type Mode = readonly ['pull', undefined] | readonly ['push', PushFormat];
const MODES: readonly Mode[] = [
  ['pull', undefined],
  ['push', 'wrapped'],
  ['push', 'unwrapped'],
];

interface ScenarioRecord {
  readonly calls: ReadonlyArray<{ data: unknown; ctx: Omit<CloudEventContext, 'raw'> }>;
  readonly acked: readonly string[];
  readonly nacked: readonly string[];
  readonly deadLettered: ReadonlyArray<{ id: string; stage: string; reason: string }>;
  readonly spans: ReadonlyArray<{ name: string; kind: number; attributes: object }>;
}

type Scenario = readonly [name: string, run: (harness: WerkenTestHarness) => Promise<void>];
const SCENARIOS: readonly Scenario[] = [
  ['success', (h) => h.emit(TYPE, { hello: 'world' }, { id: 'success-1' })],
  ['the handler throws', (h) => h.emit(TYPE, { explode: true }, { id: 'throws-1' })],
  ['a terminal failure', (h) => h.emit(TYPE, { terminal: true }, { id: 'terminal-1' })],
  [
    'the same id twice',
    async (h) => {
      await h.emit(TYPE, { hello: 'world' }, { id: 'duplicate-1' });
      await h.emit(TYPE, { hello: 'world' }, { id: 'duplicate-1' });
    },
  ],
  ['an unhandled type', (h) => h.emit('com.example.unrelated.v1', {}, { id: 'unhandled-1' })],
  ['an envelope without ce-id', (h) => h.emitRaw({ 'ce-specversion': '1.0' }, '{}')],
  [
    'every delivery option',
    (h) =>
      h.emit(
        TYPE,
        { hello: 'world' },
        {
          id: 'options-1',
          subject: 'thing-42',
          deliveryAttempt: 3,
          orderingKey: 'k',
          extensions: { tenant: 't1' },
        },
      ),
  ],
  // Unwrapped carries attributes and the ordering key as HTTP headers, which are bytes; Pub/Sub
  // sends them as UTF-8 and the decoder reads them back as such, so a non-ASCII value must survive
  // the round trip intact.
  [
    'a non-ASCII subject and ordering key',
    (h) =>
      h.emit(
        TYPE,
        { city: 'Zürich' },
        { id: 'utf8-1', subject: 'Zürich €', orderingKey: 'Straße-€' },
      ),
  ],
];

/** Per-scenario outcome checks that hold in every mode, so a parity of two wrong answers fails. */
const EXPECTED: Record<string, (r: ScenarioRecord) => void> = {
  success: (r) => {
    expect(r.calls).toHaveLength(1);
    expect(r.acked).toEqual(['success-1']);
    // Pins that spans are recorded at all, so span parity cannot pass by comparing two empty lists.
    expect(r.spans.map((s) => s.name)).toEqual([
      'werken.decode',
      'werken.handler',
      'werken-harness-subscription process',
    ]);
  },
  'the handler throws': (r) => {
    expect(r.calls).toHaveLength(1);
    expect(r.nacked).toEqual(['throws-1']);
    expect(r.acked).toEqual([]);
  },
  'a terminal failure': (r) => {
    expect(r.deadLettered.map((d) => [d.id, d.stage])).toEqual([['terminal-1', 'handler']]);
    expect(r.deadLettered[0].reason).toContain('will never resolve');
    expect(r.nacked).toEqual([]);
  },
  'the same id twice': (r) => {
    expect(r.calls).toHaveLength(1);
    expect(r.acked).toEqual(['duplicate-1', 'duplicate-1']);
  },
  'an unhandled type': (r) => {
    expect(r.calls).toHaveLength(0);
    expect(r.acked).toEqual(['unhandled-1']);
  },
  'an envelope without ce-id': (r) => {
    expect(r.calls).toHaveLength(0);
    expect(r.deadLettered.map((d) => [d.id, d.stage])).toEqual([['harness-1', 'envelope']]);
    expect(r.deadLettered[0].reason).toMatch(/ce-id/);
    expect(r.nacked).toEqual([]);
  },
  'every delivery option': (r) => {
    expect(r.calls).toHaveLength(1);
    const { ctx } = r.calls[0];
    expect(ctx.subject).toBe('thing-42');
    expect(ctx.deliveryAttempt).toBe(3);
    expect(ctx.orderingKey).toBe('k');
    expect({ ...ctx.extensions }).toEqual({ tenant: 't1' });
    expect(ctx.subscription).toBe('werken-harness-subscription');
  },
  'a non-ASCII subject and ordering key': (r) => {
    expect(r.calls).toHaveLength(1);
    expect(r.calls[0].ctx.subject).toBe('Zürich €');
    expect(r.calls[0].ctx.orderingKey).toBe('Straße-€');
    expect(r.calls[0].data).toEqual({ city: 'Zürich' });
  },
};

const spanExporter = new InMemorySpanExporter();

beforeAll(() => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  trace.setGlobalTracerProvider(
    new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(spanExporter)] }),
  );
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
});

afterAll(() => {
  trace.disable();
  propagation.disable();
  context.disable();
});

const records = new Map<string, Map<string, ScenarioRecord>>();
const without = <T extends object, K extends keyof T>(value: T, key: K): Omit<T, K> =>
  Object.fromEntries(Object.entries(value).filter(([k]) => k !== key)) as Omit<T, K>;
const modeName = ([delivery, format]: Mode) =>
  format === undefined ? delivery : `${delivery} (${format})`;

describe.each(MODES)('%s delivery, %s', (delivery, pushFormat) => {
  const mode: Mode = pushFormat === undefined ? ['pull', undefined] : ['push', pushFormat];

  test.each(SCENARIOS)('%s', async (name, run) => {
    spanExporter.reset();
    const harness = await createWerkenTestHarness({
      module: WorkerModule,
      delivery,
      pushFormat,
      now: () => NOW,
    });
    try {
      await run(harness);
    } finally {
      // Closed before the spans are read: close() waits for in-flight work, so every span the
      // message produced has ended by the time the exporter is inspected.
      await harness.close();
    }

    if (delivery === 'push') {
      // Proves the messages went over HTTP rather than the in-memory subscription.
      expect(harness.pushUrl).toMatch(/^http:\/\/127\.0\.0\.1:\d+\/internal\/pubsub\/push$/);
      for (const r of harness.acked) expect(r.status).toBe(204);
      for (const r of harness.nacked) expect(r.status).toBe(500);
    } else {
      expect(harness.pushUrl).toBeUndefined();
      for (const r of [...harness.acked, ...harness.nacked]) expect(r.status).toBeUndefined();
    }

    const spans = spanExporter.getFinishedSpans();
    for (const span of spans.filter((s) => s.name.endsWith(' process'))) {
      expect(span.attributes['werken.delivery']).toBe(delivery === 'push' ? 'push' : undefined);
    }

    const record: ScenarioRecord = {
      // raw is the transport's own message object, which necessarily differs by mode.
      calls: harness
        .get<ThingStore>(ThingStore)
        .saved.map(({ data, ctx }) => ({ data, ctx: without(ctx, 'raw') })),
      acked: harness.acked.map((r) => r.id),
      nacked: harness.nacked.map((r) => r.id),
      deadLettered: harness.deadLettered.map((r) => ({
        id: r.id,
        stage: r.stage,
        reason: r.reason,
      })),
      // The delivery attribute is the one intended difference, so it is the one thing left out.
      spans: spans.map((s) => ({
        name: s.name,
        kind: s.kind,
        attributes: without(s.attributes, 'werken.delivery'),
      })),
    };
    EXPECTED[name](record);

    const byScenario = records.get(modeName(mode)) ?? new Map<string, ScenarioRecord>();
    byScenario.set(name, record);
    records.set(modeName(mode), byScenario);
  });
});

test('modes are indistinguishable to handlers', () => {
  const pull = records.get('pull');
  expect(pull?.size).toBe(SCENARIOS.length);
  for (const mode of MODES.slice(1)) {
    const push = records.get(modeName(mode));
    expect(push?.size, modeName(mode)).toBe(SCENARIOS.length);
    for (const [name] of SCENARIOS) {
      expect(push?.get(name), `${modeName(mode)}: ${name}`).toStrictEqual(pull?.get(name));
    }
  }
});

describe('harness delivery selection', () => {
  const saved = {
    harness: process.env.WERKEN_HARNESS_DELIVERY,
    transport: process.env.WERKEN_DELIVERY,
  };
  const restore = (name: string, value: string | undefined) => {
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
  };
  let harness: WerkenTestHarness | undefined;

  afterEach(async () => {
    await harness?.close();
    harness = undefined;
    restore('WERKEN_HARNESS_DELIVERY', saved.harness);
    restore('WERKEN_DELIVERY', saved.transport);
  });

  test('WERKEN_HARNESS_DELIVERY selects push when no delivery option is given', async () => {
    process.env.WERKEN_HARNESS_DELIVERY = 'push';
    harness = await createWerkenTestHarness({ module: WorkerModule });

    await harness.emit(TYPE, { hello: 'world' });

    expect(harness.pushUrl).toBeDefined();
    expect(harness.acked.map((r) => r.status)).toEqual([204]);
  });

  // WERKEN_DELIVERY configures deployments. Left set in a shell, it must not flip a test's mode.
  test('WERKEN_DELIVERY alone does not change the harness mode', async () => {
    delete process.env.WERKEN_HARNESS_DELIVERY;
    process.env.WERKEN_DELIVERY = 'push';
    harness = await createWerkenTestHarness({ module: WorkerModule });

    await harness.emit(TYPE, { hello: 'world' });

    expect(harness.pushUrl).toBeUndefined();
    expect(harness.acked).toHaveLength(1);
  });

  test('an explicit delivery option wins over WERKEN_HARNESS_DELIVERY', async () => {
    process.env.WERKEN_HARNESS_DELIVERY = 'push';
    harness = await createWerkenTestHarness({ module: WorkerModule, delivery: 'pull' });

    expect(harness.pushUrl).toBeUndefined();
  });

  test('an invalid WERKEN_HARNESS_DELIVERY is refused, naming the variable', async () => {
    process.env.WERKEN_HARNESS_DELIVERY = 'psuh';

    await expect(createWerkenTestHarness({ module: WorkerModule })).rejects.toThrow(
      'werken: WERKEN_HARNESS_DELIVERY must be one of pull, push, got "psuh"',
    );
  });

  // Without ce-specversion an unwrapped request is not recognisable, so the route answers 400 where
  // the wrapped format reaches the pipeline and is dead-lettered. The per-emit format must win.
  test('the per-emit pushFormat overrides the harness default', async () => {
    harness = await createWerkenTestHarness({
      module: WorkerModule,
      delivery: 'push',
      pushFormat: 'wrapped',
    });
    const attributes = { 'ce-id': 'no-version', 'ce-type': TYPE };

    await harness.emitRaw(attributes, '{}');
    await harness.emitRaw(attributes, '{}', { pushFormat: 'unwrapped' });

    expect(harness.deadLettered.map((r) => r.stage)).toEqual(['envelope']);
    expect(harness.acked.map((r) => r.status)).toEqual([204]);
    expect(harness.nacked.map((r) => r.status)).toEqual([400]);
  });

  // Pub/Sub assigns a message id whatever the envelope holds, so an empty ce-id is the pipeline's
  // to judge, not a request the route refuses for missing metadata.
  test.each(['wrapped', 'unwrapped'] as const)(
    'an empty ce-id still reaches the pipeline (%s)',
    async (pushFormat) => {
      harness = await createWerkenTestHarness({
        module: WorkerModule,
        delivery: 'push',
        pushFormat,
      });

      await harness.emitRaw({ 'ce-specversion': '1.0', 'ce-id': '', 'ce-type': TYPE }, '{}');

      expect(harness.nacked).toEqual([]);
      expect(harness.deadLettered.map((r) => r.stage)).toEqual(['envelope']);
    },
  );
});

describe('drain in push mode', () => {
  let harness: WerkenTestHarness | undefined;
  let release: () => void = () => {};

  afterEach(async () => {
    vi.useRealTimers();
    release();
    await harness?.close();
    harness = undefined;
  });

  // The harness does not expose the drain timeout, so the clock is advanced past the default
  // instead. Faked only once the request is in the handler, and only setTimeout, so the HTTP
  // exchange itself runs on real time.
  test('a request still running at the drain timeout is answered 503 and filed as nacked', async () => {
    held = new Promise<void>((resolve) => (release = resolve));
    harness = await createWerkenTestHarness({ module: WorkerModule, delivery: 'push' });
    const store = harness.get<ThingStore>(ThingStore);

    const emitted = harness.emit(TYPE, { hold: true }, { id: 'held-1' });
    await vi.waitFor(() => expect(store.saved).toHaveLength(1));

    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    const drained = harness.drain();
    await vi.advanceTimersByTimeAsync(DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS);
    vi.useRealTimers();
    await drained;
    await emitted;

    expect(harness.nacked.map((r) => [r.id, r.status])).toEqual([['held-1', 503]]);
    expect(harness.acked).toEqual([]);
  });
});
