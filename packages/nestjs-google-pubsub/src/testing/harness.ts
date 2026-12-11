import { EventEmitter } from 'node:events';
import { Test } from '@nestjs/testing';
import type { TestingModuleBuilder } from '@nestjs/testing';
import type { INestMicroservice } from '@nestjs/common';
import { toPubSubAttributes } from '@werken/cloudevents';
import { WerkenPubSubTransport } from '../transport.js';
import { InMemoryIdempotencyStore } from '../idempotency.js';
import type { WerkenTransportOptions } from '../options.js';
import type { PubSubClientLike, SubscriptionLike } from '../options.js';
import type { DeadLetterStage } from '../dead-letter.js';
import type { IncomingMessage } from '../types.js';

/** A message the harness pushed through the transport, with the outcome it reached. */
export interface HarnessRecord {
  readonly type?: string;
  readonly id: string;
  readonly attributes: Readonly<Record<string, string>>;
  readonly body: string;
}

export interface DeadLetteredRecord extends HarnessRecord {
  readonly reason: string;
  readonly stage: DeadLetterStage;
}

export interface EmitOptions {
  readonly id?: string;
  readonly source?: string;
  readonly subject?: string;
  readonly time?: Date;
  readonly dataschema?: string;
  readonly datacontenttype?: string;
  readonly deliveryAttempt?: number;
  readonly orderingKey?: string;
  readonly extensions?: Record<string, string>;
}

export interface WerkenTestHarnessOptions {
  /** The Nest module under test — normally the worker module. */
  // oxlint-disable-next-line typescript/no-explicit-any -- matches Nest's own module typing
  readonly module: any;
  /** Provider overrides, so ports can be replaced with fakes. */
  // oxlint-disable-next-line typescript/no-explicit-any -- provider tokens are untyped in Nest
  readonly overrides?: Array<{ provide: any; useValue: any }>;
  /**
   * Schema handling. `passthrough` — the only mode — sends payloads as plain JSON with no schema
   * resolution, which is what most consumer tests want. Exercise real Avro decoding against the
   * emulator instead; see tests/integration/schema.integration.test.ts.
   */
  readonly schemas?: 'passthrough';
  /** Default `ce-source` for emitted events. */
  readonly source?: string;
  /**
   * Deterministic clock. Drives `ce-time` and the Pub/Sub publish time on emitted messages, and the
   * default in-memory idempotency store, so advancing it past `idempotency.ttlMs` lets a test watch
   * a processed marker expire.
   *
   * It does not drive event lateness: that is a telemetry histogram, and the harness deliberately
   * surfaces no telemetry — assert lateness against a real Telemetry in a unit test instead.
   */
  readonly now?: () => Date;
  /** Validation policies, so rejection behaviour can be asserted. */
  readonly validation?: WerkenTransportOptions['validation'];
  /** What to do with an event no handler matches. Default 'ack'. */
  readonly onUnhandledPattern?: WerkenTransportOptions['onUnhandledPattern'];
  /** Duplicate suppression. Defaults to a fresh in-memory store per harness. */
  readonly idempotency?: WerkenTransportOptions['idempotency'];
}

export interface WerkenTestHarness {
  emit(type: string, data: unknown, options?: EmitOptions): Promise<void>;
  /**
   * Emits an envelope `emit` cannot express — a missing attribute, an unsupported specversion, a
   * body that is not JSON. Takes the same delivery options, since how a malformed message behaves
   * is often exactly what depends on the attempt or the ordering key.
   */
  emitRaw(
    attributes: Record<string, string>,
    body: Buffer | string,
    options?: EmitOptions,
  ): Promise<void>;
  readonly acked: readonly HarnessRecord[];
  readonly nacked: readonly HarnessRecord[];
  /** Messages the pipeline sent to the dead-letter topic, with the reason and stage. */
  readonly deadLettered: readonly DeadLetteredRecord[];
  /** Resolve a provider from the testing module — useful for asserting on fakes. */
  get<T>(token: unknown): T;
  /** Simulate the shutdown drain: stop taking messages and wait for in-flight handlers. */
  drain(): Promise<void>;
  close(): Promise<void>;
}

/** In-memory stand-in for a Pub/Sub subscription. No broker, no network, no credentials. */
class InMemorySubscription extends EventEmitter implements SubscriptionLike {
  close(): void {
    this.removeAllListeners();
  }
}

const DEFAULT_SOURCE = 'https://harness.test/consumer';

export async function createWerkenTestHarness(
  options: WerkenTestHarnessOptions,
): Promise<WerkenTestHarness> {
  const acked: HarnessRecord[] = [];
  const nacked: HarnessRecord[] = [];
  const deadLettered: DeadLetteredRecord[] = [];
  const now = options.now ?? (() => new Date());
  const source = options.source ?? DEFAULT_SOURCE;

  const subscription = new InMemorySubscription();
  /**
   * In-flight records, so a dead-letter publish can be attributed back to the message it came from.
   *
   * Correlated by identity rather than held in a single slot: `Promise.all` over several `emit()`
   * calls is the natural way to test concurrent and duplicate delivery, and one slot would credit
   * every dead-letter to whichever message was emitted last. The dead-lettered message carries the
   * original attributes and body, which is enough to find its record.
   *
   * The value is a queue, so two genuinely indistinguishable messages — same ce-id, same body —
   * still produce two records rather than one.
   *
   * JSON rather than a delimiter, for the same reason `idempotencyKeyToString` uses it: `ce-id` is
   * producer-controlled and the body is arbitrary bytes, so any separator either could contain
   * would let two different messages flatten to one key — the collision this map exists to avoid.
   *
   * A record leaves its queue when its message settles, not only when it is dead-lettered. Left
   * behind, a settled record would sit at the head of the queue and be credited with the next
   * dead-letter sharing its key. ce-type is part of the key so two events that share an id and a
   * body but not a type never share a queue at all.
   */
  const inFlight = new Map<string, HarnessRecord[]>();
  const correlationKey = (attributes: Record<string, string>, body: string) =>
    JSON.stringify([attributes['ce-id'] ?? '', attributes['ce-type'] ?? '', body]);
  const evict = (key: string, record: HarnessRecord) => {
    const queue = inFlight.get(key);
    if (queue === undefined) return;
    const index = queue.indexOf(record);
    if (index !== -1) queue.splice(index, 1);
    if (queue.length === 0) inFlight.delete(key);
  };

  const client: PubSubClientLike = {
    subscription: () => subscription,
    topic: () => ({
      // oxlint-disable-next-line typescript/require-await -- PubSubClientLike.publishMessage must return a promise
      publishMessage: async (published) => {
        const body = published.data.toString('utf8');
        const key = correlationKey(published.attributes, body);
        const record = inFlight.get(key)?.[0] ?? uncorrelated(published.attributes, body);
        evict(key, record);
        deadLettered.push({
          ...record,
          reason: published.attributes['werken-dl-reason'],
          stage: published.attributes['werken-dl-stage'] as DeadLetterStage,
        });
        return undefined;
      },
    }),
    close: () => {},
  };

  /**
   * A dead-letter that matches no emitted message — the attribute limit can drop ce-id or ce-type
   * from a crowded message — is still recorded, from what was published, rather than discarded. An
   * empty deadLettered would let an assertion of "nothing was dead-lettered" pass for the wrong
   * reason.
   */
  const uncorrelated = (published: Record<string, string>, body: string): HarnessRecord => {
    const attributes = Object.fromEntries(
      Object.entries(published).filter(([k]) => !k.startsWith('werken-dl-')),
    );
    return { type: attributes['ce-type'], id: attributes['ce-id'] ?? '', attributes, body };
  };

  let builder: TestingModuleBuilder = Test.createTestingModule({ imports: [options.module] });
  for (const override of options.overrides ?? []) {
    builder = builder.overrideProvider(override.provide).useValue(override.useValue);
  }
  const moduleRef = await builder.compile();

  // Everything past compile() is guarded. A harness that fails to start never reaches the caller,
  // so nothing else could close the module it had already initialised: its onModuleDestroy hooks
  // would never run, and whatever pools or timers its providers hold would outlive the test.
  let transport: WerkenPubSubTransport;
  let app: INestMicroservice | undefined;
  try {
    transport = new WerkenPubSubTransport({
      projectId: 'werken-harness',
      subscription: 'werken-harness-subscription',
      // A topic name is always configured so dead-lettering is exercised by default; assertions
      // read harness.deadLettered rather than a real broker.
      deadLetterTopic: 'werken-harness-dead-letters',
      validation: options.validation,
      onUnhandledPattern: options.onUnhandledPattern,
      idempotency: {
        ...options.idempotency,
        // Both defaults are applied after the spread, by value. The spread copies an explicitly
        // undefined key as well as a set one, so `store: undefined` would otherwise replace the
        // default store and silently drop to the no-op one, disabling de-duplication, and
        // `consumer: undefined` would erase the harness's own. The store is given the harness clock,
        // so a test can advance time past the TTL and watch a marker expire, and is left out when
        // the caller brings either port of their own: the transport refuses a store and an
        // executor together.
        ...(options.idempotency?.store === undefined && options.idempotency?.executor === undefined
          ? { store: new InMemoryIdempotencyStore({ now: () => now().getTime() }) }
          : {}),
        consumer: options.idempotency?.consumer ?? 'werken-harness',
      },
      createClient: () => client,
    });

    // Going through a real microservice is what makes the harness faithful: Nest discovers
    // @EventPattern handlers and resolves @Payload/@Ctx exactly as it would in production.
    app = moduleRef.createNestMicroservice({ strategy: transport });
    await app.listen();
  } catch (error) {
    try {
      await (app === undefined ? moduleRef.close() : app.close());
    } catch {
      /* the startup error is the one worth reporting; a close failure would bury it */
    }
    throw error;
  }
  const started: INestMicroservice = app;

  let sequence = 0;
  let stopped: 'drained' | 'closed' | undefined;

  async function push(
    attributes: Record<string, string>,
    body: Buffer,
    extra: EmitOptions,
  ): Promise<void> {
    // Once the transport has stopped listening the message would reach nothing and the promise
    // below would never settle. A hung test tells you nothing; this says what you did.
    if (stopped !== undefined) {
      throw new Error(
        `werken: harness has been ${stopped} — emit before calling ${stopped === 'drained' ? 'drain()' : 'close()'}, ` +
          'or build a new harness',
      );
    }

    const record: HarnessRecord = {
      type: attributes['ce-type'],
      id: attributes['ce-id'] ?? `harness-${++sequence}`,
      attributes,
      body: body.toString('utf8'),
    };

    const key = correlationKey(attributes, body.toString('utf8'));
    const queue = inFlight.get(key);
    if (queue === undefined) inFlight.set(key, [record]);
    else queue.push(record);

    const settled = new Promise<void>((resolve) => {
      const message: IncomingMessage = {
        id: record.id,
        attributes,
        data: body,
        publishTime: now(),
        deliveryAttempt: extra.deliveryAttempt ?? 1,
        orderingKey: extra.orderingKey ?? '',
        ack: () => {
          evict(key, record);
          acked.push(record);
          resolve();
        },
        nack: () => {
          evict(key, record);
          nacked.push(record);
          resolve();
        },
      };
      subscription.emit('message', message);
    });

    await settled;
  }

  return {
    acked,
    nacked,
    deadLettered,

    async emit(type, data, emitOptions = {}) {
      const attributes = toPubSubAttributes({
        specversion: '1.0',
        id: emitOptions.id ?? `harness-${++sequence}`,
        source: emitOptions.source ?? source,
        type,
        subject: emitOptions.subject,
        time: emitOptions.time ?? now(),
        datacontenttype: emitOptions.datacontenttype ?? 'application/json',
        dataschema: emitOptions.dataschema,
        extensions: emitOptions.extensions ?? {},
      });
      await push(attributes, Buffer.from(JSON.stringify(data ?? null)), emitOptions);
    },

    async emitRaw(attributes, body, emitOptions = {}) {
      await push({ ...attributes }, Buffer.isBuffer(body) ? body : Buffer.from(body), emitOptions);
    },

    get<T>(token: unknown): T {
      return moduleRef.get<T>(token as never, { strict: false });
    },

    async drain() {
      stopped = 'drained';
      await transport.close();
    },

    async close() {
      stopped ??= 'closed';
      await started.close();
    },
  };
}
