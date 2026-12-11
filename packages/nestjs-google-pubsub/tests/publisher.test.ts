import { context, propagation, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from '@opentelemetry/sdk-trace-base';
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import {
  OrderingKeyBlockedError,
  PartialPublishError,
  createEventPublisher,
} from '@werken/nestjs-google-pubsub';
import type { PubSubClientLike } from '@werken/nestjs-google-pubsub';

const TYPE = 'com.example.thing.happened.v1';
const SOURCE = 'https://example.test/service';

interface Published {
  topic: string;
  topicOptions?: unknown;
  data: Buffer;
  attributes: Record<string, string>;
  orderingKey?: string;
}

function fakeClient() {
  const published: Published[] = [];
  /** One entry per `client.topic()` call, so Topic reuse can be asserted. */
  const topicCalls: string[] = [];
  /** One entry per `resumePublishing` call, so ordering-key recovery can be asserted. */
  const resumed: Array<{ topic: string; orderingKey: string }> = [];
  let nextId = 0;
  const client = {
    topic: vi.fn((topic: string, topicOptions?: unknown) => {
      topicCalls.push(topic);
      return {
        publishMessage: vi.fn(
          async (m: { data: Buffer; attributes: Record<string, string>; orderingKey?: string }) => {
            published.push({ topic, topicOptions, ...m });
            return `msg-${++nextId}`;
          },
        ),
        resumePublishing: vi.fn((orderingKey: string) => {
          resumed.push({ topic, orderingKey });
        }),
      };
    }),
    subscription: vi.fn(),
    close: vi.fn(async () => {}),
  };
  return { published, topicCalls, resumed, client: client as unknown as PubSubClientLike };
}

function publisherWith(overrides: Partial<Parameters<typeof createEventPublisher>[0]> = {}) {
  const { published, topicCalls, resumed, client } = fakeClient();
  const publisher = createEventPublisher({
    source: SOURCE,
    client,
    topicResolver: (type: string) => type.replaceAll('.', '-'),
    ...overrides,
  });
  return { publisher, published, topicCalls, resumed };
}

/**
 * A client whose publishes reject, so ordering-key recovery can be asserted. `shouldFail` is given
 * the 1-based attempt number, letting a test fail some publishes in a batch and not others.
 */
function failingClient(shouldFail: (attempt: number) => boolean = () => true) {
  /** One entry per message that actually reached `publishMessage`, failure or not. */
  const sent: Array<{ topic: string; orderingKey?: string }> = [];
  /** One entry per `resumePublishing` call, so ordering-key recovery can be asserted. */
  const resumed: Array<{ topic: string; orderingKey: string }> = [];
  let attempt = 0;
  const client = {
    topic: vi.fn((topic: string) => ({
      publishMessage: vi.fn(async (m: { orderingKey?: string }) => {
        attempt++;
        sent.push({ topic, orderingKey: m.orderingKey });
        if (shouldFail(attempt)) throw new Error(`publish ${attempt} failed`);
        return `msg-${attempt}`;
      }),
      resumePublishing: vi.fn((orderingKey: string) => {
        resumed.push({ topic, orderingKey });
      }),
    })),
    subscription: vi.fn(),
    close: vi.fn(async () => {}),
  };
  return { sent, resumed, client: client as unknown as PubSubClientLike };
}

/** A client that publishes fine on any key but "bad", and whose recovery throws on the way out. */
function resumeThrowingClient() {
  return {
    topic: vi.fn(() => ({
      publishMessage: vi.fn(async (m: { orderingKey?: string }) => {
        if (m.orderingKey === 'bad') throw new Error('publish failed');
        return 'msg-1';
      }),
      resumePublishing: vi.fn(() => {
        throw new Error('resume failed');
      }),
    })),
    subscription: vi.fn(),
    close: vi.fn(async () => {}),
  } as unknown as PubSubClientLike;
}

const originalEnv = process.env.NODE_ENV;
afterEach(() => {
  process.env.NODE_ENV = originalEnv;
});

describe('envelope construction', () => {
  test('returns the published message id', async () => {
    const { publisher } = publisherWith();

    expect(await publisher.publish({ type: TYPE, data: { hello: 'world' } })).toBe('msg-1');
  });

  test('generates a time-ordered v7 event id', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({ type: TYPE, data: {} });

    const id = published[0].attributes['ce-id'];
    expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  });

  // The reason for v7 over v4: ce-id becomes the idempotency table's primary key, so ids arriving
  // in time order keep inserts at the right-hand edge of the index.
  test('generates ids that sort in publication order even within a millisecond', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publishBatch(Array.from({ length: 200 }, () => ({ type: TYPE, data: {} })));

    const ids = published.map((p) => p.attributes['ce-id']);
    expect([...ids].sort()).toEqual(ids);
  });

  // The outbox pattern mints the id inside the ingest transaction and stores it on the row, so a
  // relay that crashes between publishing and marking republishes under the same id and consumer
  // de-duplication collapses the two. Generated here instead, a republish is a second event.
  test('lets the caller supply the event id', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({ type: TYPE, data: {}, id: '01927f9a-0000-7000-8000-000000000001' });

    expect(published[0].attributes['ce-id']).toBe('01927f9a-0000-7000-8000-000000000001');
  });

  // Falling back to uuidv7() would reinstate the exact duplicate this option exists to prevent, and
  // do it silently: toPubSubAttributes writes ce-id verbatim, so an empty one is not caught until
  // the consumer rejects the envelope as missing-attribute, blaming the wrong side of the wire.
  test.each([
    ['empty', ''],
    ['whitespace-only', '   '],
  ])("rejects an %s id rather than generating one behind the caller's back", async (_label, id) => {
    const { publisher } = publisherWith();

    await expect(publisher.publish({ type: TYPE, data: {}, id })).rejects.toThrow(
      /PublishRequest\.id/,
    );
  });

  test('sets the configured source, and lets a request override it', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({ type: TYPE, data: {} });
    await publisher.publish({ type: TYPE, data: {}, source: 'https://other.test/svc' });

    expect(published[0].attributes['ce-source']).toBe(SOURCE);
    expect(published[1].attributes['ce-source']).toBe('https://other.test/svc');
  });

  test('defaults ce-time to now and honours an explicit occurrence time', async () => {
    const now = new Date('2026-08-03T10:00:00.000Z');
    const { publisher, published } = publisherWith({ now: () => now });

    await publisher.publish({ type: TYPE, data: {} });
    await publisher.publish({ type: TYPE, data: {}, time: new Date('2026-08-01T09:00:00.000Z') });

    expect(published[0].attributes['ce-time']).toBe('2026-08-03T10:00:00.000Z');
    expect(published[1].attributes['ce-time']).toBe('2026-08-01T09:00:00.000Z');
  });

  // ce-time is when it happened; ingestiontime is when the platform learned of it. Reasoning about
  // lateness needs both, so the publisher stamps the second one itself unless told otherwise.
  test('defaults ingestiontime to publish time', async () => {
    const now = new Date('2026-08-03T10:00:00.000Z');
    const { publisher, published } = publisherWith({ now: () => now });

    await publisher.publish({ type: TYPE, data: {}, time: new Date('2026-08-01T09:00:00.000Z') });

    expect(published[0].attributes['ce-ingestiontime']).toBe('2026-08-03T10:00:00.000Z');
  });

  // A relay publishes what its ingest transaction committed earlier. Pinning ingestiontime to
  // publish time would fold the queueing delay away, leaving ingest lag and relay lag
  // indistinguishable in a per-stage lead-time SLI — and arbitrarily wrong when the relay backs up.
  test('lets the caller supply ingestiontime, for events published by a relay', async () => {
    const now = new Date('2026-08-03T10:00:00.000Z');
    const { publisher, published } = publisherWith({ now: () => now });

    await publisher.publish({
      type: TYPE,
      data: {},
      time: new Date('2026-08-01T09:00:00.000Z'),
      ingestiontime: new Date('2026-08-01T09:00:02.000Z'),
    });

    expect(published[0].attributes['ce-ingestiontime']).toBe('2026-08-01T09:00:02.000Z');
    // The occurrence time is untouched — the two answer different questions.
    expect(published[0].attributes['ce-time']).toBe('2026-08-01T09:00:00.000Z');
  });

  test('carries subject, dataschema and extensions through', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({
      type: TYPE,
      data: {},
      subject: 'thing-42',
      dataschema: 'https://schemas.example.test/thing/v1',
      extensions: { tenantid: 'acme' },
    });

    expect(published[0].attributes['ce-subject']).toBe('thing-42');
    expect(published[0].attributes['ce-dataschema']).toBe('https://schemas.example.test/thing/v1');
    expect(published[0].attributes['ce-tenantid']).toBe('acme');
  });

  // An extension named after an envelope field would otherwise stand in for it: with no dataschema
  // on the request, `extensions: { dataschema }` would reach the wire as ce-dataschema.
  test('rejects an extension named after an envelope attribute, and publishes nothing', async () => {
    const { publisher, published } = publisherWith();

    await expect(
      publisher.publish({
        type: TYPE,
        data: {},
        extensions: { dataschema: 'https://untrusted.example/schema' },
      }),
    ).rejects.toThrow(
      expect.objectContaining({ code: 'invalid-attribute', attribute: 'ce-dataschema' }),
    );
    expect(published).toHaveLength(0);
  });

  test('sets specversion 1.0', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({ type: TYPE, data: {} });

    expect(published[0].attributes['ce-specversion']).toBe('1.0');
  });
});

describe('topic resolution', () => {
  test('resolves the topic from the event type', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({ type: TYPE, data: {} });

    expect(published[0].topic).toBe('com-example-thing-happened-v1');
  });

  test('lets an explicit topic override the resolver', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({ type: TYPE, data: {} }, { topic: 'explicit-topic' });

    expect(published[0].topic).toBe('explicit-topic');
  });

  // A resolver backed by a plain object returns an inherited Function for a type named "constructor"
  // or "toString". Without this check it slipped past the undefined/"" test and surfaced as a
  // TypeError from inside the SDK — and, with ordering on, blocked the whole ordering key.
  test.each([
    ['an inherited Function', (type: string) => ({} as Record<string, string>)[type]],
    ['a number', () => 42 as unknown as string],
    ['whitespace', () => '  '],
  ])('fails clearly when the resolver returns %s', async (_label, topicResolver) => {
    const { publisher } = publisherWith({
      topicResolver: topicResolver as (type: string) => string | undefined,
    });

    await expect(publisher.publish({ type: 'constructor', data: {} })).rejects.toThrow(
      /no topic resolved/,
    );
  });

  test('fails clearly when no topic can be resolved for a type', async () => {
    const { publisher } = publisherWith({ topicResolver: () => undefined });

    await expect(publisher.publish({ type: TYPE, data: {} })).rejects.toThrow(new RegExp(TYPE));
  });

  test('applies the resource prefix to the resolved topic', async () => {
    const { publisher, published } = publisherWith({ resourcePrefix: 'alice' });
    await publisher.publish({ type: TYPE, data: {} });

    expect(published[0].topic).toBe('alice-com-example-thing-happened-v1');
  });

  // A scoped consumer reading from an unscoped topic is worse than no scoping, so the publisher
  // enforces the same production guard as the transport.
  test('refuses to scope in production', () => {
    process.env.NODE_ENV = 'production';

    expect(() => publisherWith({ resourcePrefix: 'alice' })).toThrow(/production/i);
  });

  test('allows scoping in production behind the explicit escape hatch', () => {
    process.env.NODE_ENV = 'production';

    expect(() =>
      publisherWith({ resourcePrefix: 'alice', allowUnsafeResourcePrefix: true }),
    ).not.toThrow();
  });
});

describe('ordering', () => {
  test('does not set an ordering key when ordering is off', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({ type: TYPE, data: {}, subject: 'thing-42' });

    expect(published[0].orderingKey).toBeUndefined();
  });

  test('derives the ordering key from subject when ordering is on', async () => {
    const { publisher, published } = publisherWith({ ordering: true });
    await publisher.publish({ type: TYPE, data: {}, subject: 'thing-42' });

    expect(published[0].orderingKey).toBe('thing-42');
  });

  test('lets an explicit ordering key win', async () => {
    const { publisher, published } = publisherWith({ ordering: true });
    await publisher.publish({ type: TYPE, data: {}, subject: 'thing-42', orderingKey: 'custom' });

    expect(published[0].orderingKey).toBe('custom');
  });

  // messageOrdering does not decide ordering in the SDK (6.4.1 reads it only to refuse publish
  // hedging), so this pins the option Werken passes, not any behaviour it buys — kept so a client
  // that starts enforcing it does not find it missing.
  test('constructs the topic with messageOrdering enabled', async () => {
    const { publisher, published } = publisherWith({ ordering: true });
    await publisher.publish({ type: TYPE, data: {}, subject: 'thing-42' });

    expect(published[0].topicOptions).toMatchObject({ messageOrdering: true });
  });
});

describe('ordering-key recovery', () => {
  const RESOLVED_TOPIC = 'com-example-thing-happened-v1';

  // The SDK suspends an ordering key the moment a keyed publish fails, and then rejects every later
  // message on that key. Without resuming, one failure silences the key for the publisher's whole
  // lifetime — permanent silence traded for a recoverable ordering hazard.
  test('resumes the ordering key when a keyed publish fails, and still raises the original error', async () => {
    const { resumed, client } = failingClient();
    const { publisher } = publisherWith({ client, ordering: true });

    await expect(publisher.publish({ type: TYPE, data: {}, subject: 'thing-42' })).rejects.toThrow(
      'publish 1 failed',
    );

    expect(resumed).toEqual([{ topic: RESOLVED_TOPIC, orderingKey: 'thing-42' }]);
  });

  test('does not resume when the request carried no ordering key', async () => {
    const { resumed, client } = failingClient();
    const { publisher } = publisherWith({ client, ordering: true });

    await expect(publisher.publish({ type: TYPE, data: {} })).rejects.toThrow('publish 1 failed');

    expect(resumed).toEqual([]);
  });

  test('resumes each distinct key once per batch, not once per failure', async () => {
    const { resumed, client } = failingClient();
    const { publisher } = publisherWith({ client, ordering: true });

    await expect(
      publisher.publishBatch([
        { type: TYPE, data: {}, subject: 'thing-42' },
        { type: TYPE, data: {}, subject: 'thing-42' },
        { type: TYPE, data: {}, subject: 'other' },
      ]),
    ).rejects.toThrow(PartialPublishError);

    expect(resumed).toEqual([
      { topic: RESOLVED_TOPIC, orderingKey: 'thing-42' },
      { topic: RESOLVED_TOPIC, orderingKey: 'other' },
    ]);
  });

  // Resuming from the failing publish's own error path would lift the suspension while its
  // batch-mates are still in flight on that key, letting a later message in the same batch go out
  // ahead of the one that failed — the inversion `ordering` was turned on to prevent.
  test('does not resume until every publish in the batch has settled', async () => {
    const order: string[] = [];
    let release: (() => void) | undefined;
    const gate = new Promise<void>((r) => (release = r));
    let attempt = 0;
    const client = {
      topic: () => ({
        publishMessage: async () => {
          attempt++;
          if (attempt === 1) throw new Error('first failed');
          await gate;
          order.push('slow publish settled');
          return 'msg-2';
        },
        resumePublishing: (orderingKey: string) => {
          order.push(`resumed ${orderingKey}`);
        },
      }),
      subscription: vi.fn(),
      close: vi.fn(async () => {}),
    } as unknown as PubSubClientLike;
    const { publisher } = publisherWith({ client, ordering: true });

    const batch = publisher
      .publishBatch([
        { type: TYPE, data: {}, subject: 'k' },
        { type: TYPE, data: {}, subject: 'k' },
      ])
      .catch(() => {});
    await new Promise((r) => setImmediate(r));

    // The first publish has already rejected, but the second is still queued on the same key.
    expect(order).toEqual([]);

    release!();
    await batch;
    expect(order).toEqual(['slow publish settled', 'resumed k']);
  });

  // Only a publish that reached the SDK can have suspended a key. Recomputing the destination from
  // the request would resume one it never touched, and that is not a no-op: the SDK's resume drains
  // a queue whose only batch is already in flight, deleting it, so the next publish on that key
  // builds a fresh queue racing an outstanding RPC — the inversion ordering was turned on to stop.
  test('does not resume a key whose publish never reached the SDK', async () => {
    const { resumed, client } = failingClient();
    const { publisher } = publisherWith({ client, ordering: true });

    const error = await publisher
      .publishBatch([
        { type: TYPE, data: {}, subject: 'attempted' },
        { type: TYPE, data: {}, subject: 'never-queued', id: '   ' },
      ])
      .catch((e: unknown) => e);

    // Both failed, but only one of them ever got as far as publishMessage.
    expect((error as PartialPublishError).failures.map((f) => f.index)).toEqual([0, 1]);
    expect(resumed).toEqual([{ topic: RESOLVED_TOPIC, orderingKey: 'attempted' }]);
  });

  // `ordering: false` does not mean no ordered queue: the SDK picks its OrderedQueue on the
  // message's orderingKey alone, so an explicit key suspends on failure even though the Topic was
  // built without messageOrdering. Skipping the resume here would silence that key for good.
  test('attaches and recovers an explicit ordering key with ordering off', async () => {
    const { sent, resumed, client } = failingClient();
    const { publisher } = publisherWith({ client, ordering: false });

    await expect(
      publisher.publish({ type: TYPE, data: {}, orderingKey: 'custom' }),
    ).rejects.toThrow('publish 1 failed');

    expect(sent).toEqual([{ topic: RESOLVED_TOPIC, orderingKey: 'custom' }]);
    expect(resumed).toEqual([{ topic: RESOLVED_TOPIC, orderingKey: 'custom' }]);
  });

  // Recovery must never replace the outcome it is recovering from. A throwing resumePublishing that
  // propagated would take PartialPublishError.published with it, and the outbox relay rethrows
  // anything that is not a PartialPublishError — rolling back and republishing what already went out.
  test('keeps the partial-publish result when resumePublishing throws', async () => {
    const { publisher } = publisherWith({ client: resumeThrowingClient(), ordering: true });

    const error = await publisher
      .publishBatch([
        { type: TYPE, data: {}, subject: 'good' },
        { type: TYPE, data: {}, subject: 'bad' },
      ])
      .catch((e: unknown) => e);

    expect(error).toBeInstanceOf(PartialPublishError);
    expect((error as PartialPublishError).published).toEqual([{ index: 0, messageId: 'msg-1' }]);
  });

  test('keeps the original publish error when resumePublishing throws', async () => {
    const { publisher } = publisherWith({ client: resumeThrowingClient(), ordering: true });

    await expect(publisher.publish({ type: TYPE, data: {}, subject: 'bad' })).rejects.toThrow(
      'publish failed',
    );
  });

  // resumePublishing is optional on TopicLike so an existing custom client still satisfies the type.
  // Reaching for it unconditionally would turn a publish failure into a TypeError and lose the cause.
  test('survives a Topic that has no resumePublishing', async () => {
    const client = {
      topic: () => ({
        publishMessage: async () => {
          throw new Error('boom');
        },
      }),
      subscription: vi.fn(),
      close: vi.fn(async () => {}),
    } as unknown as PubSubClientLike;
    const { publisher } = publisherWith({ client, ordering: true });

    await expect(publisher.publish({ type: TYPE, data: {}, subject: 'thing-42' })).rejects.toThrow(
      'boom',
    );
  });
});

describe('holding back a key after a pre-queue failure', () => {
  /** Poisons the first request whose payload says so; passes everything else through as JSON. */
  const poisonEncode = (_type: string, data: unknown) => {
    if ((data as { poison?: boolean }).poison === true) throw new Error('schema mismatch');
    return Buffer.from(JSON.stringify(data));
  };

  // A request that fails before `publishMessage` never queues anything, so the SDK never suspends
  // its key — and without help the next request on that key publishes right past the failure. For
  // a state machine per entity that is a silent inversion: consumers see `cleared` for a `breached`
  // they never got.
  test('holds back a later request on a key whose earlier request failed before reaching the SDK', async () => {
    const { publisher, published } = publisherWith({ ordering: true, encode: poisonEncode });

    const error = await publisher
      .publishBatch([
        { type: TYPE, data: { poison: true }, subject: 'SCL' },
        { type: TYPE, data: {}, subject: 'SCL' },
        { type: TYPE, data: {}, subject: 'GRU' },
      ])
      .catch((e: unknown) => e);

    expect(error).toBeInstanceOf(PartialPublishError);
    const partial = error as PartialPublishError;
    expect(partial.failures.map((f) => f.index)).toEqual([0, 1]);
    expect(published.map((p) => p.orderingKey)).toEqual(['GRU']);
  });

  // Pub/Sub scopes ordering to (topic, key): the same key on another topic is a different stream,
  // so holding it back would fail a message the guarantee never covered.
  test("does not hold back the same key on a different topic when the failed request's topic was known", async () => {
    const { publisher, published } = publisherWith({ ordering: true, encode: poisonEncode });

    const error = await publisher
      .publishBatch([
        { type: 'com.example.a.v1', data: { poison: true }, orderingKey: 'SCL' },
        { type: 'com.example.b.v1', data: {}, orderingKey: 'SCL' },
      ])
      .catch((e: unknown) => e);

    expect((error as PartialPublishError).failures.map((f) => f.index)).toEqual([0]);
    expect(published.map((p) => ({ topic: p.topic, orderingKey: p.orderingKey }))).toEqual([
      { topic: 'com-example-b-v1', orderingKey: 'SCL' },
    ]);
  });

  // When the topic never resolved, which stream the failed request belonged to is unknowable — so
  // every stream with that key has to be held. A false hold is a retryable failure; a false pass is
  // a silent inversion.
  test("holds back the key on every topic when the failed request's topic never resolved", async () => {
    const { publisher, published } = publisherWith({
      ordering: true,
      topicResolver: (type: string) =>
        type === 'com.example.unroutable.v1' ? undefined : type.replaceAll('.', '-'),
    });

    const error = await publisher
      .publishBatch([
        { type: 'com.example.unroutable.v1', data: {}, subject: 'SCL' },
        { type: TYPE, data: {}, subject: 'SCL' },
        { type: TYPE, data: {}, subject: 'GRU' },
      ])
      .catch((e: unknown) => e);

    expect((error as PartialPublishError).failures.map((f) => f.index)).toEqual([0, 1]);
    expect(published.map((p) => p.orderingKey)).toEqual(['GRU']);
  });

  test('a pre-queue failure on an unkeyed request holds nothing back', async () => {
    const { publisher, published } = publisherWith({ ordering: true, encode: poisonEncode });

    const error = await publisher
      .publishBatch([
        { type: TYPE, data: { poison: true } },
        { type: TYPE, data: {}, subject: 'SCL' },
        { type: TYPE, data: {} },
      ])
      .catch((e: unknown) => e);

    expect((error as PartialPublishError).failures.map((f) => f.index)).toEqual([0]);
    expect(published).toHaveLength(2);
  });

  // The SDK's queue is keyed on the message's orderingKey alone, so the hold-back has to engage for
  // an explicit key even when `ordering` is off — same reason the resume does.
  test('holds back an explicit ordering key with ordering off', async () => {
    const { publisher, published } = publisherWith({ ordering: false, encode: poisonEncode });

    const error = await publisher
      .publishBatch([
        { type: TYPE, data: { poison: true }, orderingKey: 'custom' },
        { type: TYPE, data: {}, orderingKey: 'custom' },
      ])
      .catch((e: unknown) => e);

    expect((error as PartialPublishError).failures.map((f) => f.index)).toEqual([0, 1]);
    expect(published).toHaveLength(0);
  });

  // A `publishMessage` that throws synchronously queued nothing either — a custom TopicLike can do
  // this — so its key needs the same hold, even though the attempt did reach the SDK.
  test('holds back the key when publishMessage itself throws synchronously', async () => {
    const sent: Array<string | undefined> = [];
    let calls = 0;
    const client = {
      topic: () => ({
        // Deliberately not async: the throw must escape synchronously, as a custom client's can.
        publishMessage: (m: { orderingKey?: string }) => {
          calls++;
          if (calls === 1) throw new Error('rejected before queueing');
          sent.push(m.orderingKey);
          return Promise.resolve(`msg-${calls}`);
        },
        resumePublishing: () => {},
      }),
      subscription: vi.fn(),
      close: vi.fn(async () => {}),
    } as unknown as PubSubClientLike;
    const { publisher } = publisherWith({ client, ordering: true });

    const error = await publisher
      .publishBatch([
        { type: TYPE, data: {}, subject: 'SCL' },
        { type: TYPE, data: {}, subject: 'SCL' },
        { type: TYPE, data: {}, subject: 'GRU' },
      ])
      .catch((e: unknown) => e);

    expect((error as PartialPublishError).failures.map((f) => f.index)).toEqual([0, 1]);
    expect(sent).toEqual(['GRU']);
  });

  // The sentinel is the caller's machine-checkable carve-out: `failures` mixes real failures with
  // held-back requests, and only the first kind has anything to fix.
  test('reports a held-back request as an OrderingKeyBlockedError naming the blocking failure', async () => {
    const { publisher } = publisherWith({ ordering: true, encode: poisonEncode });

    const error = await publisher
      .publishBatch([
        { type: TYPE, data: { poison: true }, subject: 'SCL' },
        { type: TYPE, data: {}, subject: 'SCL' },
      ])
      .catch((e: unknown) => e);

    const cause = (error as PartialPublishError).failures[1].cause;
    expect(cause).toBeInstanceOf(OrderingKeyBlockedError);
    const blocked = cause as OrderingKeyBlockedError;
    expect(blocked.name).toBe('OrderingKeyBlockedError');
    expect(blocked.orderingKey).toBe('SCL');
    expect(blocked.blockedBy).toEqual({ index: 0, type: TYPE });
    expect(blocked.message).toMatch(/held back/);
  });

  // Nothing on the held key ever reached the SDK, so there is no suspension to lift — and resuming
  // an untouched key is a hazard, not a no-op (see "does not resume a key whose publish never
  // reached the SDK").
  test('does not resume a key it only held back', async () => {
    const { publisher, resumed } = publisherWith({ ordering: true, encode: poisonEncode });

    await publisher
      .publishBatch([
        { type: TYPE, data: { poison: true }, subject: 'SCL' },
        { type: TYPE, data: {}, subject: 'SCL' },
      ])
      .catch(() => {});

    expect(resumed).toEqual([]);
  });

  // The hold-back protects call order within one batch, which is the only order the publisher can
  // see. Across batches the caller owns the sequencing — an outbox relay that retries failed rows
  // before their successors satisfies it; a key held forever would just go deaf.
  test('scopes the hold to the batch: the same key publishes normally on the next call', async () => {
    let first = true;
    const encode = (_type: string, data: unknown) => {
      if (first) {
        first = false;
        throw new Error('schema mismatch');
      }
      return Buffer.from(JSON.stringify(data));
    };
    const { publisher, published } = publisherWith({ ordering: true, encode });

    await publisher
      .publishBatch([
        { type: TYPE, data: {}, subject: 'SCL' },
        { type: TYPE, data: {}, subject: 'SCL' },
      ])
      .catch(() => {});
    await expect(
      publisher.publishBatch([{ type: TYPE, data: {}, subject: 'SCL' }]),
    ).resolves.toHaveLength(1);

    expect(published.map((p) => p.orderingKey)).toEqual(['SCL']);
  });
});

describe('batch', () => {
  test('publishes every request and returns their ids in order', async () => {
    const { publisher, published } = publisherWith();

    const ids = await publisher.publishBatch([
      { type: TYPE, data: { n: 1 } },
      { type: TYPE, data: { n: 2 } },
    ]);

    expect(ids).toEqual(['msg-1', 'msg-2']);
    expect(published).toHaveLength(2);
  });

  test('gives each message its own id', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publishBatch([
      { type: TYPE, data: {} },
      { type: TYPE, data: {} },
    ]);

    expect(published[0].attributes['ce-id']).not.toBe(published[1].attributes['ce-id']);
  });

  test('issues every publish before awaiting any, so the SDK can batch them', async () => {
    const calls: string[] = [];
    let release: (() => void) | undefined;
    const gate = new Promise<void>((r) => (release = r));
    const { publisher } = publisherWith({
      client: {
        topic: () => ({
          publishMessage: async (m: { attributes: Record<string, string> }) => {
            calls.push(m.attributes['ce-type']);
            await gate;
            return 'msg';
          },
        }),
        subscription: vi.fn(),
        close: vi.fn(async () => {}),
      } as unknown as PubSubClientLike,
    });

    const batch = publisher.publishBatch([
      { type: 'com.example.a.v1', data: {} },
      { type: 'com.example.b.v1', data: {} },
    ]);
    await new Promise((r) => setImmediate(r));

    // Awaiting each publish in turn would leave the second message unsent until the first resolved,
    // so a batch could only ever hold one message. Call order is what preserves ordering-key order.
    expect(calls).toEqual(['com.example.a.v1', 'com.example.b.v1']);

    release!();
    await batch;
  });

  // Pub/Sub has no multi-message transaction: a batch that fails part-way leaves the successful
  // messages published and unsendable. A bare throw tells the caller nothing about which, so
  // retrying the batch would duplicate them.
  test('reports what was published and what failed when one request fails', async () => {
    let call = 0;
    const { publisher } = publisherWith({
      client: {
        topic: () => ({
          publishMessage: async () => {
            call++;
            if (call === 2) throw new Error('topic not found');
            return `msg-${call}`;
          },
        }),
        subscription: vi.fn(),
        close: vi.fn(async () => {}),
      } as unknown as PubSubClientLike,
    });

    const error = await publisher
      .publishBatch([
        { type: 'com.example.a.v1', data: {} },
        { type: 'com.example.b.v1', data: {} },
        { type: 'com.example.c.v1', data: {} },
      ])
      .catch((e: unknown) => e);

    expect(error).toBeInstanceOf(PartialPublishError);
    const partial = error as PartialPublishError;
    expect(partial.published.map((p) => p.index)).toEqual([0, 2]);
    expect(partial.failures.map((f) => f.index)).toEqual([1]);
    expect(partial.failures[0].type).toBe('com.example.b.v1');
    expect((partial.failures[0].cause as Error).message).toBe('topic not found');
  });

  test('still returns plain ids when every request succeeds', async () => {
    const { publisher } = publisherWith();

    await expect(
      publisher.publishBatch([
        { type: TYPE, data: {} },
        { type: TYPE, data: {} },
      ]),
    ).resolves.toEqual(['msg-1', 'msg-2']);
  });
});

describe('topic reuse', () => {
  // Every client.topic() call returns a Topic with its own publisher and batch queue, so building
  // one per message means the SDK never actually batches and each publish pays full overhead.
  test('builds one Topic per destination and reuses it', async () => {
    const { publisher, topicCalls } = publisherWith();

    await publisher.publish({ type: TYPE, data: {} });
    await publisher.publish({ type: TYPE, data: {} });
    await publisher.publish({ type: TYPE, data: {} });

    expect(topicCalls).toEqual(['com-example-thing-happened-v1']);
  });

  test('keeps a separate Topic per distinct destination', async () => {
    const { publisher, topicCalls } = publisherWith();

    await publisher.publish({ type: TYPE, data: {} });
    await publisher.publish({ type: 'com.example.other.v1', data: {} });
    await publisher.publish({ type: TYPE, data: {} });

    expect(topicCalls).toEqual(['com-example-thing-happened-v1', 'com-example-other-v1']);
  });
});

describe('trace propagation', () => {
  const exporter = new InMemorySpanExporter();

  beforeEach(() => {
    context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
    propagation.setGlobalPropagator(new W3CTraceContextPropagator());
    trace.setGlobalTracerProvider(
      new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] }),
    );
    exporter.reset();
  });

  afterEach(() => {
    trace.disable();
    propagation.disable();
    context.disable();
  });

  // Lifting the ambient context is what lets a consumer's span join the producer's trace.
  test('stamps ce-traceparent from the active span', async () => {
    const { publisher, published } = publisherWith();

    await trace.getTracer('test').startActiveSpan('publishing', async (span) => {
      await publisher.publish({ type: TYPE, data: {} });
      span.end();
    });

    const traceparent = published[0].attributes['ce-traceparent'];
    expect(traceparent).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-\d{2}$/);
    expect(traceparent).toContain(exporter.getFinishedSpans()[0].spanContext().traceId);
  });

  test('omits ce-traceparent when there is no active span', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({ type: TYPE, data: {} });

    expect(published[0].attributes['ce-traceparent']).toBeUndefined();
  });
});

describe('payload encoding', () => {
  test('sends plain JSON when no encoder is configured', async () => {
    const { publisher, published } = publisherWith();
    await publisher.publish({ type: TYPE, data: { hello: 'world' } });

    expect(JSON.parse(published[0].data.toString())).toEqual({ hello: 'world' });
    expect(published[0].attributes['ce-datacontenttype']).toBe('application/json');
  });

  // SPIKE-1: Pub/Sub rejects plain JSON on a schema'd topic, so encoding must go through the codec
  // rather than JSON.stringify.
  test('uses the configured encoder for the body', async () => {
    const encode = vi.fn(() => Buffer.from('{"id":"e1","station":{"string":"SCL"}}'));
    const { publisher, published } = publisherWith({ encode });

    await publisher.publish({ type: TYPE, data: { id: 'e1', station: 'SCL' } });

    expect(encode).toHaveBeenCalledWith(TYPE, { id: 'e1', station: 'SCL' });
    expect(published[0].data.toString()).toBe('{"id":"e1","station":{"string":"SCL"}}');
  });

  // An encoder returning bare bytes cannot say what they are, so every payload was announced as
  // application/json — protobuf, CBOR, binary Avro and compressed bodies all mislabelled, which
  // sends a standards-aware consumer to the wrong decoder.
  test('lets the encoder declare the media type it actually produced', async () => {
    const { publisher, published } = publisherWith({
      encode: () => ({
        data: Buffer.from([0x08, 0x96, 0x01]),
        datacontenttype: 'application/protobuf',
      }),
    });

    await publisher.publish({ type: TYPE, data: { id: 'e1' } });

    expect(published[0].data).toEqual(Buffer.from([0x08, 0x96, 0x01]));
    expect(published[0].attributes['ce-datacontenttype']).toBe('application/protobuf');
  });

  test('keeps declaring JSON for an encoder that returns bare bytes', async () => {
    const { publisher, published } = publisherWith({
      encode: () => Buffer.from('{"avro":"json"}'),
    });

    await publisher.publish({ type: TYPE, data: { id: 'e1' } });

    expect(published[0].attributes['ce-datacontenttype']).toBe('application/json');
  });

  test('rejects a media type that is not one, rather than emitting an invalid envelope', async () => {
    const { publisher } = publisherWith({
      encode: () => ({ data: Buffer.from('x'), datacontenttype: 'not a media type' }),
    });

    await expect(publisher.publish({ type: TYPE, data: {} })).rejects.toThrow(/datacontenttype/);
  });

  // `\s*` before the parameters also matched a trailing newline, so a media type read from a file
  // or env var with its line ending reached the wire as ce-datacontenttype — while the same value
  // with a parameter was refused, because `.` stops at a newline.
  test.each([
    ['application/json\n'],
    ['application/json\r\n'],
    ['application/json \t\r\n'],
    ['application/json '],
    [' application/json'],
    ['application/json;charset=utf-8\n'],
    ['application/json\n;charset=utf-8'],
  ])(
    'rejects a media type with surrounding whitespace or a line break: %j',
    async (datacontenttype) => {
      const { publisher, published } = publisherWith({
        encode: () => ({ data: Buffer.from('x'), datacontenttype }),
      });

      await expect(publisher.publish({ type: TYPE, data: {} })).rejects.toThrow(/datacontenttype/);
      expect(published).toEqual([]);
    },
  );

  test.each([
    ['application/json'],
    ['application/json; charset=utf-8'],
    ['application/json \t;charset=utf-8'],
  ])('still accepts %j', async (datacontenttype) => {
    const { publisher, published } = publisherWith({
      encode: () => ({ data: Buffer.from('x'), datacontenttype }),
    });

    await publisher.publish({ type: TYPE, data: {} });

    expect(published[0].attributes['ce-datacontenttype']).toBe(datacontenttype);
  });
});

/**
 * `id` is already refused when supplied empty, on the grounds that a silent fallback leaves the
 * caller worse off than never having tried. `type` and `source` carry the same weight and had no
 * such guard: an empty one produces an envelope every CloudEvents consumer rejects, discovered at
 * the far end of the pipe as dead-letters rather than here, where the mistake is.
 */
describe('required envelope fields', () => {
  // Matched on the field's own message, not just /type/: an empty type also fails topic resolution,
  // so a loose matcher would pass on the wrong error and prove nothing about this guard.
  test.each([
    ['an empty type', { type: '', data: {} }],
    ['a whitespace-only type', { type: '   ', data: {} }],
  ])('refuses %s', async (_name, request) => {
    const { publisher, published } = publisherWith();

    await expect(publisher.publish(request)).rejects.toThrow(/PublishRequest\.type is empty/);
    expect(published).toEqual([]);
  });

  test.each([
    ['an empty source override', ''],
    ['a whitespace-only source override', '   '],
  ])('refuses %s', async (_name, source) => {
    const { publisher, published } = publisherWith();

    await expect(publisher.publish({ type: TYPE, data: {}, source })).rejects.toThrow(/source/);
    expect(published).toEqual([]);
  });

  test('refuses a publisher configured with an empty source', async () => {
    const { publisher } = publisherWith({ source: '' });

    await expect(publisher.publish({ type: TYPE, data: {} })).rejects.toThrow(/source/);
  });

  // The guard must not start rejecting the ordinary case.
  test('still publishes when both are present', async () => {
    const { publisher, published } = publisherWith();

    await publisher.publish({ type: TYPE, data: { hello: 'world' } });

    expect(published[0].attributes['ce-type']).toBe(TYPE);
    expect(published[0].attributes['ce-source']).toBe(SOURCE);
  });
});
