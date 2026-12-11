import { describe, expect, test, vi } from 'vitest';
import {
  InMemoryIdempotencyStore,
  NoopIdempotencyStore,
  idempotencyKeyToString,
} from '@werken/nestjs-google-pubsub';
import type { IdempotencyKey } from '@werken/nestjs-google-pubsub';

const key = (overrides: Partial<IdempotencyKey> = {}): IdempotencyKey => ({
  consumer: 'baggage-reconciliation',
  source: 'https://example.test/service',
  id: '01931b7c-3f2a-7000-8000-000000000001',
  ...overrides,
});

describe('InMemoryIdempotencyStore', () => {
  test('records a key the first time', async () => {
    const store = new InMemoryIdempotencyStore();

    expect(await store.tryRecord(key(), 60_000)).toBe(true);
  });

  test('refuses to record the same key twice', async () => {
    const store = new InMemoryIdempotencyStore();
    await store.tryRecord(key(), 60_000);

    expect(await store.tryRecord(key(), 60_000)).toBe(false);
  });

  test('has() reports whether a key was recorded', async () => {
    const store = new InMemoryIdempotencyStore();

    expect(await store.has(key())).toBe(false);
    await store.tryRecord(key(), 60_000);
    expect(await store.has(key())).toBe(true);
  });

  // Two services consuming the same event must each process it once, not once between them.
  test('scopes keys per consumer', async () => {
    const store = new InMemoryIdempotencyStore();
    await store.tryRecord(key({ consumer: 'service-a' }), 60_000);

    expect(await store.has(key({ consumer: 'service-b' }))).toBe(false);
    expect(await store.tryRecord(key({ consumer: 'service-b' }), 60_000)).toBe(true);
  });

  test('scopes keys per source, since ids are only unique within a source', async () => {
    const store = new InMemoryIdempotencyStore();
    await store.tryRecord(key({ source: 'https://a.test' }), 60_000);

    expect(await store.has(key({ source: 'https://b.test' }))).toBe(false);
  });

  test('forgets a key once its TTL has passed', async () => {
    let clock = 1000;
    const store = new InMemoryIdempotencyStore({ now: () => clock });
    await store.tryRecord(key(), 500);

    clock += 499;
    expect(await store.has(key())).toBe(true);

    clock += 2;
    expect(await store.has(key())).toBe(false);
    expect(await store.tryRecord(key(), 500)).toBe(true);
  });
});

describe('NoopIdempotencyStore', () => {
  // The default must not silently no-op — an operator who forgets to configure a store
  // should find out at startup, not from duplicate side effects in production.
  test('warns once at construction that de-duplication is off', () => {
    const warn = vi.fn();
    new NoopIdempotencyStore({ warn });

    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0][0]).toMatch(/idempotenc/i);
  });

  test('always reports a key as new, so every message is processed', async () => {
    const store = new NoopIdempotencyStore({ warn: () => {} });

    // Called with no arguments because that is what the class declares: it ignores key, TTL and
    // context by construction, and satisfies IdempotencyStore structurally. The port's full
    // signature is exercised against real stores in pipeline-idempotency.test.ts.
    expect(await store.tryRecord()).toBe(true);
    expect(await store.tryRecord()).toBe(true);
    expect(await store.has()).toBe(false);
  });
});

/**
 * Expiry is lazy, so a key that is never redelivered is never reclaimed by itself, and prune() can
 * reclaim nothing until the first TTL — seven days by default — has passed. A long-lived consumer
 * on this store grew without limit until it ran out of heap. It is now bounded like the router's
 * and the schema cache's LRUs.
 */
/**
 * Expiry used to be lazy: a marker left the map only when its own key came back or someone called
 * prune(), and nothing in the library calls prune(). So a long-lived process kept every marker it
 * ever wrote, live or not. Sweeping expired markers as the map grows caps memory at the live set
 * without ever evicting a marker that is still live — which would reprocess its event.
 */
describe('InMemoryIdempotencyStore automatic expiry', () => {
  test('sweeps expired markers as new keys are recorded, without prune() or a lookup', async () => {
    let now = 0;
    const store = new InMemoryIdempotencyStore({ now: () => now });
    for (let i = 0; i < 3_000; i++) await store.tryRecord(key({ id: `old-${i}` }), 10);

    now = 100;
    for (let i = 0; i < 3_001; i++) await store.tryRecord(key({ id: `new-${i}` }), 60_000);

    // Nothing expired is left for a manual prune to find: the store already swept the 3,000.
    expect(store.prune()).toBe(0);
  });

  test('never sweeps a marker that is still live', async () => {
    let now = 0;
    const store = new InMemoryIdempotencyStore({ now: () => now });
    for (let i = 0; i < 5_000; i++) await store.tryRecord(key({ id: `e-${i}` }), 60_000);

    now = 30_000;
    for (let i = 0; i < 5_000; i++) expect(await store.has(key({ id: `e-${i}` }))).toBe(true);
  });
});

describe('InMemoryIdempotencyStore size bound', () => {
  // Eviction trades a live marker (a reprocessed duplicate) for bounded memory, and only the caller
  // knows which is worse, so the store never evicts unless asked to.
  test('never evicts when maxEntries is not set', async () => {
    const store = new InMemoryIdempotencyStore();
    const keys = Array.from({ length: 1_000 }, (_, i) => ({
      consumer: 'c',
      source: 's',
      id: `e-${i}`,
    }));
    for (const key of keys) await store.tryRecord(key, 60_000);

    for (const key of keys) expect(await store.has(key)).toBe(true);
  });

  test('evicts the least recently used key once maxEntries is exceeded', async () => {
    const store = new InMemoryIdempotencyStore({ maxEntries: 2 });
    await store.tryRecord(key({ id: 'a' }), 60_000);
    await store.tryRecord(key({ id: 'b' }), 60_000);
    // A hit refreshes the key, so "b" is now the least recently used.
    expect(await store.has(key({ id: 'a' }))).toBe(true);

    await store.tryRecord(key({ id: 'c' }), 60_000);

    expect(await store.has(key({ id: 'a' }))).toBe(true);
    expect(await store.has(key({ id: 'b' }))).toBe(false);
    expect(await store.has(key({ id: 'c' }))).toBe(true);
  });

  test.each([[0], [-1], [1.5], [Number.NaN]])('refuses a maxEntries of %s', (maxEntries) => {
    expect(() => new InMemoryIdempotencyStore({ maxEntries })).toThrow(/maxEntries/);
  });
});

describe('prune', () => {
  test('drops only expired entries and reports the count', async () => {
    let clock = 1000;
    const store = new InMemoryIdempotencyStore({ now: () => clock });
    await store.tryRecord(key({ id: 'short' }), 100);
    await store.tryRecord(key({ id: 'long' }), 10_000);

    clock += 200;

    expect(store.prune()).toBe(1);
    expect(await store.has(key({ id: 'short' }))).toBe(false);
    expect(await store.has(key({ id: 'long' }))).toBe(true);
  });

  test('reports zero when nothing has expired', async () => {
    const store = new InMemoryIdempotencyStore();
    await store.tryRecord(key(), 60_000);

    expect(store.prune()).toBe(0);
  });
});

describe('key identity', () => {
  // The string form is what single-column stores use as their key — the README's Redis and Mongo
  // adapters included — so two different keys flattening to one string would silently drop the
  // second event as an already-processed duplicate.
  test('keeps keys distinct when a field boundary shifts between them', () => {
    const a = idempotencyKeyToString({ consumer: 'orders svc', source: 'https://x.test', id: '1' });
    const b = idempotencyKeyToString({ consumer: 'orders', source: 'svc https://x.test', id: '1' });

    expect(a).not.toBe(b);
  });

  test('is stable for the same key', () => {
    expect(idempotencyKeyToString(key())).toBe(idempotencyKeyToString(key()));
  });
});

/**
 * The flattened form is what stores with a single-column identity use — the documented Redis and
 * MongoDB adapters, and the pipeline's own in-process coalescing map. Joining on an unescaped
 * separator meant two different keys could flatten to one string, and the symptom is an event
 * silently dropped as a duplicate rather than an error anyone would see.
 */
describe('flattened key encoding', () => {
  /** The separator the old encoding used, unescaped. */
  const SEP = String.fromCharCode(31);

  test('does not collide when a field contains the separator', () => {
    const a = idempotencyKeyToString({ consumer: `c${SEP}x`, source: 's', id: 'i' });
    const b = idempotencyKeyToString({ consumer: 'c', source: `x${SEP}s`, id: 'i' });

    expect(a).not.toBe(b);
  });

  test('does not collide when the id contains the separator', () => {
    const a = idempotencyKeyToString({ consumer: 'c', source: 's', id: `i${SEP}j` });
    const b = idempotencyKeyToString({ consumer: 'c', source: `s${SEP}i`, id: 'j' });

    expect(a).not.toBe(b);
  });

  test('is stable for the same key', () => {
    const key = { consumer: 'c', source: 'https://a.test', id: 'e1' };

    expect(idempotencyKeyToString(key)).toBe(idempotencyKeyToString({ ...key }));
  });

  test('still distinguishes keys that differ only in one field', () => {
    expect(idempotencyKeyToString({ consumer: 'a', source: 's', id: 'i' })).not.toBe(
      idempotencyKeyToString({ consumer: 'b', source: 's', id: 'i' }),
    );
  });
});
