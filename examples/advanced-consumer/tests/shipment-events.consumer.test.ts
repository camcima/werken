import 'reflect-metadata';
import { afterEach, describe, expect, test } from 'vitest';
import { createWerkenTestHarness } from '@werken/nestjs-google-pubsub/testing';
import type { WerkenTestHarness } from '@werken/nestjs-google-pubsub/testing';
import { WorkerModule } from '../src/worker.module.js';
import { ShipmentProjection } from '../src/domain/ports.js';
import type { ProjectionChange } from '../src/domain/ports.js';

class RecordingProjection extends ShipmentProjection {
  readonly applied: ProjectionChange[] = [];
  async apply(change: ProjectionChange) {
    this.applied.push(change);
  }
}

/**
 * The harness runs the real module through real Nest DI and the real pipeline, with only the broker
 * in memory. It is `schemas: "passthrough"`, so payloads here are plain JSON — Avro decoding is
 * exercised against the emulator in tests/integration instead.
 */
describe('shipment events consumer', () => {
  let harness: WerkenTestHarness;
  let projection: RecordingProjection;

  afterEach(async () => {
    await harness?.close();
  });

  const start = async (now?: () => Date) => {
    projection = new RecordingProjection();
    harness = await createWerkenTestHarness({
      module: WorkerModule,
      overrides: [{ provide: ShipmentProjection, useValue: projection }],
      now,
    });
  };

  test('projects a ready event matched by the wildcard route', async () => {
    await start();

    await harness.emit(
      'com.example.shipment.ready.v1',
      { shipmentId: 's-1', carrier: 'dhl' },
      { subject: 's-1' },
    );

    expect(projection.applied).toEqual([
      // oxlint-disable-next-line typescript/no-unsafe-assignment -- vitest's asymmetric matchers are typed `any`
      { shipmentId: 's-1', status: 'ready', carrier: 'dhl', occurredAt: expect.any(Date) },
    ]);
    expect(harness.acked).toHaveLength(1);
  });

  // Each kind's own wildcard must outrank the stream-wide catch-all, for every revision — otherwise
  // a cancelled.v2 would fall through to a route that knows nothing about cancellation, which is
  // silent data corruption rather than a loud failure.
  test.each(['com.example.shipment.cancelled.v1', 'com.example.shipment.cancelled.v2'])(
    'routes %s to the cancellation handler',
    async (type) => {
      await start();

      await harness.emit(type, { shipmentId: 's-2' }, { subject: 's-2' });

      expect(projection.applied).toEqual([
        {
          shipmentId: 's-2',
          status: 'cancelled',
          carrier: undefined,
          // oxlint-disable-next-line typescript/no-unsafe-assignment -- vitest's asymmetric matchers are typed `any`
          occurredAt: expect.any(Date),
        },
      ]);
    },
  );

  test('projects a new revision of ready without a code change', async () => {
    await start();

    await harness.emit(
      'com.example.shipment.ready.v2',
      { shipmentId: 's-1', carrier: 'dhl' },
      { subject: 's-1' },
    );

    expect(projection.applied).toEqual([
      // oxlint-disable-next-line typescript/no-unsafe-assignment -- vitest's asymmetric matchers are typed `any`
      { shipmentId: 's-1', status: 'ready', carrier: 'dhl', occurredAt: expect.any(Date) },
    ]);
  });

  // A kind the projection has no status for must not be guessed at. Dead-lettered rather than
  // acked, so the events can be redriven once the projection learns the new kind.
  test.each(['com.example.shipment.delayed.v1', 'com.example.shipment.cancelled'])(
    'dead-letters %s, a kind the projection cannot represent',
    async (type) => {
      await start();

      await harness.emit(type, { shipmentId: 's-3', carrier: 'dhl' }, { subject: 's-3' });

      expect(projection.applied).toHaveLength(0);
      expect(harness.deadLettered).toHaveLength(1);
      expect(harness.deadLettered[0].reason).toContain(type);
      expect(harness.nacked).toHaveLength(0);
    },
  );

  // Pub/Sub is at-least-once, so the same `ce-id` will arrive twice sooner or later. The projection
  // write is not naturally idempotent — a second apply would re-run it against whatever the row
  // holds by then — so suppression has to come from the idempotency store the worker configures.
  test('suppresses a redelivery of an event it has already applied', async () => {
    await start();

    const event = { shipmentId: 's-1', carrier: 'dhl' };
    await harness.emit('com.example.shipment.ready.v1', event, { id: 'e-1', subject: 's-1' });
    await harness.emit('com.example.shipment.ready.v1', event, { id: 'e-1', subject: 's-1' });

    expect(projection.applied).toHaveLength(1);
    // Acked, not nacked: a duplicate is a success, and nacking one would redeliver it forever.
    expect(harness.acked).toHaveLength(2);
  });

  test('dead-letters a shipment id the payload never carried', async () => {
    await start();

    await harness.emit('com.example.shipment.ready.v1', { carrier: 'dhl' }, { subject: 'none' });

    expect(projection.applied).toHaveLength(0);
    expect(harness.deadLettered).toHaveLength(1);
    expect(harness.deadLettered[0].reason).toMatch(/shipmentId/);
  });

  // Each of these used to throw a TypeError or reach Postgres as a NOT NULL violation — neither is
  // terminal, so the message nacked and redelivered forever instead of dead-lettering.
  test.each([
    ['a null payload', null],
    ['a non-object payload', 's-1'],
    ['a null shipmentId', { shipmentId: null }],
    ['a numeric shipmentId', { shipmentId: 42 }],
  ])('dead-letters %s instead of retrying it forever', async (_label, payload) => {
    await start();

    await harness.emit('com.example.shipment.ready.v1', payload, { subject: 'none' });

    expect(projection.applied).toHaveLength(0);
    expect(harness.deadLettered).toHaveLength(1);
    expect(harness.nacked).toHaveLength(0);
  });

  // The projection keeps the row with the latest event time, so one ce-time stamped far ahead —
  // a skewed producer clock, or a deliberately poisoned event — would pin a row for good: every
  // later event for that shipment is "older" and skipped without an error. The broker-assigned
  // publish time is the reference the producer cannot move.
  describe('event time ahead of the publish time', () => {
    const publishedAt = new Date('2026-08-01T09:30:00.000Z');
    const minutesAfterPublish = (minutes: number) =>
      new Date(publishedAt.getTime() + minutes * 60_000);

    test.each(['com.example.shipment.ready.v1', 'com.example.shipment.cancelled.v1'])(
      'dead-letters %s stamped far in the future instead of projecting it',
      async (type) => {
        await start(() => publishedAt);

        await harness.emit(
          type,
          { shipmentId: 's-1', carrier: 'dhl' },
          { subject: 's-1', time: minutesAfterPublish(60) },
        );

        expect(projection.applied).toHaveLength(0);
        expect(harness.deadLettered).toHaveLength(1);
        expect(harness.deadLettered[0].reason).toMatch(/ahead of its publish time/);
        expect(harness.nacked).toHaveLength(0);
      },
    );

    test('dead-letters a year-9999 event time', async () => {
      await start(() => publishedAt);

      await harness.emit(
        'com.example.shipment.ready.v1',
        { shipmentId: 's-1', carrier: 'dhl' },
        { subject: 's-1', time: new Date('9999-12-31T23:59:59Z') },
      );

      expect(projection.applied).toHaveLength(0);
      expect(harness.deadLettered).toHaveLength(1);
    });

    // Ordinary clock drift between producer and broker must not dead-letter good events.
    test('projects an event within the tolerated skew, keeping its own time', async () => {
      await start(() => publishedAt);
      const occurredAt = minutesAfterPublish(1);

      await harness.emit(
        'com.example.shipment.ready.v1',
        { shipmentId: 's-1', carrier: 'dhl' },
        { time: occurredAt },
      );

      expect(projection.applied).toEqual([
        { shipmentId: 's-1', status: 'ready', carrier: 'dhl', occurredAt },
      ]);
      expect(harness.deadLettered).toHaveLength(0);
    });
  });
});
