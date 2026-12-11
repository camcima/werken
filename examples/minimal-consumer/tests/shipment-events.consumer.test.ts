import 'reflect-metadata';
import { afterEach, describe, expect, test, vi } from 'vitest';
import { createWerkenTestHarness } from '@werken/nestjs-google-pubsub/testing';
import type { WerkenTestHarness } from '@werken/nestjs-google-pubsub/testing';
import { WorkerModule } from '../src/worker.module.js';
import { DispatchShipment, ShipmentLookup } from '../src/domain/ports.js';

const TYPE = 'com.example.shipment.ready.v1';

class FakeShipments extends ShipmentLookup {
  async find(id: string) {
    return id === 'known-1' ? { id, destination: 'warehouse-3' } : undefined;
  }
}

class RecordingDispatch extends DispatchShipment {
  readonly dispatched: Array<{ shipment: { id: string }; carrier: string; occurredAt: Date }> = [];
  async execute(command: { shipment: { id: string }; carrier: string; occurredAt: Date }) {
    this.dispatched.push(command);
  }
}

/**
 * §9 acceptance criterion 8: handler tests run green with no network, no credentials and no
 * emulator. Nothing in this file touches GCP.
 */
describe('ShipmentEventsConsumer', () => {
  let harness: WerkenTestHarness;
  let dispatch: RecordingDispatch;

  const start = async () => {
    dispatch = new RecordingDispatch();
    harness = await createWerkenTestHarness({
      module: WorkerModule,
      overrides: [
        { provide: ShipmentLookup, useValue: new FakeShipments() },
        { provide: DispatchShipment, useValue: dispatch },
      ],
    });
  };

  afterEach(async () => {
    await harness?.close();
  });

  test('dispatches a shipment it can find', async () => {
    await start();

    await harness.emit(
      TYPE,
      { shipmentId: 'known-1', carrier: 'acme-freight' },
      { subject: 'known-1' },
    );

    expect(dispatch.dispatched).toHaveLength(1);
    expect(dispatch.dispatched[0].carrier).toBe('acme-freight');
    expect(harness.acked).toHaveLength(1);
  });

  test('gives the handler the occurrence time from the envelope', async () => {
    await start();
    const occurredAt = new Date('2026-08-01T09:30:00.000Z');

    await harness.emit(
      TYPE,
      { shipmentId: 'known-1', carrier: 'acme-freight' },
      { time: occurredAt },
    );

    expect(dispatch.dispatched[0].occurredAt).toEqual(occurredAt);
  });

  // A shipment that will never exist must not burn its retry budget.
  test('dead-letters an unknown shipment instead of retrying forever', async () => {
    await start();

    await harness.emit(TYPE, { shipmentId: 'missing-9', carrier: 'acme-freight' });

    expect(dispatch.dispatched).toHaveLength(0);
    expect(harness.deadLettered).toHaveLength(1);
    expect(harness.deadLettered[0].stage).toBe('handler');
    expect(harness.deadLettered[0].reason).toContain('missing-9');
    expect(harness.nacked).toHaveLength(0);
  });

  // Nothing validates a plain-JSON body before the handler sees it. Each of these used to throw a
  // TypeError, which is not terminal, so the message nacked and redelivered forever.
  test.each([
    ['a null payload', null],
    ['an empty object', {}],
    ['a numeric shipmentId', { shipmentId: 42, carrier: 'acme-freight' }],
    ['a missing carrier', { shipmentId: 'known-1' }],
  ])('dead-letters %s instead of retrying it forever', async (_label, payload) => {
    await start();

    await harness.emit(TYPE, payload);

    expect(dispatch.dispatched).toHaveLength(0);
    expect(harness.deadLettered).toHaveLength(1);
    expect(harness.deadLettered[0].stage).toBe('handler');
    expect(harness.nacked).toHaveLength(0);
  });

  test('ignores event types this consumer does not handle', async () => {
    await start();

    await harness.emit('com.example.unrelated.v1', {});

    expect(dispatch.dispatched).toHaveLength(0);
    expect(harness.acked).toHaveLength(1);
  });
});

/**
 * The stand-in dispatcher logs two values straight from the message body, so a producer controls
 * what lands on stdout. Anything a log viewer could treat as a line break would let it forge a
 * whole record attributed to this worker.
 */
describe('logging dispatch stand-in', () => {
  let harness: WerkenTestHarness;

  afterEach(async () => {
    vi.restoreAllMocks();
    await harness?.close();
  });

  const dispatchAndCapture = async (shipmentId: string, carrier: string) => {
    const logged = vi.spyOn(console, 'log').mockImplementation(() => {});
    harness = await createWerkenTestHarness({ module: WorkerModule });
    await harness.emit(TYPE, { shipmentId, carrier });
    expect(harness.acked).toHaveLength(1);
    return logged.mock.calls.map((call) => call.join(' '));
  };

  test('logs both values quoted', async () => {
    expect(await dispatchAndCapture('known-1', 'dhl')).toEqual(['dispatched "known-1" via "dhl"']);
  });

  // JSON.stringify escapes only U+0000-U+001F. DEL, the C1 block (NEL U+0085 among them) and the
  // two Unicode line separators would pass through it raw.
  test.each([
    ['a newline', '\n', '\\n'],
    ['DEL', '\u007f', '\\u007f'],
    ['NEL', '\u0085', '\\u0085'],
    ['a C1 control', '\u009b', '\\u009b'],
    ['a line separator', '\u2028', '\\u2028'],
    ['a paragraph separator', '\u2029', '\\u2029'],
  ])('escapes %s in a producer-supplied value', async (_label, character, escaped) => {
    const lines = await dispatchAndCapture(
      `known-${character}x`,
      `dhl${character} dispatched "known-2" via "forged"`,
    );

    expect(lines).toHaveLength(1);
    expect(lines[0]).not.toMatch(/[\p{Cc}\u2028\u2029]/u);
    expect(lines[0]).toContain(`"known-${escaped}x"`);
    expect(lines[0]).toContain(`"dhl${escaped} dispatched`);
  });
});
