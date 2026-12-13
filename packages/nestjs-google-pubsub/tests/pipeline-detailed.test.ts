import { describe, expect, test, vi } from 'vitest';
import { MessagePipeline } from '@werken/nestjs-google-pubsub/internal';
import type { PipelineFailure, PipelineResult } from '@werken/nestjs-google-pubsub/internal';
import {
  InMemoryIdempotencyStore,
  TerminalEventError,
  WriterSchemaUnavailableError,
} from '@werken/nestjs-google-pubsub';
import type { CloudEventContext, IncomingMessage } from '@werken/nestjs-google-pubsub';

const TYPE = 'com.example.thing.happened.v1';

function message(overrides: Partial<IncomingMessage> = {}): IncomingMessage {
  return {
    id: 'pubsub-message-1',
    attributes: {
      'ce-specversion': '1.0',
      'ce-id': '01931b7c-3f2a-7000-8000-000000000001',
      'ce-source': 'https://example.test/service',
      'ce-type': TYPE,
    },
    data: Buffer.from(JSON.stringify({ hello: 'world' })),
    publishTime: new Date('2026-08-02T15:00:00.000Z'),
    deliveryAttempt: 0,
    orderingKey: '',
    ack: () => {},
    nack: () => {},
    ...overrides,
  };
}

function invalidEnvelope(): IncomingMessage {
  const m = message();
  const attributes = { ...m.attributes, 'ce-id': '' };
  return { ...m, attributes };
}

function pipelineWith(
  handlers: Record<string, (data: unknown, ctx: CloudEventContext) => unknown>,
  extra: Partial<ConstructorParameters<typeof MessagePipeline>[0]> = {},
) {
  return new MessagePipeline({
    subscription: 'projects/p/subscriptions/s',
    resolveRoute: (type) =>
      handlers[type] === undefined ? null : { handler: handlers[type], pattern: type },
    ...extra,
  });
}

describe('handleDetailed failure reasons', () => {
  test('invalid envelope with a nack policy', async () => {
    const p = pipelineWith({ [TYPE]: () => {} }, { validation: { onInvalidEnvelope: 'nack' } });
    expect(await p.handleDetailed(invalidEnvelope())).toEqual({
      outcome: 'nack',
      failure: 'invalid-envelope',
    });
  });

  test('invalid envelope with the default policy and no dead-letter publisher', async () => {
    const result = await pipelineWith({ [TYPE]: () => {} }).handleDetailed(invalidEnvelope());
    const expected: PipelineFailure = 'invalid-envelope';
    expect(result.failure).toBe(expected);
  });

  test('undecodable body', async () => {
    const p = pipelineWith({ [TYPE]: () => {} }, { validation: { onDecodeFailure: 'nack' } });
    const result = await p.handleDetailed(message({ data: Buffer.from('{not json') }));
    expect(result).toEqual({ outcome: 'nack', failure: 'undecodable' });
  });

  test('writer schema unavailable', async () => {
    const codec = {
      decode: () => Promise.reject(new WriterSchemaUnavailableError('rev', new Error('down'))),
    };
    const result = await pipelineWith({ [TYPE]: () => {} }, { codec }).handleDetailed(message());
    expect(result).toEqual({ outcome: 'nack', failure: 'schema-unavailable' });
  });

  test('idempotency store unavailable', async () => {
    const store = new InMemoryIdempotencyStore();
    vi.spyOn(store, 'has').mockRejectedValue(new Error('store down'));
    const p = pipelineWith({ [TYPE]: () => {} }, { idempotencyStore: store, consumer: 'c' });
    expect(await p.handleDetailed(message())).toEqual({
      outcome: 'nack',
      failure: 'idempotency-unavailable',
    });
  });

  test('handler throws', async () => {
    const p = pipelineWith({
      [TYPE]: () => {
        throw new Error('x');
      },
    });
    expect(await p.handleDetailed(message())).toEqual({
      outcome: 'nack',
      failure: 'handler-failed',
    });
  });

  test('terminal handler failure with no dead-letter publisher', async () => {
    const p = pipelineWith({
      [TYPE]: () => {
        throw new TerminalEventError('bad');
      },
    });
    const result = await p.handleDetailed(message());
    expect(result).toEqual({ outcome: 'nack', failure: 'handler-failed' });
  });

  test('dead-letter publish fails', async () => {
    const deadLetterPublisher = { publish: vi.fn().mockRejectedValue(new Error('topic down')) };
    const p = pipelineWith({ [TYPE]: () => {} }, { deadLetterPublisher });
    expect(await p.handleDetailed(invalidEnvelope())).toEqual({
      outcome: 'nack',
      failure: 'dead-letter-unavailable',
    });
  });

  test('unhandled type with a nack policy', async () => {
    const p = pipelineWith({}, { onUnhandledPattern: 'nack' });
    expect(await p.handleDetailed(message())).toEqual({ outcome: 'nack', failure: 'unhandled' });
  });
});

describe('handleDetailed non-failures', () => {
  test('success carries no failure', async () => {
    const result: PipelineResult = await pipelineWith({ [TYPE]: () => {} }).handleDetailed(
      message(),
    );
    expect(result).toEqual({ outcome: 'ack' });
    expect(result.failure).toBeUndefined();
  });

  test('dead-lettered carries no failure', async () => {
    const deadLetterPublisher = { publish: vi.fn().mockResolvedValue(undefined) };
    const p = pipelineWith({ [TYPE]: () => {} }, { deadLetterPublisher });
    expect(await p.handleDetailed(invalidEnvelope())).toEqual({ outcome: 'dead-letter' });
  });
});

describe('per-message subscription', () => {
  test('overrides the configured subscription in the context and the dead letter', async () => {
    let seen: string | undefined;
    const deadLetterPublisher = { publish: vi.fn().mockResolvedValue(undefined) };
    const p = pipelineWith(
      {
        [TYPE]: (_data, ctx) => {
          seen = ctx.subscription;
        },
      },
      { deadLetterPublisher },
    );

    await p.handleDetailed(message(), 'push-sub');
    expect(seen).toBe('push-sub');

    await p.handleDetailed(invalidEnvelope(), 'push-sub');
    expect(deadLetterPublisher.publish).toHaveBeenCalledWith(
      expect.objectContaining({ subscription: 'push-sub' }),
    );
  });
});

describe('handle', () => {
  test('still resolves to a bare outcome', async () => {
    expect(await pipelineWith({ [TYPE]: () => {} }).handle(message())).toBe('ack');
  });
});
