import { EventEmitter } from 'node:events';
import { vi } from 'vitest';
import { InMemoryIdempotencyStore, WerkenPubSubTransport } from '@werken/nestjs-google-pubsub';
import type {
  EventHandler,
  IncomingMessage,
  WerkenTransportOptions,
} from '@werken/nestjs-google-pubsub';

export const TEST_TYPE = 'com.example.thing.happened.v1';

/** A subscription driven by `emit('message')`, whose stream can be ended from outside. */
class FakeSubscription extends EventEmitter {
  isOpen = true;
  close(): void {
    this.isOpen = false;
  }
  /** What the SDK does when it gives up on a stream: flips `isOpen` and emits 'close'. */
  endStream(): void {
    this.isOpen = false;
    this.emit('close');
  }
}

/** A transport on an in-memory client, with its log lines and dead-letters captured. */
export function fakeTransport(
  handler: EventHandler | undefined,
  overrides: Partial<WerkenTransportOptions> = {},
) {
  const subscription = new FakeSubscription();
  const deadLettered: Array<Record<string, string>> = [];
  const transport = new WerkenPubSubTransport({
    projectId: 'p',
    subscription: 's',
    deadLetterTopic: 'dead-letters',
    idempotency: { consumer: 'c', store: new InMemoryIdempotencyStore() },
    createClient: () => ({
      subscription: () => subscription,
      topic: () => ({
        publishMessage: (message) => {
          deadLettered.push(message.attributes);
          return Promise.resolve('1');
        },
      }),
      close: () => {},
    }),
    ...overrides,
  });
  const logs = { warn: [] as string[], error: [] as string[] };
  vi.spyOn(transport['logger'], 'log').mockImplementation(() => {});
  vi.spyOn(transport['logger'], 'debug').mockImplementation(() => {});
  vi.spyOn(transport['logger'], 'warn').mockImplementation((m: unknown) => {
    logs.warn.push(String(m));
  });
  vi.spyOn(transport['logger'], 'error').mockImplementation((m: unknown) => {
    logs.error.push(String(m));
  });
  if (handler !== undefined) transport.addHandler(TEST_TYPE, handler as never, true);
  const listen = () =>
    new Promise<void>((resolve, reject) => {
      transport.listen((error) =>
        error === undefined
          ? resolve()
          : reject(error instanceof Error ? error : new Error('listen failed', { cause: error })),
      );
    });
  return { transport, subscription, deadLettered, logs, listen };
}

export function fakeMessage(
  id: string,
  overrides: { attributes?: Record<string, string>; data?: Buffer } = {},
) {
  const settled: string[] = [];
  const message: IncomingMessage = {
    id: `message-${id}`,
    attributes: {
      'ce-specversion': '1.0',
      'ce-id': id,
      'ce-source': 'https://example.test/service',
      'ce-type': TEST_TYPE,
      ...overrides.attributes,
    },
    data: overrides.data ?? Buffer.from('{}'),
    publishTime: new Date(),
    deliveryAttempt: 1,
    orderingKey: '',
    ack: () => void settled.push('ack'),
    nack: () => void settled.push('nack'),
  };
  return { message, settled };
}
