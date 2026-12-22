import 'reflect-metadata';
import { Controller, Logger, Module, UseFilters } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { EventPattern } from '@nestjs/microservices';
import { trace } from '@opentelemetry/api';
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from '@opentelemetry/sdk-trace-base';
import { afterEach, beforeAll, beforeEach, describe, expect, test, vi } from 'vitest';
import { TerminalEventError, WerkenExceptionFilter } from '@werken/nestjs-google-pubsub';
import type { EventHandler } from '@werken/nestjs-google-pubsub';
import { MessagePipeline, createTelemetry } from '@werken/nestjs-google-pubsub/internal';
import type { Telemetry } from '@werken/nestjs-google-pubsub/internal';
import { createWerkenTestHarness } from '@werken/nestjs-google-pubsub/testing';
import { TEST_TYPE, fakeMessage, fakeTransport } from '@werken/test-support/transport';

const flush = () => new Promise((resolve) => setTimeout(resolve, 10));

async function deliver(
  t: ReturnType<typeof fakeTransport>,
  ...args: Parameters<typeof fakeMessage>
) {
  const sent = fakeMessage(...args);
  t.subscription.emit('message', sent.message);
  await vi.waitFor(() => expect(sent.settled).toHaveLength(1));
  return sent;
}

describe('the message span', () => {
  const exporter = new InMemorySpanExporter();
  beforeAll(() => {
    trace.setGlobalTracerProvider(
      new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] }),
    );
  });
  beforeEach(() => exporter.reset());

  // Through the real transport and pipeline: the facade alone was tested with a hand-written string,
  // which kept passing after the pipeline began returning an object.
  test.each<[string, EventHandler, string, string | undefined, number]>([
    ['a success', () => undefined, 'ack', undefined, 0],
    [
      'a failure',
      () => {
        throw new Error('x');
      },
      'nack',
      'handler-failed',
      2,
    ],
    [
      'a terminal failure',
      () => {
        throw new TerminalEventError('bad');
      },
      'dead-letter',
      undefined,
      0,
    ],
  ])('carries the outcome of %s', async (_name, handler, outcome, failure, status) => {
    const t = fakeTransport(handler);
    await t.listen();
    await deliver(t, 'a');

    const span = exporter.getFinishedSpans().find((s) => s.name === 's process');
    expect(span?.attributes['werken.outcome']).toBe(outcome);
    expect(span?.attributes['werken.failure']).toBe(failure);
    expect(span?.status.code).toBe(status);
  });
});

describe('an ordinary error from a Nest handler', () => {
  @Controller()
  class Failing {
    @EventPattern(TEST_TYPE)
    handle() {
      throw new Error('ECONNREFUSED db:5432');
    }
  }
  @Module({ controllers: [Failing] })
  class FailingModule {}

  @Controller()
  @UseFilters(WerkenExceptionFilter)
  class Filtered extends Failing {
    @EventPattern(TEST_TYPE)
    override handle() {
      return super.handle();
    }
  }
  @Module({ controllers: [Filtered] })
  class FilteredModule {}

  @Controller()
  @UseFilters(WerkenExceptionFilter)
  class Terminal {
    @EventPattern(TEST_TYPE)
    handle() {
      throw new TerminalEventError('never');
    }
  }
  @Module({ controllers: [Terminal] })
  class TerminalModule {}

  afterEach(() => {
    vi.restoreAllMocks();
  });

  async function run(module: unknown) {
    const lines: unknown[][] = [];
    vi.spyOn(Logger.prototype, 'error').mockImplementation((...args: unknown[]) => {
      lines.push(args);
    });
    const harness = await createWerkenTestHarness({ module, delivery: 'pull' });
    await harness.emit(TEST_TYPE, {});
    await harness.close();
    return { harness, line: lines.find(([m]) => String(m).includes('werken: handler failed')) };
  }

  test('is never logged as [object Object]', async () => {
    const { line } = await run(FailingModule);
    expect(String(line?.[0])).toContain('handler failed: Internal server error');
  });

  test('keeps its message and stack frames under WerkenExceptionFilter', async () => {
    const { harness, line } = await run(FilteredModule);
    expect(String(line?.[0])).toContain('handler failed: ECONNREFUSED db:5432');
    expect(String(line?.[1])).toContain('failure-visibility.test.ts');
    expect(harness.nacked).toHaveLength(1);
  });

  test('keeps its message when the filter is registered on the microservice', async () => {
    const t = fakeTransport(undefined);
    const app = await NestFactory.createMicroservice(FailingModule, {
      strategy: t.transport,
      logger: false,
    });
    app.useGlobalFilters(new WerkenExceptionFilter());
    await app.listen();
    await deliver(t, 'a');
    await app.close();

    expect(t.logs.error.join()).toContain('handler failed: ECONNREFUSED db:5432');
  });

  test('still dead-letters a TerminalEventError under WerkenExceptionFilter', async () => {
    const { harness } = await run(TerminalModule);
    expect(harness.deadLettered.map((d) => d.reason)).toEqual(['never']);
  });
});

describe('messages that leave without being processed', () => {
  test('a dead-letter logs its stage and reason', async () => {
    const t = fakeTransport(() => {
      throw new TerminalEventError('unknown shipment');
    });
    await t.listen();
    await deliver(t, 'a');

    expect(t.logs.warn).toEqual([
      expect.stringMatching(/dead-lettered at handler: unknown shipment .*"ceId":"a"/),
    ]);
  });

  test('a policy ack logs once a minute per stage, with the count it held back', async () => {
    let now = new Date('2026-01-01T00:00:00Z');
    const warn = vi.fn<(m: string) => void>();
    const pipeline = new MessagePipeline({
      subscription: 's',
      resolveRoute: () => null,
      now: () => now,
      logger: { warn, error: () => {} },
    });

    for (const id of ['a', 'b', 'c']) await pipeline.handle(fakeMessage(id).message);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0][0]).toMatch(/dropping at unhandled: no handler registered/);

    now = new Date('2026-01-01T00:01:00Z');
    await pipeline.handle(fakeMessage('d').message);
    expect(warn).toHaveBeenCalledTimes(2);
    expect(warn.mock.calls[1][0]).toMatch(/2 more/);
  });
});

describe('a pull stream that closes on its own', () => {
  test('is logged, reported as disconnected and emitted', async () => {
    const t = fakeTransport(() => undefined);
    const statuses: string[] = [];
    t.transport.status.subscribe((s) => statuses.push(s));
    const disconnected = vi.fn();
    t.transport.on('disconnect', disconnected);
    await t.listen();

    t.subscription.endStream();

    expect(statuses).toEqual(['connected', 'disconnected']);
    expect(disconnected).toHaveBeenCalledTimes(1);
    expect(t.logs.error.join()).toMatch(/stream closed.*no more messages/);
  });

  test('can be caught at startup with verifySubscription', async () => {
    const t = fakeTransport(() => undefined, {
      verifySubscription: true,
      createClient: () => ({
        subscription: () => ({
          exists: () => Promise.resolve([false]),
          on: () => {},
          removeAllListeners: () => {},
          close: () => {},
        }),
        topic: () => ({ publishMessage: () => Promise.resolve('1') }),
        close: () => {},
      }),
    });
    await expect(t.listen()).rejects.toThrow(/subscription "s" does not exist/);
  });

  test('is not reported when close() ended it', async () => {
    const t = fakeTransport(() => undefined);
    const disconnected = vi.fn();
    t.transport.on('disconnect', disconnected);
    await t.listen();
    vi.spyOn(t.subscription, 'close').mockImplementation(() => t.subscription.endStream());

    await t.transport.close();

    expect(disconnected).not.toHaveBeenCalled();
    expect(t.logs.error).toEqual([]);
  });
});

describe('metrics', () => {
  test('a throwing instrument does not undo a message that succeeded', async () => {
    const boom = () => {
      throw new Error('exporter exploded');
    };
    const instrument = { add: boom, record: boom };
    const telemetry = createTelemetry({
      serviceName: 'test',
      meterProvider: {
        getMeter: () => ({
          createCounter: () => instrument,
          createHistogram: () => instrument,
          createUpDownCounter: () => instrument,
        }),
      } as never,
    });
    const pipeline = new MessagePipeline({
      subscription: 's',
      resolveRoute: () => ({ handler: () => undefined, pattern: TEST_TYPE }),
      telemetry,
    });

    expect(await pipeline.handle(fakeMessage('a').message)).toBe('ack');
  });

  test('a delivery that joins a running attempt is counted as coalesced', async () => {
    const outcomes: string[] = [];
    const received: string[] = [];
    const telemetry = {
      ...createTelemetry({ enabled: false, serviceName: 'test' }),
      recordReceived: (route: string) => void received.push(route),
      recordOutcome: (_route: string, outcome: string) => void outcomes.push(outcome),
    } satisfies Telemetry;
    const pipeline = new MessagePipeline({
      subscription: 's',
      resolveRoute: () => ({ handler: flush, pattern: TEST_TYPE }),
      telemetry,
      idempotencyStore: {
        has: () => Promise.resolve(false),
        tryRecord: () => Promise.resolve(true),
      },
    });

    await Promise.all([
      pipeline.handle(fakeMessage('a').message),
      pipeline.handle(fakeMessage('a').message),
    ]);

    expect(received).toEqual([TEST_TYPE, TEST_TYPE]);
    expect([...outcomes].sort()).toEqual(['ack', 'coalesced']);
  });
});
