import 'reflect-metadata';
import { EventEmitter } from 'node:events';
import { Controller, Get, Injectable } from '@nestjs/common';
import type { CanActivate, INestApplication } from '@nestjs/common';
import { APP_GUARD } from '@nestjs/core';
import { Ctx, EventPattern, Payload } from '@nestjs/microservices';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { Test } from '@nestjs/testing';
import { trace } from '@opentelemetry/api';
import { BasicTracerProvider } from '@opentelemetry/sdk-trace-base';
import { afterEach, describe, expect, test, vi } from 'vitest';
import { toPubSubAttributes } from '@werken/cloudevents';
import {
  InMemoryIdempotencyStore,
  WerkenPubSubTransport,
  useWerkenPush,
} from '@werken/nestjs-google-pubsub';
import { applyResourcePrefix } from '@werken/nestjs-google-pubsub/internal';
import type {
  CloudEventContext,
  PushTokenVerifier,
  WerkenTransportOptions,
} from '@werken/nestjs-google-pubsub';

/**
 * Push mode end to end: a real Nest hybrid application, the transport connected as its
 * microservice, `useWerkenPush` mounting the route, and native `fetch` against the listening
 * server. Only the Pub/Sub client is faked, and in push mode nothing should ask it for a
 * subscription at all.
 */

// The verifier library is an optional peer. Hidden per test rather than for the whole file, so the
// other tests keep loading `@opentelemetry/api` through the same module.
const hidden = vi.hoisted(() => ({ authLibrary: false, authLibraryLoads: 0 }));
vi.mock('../src/optional-require.cjs', async (importOriginal) => {
  const actual = await importOriginal<{ optionalRequire: (name: string) => unknown }>();
  return {
    optionalRequire: (name: string) => {
      if (name !== 'google-auth-library') return actual.optionalRequire(name);
      hidden.authLibraryLoads++;
      return hidden.authLibrary ? undefined : actual.optionalRequire(name);
    },
  };
});

const TYPE = 'com.example.thing.happened.v1';
const PATH = '/internal/pubsub/push';
const AUD = 'https://worker.example.test/internal/pubsub/push';
const SA = 'push@project.iam.gserviceaccount.com';

@Injectable()
class Recorder {
  readonly calls: Array<{ data: unknown; ctx: CloudEventContext }> = [];
  behaviour: () => unknown = () => undefined;
}

@Controller()
class ThingConsumer {
  constructor(private readonly recorder: Recorder) {}

  @EventPattern(TYPE)
  async onThing(@Payload() data: unknown, @Ctx() ctx: CloudEventContext) {
    this.recorder.calls.push({ data, ctx });
    await this.recorder.behaviour();
  }
}

/** An ordinary HTTP route, so a global guard has something it is meant to protect. */
@Controller()
class ThingsHttp {
  @Get('/v1/things')
  list() {
    return [];
  }
}

@Injectable()
class DenyAllGuard implements CanActivate {
  canActivate(): boolean {
    return false;
  }
}

class FakeSubscription extends EventEmitter {
  close = vi.fn(async () => {});
}

function fakeClient() {
  const subscription = new FakeSubscription();
  return {
    subscription: vi.fn(() => subscription),
    close: vi.fn(async () => {}),
  };
}

const attrs = (type = TYPE, id = '01931b7c-3f2a-7000-8000-000000000001') =>
  toPubSubAttributes({
    specversion: '1.0',
    id,
    source: 'https://example.test/service',
    type,
    datacontenttype: 'application/json',
    extensions: {},
  });

function wrappedBody(options: { type?: string; id?: string } = {}): string {
  return JSON.stringify({
    message: {
      data: Buffer.from(JSON.stringify({ hello: 'world' })).toString('base64'),
      attributes: attrs(options.type, options.id),
      messageId: 'm1',
      publishTime: '2026-12-13T10:00:00.123Z',
    },
    subscription: 'projects/p/subscriptions/s',
    deliveryAttempt: 3,
  });
}

interface Booted {
  app: INestApplication;
  transport: WerkenPubSubTransport;
  client: ReturnType<typeof fakeClient>;
  createClient: ReturnType<typeof vi.fn>;
  recorder: Recorder;
  logs: { log: string[]; warn: string[]; error: string[] };
  url: string;
}

const apps: INestApplication[] = [];
const savedDelivery = process.env.WERKEN_DELIVERY;

afterEach(async () => {
  for (const app of apps.splice(0)) await app.close();
  hidden.authLibrary = false;
  hidden.authLibraryLoads = 0;
  trace.disable();
  if (savedDelivery === undefined) delete process.env.WERKEN_DELIVERY;
  else process.env.WERKEN_DELIVERY = savedDelivery;
});

/** Builds the hybrid app and the transport, without starting either. */
async function prepare(
  options: Partial<WerkenTransportOptions> = {},
  extra: { guard?: boolean } = {},
): Promise<Omit<Booted, 'url'>> {
  const moduleRef = await Test.createTestingModule({
    controllers: [ThingConsumer, ThingsHttp],
    providers: [Recorder, ...(extra.guard ? [{ provide: APP_GUARD, useClass: DenyAllGuard }] : [])],
  }).compile();
  const app = moduleRef.createNestApplication({ logger: false });
  apps.push(app);
  const client = fakeClient();
  const createClient = vi.fn(() => client as never);
  const transport = new WerkenPubSubTransport({
    projectId: 'p',
    subscription: 's',
    delivery: 'push',
    createClient,
    ...options,
    // Push refuses to start without an auth decision. Most tests here are about something else, so
    // they get an explicit `enabled: false` unless they pass a `push.auth` of their own.
    push: { auth: { enabled: false }, ...options.push },
  });
  const logs = { log: [] as string[], warn: [] as string[], error: [] as string[] };
  for (const level of ['log', 'warn', 'error'] as const) {
    vi.spyOn(transport['logger'], level).mockImplementation((m: unknown) => {
      logs[level].push(String(m));
    });
  }
  app.connectMicroservice({ strategy: transport });
  return { app, transport, client, createClient, recorder: app.get(Recorder), logs };
}

async function bootPush(
  options: Partial<WerkenTransportOptions> = {},
  extra: { guard?: boolean; configure?: (app: INestApplication) => void } = {},
): Promise<Booted> {
  const prepared = await prepare(options, extra);
  const { app, transport } = prepared;
  useWerkenPush(app, transport);
  extra.configure?.(app);
  await app.startAllMicroservices();
  await app.listen(0, '127.0.0.1');
  return { ...prepared, url: (await app.getUrl()).replace('[::1]', '127.0.0.1') };
}

function post(
  url: string,
  body: string = wrappedBody(),
  headers: Record<string, string> = {},
  path = PATH,
) {
  return fetch(`${url}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body,
    signal: AbortSignal.timeout(5000),
  });
}

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((r) => (resolve = r));
  return { promise, resolve };
}

const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('push delivery end to end', () => {
  test('a wrapped request reaches the handler with its push metadata and is acked with 204', async () => {
    const { url, recorder } = await bootPush();

    const response = await post(url);

    expect(response.status).toBe(204);
    expect(recorder.calls).toHaveLength(1);
    const [{ data, ctx }] = recorder.calls;
    expect(data).toEqual({ hello: 'world' });
    expect(ctx.subscription).toBe('s');
    expect(ctx.deliveryAttempt).toBe(3);
    expect(ctx.messageId).toBe('m1');
    // The status is the acknowledgement; a handler reaching for the raw message must not break it.
    expect(() => ctx.raw.ack()).not.toThrow();
  });

  // An unwrapped request without the subscription header has nothing to name, so the context falls
  // back to the configured subscription, with the prefix listen() resolved.
  test('a request that names no subscription reports the resolved configured one', async () => {
    const { url, recorder } = await bootPush({ subscription: 'worker', resourcePrefix: 'dev' });

    const response = await fetch(`${url}${PATH}`, {
      method: 'POST',
      headers: {
        ...attrs(),
        'content-type': 'application/json',
        'x-goog-pubsub-message-id': 'm1',
        'x-goog-pubsub-publish-time': '2026-12-13T10:00:00.123Z',
      },
      body: JSON.stringify({ hello: 'world' }),
    });

    expect(response.status).toBe(204);
    expect(recorder.calls[0].ctx.subscription).toBe(applyResourcePrefix('worker', 'dev'));
  });

  test('an unwrapped request with metadata headers gets the same context', async () => {
    const { url, recorder } = await bootPush();

    const response = await fetch(`${url}${PATH}`, {
      method: 'POST',
      headers: {
        ...attrs(),
        'content-type': 'application/json',
        'x-goog-pubsub-message-id': 'm1',
        'x-goog-pubsub-publish-time': '2026-12-13T10:00:00.123Z',
        'x-goog-pubsub-subscription-name': 'projects/p/subscriptions/s',
        'x-goog-pubsub-delivery-attempt': '3',
      },
      body: JSON.stringify({ hello: 'world' }),
    });

    expect(response.status).toBe(204);
    const [{ data, ctx }] = recorder.calls;
    expect(data).toEqual({ hello: 'world' });
    expect(ctx.subscription).toBe('s');
    expect(ctx.deliveryAttempt).toBe(3);
    expect(ctx.messageId).toBe('m1');
  });

  test('push mode never opens a StreamingPull subscription', async () => {
    const { url, client } = await bootPush();

    expect((await post(url)).status).toBe(204);
    expect(client.subscription).not.toHaveBeenCalled();
  });

  // The same main.ts must work in both modes: the route is mounted either way, and in pull mode it
  // behaves exactly as if it were not there.
  test('pull mode with the route mounted answers 404 and subscribes as before', async () => {
    const { url, client, recorder } = await bootPush({ delivery: 'pull' });

    expect((await post(url)).status).toBe(404);
    expect(client.subscription).toHaveBeenCalledOnce();
    expect(recorder.calls).toHaveLength(0);
  });

  test('WERKEN_DELIVERY selects push when no delivery option is given', () => {
    process.env.WERKEN_DELIVERY = 'push';
    const transport = new WerkenPubSubTransport({
      projectId: 'p',
      subscription: 's',
      createClient: () => fakeClient() as never,
    });
    expect(transport.delivery).toBe('push');
    expect(transport.pushPath).toBe(PATH);
  });

  test('a duplicate delivery is acked without running the handler again', async () => {
    const { url, recorder } = await bootPush({
      idempotency: { consumer: 'worker', store: new InMemoryIdempotencyStore() },
    });

    expect((await post(url)).status).toBe(204);
    expect((await post(url)).status).toBe(204);
    expect(recorder.calls).toHaveLength(1);
  });

  test('an unhandled type is acked with 204, like pull under the default policy', async () => {
    const { url, recorder } = await bootPush();

    expect((await post(url, wrappedBody({ type: 'com.example.unrelated.v1' }))).status).toBe(204);
    expect(recorder.calls).toHaveLength(0);
  });

  // Review Focus 3: the 500 has gone out when the handler finishes. The late completion must still
  // record the marker, so the redelivery Pub/Sub sends after the 500 is acked as a duplicate.
  test('a timed-out handler answers 500, and the redelivery after it completes is a duplicate', async () => {
    const { url, recorder } = await bootPush({
      push: { handlerTimeoutMs: 50 },
      idempotency: { consumer: 'worker', store: new InMemoryIdempotencyStore() },
    });
    recorder.behaviour = () => wait(150);

    expect((await post(url)).status).toBe(500);
    await wait(200);
    expect((await post(url)).status).toBe(204);
    expect(recorder.calls).toHaveLength(1);
  });

  test('a global guard protects HTTP routes but not the push route', async () => {
    const { url, recorder } = await bootPush({}, { guard: true });

    expect((await post(url)).status).toBe(204);
    expect(recorder.calls).toHaveLength(1);
    expect((await fetch(`${url}/v1/things`)).status).toBe(403);
  });

  test('a global prefix does not move the push route', async () => {
    const { url } = await bootPush({}, { configure: (app) => app.setGlobalPrefix('v1') });

    expect((await post(url)).status).toBe(204);
  });
});

describe('late mount (Review Focus 5)', () => {
  const FIX_HINT = 'useWerkenPush must be called before app.init()/listen()';

  // The route mounted behind a JSON parser finds the body already consumed. Waiting for 'end' would
  // hang until Pub/Sub's deadline, so it must answer at once and say how to fix the bootstrap.
  test('a route behind a body parser answers 500 promptly and logs the fix once', async () => {
    const { app, transport, logs, recorder } = await prepare();
    (app as NestExpressApplication).useBodyParser('json');
    useWerkenPush(app, transport);
    await app.startAllMicroservices();
    await app.listen(0, '127.0.0.1');
    const url = (await app.getUrl()).replace('[::1]', '127.0.0.1');

    const first = await fetch(`${url}${PATH}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: wrappedBody(),
      signal: AbortSignal.timeout(1000),
    });
    expect(first.status).toBe(500);
    expect((await post(url)).status).toBe(500);
    expect(recorder.calls).toHaveLength(0);

    expect(logs.error.filter((m) => m.includes(FIX_HINT))).toHaveLength(1);
  });

  // After init() the route is registered behind Nest's not-found handler, which answers every
  // unmatched request itself, so the push handler is never reached. Pinned here so the behaviour is
  // known: a prompt 404, not a hang.
  test('mounting after app.init() is answered 404 promptly by Nest, never reaching the handler', async () => {
    const { app, transport, recorder } = await prepare();
    await app.startAllMicroservices();
    await app.init();
    useWerkenPush(app, transport);
    await app.listen(0, '127.0.0.1');
    const url = (await app.getUrl()).replace('[::1]', '127.0.0.1');

    const response = await fetch(`${url}${PATH}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: wrappedBody(),
      signal: AbortSignal.timeout(1000),
    });
    expect(response.status).toBe(404);
    expect(recorder.calls).toHaveLength(0);
  });

  // Ruling R9: the one late mount Nest makes visible through its public API. Refusing it turns a
  // silent 404 that Pub/Sub retries forever into a bootstrap failure that names the fix.
  test('mounting after app.listen() throws, naming the fix', async () => {
    const { app, transport } = await prepare();
    await app.startAllMicroservices();
    await app.listen(0, '127.0.0.1');

    expect(() => useWerkenPush(app, transport)).toThrow(
      'werken: useWerkenPush must be called before app.init()/listen()',
    );
  });

  // The parameter is structural so a bare Express app or a hand-rolled adapter mounts too; one
  // without getHttpServer has nothing to check and is mounted as asked.
  test('an app exposing only use() is mounted without the listening check', async () => {
    const { transport } = await prepare();
    const use = vi.fn();

    useWerkenPush({ use }, transport);

    expect(use).toHaveBeenCalledWith(PATH, transport.pushRequestHandler());
  });
});

describe('drain', () => {
  test('close() refuses new requests, waits for the one in flight, then flushes telemetry', async () => {
    const provider = new BasicTracerProvider();
    const forceFlush = vi.spyOn(provider, 'forceFlush');
    trace.setGlobalTracerProvider(provider);
    const { url, transport, recorder } = await bootPush();
    const gate = deferred();
    recorder.behaviour = () => gate.promise;

    const first = post(url);
    await vi.waitFor(() => expect(recorder.calls).toHaveLength(1));

    const closing = transport.close();
    expect((await post(url)).status).toBe(503);
    expect(forceFlush).not.toHaveBeenCalled();

    gate.resolve();
    expect((await first).status).toBe(204);
    await closing;
    expect(forceFlush).toHaveBeenCalledOnce();
  });

  test('a handler still running at the drain timeout is answered 503 and close() resolves', async () => {
    const { url, transport, recorder } = await bootPush({ shutdownDrainTimeoutMs: 50 });
    recorder.behaviour = () => new Promise(() => {});

    const startedAt = Date.now();
    const first = post(url);
    await vi.waitFor(() => expect(recorder.calls).toHaveLength(1));

    await transport.close();
    expect((await first).status).toBe(503);
    expect(Date.now() - startedAt).toBeLessThan(1000);
  });

  // The ingress state is checked before authentication and the body read, so a drain can begin
  // while a request is still in either. It must not then start a handler the drain never saw.
  test('a request that passed the state check before the drain began is answered 503, not run', async () => {
    const gate = deferred();
    const verifier: PushTokenVerifier = {
      verify: async () => {
        await gate.promise;
        return { iss: 'https://accounts.google.com', aud: AUD, email: SA, email_verified: true };
      },
    };
    const verify = vi.spyOn(verifier, 'verify');
    const { url, transport, recorder } = await bootPush({
      push: { auth: { audience: AUD, allowedServiceAccounts: [SA], verifier } },
    });

    const first = post(url, wrappedBody(), { authorization: 'Bearer good' });
    await vi.waitFor(() => expect(verify).toHaveBeenCalledOnce());
    const closing = transport.close();
    gate.resolve();

    expect((await first).status).toBe(503);
    await closing;
    expect(recorder.calls).toHaveLength(0);
  });
});

describe('auth wiring', () => {
  const verifier: PushTokenVerifier = {
    verify: async (token) => {
      if (token !== 'good') throw new Error('bad signature');
      return { iss: 'https://accounts.google.com', aud: AUD, email: SA, email_verified: true };
    },
  };

  test('a request without a token is 401; a valid token is 204', async () => {
    const { url, recorder } = await bootPush({
      push: { auth: { audience: AUD, allowedServiceAccounts: [SA], verifier } },
    });

    expect((await post(url)).status).toBe(401);
    expect(recorder.calls).toHaveLength(0);
    expect((await post(url, wrappedBody(), { authorization: 'Bearer good' })).status).toBe(204);
    expect(recorder.calls).toHaveLength(1);
  });

  // The Google verifier caches signing certificates per client, so building one per request would
  // refetch them every time. Tokenless requests are refused before the verifier runs, which keeps
  // this test off the network while still showing nothing is rebuilt on the request path.
  test('the default verifier is built once at startup, not per request', async () => {
    const { url } = await bootPush({
      push: { auth: { audience: AUD, allowedServiceAccounts: [SA] } },
    });
    expect(hidden.authLibraryLoads).toBe(1);

    for (let i = 0; i < 3; i++) expect((await post(url)).status).toBe(401);
    expect(hidden.authLibraryLoads).toBe(1);
  });

  test('without google-auth-library and no verifier, startup fails naming the library', async () => {
    hidden.authLibrary = true;
    const { app, client } = await prepare({
      push: { auth: { audience: AUD, allowedServiceAccounts: [SA] } },
    });

    await expect(app.startAllMicroservices()).rejects.toThrow(/google-auth-library/);
    // The verifier is built after the client, so the failed start must close it, not leak it.
    expect(client.close).toHaveBeenCalledOnce();
  });

  test('auth enabled without an audience fails startup naming push.auth.audience', async () => {
    const { app, createClient } = await prepare({
      push: { auth: { enabled: true, allowedServiceAccounts: [SA] } },
    });

    await expect(app.startAllMicroservices()).rejects.toThrow(/push\.auth\.audience/);
    // Validation runs before anything connects, so there is no client to leak.
    expect(createClient).not.toHaveBeenCalled();
  });

  // Fail closed: leaving push.auth out must not quietly mean "no verification".
  test('push mode without push.auth fails startup and connects nothing', async () => {
    const { app, createClient } = await prepare({ push: { auth: undefined } });

    await expect(app.startAllMicroservices()).rejects.toThrow(/push mode needs push\.auth/);
    expect(createClient).not.toHaveBeenCalled();
  });

  // With in-app verification off, the route is protected only by Cloud Run IAM. That is a
  // legitimate deployment, but only by an explicit `enabled: false`, and it is still announced.
  test('startup warns when in-app verification is off, and not when it is on', async () => {
    const off = await bootPush();
    const offWarnings = off.logs.warn.filter((m) => m.includes('token verification is disabled'));
    expect(offWarnings).toHaveLength(1);
    expect(offWarnings[0]).toMatch(/IAM/);
    expect(offWarnings[0]).toContain('push.auth.audience');
    expect(offWarnings[0]).toContain('push.auth.allowedServiceAccounts');

    const on = await bootPush({
      push: { auth: { audience: AUD, allowedServiceAccounts: [SA], verifier } },
    });
    expect(on.logs.warn.filter((m) => m.includes('token verification is disabled'))).toEqual([]);
  });

  test('pull mode does not warn about push verification', async () => {
    const { logs } = await bootPush({ delivery: 'pull' });
    expect(logs.warn.filter((m) => m.includes('token verification'))).toEqual([]);
  });
});

describe('health and unwrap in push mode', () => {
  test('isHealthy is true once listening and false after close', async () => {
    const { transport } = await bootPush();

    expect(transport.isHealthy()).toBe(true);
    await transport.close();
    expect(transport.isHealthy()).toBe(false);
  });

  test('isHealthy is false before startup, and requests then get 503', async () => {
    const { app, transport } = await prepare();
    useWerkenPush(app, transport);
    // The HTTP server is up but the microservice has not started.
    await app.listen(0, '127.0.0.1');
    const url = (await app.getUrl()).replace('[::1]', '127.0.0.1');

    expect(transport.isHealthy()).toBe(false);
    expect((await post(url)).status).toBe(503);
  });

  test('unwrap throws, since push has no subscription to hand out', async () => {
    const { transport } = await bootPush();

    expect(() => transport.unwrap()).toThrow('werken: push delivery has no subscription to unwrap');
  });

  test('pushRequestHandler is memoised', async () => {
    const { transport } = await prepare();

    expect(transport.pushRequestHandler()).toBe(transport.pushRequestHandler());
  });
});
