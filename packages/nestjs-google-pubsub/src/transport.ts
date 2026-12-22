import { Server } from '@nestjs/microservices';
import type { CustomTransportStrategy } from '@nestjs/microservices';
import { MessagePipeline } from './pipeline.js';
import type { PipelineResult } from './pipeline.js';
import { PubSubDeadLetterPublisher } from './dead-letter.js';
import type { DeadLetterPublisher } from './dead-letter.js';
import { errorMessage } from './errors.js';
import { escapeControlCharacters } from './logging.js';
import { AvroCodec } from './schema/avro-codec.js';
import { NoopIdempotencyStore, createSqlIdempotencyStore } from './idempotency.js';
import {
  DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
  assertValidOptions,
  resolveAttemptTimeoutMs,
  resolveDelivery,
  resolvePushOptions,
  toSubscriberOptions,
  type DeliveryMode,
  type PubSubClientLike,
  type SubscriptionLike,
  type WerkenTransportOptions,
} from './options.js';
import type { IdempotencyStore } from './idempotency.js';
import { applyResourcePrefix, assertResourcePrefixSafe } from './resource-name.js';
import { PatternRouter } from './pattern-router.js';
import { createTelemetry } from './telemetry.js';
import type { Telemetry } from './telemetry.js';
import type { IncomingMessage } from './types.js';
import { authenticatePush, type PushTokenVerifier } from './push/auth.js';
import type { PushDelivery } from './push/decode.js';
import { createGoogleOidcVerifier } from './push/google-verifier.js';
import {
  createPushRequestHandler,
  type PushIngressState,
  type PushRequestHandler,
} from './push/handler.js';

export type WerkenTransportStatus = 'connected' | 'disconnected';

// oxlint-disable-next-line typescript/no-unsafe-function-type -- shape required by Server's EventsMap constraint
export interface WerkenTransportEvents extends Record<string, Function> {
  error: (error: unknown) => void;
  close: () => void;
  /**
   * The pull stream ended without `close()` being called: a deleted subscription, a revoked
   * permission. Nothing resubscribes, so a worker should shut down and let its platform restart it.
   */
  disconnect: () => void;
}

/**
 * Nest custom transport for Google Cloud Pub/Sub.
 *
 * `on()` and `unwrap()` are abstract on Nest's `Server` base class — note they are NOT part of
 * `CustomTransportStrategy`, which requires only `listen()`/`close()`. Both must therefore be
 * implemented here even though nothing in the transport contract asks for them. Verified against
 * @nestjs/microservices 11.1.28.
 */
export class WerkenPubSubTransport
  extends Server<WerkenTransportEvents, WerkenTransportStatus>
  implements CustomTransportStrategy
{
  /** Resolved once, at construction, so a bad `WERKEN_DELIVERY` fails before anything starts. */
  readonly delivery: DeliveryMode;
  /** The route `useWerkenPush` mounts the push handler on. */
  readonly pushPath: string;
  private client?: PubSubClientLike;
  private subscription?: SubscriptionLike;
  /**
   * In-flight handlers, so shutdown can wait for them rather than cutting them off. Push deliveries
   * live here too, with `nack()` answering their request 503, so one drain serves both modes.
   */
  private readonly inFlight = new Map<IncomingMessage, Promise<unknown>>();
  /**
   * Messages this transport has already acked or nacked. Membership of `inFlight` cannot answer
   * that: a message stays in it until handleMessage's finally, so anything that throws between the
   * settle and that point would otherwise be "recovered" by nacking work that already succeeded.
   * Weak, so a settled message is not kept alive by having been recorded here.
   */
  private readonly settled = new WeakSet<IncomingMessage>();
  private draining = false;
  /** The in-progress drain, so every later close() awaits it rather than reporting a false finish. */
  private closing?: Promise<void>;
  /**
   * Set by the first close() and never cleared. close() is memoised, so a transport that subscribed
   * after it would be a live consumer no later close() could stop; startup checks this instead.
   */
  private closeRequested = false;
  // oxlint-disable-next-line typescript/no-unsafe-function-type -- Server<EventsMap> constrains to Record<string, Function>, so this is the type Nest hands us
  private readonly listeners = new Map<keyof WerkenTransportEvents, Function[]>();
  private pipeline: MessagePipeline;
  private readonly idempotencyStore: IdempotencyStore;
  private readonly telemetry: Telemetry;
  /** Built once at listen(), so patterns are not re-scanned for every message. */
  private router?: PatternRouter;
  /**
   * The prefix-resolved subscription name, once listen() has worked it out; the raw configured name
   * until then, for the same reason the provisional pipeline uses it (see the constructor).
   *
   * Held because telemetry outside the pipeline needs it too: `CloudEventContext.subscription`,
   * dead-letter provenance and the pipeline's own metrics all report the resolved name, and an
   * in-flight series labelled with the raw one joins to none of them.
   */
  private resolvedSubscription: string;
  /**
   * What the push route answers. Pull is `disabled` for good; push moves from `starting` to `ready`
   * when start() succeeds and to `draining` when close() begins. A failed start() leaves it at
   * `starting`, so Pub/Sub keeps getting 503 and retries elsewhere instead of handing messages to
   * a consumer that never finished starting.
   */
  private pushState: PushIngressState;
  private pushHandler?: PushRequestHandler;
  /** Built once in start(): the Google verifier caches signing certificates per instance. */
  private pushVerifier?: PushTokenVerifier;

  constructor(private readonly options: WerkenTransportOptions) {
    super();
    this.delivery = resolveDelivery(options, process.env);
    this.pushPath = resolvePushOptions(options).path;
    this.pushState = this.delivery === 'push' ? 'starting' : 'disabled';
    this.resolvedSubscription = options.subscription;
    // Constructed eagerly so the "no idempotency store" warning fires at startup, not on the first
    // message — an operator should learn about it before traffic arrives.
    this.idempotencyStore = resolveIdempotencyStore(options, (m: string) => {
      this.logger.warn(m);
    });
    this.telemetry = createTelemetry({
      enabled: options.telemetry?.enabled,
      serviceName: options.telemetry?.serviceName ?? 'werken',
      delivery: this.delivery,
    });
    // Built without a dead-letter publisher until listen() has a client to give it; terminal
    // messages nack rather than being dropped in the meantime. The raw subscription name is
    // provisional: resolving the prefix here would move an invalid-prefix error from startup to
    // construction, and listen() replaces this pipeline with one naming the resolved subscription
    // before any message can arrive.
    this.pipeline = this.buildPipeline(options.subscription, undefined);
  }

  private buildCodec(client: PubSubClientLike): AvroCodec | undefined {
    const registry = this.options.schemaRegistry;
    if (registry === undefined) return undefined;

    return new AvroCodec({
      fetchWriterSchema: async (revisionQualifiedName) => {
        if (client.schema === undefined) {
          throw new Error('Pub/Sub client does not expose schema()');
        }
        const schema = await client.schema(revisionQualifiedName).get();
        if (schema.definition === undefined || schema.definition === null) {
          throw new Error(`schema ${revisionQualifiedName} has no definition`);
        }
        return schema.definition;
      },
      readerTypeFor: registry.readerTypeFor,
      strict: registry.strict,
      cacheTtlMs: registry.cacheTtlMs,
      maxCachedRevisions: registry.maxCachedRevisions,
      onCacheResult: (result) => this.telemetry.recordSchemaCache(result),
      logger: {
        debug: (m) => {
          this.logger.debug?.(m);
        },
        warn: (m) => {
          this.logger.warn(m);
        },
      },
    });
  }

  private buildPipeline(
    subscription: string,
    deadLetterPublisher: DeadLetterPublisher | undefined,
    codec?: AvroCodec,
  ): MessagePipeline {
    return new MessagePipeline({
      subscription,
      resolveRoute: (type) => this.router?.resolve(type) ?? null,
      deadLetterPublisher,
      codec,
      idempotencyStore: this.idempotencyStore,
      consumer: this.options.idempotency?.consumer,
      idempotencyTtlMs: this.options.idempotency?.ttlMs,
      attemptTimeoutMs: resolveAttemptTimeoutMs(this.options, this.delivery),
      telemetry: this.telemetry,
      validation: this.options.validation,
      onUnhandledPattern: this.options.onUnhandledPattern,
      // debug included: a skipped duplicate is acked without running the handler, and its debug
      // line is the only trace that leaves in the logs.
      logger: {
        debug: (m) => {
          this.logger.debug?.(m);
        },
        warn: (m) => {
          this.logger.warn(m);
        },
        error: (m: string, ...frames: string[]) => {
          this.logger.error(m, ...frames);
        },
      },
    });
  }

  listen(callback: (...optionalParams: unknown[]) => void): void {
    void this.start().then(
      () => callback(),
      (error: unknown) => callback(error),
    );
  }

  private async start(): Promise<void> {
    // Reachable without a mistake: with enableShutdownHooks(), a SIGTERM during a slow bootstrap
    // drives close() before app.listen() runs.
    if (this.closeRequested) {
      throw new Error(
        'werken: listen() called after close() — a closed transport cannot be restarted',
      );
    }

    // Validated before anything connects, so a bad number fails here rather than as surprising SDK,
    // timer or SQL behaviour much later.
    assertValidOptions(this.options, this.delivery);

    const prefix = this.options.resourcePrefix;
    assertResourcePrefixSafe(
      prefix,
      this.options.allowUnsafeResourcePrefix === true,
      process.env.NODE_ENV,
    );

    // Resolved before anything connects, so an invalid prefix fails here rather than at first
    // publish, with the full name the operator actually needs to see.
    const subscriptionName = applyResourcePrefix(this.options.subscription, prefix);
    const deadLetterTopic =
      this.options.deadLetterTopic === undefined
        ? undefined
        : applyResourcePrefix(this.options.deadLetterTopic, prefix);

    if (prefix !== undefined && prefix !== '') {
      // Silent name rewriting is exactly the thing that costs an hour to diagnose when someone
      // forgets an env var is set.
      this.logger.warn(
        `werken: resourcePrefix ${JSON.stringify(prefix)} is active — ` +
          // Push never subscribes: Pub/Sub calls in, and the name is only the fallback label for
          // a delivery whose body does not carry its subscription.
          (this.delivery === 'push'
            ? `expecting push deliveries for ${JSON.stringify(subscriptionName)}`
            : `subscribing to ${JSON.stringify(subscriptionName)}`) +
          (deadLetterTopic === undefined
            ? ''
            : ` and dead-lettering to ${JSON.stringify(deadLetterTopic)}`) +
          '. This is a development-only affordance; unset it in production.',
      );
    }

    // A controller missing from its module's `controllers` array registers nothing, and Nest says
    // nothing about it. With no handler every message is unhandled, which the default 'ack' policy
    // turns into a worker that reports healthy while it drains the whole subscription. The
    // ignore-unknown-types default exists for a consumer that handles *some* of a topic's types;
    // one that handles none of them is a wiring mistake, and is refused like every other handler
    // that would never run.
    if (this.getHandlers().size === 0) {
      throw new Error(
        'werken: no @EventPattern handler was discovered, so every message would be unhandled. ' +
          "Check that the controller declaring the handlers is listed in its module's `controllers` " +
          '(not `providers`), and that the module is imported by the one passed to createMicroservice().',
      );
    }

    // Built before anything connects, so an ambiguous or unsupported pattern fails startup rather
    // than leaving a handler that silently never runs.
    this.router = new PatternRouter(this.getHandlers());

    this.client = this.options.createClient?.(this.options) ?? this.createDefaultClient();

    // Everything past the client's creation runs guarded: a failure here has already allocated SDK
    // resources, and leaving them behind means a crash loop or a test suite stacks up gRPC
    // channels, retry timers and credentials-backed clients.
    try {
      this.buildRuntimePipeline(this.client, subscriptionName, deadLetterTopic);
      if (this.delivery === 'push') {
        this.startPush();
      } else {
        await this.startSubscribing(this.client, subscriptionName, prefix);
      }
    } catch (error) {
      await this.closePartialStartup();
      throw error;
    }
  }

  /** Shared by both modes: the pipeline that replaces the provisional one built at construction. */
  private buildRuntimePipeline(
    client: PubSubClientLike,
    subscriptionName: string,
    deadLetterTopic: string | undefined,
  ): void {
    // The resolved name, not options.subscription: it is what CloudEventContext.subscription,
    // telemetry labels and dead-letter provenance report, so all three name the resource that
    // actually delivered the message.
    this.resolvedSubscription = subscriptionName;
    this.pipeline = this.buildPipeline(
      subscriptionName,
      deadLetterTopic === undefined
        ? undefined
        : new PubSubDeadLetterPublisher(client, deadLetterTopic),
      this.buildCodec(client),
    );
  }

  /**
   * Push needs no subscriber: Pub/Sub delivers over HTTP and the mounted route answers. What is
   * left is the verifier, built here so a missing `google-auth-library` fails startup rather than
   * the first request, and the ingress switch that lets requests through.
   */
  private startPush(): void {
    const { auth } = resolvePushOptions(this.options);
    if (auth === undefined) {
      // Only reachable through an explicit `enabled: false` — validation refuses an omitted
      // `push.auth`. Still said at startup: the safety of the route now rests on a Cloud Run
      // setting this process cannot see, and whoever reads the logs may not be who wrote the config.
      this.logger.warn(
        'werken: push in-app token verification is disabled (push.auth.enabled: false). The push ' +
          'route is protected only if the Cloud Run service requires authentication (IAM ' +
          'Invoker); set push.auth.audience and push.auth.allowedServiceAccounts to verify tokens ' +
          'in-app.',
      );
    } else {
      this.pushVerifier = auth.verifier ?? createGoogleOidcVerifier();
    }

    this.draining = false;
    this.pushState = 'ready';
    this._status$.next('connected');
  }

  private async startSubscribing(
    client: PubSubClientLike,
    subscriptionName: string,
    prefix: string | undefined,
  ): Promise<void> {
    this.draining = false;
    const { flowControl, streamingOptions, minAckDeadlineMs, maxExtensionTimeMs } =
      toSubscriberOptions(this.options);
    const Duration = this.loadDuration();
    this.subscription = client.subscription(subscriptionName, {
      flowControl,
      streamingOptions,
      // Must be the SDK's own Duration: it calls .total() and Duration.compare() on these, so a
      // structurally-similar object throws "first.total is not a function" on close().
      ...(Duration === undefined
        ? {}
        : {
            minAckDeadline: Duration.from({ millis: minAckDeadlineMs }),
            maxExtensionTime: Duration.from({ millis: maxExtensionTimeMs }),
          }),
    });

    // The library never provisions resources. A scoped subscription that was not created is a
    // startup failure, not a consumer that sits there healthy and receives nothing.
    // Without a prefix it is opt-in, because it needs a permission a consumer may not hold.
    const scoped = prefix !== undefined && prefix !== '';
    if (
      (scoped || this.options.verifySubscription === true) &&
      this.subscription.exists !== undefined
    ) {
      const [exists] = await this.subscription.exists();
      // The one await in startup, so the one place a close() can land mid-way. drain() has already
      // closed whatever was created; attaching listeners now would revive it.
      if (this.closeRequested) {
        throw new Error(
          'werken: close() was called while the transport was starting — not subscribing',
        );
      }
      if (!exists) {
        throw new Error(
          `werken: subscription ${JSON.stringify(subscriptionName)} does not exist in project ` +
            `${JSON.stringify(this.options.projectId)}. ` +
            (scoped
              ? 'Scoped resources are not created by this library — create it, or unset resourcePrefix.'
              : 'This library does not create it.'),
        );
      }
    }

    this.subscription.on('message', (message: IncomingMessage) => {
      void this.handleMessage(message);
    });

    this.subscription.on('error', (error: unknown) => {
      // Logged as well as emitted. Registering an `on('error')` listener is optional, and a broker
      // error that disappears silently is exactly what gets diagnosed hours too late.
      this.logger.error(`werken: subscription error: ${asMessage(error)}`);
      this.emit('error', error);
    });

    // The SDK closes the subscription itself once it meets an error it will not retry. Unreported,
    // that is a worker that looks connected and receives nothing.
    this.subscription.on('close', () => {
      if (this.closeRequested) return;
      this.logger.error(
        `werken: the stream closed for ${JSON.stringify(subscriptionName)} — no more messages will be ` +
          'received until this process restarts',
      );
      this._status$.next('disconnected');
      this.emit('disconnect');
    });

    this._status$.next('connected');
  }

  /**
   * Closes whatever startup managed to create before it failed, and clears the instance state so a
   * later close() cannot double-close it.
   *
   * Close failures are swallowed deliberately: the startup error is the one the operator needs, and
   * replacing it with "close failed" while unwinding would bury the actual cause.
   */
  private async closePartialStartup(): Promise<void> {
    const { subscription, client } = this;
    this.subscription = undefined;
    this.client = undefined;

    try {
      await subscription?.close();
    } catch {
      /* startup already failed; that error is the one worth reporting */
    }
    try {
      await client?.close();
    } catch {
      /* as above */
    }
  }

  /**
   * Drain sequence, and the answer to every later caller of it. Nest calls this on shutdown, which
   * needs `app.enableShutdownHooks()` in the consumer's bootstrap — without it, scale-down kills
   * in-flight work and produces duplicates on every event.
   *
   * Held rather than short-circuited so a second close() reports finished when the drain actually
   * is. Nest awaits this to decide when the process may exit, and telling it "done" while
   * in-flight handlers are still running is how work gets cut off at exactly the moment shutdown
   * was supposed to protect it.
   */
  async close(): Promise<void> {
    this.closeRequested = true;
    this.closing ??= this.drain();
    return this.closing;
  }

  private async drain(): Promise<void> {
    if (this.draining) return;
    this.draining = true;
    // A push request arriving from here on gets 503, so Pub/Sub retries it on a live instance.
    if (this.delivery === 'push') this.pushState = 'draining';
    const startedAt = Date.now();

    // 1. Stop taking new work — by the `draining` flag, which handleMessage checks, and NOT by
    //    removing the 'message' listener. The SDK closes the subscriber the moment its last
    //    'message' listener goes, and its default close nacks every message it holds, including
    //    the ones whose handlers are still running here. A nacked message ignores a later ack, so
    //    every handler that finished during the drain would have its ack discarded and its work
    //    redelivered. The listeners all come off in step 4, once the subscription is closed.

    // 2. Await in-flight handlers, bounded.
    const timeoutMs = this.options.shutdownDrainTimeoutMs ?? DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS;
    const outstanding = [...this.inFlight.values()];
    const completed = outstanding.length;
    let timedOut = false;
    if (outstanding.length > 0) {
      timedOut = !(await raceWithTimeout(Promise.allSettled(outstanding), timeoutMs));
    }

    // 3. Nack anything still running at the timeout. Fast redelivery beats letting the ack deadline
    //    lapse silently, and nacking is the only outcome that cannot ack unprocessed work. For a
    //    push delivery, nack() answers its request 503.
    let nacked = 0;
    for (const message of this.inFlight.keys()) {
      this.settled.add(message);
      try {
        message.nack();
        nacked++;
      } catch (error) {
        this.logger.error(`werken: failed to nack ${message.id} during drain: ${asMessage(error)}`);
      }
    }
    this.inFlight.clear();

    // Push only, and unconditional there: a push instance exports between requests, and Cloud Run
    // stops it shortly after this, so spans and metrics still buffered would simply be lost. Pull
    // keeps its existing behaviour.
    if (this.delivery === 'push') await this.telemetry.flush(Math.min(5_000, timeoutMs));

    // 4. Close the subscription and client. Guarded separately, because the client holds the gRPC
    //    channels, retry timers and credentials refresh loop — leaving those open because the
    //    subscription objected on the way out is how a crash-looping worker runs out of handles.
    try {
      try {
        await this.subscription?.close();
      } catch (error) {
        this.logger.error(
          `werken: failed to close the subscription during drain: ${asMessage(error)}`,
        );
      }
      await this.client?.close();
    } catch (error) {
      this.logger.error(`werken: failed to close the client during drain: ${asMessage(error)}`);
    } finally {
      this.subscription?.removeAllListeners();
      this.subscription = undefined;
      this.client = undefined;
      this._status$.next('disconnected');
      this.logger.log(
        `werken: drain complete — completed=${completed - nacked} nacked=${nacked} ` +
          `durationMs=${Date.now() - startedAt}${timedOut ? ' (timed out)' : ''}`,
      );
      this.emit('close');
    }
  }

  on<K extends keyof WerkenTransportEvents, F extends WerkenTransportEvents[K]>(
    event: K,
    callback: F,
  ): void {
    const existing = this.listeners.get(event) ?? [];
    existing.push(callback);
    this.listeners.set(event, existing);
  }

  /**
   * Returns the underlying `Subscription` — not the `PubSub` client, which is what `unwrap()`
   * yields on most other Nest transports. The subscription is the thing this transport drives, and
   * the client is reachable from it; the deviation is called out because it is easy to assume
   * otherwise.
   */
  unwrap<T>(): T {
    if (this.delivery === 'push') {
      throw new Error('werken: push delivery has no subscription to unwrap');
    }
    if (this.subscription === undefined) {
      throw new Error('werken: transport is not listening — call listen() before unwrap()');
    }
    return this.subscription as T;
  }

  /**
   * Readiness for Cloud Run worker pools, which have no HTTP endpoint. Prefer the `status`
   * observable Nest's Server already exposes when you want to react to changes.
   */
  isHealthy(): boolean {
    // Push has no stream to watch; it is healthy exactly when the route is accepting deliveries.
    if (this.delivery === 'push') return this.pushState === 'ready';
    // `isOpen === false` means the SDK has given up on the stream. Reporting healthy then leaves a
    // worker sitting in the pool receiving nothing, which is precisely what a health check is for.
    // Deliberately not latched on 'error' events: most are transient and the SDK reconnects, so
    // failing on those would pull healthy workers out of rotation.
    return this.subscription !== undefined && this.subscription.isOpen !== false;
  }

  /**
   * The push route's request handler, for `useWerkenPush` or a hand mount on another HTTP adapter.
   *
   * Memoised, so every caller mounts the same handler. Safe to build before listen(): it answers
   * 503 until startup finishes, and in pull mode it passes every request on as if not mounted.
   */
  pushRequestHandler(): PushRequestHandler {
    if (this.pushHandler !== undefined) return this.pushHandler;

    const push = resolvePushOptions(this.options);
    const { auth } = push;
    // Read per request: the handler is usually built before listen() has resolved the prefix.
    const fallback = () => this.resolvedSubscription;
    this.pushHandler = createPushRequestHandler({
      path: push.path,
      state: () => this.pushState,
      maxBodyBytes: push.maxBodyBytes,
      handlerTimeoutMs: push.handlerTimeoutMs,
      allowedSubscriptions: push.allowedSubscriptions,
      authenticate:
        auth === undefined
          ? undefined
          : async (authorization) => {
              await authenticatePush(authorization, {
                audience: auth.audience,
                allowedServiceAccounts: auth.allowedServiceAccounts,
                // Set before the state reaches 'ready', and requests get here only after that. Were
                // the order ever broken, authenticatePush's guarded verify() call would throw on the
                // missing verifier and refuse the request as invalid-token: still a 401, not a pass.
                verifier: this.pushVerifier as PushTokenVerifier,
              });
            },
      get fallbackSubscription() {
        return fallback();
      },
      dispatch: (delivery, subscription, abandon) =>
        this.dispatchPush(delivery, subscription, abandon),
      recordRejected: (status, reason) => {
        this.telemetry.recordPushRejected(status, reason);
      },
      logger: {
        log: (m) => {
          this.logger.log(m);
        },
        warn: (m) => {
          this.logger.warn(m);
        },
        error: (m) => {
          this.logger.error(m);
        },
      },
    });
    return this.pushHandler;
  }

  /**
   * Runs one push delivery through the same pipeline a pulled message takes. `subscription` is the
   * short name the request carried, so the context and telemetry name the subscription that pushed.
   */
  private async dispatchPush(
    delivery: PushDelivery,
    subscription: string,
    abandon: () => void,
  ): Promise<PipelineResult> {
    // The handler checked the state before authenticating and reading the body, and a drain can
    // begin in between. Tracked now, the delivery would join after the drain took its snapshot and
    // run against a client being closed; abandoning answers 503 and Pub/Sub retries elsewhere.
    if (this.draining) {
      abandon();
      return { outcome: 'nack' };
    }

    const message: IncomingMessage = {
      id: delivery.messageId,
      attributes: delivery.attributes,
      data: delivery.data,
      publishTime: delivery.publishTime,
      deliveryAttempt: delivery.deliveryAttempt,
      orderingKey: delivery.orderingKey ?? '',
      // The HTTP status is the acknowledgement, so there is nothing to ack. nack() is how the drain
      // gives up on a delivery still running at its timeout: it answers the request 503.
      ack: () => {},
      nack: abandon,
    };

    const tracked = this.processPush(message, subscription);
    this.inFlight.set(message, tracked);
    try {
      return await tracked;
    } finally {
      this.inFlight.delete(message);
    }
  }

  private async processPush(
    message: IncomingMessage,
    subscription: string,
  ): Promise<PipelineResult> {
    this.telemetry.addInFlight(subscription, 1);
    try {
      return await this.pipeline.handleDetailed(message, subscription);
    } finally {
      this.telemetry.addInFlight(subscription, -1);
    }
  }

  /** The SDK's Duration class, or undefined if the peer dependency is not installed. */
  private loadDuration(): { from(like: { millis: number }): unknown } | undefined {
    try {
      const pkg = this.loadPackage<Record<string, unknown>>(
        '@google-cloud/pubsub',
        WerkenPubSubTransport.name,
      );
      return pkg['Duration'] as { from(like: { millis: number }): unknown } | undefined;
    } catch {
      return undefined;
    }
  }

  private createDefaultClient(): PubSubClientLike {
    // Nest's own helper, so @google-cloud/pubsub stays a peer dependency and resolution works the
    // same way in the ESM and CJS builds.
    const { PubSub } = this.loadPackage<{ new (o: unknown): PubSubClientLike }>(
      '@google-cloud/pubsub',
      WerkenPubSubTransport.name,
    ) as unknown as { PubSub: new (o: unknown) => PubSubClientLike };

    return new PubSub({ projectId: this.options.projectId, apiEndpoint: this.options.apiEndpoint });
  }

  private async handleMessage(message: IncomingMessage): Promise<void> {
    // Anything arriving after the drain began is left alone: the stream stays open until step 4 of
    // the drain, so it keeps delivering. Nacking now would hand the message straight back to this
    // same stream, burning delivery attempts on an instance that is shutting down. Held instead,
    // it is nacked by the subscription's close() and redelivered to a live instance.
    if (this.draining) return;

    const tracked = this.processMessage(message);
    this.inFlight.set(message, tracked);
    try {
      await tracked;
    } catch (error) {
      // The last guard on a fire-and-forget path. `listen()` starts this with `void`, so anything
      // that escapes here is an unhandled rejection — which by default takes the worker down and
      // loses every other in-flight message with it.
      //
      // The pipeline guards each of its own stages, but telemetry and the logger are both
      // caller-supplied and both run outside those guards: a metrics exporter or a custom Nest
      // logger that throws is enough to reach this.
      this.abandonMessage(message, error);
    } finally {
      this.inFlight.delete(message);
    }
  }

  /**
   * Settles a message whose processing failed in a way nothing below could account for.
   *
   * Every step is individually guarded because the thing that failed may be the logger itself, and
   * a second throw here would put us back where we started — with the message abandoned.
   */
  private abandonMessage(message: IncomingMessage, error: unknown): void {
    // The drain nacks what is still running when it times out and then forgets it. Settling again
    // would race the redelivery that is already under way. A message processTraced already settled
    // is finished too: what failed came after the ack, and nacking it now would redeliver work that
    // succeeded wherever the message type does not itself ignore a second settle.
    const unsettled = this.inFlight.has(message) && !this.settled.has(message);

    try {
      this.logger.error(
        `werken: pipeline failed for ${message.id}: ${asMessage(error)}` +
          (unsettled ? ' — nacking' : ' — already settled, leaving it'),
      );
    } catch {
      /* the logger is a candidate for having thrown above; there is nowhere left to report this */
    }

    if (!unsettled) return;
    try {
      message.nack();
    } catch {
      /* the subscriber closed underneath us; the ack deadline lapses and Pub/Sub redelivers */
    }
  }

  private async processMessage(message: IncomingMessage): Promise<void> {
    const subscription = this.resolvedSubscription;
    this.telemetry.addInFlight(subscription, 1);
    try {
      await this.processTraced(message);
    } finally {
      this.telemetry.addInFlight(subscription, -1);
    }
  }

  private async processTraced(message: IncomingMessage): Promise<void> {
    const outcome = await this.pipeline.handle(message);

    // The drain nacks whatever is still running when it times out and then forgets it. A handler
    // that finishes after that point must not settle its message a second time: the redelivery is
    // already under way, so acking here would race it.
    if (!this.inFlight.has(message)) {
      this.logger.warn(
        `werken: dropping late ${outcome} for ${message.id} — the drain already nacked it`,
      );
      return;
    }

    // 'dead-letter' means the copy is already safely on the dead-letter topic, so the original can
    // be acked. A failed dead-letter publish comes back as 'nack' instead.
    const acking = outcome === 'ack' || outcome === 'dead-letter';
    // Marked before the attempt: a settle that throws has still been tried, and the subscriber that
    // refused it is gone, so a second attempt from abandonMessage could only throw again.
    this.settled.add(message);
    try {
      if (acking) {
        message.ack();
      } else {
        message.nack();
      }
    } catch (error) {
      // Settling throws if the subscriber closed underneath us. Redelivery already covers the
      // message, whereas an unhandled rejection out of the fire-and-forget message listener in
      // listen() would take the whole process down.
      this.logger.error(
        `werken: failed to ${acking ? 'ack' : 'nack'} ${message.id}: ${asMessage(error)}`,
      );
    }
  }

  /**
   * Invokes the consumer's listeners, each guarded on its own.
   *
   * They are caller code, and the call sites cannot absorb a throw: 'error' is emitted from inside
   * the SDK's own event listener, where an exception becomes uncaught and takes the worker down,
   * and 'close' from the end of drain(), where it would reject the memoised close() for every later
   * caller. One bad listener also must not stop the others from hearing the event.
   */
  private emit<K extends keyof WerkenTransportEvents>(event: K, ...args: unknown[]): void {
    for (const listener of this.listeners.get(event) ?? []) {
      try {
        // oxlint-disable-next-line typescript/no-unsafe-call -- Nest's EventsMap constrains listeners to `Function`
        listener(...args);
      } catch (error) {
        try {
          this.logger.error(`werken: a '${event}' listener threw: ${asMessage(error)}`);
        } catch {
          /* the logger is caller-supplied too; there is nowhere left to report this */
        }
      }
    }
  }
}

async function raceWithTimeout(work: Promise<unknown>, timeoutMs: number): Promise<boolean> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), timeoutMs);
  });
  try {
    return (await Promise.race([work.then(() => true), timeout])) !== false;
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

/** Error text for a log line, escaped: it can quote text a producer chose. */
function asMessage(error: unknown): string {
  return escapeControlCharacters(errorMessage(error));
}

function resolveIdempotencyStore(
  options: WerkenTransportOptions,
  warn: (message: string) => void,
): IdempotencyStore {
  const config = options.idempotency;
  if (config?.store !== undefined && config.executor !== undefined) {
    throw new Error(
      'werken: idempotency.store and idempotency.executor are mutually exclusive — supply one',
    );
  }
  if (config?.store !== undefined) return config.store;
  if (config?.executor !== undefined) {
    return createSqlIdempotencyStore({ executor: config.executor, table: config.table });
  }
  return new NoopIdempotencyStore({ warn });
}
