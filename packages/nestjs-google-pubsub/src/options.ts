import type avro from 'avsc';
import type { IdempotencyStore, SqlIdempotencyStoreOptions } from './idempotency.js';
import type { RejectionPolicy, ValidationOptions } from './pipeline.js';
import type { PushTokenVerifier } from './push/auth.js';

/**
 * The subset of `@google-cloud/pubsub`'s `Subscription` this transport drives. Declared
 * structurally so the transport can be unit-tested without a broker.
 */
export interface SubscriptionLike {
  /** Present on a real Subscription; used only for the scoped-startup existence check. */
  exists?(): Promise<[boolean]>;
  // Signature kept wide enough for both `@google-cloud/pubsub`'s Subscription and a plain
  // EventEmitter, so the transport can be driven in-memory by the test harness.
  // oxlint-disable-next-line typescript/no-explicit-any -- must match EventEmitter's own `on`, which uses any[]
  on(event: string, listener: (...args: any[]) => void): unknown;
  /** Called with "message" to stop taking work while the error listener stays attached. */
  removeAllListeners(event?: string): unknown;
  /**
   * False once the SDK has given up on the stream. Optional because it is a real `Subscription`
   * getter that a hand-rolled test double need not provide; absent is treated as open.
   */
  readonly isOpen?: boolean;
  close(): Promise<void> | void;
}

export interface SchemaRegistryOptions {
  /**
   * Compiled reader type for a schema name, from the types this consumer imports — never from the
   * registry. Returning undefined means the consumer cannot read that schema at all.
   */
  readerTypeFor: (schemaName: string) => avro.Type | undefined;
  /**
   * Fail closed if a writer schema cannot be *fetched* — a Schema Service outage, a timeout, a
   * client without schema support. Default true. A revision the Schema Service reports as not
   * existing is not a fetch failure: it always fails as a decode failure.
   *
   * `false` trades correctness for availability on that one failure only, decoding the body as
   * plain JSON instead. It does not loosen anything else: a missing reader type, a definition that
   * is not valid Avro, a writer the reader cannot resolve, and incoherent or malformed schema
   * metadata all stay fatal, because there the schema is known, or the message is malformed, and it
   * still cannot be read correctly.
   *
   * The fallback applies to JSON-encoded topics only. A BINARY body is Avro binary, which plain
   * JSON cannot read, so there the failure still takes `validation.onSchemaUnavailable`.
   *
   * What a fallback hands the handler is the Avro-JSON wire form, not the reader's shape: a
   * nullable union arrives as `{"string": "v"}` rather than `"v"`, and `bytes`, `fixed` and `long`
   * fields are not converted. A handler on a schema with such fields has to tolerate both forms.
   */
  strict?: boolean;
  /** Default 1 hour. */
  cacheTtlMs?: number;
  /** LRU bound. Default 200. */
  maxCachedRevisions?: number;
}

/** The subset of `@google-cloud/pubsub`'s `Topic` this library publishes through. */
export interface TopicLike {
  publishMessage(message: {
    data: Buffer;
    attributes: Record<string, string>;
    orderingKey?: string;
  }): Promise<unknown>;
  /**
   * Lifts the SDK's publish suspension on an ordering key, which a failed keyed publish leaves in
   * place for every later message on that key. Optional, so a client written against an earlier
   * version still satisfies the type — at the cost that such a client never recovers the key.
   */
  resumePublishing?(orderingKey: string): void;
}

/** The subset of `@google-cloud/pubsub`'s `Schema` used to fetch a writer schema by revision. */
export interface SchemaLike {
  get(): Promise<{ definition?: string | null }>;
}

/** The subset of `@google-cloud/pubsub`'s `PubSub` client this library uses. */
export interface PubSubClientLike {
  subscription(name: string, options?: unknown): SubscriptionLike;
  topic(name: string, options?: unknown): TopicLike;
  /** Accepts a revision-qualified name (`name@revisionId`), verified against the emulator. */
  schema?(name: string): SchemaLike;
  close(): Promise<void> | void;
}

export interface FlowControlOptions {
  maxOutstandingMessages?: number;
  maxOutstandingBytes?: number;
  allowExcessMessages?: boolean;
}

/** How messages reach the handlers: the transport pulls them, or Pub/Sub pushes them over HTTP. */
export type DeliveryMode = 'pull' | 'push';

/**
 * Verification of the OIDC token Pub/Sub attaches to each push request. Required in push mode:
 * startup refuses a push transport whose `push.auth` neither sets an `audience` nor says
 * `enabled: false`.
 */
export interface PushAuthOptions {
  /**
   * Default `true` when `audience` is set. `false` turns verification off, leaving the route
   * protected only by the Cloud Run service's IAM setting, and is the only way to run push without
   * an audience.
   */
  enabled?: boolean;
  /** The audience the push subscription's token is minted for. */
  audience?: string;
  /** Service accounts allowed to push; required while auth is enabled. */
  allowedServiceAccounts?: readonly string[];
  /** Test seam and escape hatch; default is the Google OIDC verifier. */
  verifier?: PushTokenVerifier;
}

export interface PushOptions {
  /** Route the push handler answers on. Default `/internal/pubsub/push`. */
  path?: string;
  auth?: PushAuthOptions;
  /**
   * Subscriptions allowed to push, each as a full path (`projects/p/subscriptions/s`) or a short
   * name (`s`); a delivery matches on either. Default: any.
   */
  allowedSubscriptions?: readonly string[];
  /**
   * Per-request handler deadline; past it the request fails so Pub/Sub redelivers. Default 60000,
   * at most 600000 (Pub/Sub's maximum ack deadline).
   */
  handlerTimeoutMs?: number;
  /** Largest accepted request body. Default 14 MiB. */
  maxBodyBytes?: number;
}

export interface WerkenTransportOptions {
  /** GCP project containing the subscription. */
  projectId: string;

  /** Subscription short name or fully-qualified path. */
  subscription: string;

  flowControl?: FlowControlOptions;

  streaming?: {
    /**
     * Defaults to 1. More streams mean more concurrent delivery, but Pub/Sub still serialises
     * delivery per ordering key, so raising this does not speed up a single hot key.
     */
    maxStreams?: number;
  };

  ackDeadline?: {
    /** Initial ack deadline. Default 60s. */
    initialMs?: number;
    /**
     * Cap on automatic lease extension. Default 10 minutes. The SDK stops extending at this point
     * and the message's deadline simply lapses, so a handler that runs longer gets redelivered.
     */
    maxExtensionMs?: number;
  };

  /**
   * Pull mode's per-attempt deadline. Past it the message is nacked, `ctx.signal` is aborted, and a
   * redelivery gets a fresh attempt. Defaults to `ackDeadline.maxExtensionMs`, the point at which the
   * SDK stops holding the lease and Pub/Sub redelivers anyway. Push uses `push.handlerTimeoutMs`.
   */
  handlerTimeoutMs?: number;

  /**
   * Check at startup that the subscription exists, and fail if it does not. Default false, because it
   * needs `pubsub.subscriptions.get`, which `roles/pubsub.subscriber` does not have to grant. Always
   * on with `resourcePrefix`. Pull only.
   */
  verifySubscription?: boolean;

  /**
   * Max wall-clock to drain in-flight handlers on shutdown. Default 8s, to finish inside the 10s
   * Cloud Run allows after SIGTERM: a drain cut off by SIGKILL never nacks what is still running.
   * Raise it only where the platform's grace period is longer, and keep it a few seconds below.
   */
  shutdownDrainTimeoutMs?: number;

  /**
   * Prefix applied to the resolved subscription name, the dead-letter topic, and (via the
   * publisher) resolved topic names.
   *
   * Exists because Pub/Sub delivers each message to exactly one subscriber: developers sharing a
   * dev project and a subscription silently steal each other's messages, which presents as flaky
   * delivery. Scoping gives each developer their own resources in the same project.
   *
   * Development only. Undefined or empty is a no-op and is the production path. The library does
   * not create the scoped resources — provision them yourself.
   */
  resourcePrefix?: string;

  /** Permits `resourcePrefix` while NODE_ENV=production. Almost certainly a mistake. */
  allowUnsafeResourcePrefix?: boolean;

  /**
   * OpenTelemetry tracing and metrics. `@opentelemetry/api` is an optional peer dependency: if it
   * is not installed, every call degrades to a no-op rather than crashing.
   *
   * Spans only propagate if a ContextManager is registered — the OTel Node SDK does this for you.
   * Without one, `context.active()` always returns root and child spans come out unparented.
   */
  telemetry?: {
    /** Default true. When false, no OpenTelemetry calls are made at all. */
    enabled?: boolean;
    /** Tracer and meter name. Defaults to "werken". */
    serviceName?: string;
  };

  /** Regional endpoint override. */
  apiEndpoint?: string;

  /**
   * Topic to publish terminal messages to. Deliberately explicit rather than relying on the
   * subscription's own dead-letter policy, which only triggers after every retry is exhausted.
   * Without it, terminal messages nack rather than being silently dropped. A blank value is
   * refused at startup rather than treated as absent.
   */
  deadLetterTopic?: string;

  /**
   * Delivery mode. An explicit value wins, then `WERKEN_DELIVERY`, then `'pull'`.
   */
  delivery?: DeliveryMode;

  /** Push delivery settings. Validated and used only when the resolved mode is `push`. */
  push?: PushOptions;

  /** Avro schema resolution. Without it, message bodies are parsed as plain JSON. */
  schemaRegistry?: SchemaRegistryOptions;

  /**
   * Duplicate suppression. Omitting it installs a no-op store that warns loudly at startup rather
   * than silently reprocessing duplicates.
   */
  idempotency?: {
    /**
     * Identifies this consumer in the key, so two services each process an event once. Must be a
     * non-blank string; startup refuses anything else rather than share a default namespace.
     */
    consumer: string;
    /**
     * Postgres executor, resolved per message. Supplying this builds the built-in SQL store.
     * Mutually exclusive with `store`.
     */
    executor?: SqlIdempotencyStoreOptions['executor'];
    /** Table for the SQL store. Default `werken_processed_events`. */
    table?: string;
    /** A store of your own — for Redis, MongoDB, or anything not Postgres. */
    store?: IdempotencyStore;
    /** How long a processed marker is retained. Default 7 days. */
    ttlMs?: number;
  };

  validation?: ValidationOptions;

  /** What to do with a message no handler matches. Default 'ack'. */
  onUnhandledPattern?: RejectionPolicy;

  /**
   * Escape hatch for tests and for callers that need to own client construction. Defaults to
   * building a real `PubSub` from `@google-cloud/pubsub`, which stays a peer dependency.
   */
  createClient?: (options: WerkenTransportOptions) => PubSubClientLike;
}

const DEFAULT_FLOW_CONTROL: Required<FlowControlOptions> = {
  maxOutstandingMessages: 50,
  maxOutstandingBytes: 20 * 1024 * 1024,
  allowExcessMessages: false,
};

export const DEFAULT_PUSH_PATH = '/internal/pubsub/push';
const DEFAULT_PUSH_HANDLER_TIMEOUT_MS = 60_000;
// Pub/Sub's maximum ack deadline: a push request held longer is redelivered anyway, so a larger
// deadline only delays the failure. It also keeps the value far below 2^31-1, past which
// setTimeout overflows and fires immediately, timing out every delivery.
const MAX_PUSH_HANDLER_TIMEOUT_MS = 600_000;
// Pub/Sub caps a message at 10 MB, and the push envelope carries it base64-encoded (4/3 larger,
// about 13.3 MB) plus attributes and framing. 14 MiB admits every legal message while still
// bounding what a misbehaving caller can make the process buffer.
const DEFAULT_PUSH_MAX_BODY_BYTES = 14 * 1024 * 1024;

const DELIVERY_MODES: readonly DeliveryMode[] = ['pull', 'push'];

export interface ResolvedPushOptions {
  readonly path: string;
  readonly handlerTimeoutMs: number;
  readonly maxBodyBytes: number;
  readonly allowedSubscriptions?: readonly string[];
  readonly auth?: {
    readonly audience: string;
    readonly allowedServiceAccounts: readonly string[];
    readonly verifier?: PushTokenVerifier;
  };
}

/**
 * Picks the delivery mode: the option, then `WERKEN_DELIVERY`, then pull. An empty variable counts
 * as unset, since a declared-but-blank env var is how "not configured" usually arrives.
 */
export function resolveDelivery(
  options: WerkenTransportOptions,
  env: NodeJS.ProcessEnv,
): DeliveryMode {
  const fromEnv = env.WERKEN_DELIVERY === '' ? undefined : env.WERKEN_DELIVERY;
  const value = options.delivery ?? fromEnv ?? 'pull';
  if (!DELIVERY_MODES.includes(value as DeliveryMode)) {
    throw new Error(
      `werken: delivery must be one of ${DELIVERY_MODES.join(', ')}, got ${JSON.stringify(value)}`,
    );
  }
  return value as DeliveryMode;
}

/**
 * Applies push defaults. `auth` is undefined when verification is off, which after
 * `assertValidOptions` means `push.auth` says `enabled: false`.
 */
export function resolvePushOptions(options: WerkenTransportOptions): ResolvedPushOptions {
  const push = options.push;
  const auth = push?.auth;
  const enabled = auth?.enabled ?? auth?.audience !== undefined;
  return {
    path: push?.path ?? DEFAULT_PUSH_PATH,
    handlerTimeoutMs: push?.handlerTimeoutMs ?? DEFAULT_PUSH_HANDLER_TIMEOUT_MS,
    maxBodyBytes: push?.maxBodyBytes ?? DEFAULT_PUSH_MAX_BODY_BYTES,
    allowedSubscriptions: push?.allowedSubscriptions,
    auth: enabled
      ? {
          audience: auth?.audience as string,
          allowedServiceAccounts: auth?.allowedServiceAccounts ?? [],
          verifier: auth?.verifier,
        }
      : undefined,
  };
}

const DEFAULT_MAX_STREAMS = 1;
const DEFAULT_ACK_DEADLINE_MS = 60_000;
const DEFAULT_MAX_EXTENSION_MS = 600_000;
export const DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS = 8_000;

/** Past this setTimeout overflows and fires at once, so a longer timeout would act as none at all. */
const MAX_TIMER_MS = 2 ** 31 - 1;

/** The deadline for one attempt, whichever mode delivered it. */
export function resolveAttemptTimeoutMs(
  options: WerkenTransportOptions,
  delivery: DeliveryMode,
): number {
  if (delivery === 'push') return resolvePushOptions(options).handlerTimeoutMs;
  return Math.min(
    options.handlerTimeoutMs ?? options.ackDeadline?.maxExtensionMs ?? DEFAULT_MAX_EXTENSION_MS,
    MAX_TIMER_MS,
  );
}

/**
 * The subscriber options this transport hands to `PubSub#subscription()`, with ack deadlines still
 * as plain milliseconds.
 *
 * They are NOT converted to `Duration` here. The SDK calls `.total()` and `Duration.compare()` on
 * these values internally, so a hand-rolled duck-type crashes it during `subscription.close()` —
 * only the SDK's own `Duration` will do. The transport converts, because that is where the SDK is
 * loaded; keeping this function free of the import is what lets it be unit-tested without one.
 */
export interface SubscriberOptionsLike {
  flowControl: { maxMessages: number; maxBytes: number; allowExcessMessages: boolean };
  streamingOptions: { maxStreams: number };
  minAckDeadlineMs: number;
  maxExtensionTimeMs: number;
}

/**
 * Translates Werken's broker-neutral option names into the Node SDK's.
 *
 * This mapping is not cosmetic. Werken names these after the Pub/Sub concepts themselves
 * (`maxOutstandingMessages`, as the Python and Java clients do), but the Node client's own
 * `FlowControlOptions` uses
 * `maxMessages`/`maxBytes`. Passing our names straight through means the SDK silently ignores them
 * and applies its own far larger defaults — flow control that looks configured and is not.
 *
 * Ack deadlines are `Duration` objects in the SDK, not raw milliseconds, for the same reason.
 */
export function toSubscriberOptions(options: WerkenTransportOptions): SubscriberOptionsLike {
  // Field by field with `??`, not a spread: a spread copies an explicit `undefined` over the
  // default, and the SDK then substitutes its own — the very failure described above.
  const flow = options.flowControl;
  return {
    flowControl: {
      maxMessages: flow?.maxOutstandingMessages ?? DEFAULT_FLOW_CONTROL.maxOutstandingMessages,
      maxBytes: flow?.maxOutstandingBytes ?? DEFAULT_FLOW_CONTROL.maxOutstandingBytes,
      allowExcessMessages: flow?.allowExcessMessages ?? DEFAULT_FLOW_CONTROL.allowExcessMessages,
    },
    streamingOptions: { maxStreams: options.streaming?.maxStreams ?? DEFAULT_MAX_STREAMS },
    minAckDeadlineMs: options.ackDeadline?.initialMs ?? DEFAULT_ACK_DEADLINE_MS,
    maxExtensionTimeMs: options.ackDeadline?.maxExtensionMs ?? DEFAULT_MAX_EXTENSION_MS,
  };
}

/**
 * Validates every numeric option and rejection policy once, at startup, naming the exact path that
 * is wrong.
 *
 * Left unchecked these surface much later and much less legibly: a NaN flow-control limit that the
 * SDK quietly replaces with its own default, a negative ack deadline, a zero TTL that makes the
 * idempotency marker expire the instant it is written. "Invalid configuration" tells you nothing
 * when a transport has a dozen numbers in it, so each message names its own option path.
 */
export function assertValidOptions(
  options: WerkenTransportOptions,
  delivery: DeliveryMode = 'pull',
): void {
  // Usually `process.env.X!`, which only silences the compiler.
  nonBlankString('projectId', options.projectId);
  nonBlankString('subscription', options.subscription);

  const flow = options.flowControl;
  positiveInteger('flowControl.maxOutstandingMessages', flow?.maxOutstandingMessages);
  positiveInteger('flowControl.maxOutstandingBytes', flow?.maxOutstandingBytes);
  positiveInteger('streaming.maxStreams', options.streaming?.maxStreams);
  positive('ackDeadline.initialMs', options.ackDeadline?.initialMs);
  positive('ackDeadline.maxExtensionMs', options.ackDeadline?.maxExtensionMs);
  timerMs('shutdownDrainTimeoutMs', options.shutdownDrainTimeoutMs);
  timerMs('handlerTimeoutMs', options.handlerTimeoutMs);
  // An integer, not just positive: the SQL store binds it as `$4::bigint`, which rejects a
  // fraction — and a failed record is acked anyway, so the store would be silently disabled.
  positiveInteger('idempotency.ttlMs', options.idempotency?.ttlMs);
  positive('schemaRegistry.cacheTtlMs', options.schemaRegistry?.cacheTtlMs);
  positiveInteger('schemaRegistry.maxCachedRevisions', options.schemaRegistry?.maxCachedRevisions);

  // Both usually come from env vars, where a declared-but-empty variable arrives as "" rather than
  // undefined. A blank topic would build a publisher for a topic with no name, so every dead-letter
  // would fail and nack forever; a blank consumer would collapse this service's idempotency keys
  // into a namespace any other service missing its name also lands in, and each would then ack
  // events only the other had processed.
  if (options.deadLetterTopic !== undefined) {
    nonBlankString('deadLetterTopic', options.deadLetterTopic);
  }
  if (options.idempotency !== undefined) {
    nonBlankString('idempotency.consumer', options.idempotency.consumer);
  }

  // Pull ignores `push` entirely, so a stale push block cannot break a pull deployment.
  if (delivery === 'push') assertValidPushOptions(options.push);

  // Policies usually arrive from env vars or JSON, where the union type is not enforced, and the
  // pipeline treats anything that is not "ack" or "nack" as "dead-letter".
  const policies: Array<[string, RejectionPolicy | undefined]> = [
    ['onUnhandledPattern', options.onUnhandledPattern],
    ['validation.onInvalidEnvelope', options.validation?.onInvalidEnvelope],
    ['validation.onDecodeFailure', options.validation?.onDecodeFailure],
    ['validation.onSchemaUnavailable', options.validation?.onSchemaUnavailable],
  ];
  for (const [path, policy] of policies) {
    if (policy === undefined) continue;
    if (!REJECTION_POLICIES.includes(policy)) {
      throw new Error(
        `werken: ${path} must be one of ${REJECTION_POLICIES.join(', ')}, got ${JSON.stringify(policy)}`,
      );
    }
    // Only an explicit choice is refused. The defaults nack without a topic by documented design;
    // asking for dead-letter by name and giving it nowhere to go can only ever nack forever.
    if (policy === 'dead-letter' && options.deadLetterTopic === undefined) {
      throw new Error(`werken: ${path} is "dead-letter" but no deadLetterTopic is configured`);
    }
  }
}

function assertValidPushOptions(push: PushOptions = {}): void {
  positiveInteger('push.handlerTimeoutMs', push.handlerTimeoutMs);
  if (push.handlerTimeoutMs !== undefined && push.handlerTimeoutMs > MAX_PUSH_HANDLER_TIMEOUT_MS) {
    throw new Error(
      `werken: push.handlerTimeoutMs must be at most ${MAX_PUSH_HANDLER_TIMEOUT_MS} ` +
        `(Pub/Sub's maximum ack deadline), got ${JSON.stringify(push.handlerTimeoutMs)}`,
    );
  }
  positiveInteger('push.maxBodyBytes', push.maxBodyBytes);
  if (push.path !== undefined && (typeof push.path !== 'string' || !push.path.startsWith('/'))) {
    throw new Error(`werken: push.path must start with "/", got ${JSON.stringify(push.path)}`);
  }
  // Requests are matched on the path alone, so a route holding either would never match and every
  // delivery would fall through to the app's 404.
  if (push.path !== undefined && /[?#]/.test(push.path)) {
    throw new Error(
      `werken: push.path must not contain "?" or "#", got ${JSON.stringify(push.path)}`,
    );
  }
  if (push.allowedSubscriptions !== undefined && push.allowedSubscriptions.length === 0) {
    throw new Error('werken: push.allowedSubscriptions must be a non-empty list');
  }
  // Lists usually arrive from env vars split on commas, where a trailing comma yields "" and a
  // missing variable yields undefined. Neither names anyone, so a list holding one is not the list
  // the operator meant, and it would otherwise only show up as rejected deliveries.
  nonBlankEntries('push.allowedSubscriptions', push.allowedSubscriptions);
  // Fail closed. A push route without in-app verification is exactly as safe as the Cloud Run
  // service's IAM setting, and nothing in this process can see that setting: one
  // `--allow-unauthenticated` and anyone on the internet can post events to the handlers. So the
  // choice is never a default — it is either an audience to verify against, or an explicit
  // `enabled: false` from someone who has made sure IAM is doing the job.
  const auth = push.auth ?? {};
  if (auth.enabled === undefined && auth.audience === undefined) {
    if (auth.allowedServiceAccounts !== undefined || auth.verifier !== undefined) {
      throw new Error(
        'werken: push.auth sets allowedServiceAccounts or verifier but no audience, so in-app auth ' +
          'would be silently off. Set push.auth.audience to verify tokens, or enabled: false to ' +
          'turn verification off deliberately',
      );
    }
    throw new Error(
      'werken: push mode needs push.auth — set push.auth.audience and ' +
        "push.auth.allowedServiceAccounts to verify Pub/Sub's token in-app, or " +
        'push.auth.enabled: false to rely on Cloud Run IAM alone',
    );
  }
  nonBlankEntries('push.auth.allowedServiceAccounts', auth.allowedServiceAccounts);
  // Mirrors resolvePushOptions: an audience alone turns auth on.
  if (auth.enabled ?? auth.audience !== undefined) {
    nonBlankString('push.auth.audience', auth.audience);
    // An empty allow-list would accept no caller at all, or, worse, be read as "any".
    if (auth.allowedServiceAccounts === undefined || auth.allowedServiceAccounts.length === 0) {
      throw new Error(
        'werken: push.auth.allowedServiceAccounts must be a non-empty list when auth is enabled',
      );
    }
  }
}

const REJECTION_POLICIES: readonly RejectionPolicy[] = ['dead-letter', 'nack', 'ack'];

function nonBlankString(path: string, value: unknown): void {
  if (typeof value !== 'string' || value.trim() === '') {
    throw new Error(`werken: ${path} must be a non-blank string, got ${JSON.stringify(value)}`);
  }
}

function nonBlankEntries(path: string, values: readonly unknown[] | undefined): void {
  if (values === undefined) return;
  values.forEach((value, index) => nonBlankString(`${path}[${index}]`, value));
}

function positive(path: string, value: number | undefined): void {
  if (value === undefined) return;
  if (!Number.isFinite(value) || value <= 0) {
    throw new Error(`werken: ${path} must be a positive number, got ${JSON.stringify(value)}`);
  }
}

function timerMs(path: string, value: number | undefined): void {
  positive(path, value);
  if (value !== undefined && value > MAX_TIMER_MS) {
    throw new Error(
      `werken: ${path} must be at most ${MAX_TIMER_MS}, got ${JSON.stringify(value)}`,
    );
  }
}

function positiveInteger(path: string, value: number | undefined): void {
  if (value === undefined) return;
  // Safe integers only: above 2^53 a count is meaningless, and String() switches to exponent form
  // at 1e21, which nothing downstream can parse as an integer.
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`werken: ${path} must be a positive integer, got ${JSON.stringify(value)}`);
  }
}
