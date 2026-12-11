import type avro from 'avsc';
import type { IdempotencyStore, SqlIdempotencyStoreOptions } from './idempotency.js';
import type { RejectionPolicy, ValidationOptions } from './pipeline.js';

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

  /** Max wall-clock to drain in-flight handlers on shutdown. Default 30s. */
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

const DEFAULT_MAX_STREAMS = 1;
const DEFAULT_ACK_DEADLINE_MS = 60_000;
const DEFAULT_MAX_EXTENSION_MS = 600_000;
export const DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS = 30_000;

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
export function assertValidOptions(options: WerkenTransportOptions): void {
  const flow = options.flowControl;
  positiveInteger('flowControl.maxOutstandingMessages', flow?.maxOutstandingMessages);
  positiveInteger('flowControl.maxOutstandingBytes', flow?.maxOutstandingBytes);
  positiveInteger('streaming.maxStreams', options.streaming?.maxStreams);
  positive('ackDeadline.initialMs', options.ackDeadline?.initialMs);
  positive('ackDeadline.maxExtensionMs', options.ackDeadline?.maxExtensionMs);
  positive('shutdownDrainTimeoutMs', options.shutdownDrainTimeoutMs);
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

const REJECTION_POLICIES: readonly RejectionPolicy[] = ['dead-letter', 'nack', 'ack'];

function nonBlankString(path: string, value: unknown): void {
  if (typeof value !== 'string' || value.trim() === '') {
    throw new Error(`werken: ${path} must be a non-blank string, got ${JSON.stringify(value)}`);
  }
}

function positive(path: string, value: number | undefined): void {
  if (value === undefined) return;
  if (!Number.isFinite(value) || value <= 0) {
    throw new Error(`werken: ${path} must be a positive number, got ${JSON.stringify(value)}`);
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
