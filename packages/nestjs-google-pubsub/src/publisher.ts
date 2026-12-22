import { uuidv7 } from 'uuidv7';
import { toPubSubAttributes } from '@werken/cloudevents';
import { loadOtelApi } from './otel.js';
import type { PubSubClientLike, TopicLike } from './options.js';
import { applyResourcePrefix, assertResourcePrefixSafe } from './resource-name.js';

export interface PublishRequest<T> {
  type: string;
  data: T;
  /**
   * Overrides the generated event id. Supply one when the id has to survive a republish: a
   * transactional outbox mints it inside the ingest transaction and stores it on the row, so a
   * relay that crashes between publishing and marking republishes under the same id and consumer
   * de-duplication collapses the two into one. Left to generate, that republish is a second event.
   *
   * CloudEvents 1.0 requires this to be unique per `source`. Nothing here enforces it, and nothing
   * could: a reused id is indistinguishable from a redelivery to every consumer downstream.
   *
   * Sent verbatim, whitespace and all — only the emptiness check trims. Consumers de-duplicate on
   * the literal value, so a republish of the same stored id still collapses into one event.
   */
  id?: string;
  subject?: string;
  /** Overrides the configured source. Rarely needed. */
  source?: string;
  /** Overrides the key derived from `subject`. */
  orderingKey?: string;
  /** Explicit occurrence time. Defaults to now. */
  time?: Date;
  /**
   * When the platform learned of the event, if that is not now. A relay publishes what its ingest
   * transaction committed earlier, so defaulting this to publish time folds the queueing delay away
   * and leaves ingest lag and relay lag indistinguishable in a per-stage lead-time SLI.
   */
  ingestiontime?: Date;
  dataschema?: string;
  extensions?: Record<string, string>;
}

export interface PublishOptions {
  /**
   * Bypasses the topic resolver.
   *
   * Destinations must come from a bounded set. The publisher keeps one SDK Topic — with its own
   * batch queue and, under ordering, per-key queues — for every distinct name it has published to,
   * for its whole lifetime, so a name derived per request or per tenant grows memory without limit.
   */
  topic?: string;
}

export interface EventPublisher {
  publish<T>(request: PublishRequest<T>, options?: PublishOptions): Promise<string>;
  /**
   * Publishes every request, in order. Throws {@link PartialPublishError} if any failed — the
   * successes are already on the topic by then, so the error names them rather than leaving the
   * caller to guess.
   *
   * Within the batch, a request whose predecessor on the same ordering key failed before anything
   * reached the SDK is not attempted: it fails with {@link OrderingKeyBlockedError} so a later
   * message can never overtake one that was never sent. That hold is scoped to the batch — across
   * calls, re-sending a failed message before the key's later ones is the caller's job (the
   * README's ordering caveat), which a single outbox relay satisfies by construction.
   */
  publishBatch<T>(requests: Array<PublishRequest<T>>, options?: PublishOptions): Promise<string[]>;
}

/** A request that made it, identified by its position in the batch. */
export interface PublishSuccess {
  readonly index: number;
  readonly messageId: string;
}

/** A request that did not, identified by its position in the batch. */
export interface PublishFailure {
  readonly index: number;
  readonly type: string;
  /**
   * Why. Usually whatever the failing stage threw; an {@link OrderingKeyBlockedError} when this
   * request was never attempted because an earlier failure blocked its ordering key. Narrow with
   * `instanceof` to tell the two apart — only the first kind has anything to fix.
   */
  readonly cause: unknown;
}

/**
 * Raised when part of a batch published and part did not.
 *
 * Pub/Sub has no multi-message transaction, so a partly-failed batch leaves the successful messages
 * published and impossible to unsend. A bare throw would tell the caller nothing about which ones,
 * making the only safe recovery — retry just the failures — impossible: retrying the whole batch
 * would duplicate everything that already went out.
 */
export class PartialPublishError extends Error {
  constructor(
    readonly published: readonly PublishSuccess[],
    readonly failures: readonly PublishFailure[],
  ) {
    super(
      `werken: ${failures.length} of ${published.length + failures.length} events failed to publish. ` +
        `${published.length} were published and cannot be unsent — retry only the failures.`,
      { cause: failures[0]?.cause },
    );
    this.name = 'PartialPublishError';
  }
}

/**
 * Raised for a request that `publishBatch` declined to attempt, because an earlier request in the
 * same batch failed on the same ordering key before anything reached the SDK.
 *
 * A failure the SDK observes suspends the key, and the SDK then fails everything queued behind it —
 * per-key order holds by itself. A failure *before* the SDK — an unresolvable topic, an empty id, a
 * throwing `encode`, a datacontenttype that is not one — queues nothing and suspends nothing, so
 * without this hold the batch's next request on the key would publish straight past the failure:
 * for a state machine per entity, a `cleared` whose `breached` never went out, and nothing
 * downstream errors. Held-back requests land in {@link PartialPublishError.failures} with this as
 * the cause, so a caller that retries failures in index order re-sends the key's stream in order
 * without special-casing anything.
 */
export class OrderingKeyBlockedError extends Error {
  constructor(
    readonly orderingKey: string,
    /** Index and event type of the earlier request whose failure blocked the key. */
    readonly blockedBy: { readonly index: number; readonly type: string },
  ) {
    super(
      `werken: not attempted: request ${blockedBy.index} (${blockedBy.type}) failed before anything ` +
        `was queued on ordering key ${JSON.stringify(orderingKey)}, so this request was held back to ` +
        'preserve per-key order. Retry the failures in index order.',
    );
    this.name = 'OrderingKeyBlockedError';
  }
}

/**
 * What an `encode` function hands back: the bytes, and optionally the media type they are in.
 *
 * Bare bytes mean `application/json`, which keeps the built-in `JSON.stringify` path and existing
 * encoders working unchanged.
 */
export type EncodedPayload = Buffer | { readonly data: Buffer; readonly datacontenttype: string };

/** Where a request is going and under which key — needed both to publish it and to recover it. */
interface Destination {
  readonly topicName: string;
  readonly orderingKey?: string;
}

export interface EventPublisherOptions {
  /** This service's `ce-source`. */
  source: string;
  client: PubSubClientLike;
  /** Maps an event type to a topic name. Returning undefined fails the publish. */
  topicResolver: (type: string) => string | undefined;
  /**
   * Encodes the payload. Without one, bodies are plain JSON — which Pub/Sub rejects on a topic
   * with a schema attached, since Pub/Sub's JSON encoding is Avro JSON rather than plain JSON.
   *
   * Return bare bytes and the event declares `application/json`. Return `{ data, datacontenttype }`
   * to say what the bytes actually are, which is what protobuf, CBOR, binary Avro or a compressed
   * body needs — otherwise a standards-aware consumer picks its decoder from a lie.
   */
  encode?: (type: string, data: unknown) => EncodedPayload;
  /** Derives the ordering key from `subject` and enables ordering on the topic. */
  ordering?: boolean;
  /** Development-only resource scoping — see `WerkenTransportOptions.resourcePrefix`. */
  resourcePrefix?: string;
  allowUnsafeResourcePrefix?: boolean;
  now?: () => Date;
}

/**
 * Publishes CloudEvents to Pub/Sub.
 *
 * Deliberately not built on Nest's `ClientProxy`: its request/response semantics are a poor fit for
 * fire-and-forget events, and its default serializer wraps the payload in a Nest-shaped envelope —
 * putting a framework detail on a contract consumed company-wide.
 */
export function createEventPublisher(options: EventPublisherOptions): EventPublisher {
  assertResourcePrefixSafe(
    options.resourcePrefix,
    options.allowUnsafeResourcePrefix === true,
    process.env.NODE_ENV,
  );

  const now = options.now ?? (() => new Date());

  // One Topic per destination, kept for the publisher's lifetime. Each `client.topic()` call
  // returns a Topic with its own publisher and batch queue, so building one per message means the
  // SDK's batching never engages and every publish pays the full per-message overhead.
  //
  // Unbounded by design, which is why PublishOptions.topic says destinations must be a bounded set.
  // Evicting is not free here: dropping a Topic that still holds a suspended ordering key would
  // strand that key, so an LRU would need to know which Topics are idle first.
  const topics = new Map<string, TopicLike>();
  function topicFor(name: string): TopicLike {
    let topic = topics.get(name);
    if (topic === undefined) {
      // messageOrdering does not decide whether a message is ordered: as of SDK 6.4.1 the ordered
      // queue is still built from the message's own orderingKey. The SDK reads the option only to
      // refuse publish hedging alongside ordering, and werken never enables hedging. Passed
      // regardless, since it is the documented way to declare the intent and a client that starts
      // enforcing it must not find it missing. Do not read its absence as "the key is ignored" — it
      // is not, which is why a failed keyed publish must be resumed even with `ordering` off.
      topic = options.client.topic(
        name,
        options.ordering === true ? { messageOrdering: true } : undefined,
      );
      topics.set(name, topic);
    }
    return topic;
  }

  // Separate from destinationFor because publishBatch needs it when destinationFor throws: the
  // topic is unknowable then, but the key is still what decides which later requests to hold back.
  function orderingKeyFor<T>(request: PublishRequest<T>): string | undefined {
    const key =
      options.ordering === true ? (request.orderingKey ?? request.subject) : request.orderingKey;
    return key === undefined || key === '' ? undefined : key;
  }

  function destinationFor<T>(
    request: PublishRequest<T>,
    publishOptions?: PublishOptions,
  ): Destination {
    // Validated here rather than in prepareOne so it fails exactly where an unresolvable topic
    // does: before anything is queued, which is what gives publishBatch its hold on the ordering
    // key and puts the failure in PartialPublishError.failures instead of throwing out of the map.
    assertPublishable(request, options.source);

    // Checked as a string rather than against undefined: a resolver backed by a plain object
    // returns an inherited Function for a type named "constructor" or "toString", and the types
    // cannot catch that. Anything but a non-blank string fails here, with this message, instead of
    // as a TypeError inside the SDK that, with ordering on, also blocks the whole ordering key.
    const resolved: unknown = publishOptions?.topic ?? options.topicResolver(request.type);
    if (typeof resolved !== 'string' || resolved.trim() === '') {
      throw new Error(
        `werken: no topic resolved for event type ${JSON.stringify(request.type)}. ` +
          'Add it to the topic resolver, or pass an explicit topic.',
      );
    }
    return {
      topicName: applyResourcePrefix(resolved, options.resourcePrefix),
      orderingKey: orderingKeyFor(request),
    };
  }

  /**
   * A failed keyed publish leaves the SDK rejecting every later message on that key, so a publisher
   * that never resumes goes permanently deaf on it. Optional on TopicLike, so a custom client that
   * predates this keeps the old behaviour rather than failing to compile.
   */
  function resumeOrdering(destination: Destination): void {
    if (destination.orderingKey === undefined) return;
    try {
      topicFor(destination.topicName).resumePublishing?.(destination.orderingKey);
    } catch {
      // Swallowed: recovery must never replace the outcome it is recovering from. `client.topic()`
      // and `resumePublishing` are both caller-supplied, so a throw from either would surface in
      // place of the publish error and take `PartialPublishError.published` with it — leaving an
      // outbox relay to roll back and republish everything that already went out.
    }
  }

  function resumeFailed(
    attempted: ReadonlyArray<Destination | undefined>,
    failures: readonly PublishFailure[],
  ): void {
    // JSON rather than a delimiter, for the same reason `idempotencyKeyToString` uses it: a topic
    // name and an ordering key are both caller-controlled, so any separator either could contain
    // would flatten two distinct destinations to one string and skip a resume that was needed.
    const seen = new Set<string>();
    for (const failure of failures) {
      // What the publish was attempted on, never a destination recomputed from the request. An
      // empty id, a throwing `encode` and a datacontenttype that is not one all fail with a
      // resolvable destination but nothing queued under its key, and resuming an untouched key is
      // not a no-op: the SDK's resume drains a queue whose only batch has already been dispatched,
      // deleting it, so the next publish on that key builds a fresh queue racing an outstanding
      // RPC. It also stops a `topicResolver` that reads mutable config from naming a different
      // topic on the way back, resuming a key nothing failed on and skipping the one that did.
      const destination = attempted[failure.index];
      if (destination?.orderingKey === undefined) continue;

      const seenKey = JSON.stringify([destination.topicName, destination.orderingKey]);
      if (seen.has(seenKey)) continue;
      seen.add(seenKey);
      resumeOrdering(destination);
    }
  }

  /** A request past every failure point that precedes the SDK: validated, encoded, Topic in hand. */
  interface PreparedPublish {
    readonly destination: Destination;
    readonly topic: TopicLike;
    readonly data: Buffer;
    readonly attributes: Record<string, string>;
  }

  /**
   * Everything that can fail before the SDK sees the message, in one deliberately synchronous unit.
   * A failure here queues nothing, so the SDK will never suspend the key — the only thing that can
   * keep the key's later requests from overtaking is publishBatch's own issue pass, and that pass
   * can only see failures that surface *during* it. Folded into an async function, the same throw
   * would arrive as a rejection after every later request had already been issued.
   */
  function prepareOne<T>(request: PublishRequest<T>, destination: Destination): PreparedPublish {
    // Rejected rather than defaulted. A silent fallback to uuidv7() would hand a fresh id to a
    // caller who believes they pinned a stable one — worse off than a caller who never tried, and
    // invisible until two events show up downstream for one state change.
    if (request.id !== undefined && request.id.trim() === '') {
      throw new Error(
        'werken: PublishRequest.id was supplied but is empty. Omit it to generate one, or pass a non-empty id.',
      );
    }

    const at = now();

    // Encoded before the attributes are built, because the encoder is what decides the media type
    // those attributes have to declare.
    const { data, datacontenttype } = normaliseEncoded(
      options.encode?.(request.type, request.data) ?? encodeJson(request.data),
    );

    const attributes = toPubSubAttributes({
      specversion: '1.0',
      id: request.id ?? uuidv7(),
      source: request.source ?? options.source,
      type: request.type,
      subject: request.subject,
      // ce-time is when it happened; ingestiontime is when the platform learned of it. Late and
      // out-of-order arrivals need both to be reasoned about.
      time: request.time ?? at,
      ingestiontime: request.ingestiontime ?? at,
      datacontenttype,
      dataschema: request.dataschema,
      ...currentTraceContext(),
      extensions: request.extensions ?? {},
    });

    assertWithinAttributeLimits(attributes);

    return { destination, topic: topicFor(destination.topicName), data, attributes };
  }

  /**
   * Hands a prepared request to the SDK. Deliberately not `async`, for the same reason prepareOne
   * is synchronous: a `publishMessage` that throws synchronously — a custom TopicLike can — queued
   * nothing either, and publishBatch needs that throw during its issue pass. An async wrapper would
   * fold it into the returned promise, indistinguishable from a broker-side failure that the SDK
   * answers by suspending the key.
   */
  function sendPrepared(
    prepared: PreparedPublish,
    recordAttempt: (destination: Destination) => void,
  ): Promise<string> {
    const { destination } = prepared;
    // Recorded with the Topic in hand and nothing left between here and the publish: from this
    // point on the SDK can have queued the message under the key, which is the only condition
    // under which resuming that key is a recovery rather than a hazard.
    recordAttempt(destination);

    return Promise.resolve(
      prepared.topic.publishMessage({
        data: prepared.data,
        attributes: prepared.attributes,
        ...(destination.orderingKey === undefined ? {} : { orderingKey: destination.orderingKey }),
      }),
    ).then((messageId) => String(messageId));
  }

  async function publishOne<T>(
    request: PublishRequest<T>,
    publishOptions: PublishOptions | undefined,
    // Called with the destination this publish is about to be attempted on, and only then, so both
    // callers recover from what was reached rather than from what can be recomputed afterwards.
    recordAttempt: (destination: Destination) => void,
  ): Promise<string> {
    return sendPrepared(
      prepareOne(request, destinationFor(request, publishOptions)),
      recordAttempt,
    );
  }

  return {
    // Wrapped rather than passed by reference, so publishOne's internal attempt sink stays off the
    // public signature.
    async publish<T>(request: PublishRequest<T>, publishOptions?: PublishOptions) {
      let attempted: Destination | undefined;
      try {
        return await publishOne(request, publishOptions, (destination) => {
          attempted = destination;
        });
      } catch (error) {
        // Unset means the failure landed before `publishMessage`, so no key was ever suspended.
        if (attempted !== undefined) resumeOrdering(attempted);
        throw error;
      }
    },
    async publishBatch(requests, publishOptions) {
      const attempted = Array.from<Destination | undefined>({ length: requests.length });

      // The first pre-queue failure per ordering key. A failure the SDK observes suspends the key
      // and fails everything queued behind it; one it never sees queues nothing, and only this pass
      // declining to issue the key's later requests stands between that and a same-key overtake.
      // Two maps because ordering is scoped to (topic, key) — the same key on another topic is a
      // different stream, not held — except that a request whose topic never resolved belongs to a
      // stream that cannot be named, so its key is held on every topic: a false hold is a retryable
      // failure, a false pass is a silent inversion. JSON rather than a delimiter for the pair, for
      // the same reason resumeFailed uses it.
      const blockedOnTopic = new Map<string, { index: number; type: string }>();
      const blockedEverywhere = new Map<string, { index: number; type: string }>();

      // Every publish is issued before any is awaited. Awaiting each in turn would flush a batch of
      // one — the SDK batches what is queued together — while the calls still happen in request
      // order, which — together with the hold-back for failures the SDK never sees — is what
      // preserves ordering per ordering key.
      const settled = await Promise.allSettled(
        requests.map((request, index): Promise<string> => {
          let destination: Destination;
          try {
            destination = destinationFor(request, publishOptions);
          } catch (error) {
            const key = orderingKeyFor(request);
            // has-guard: a second unroutable request on the key must not usurp the first as the
            // named blocker.
            if (key !== undefined && !blockedEverywhere.has(key)) {
              blockedEverywhere.set(key, { index, type: request.type });
            }
            // oxlint-disable-next-line typescript/prefer-promise-reject-errors -- rejects with the caught value unchanged, whatever it is
            return Promise.reject(error);
          }

          const { orderingKey } = destination;
          if (orderingKey !== undefined) {
            const blocker =
              blockedEverywhere.get(orderingKey) ??
              blockedOnTopic.get(JSON.stringify([destination.topicName, orderingKey]));
            if (blocker !== undefined) {
              // Declined before prepareOne, so a held-back request never runs the caller's encode.
              return Promise.reject(new OrderingKeyBlockedError(orderingKey, blocker));
            }
          }

          try {
            return sendPrepared(prepareOne(request, destination), (attemptedOn) => {
              attempted[index] = attemptedOn;
            });
          } catch (error) {
            // A synchronous throw means nothing reached the SDK's queue — prepareOne by
            // construction, and a synchronously-throwing publishMessage had nothing accepted
            // either — so nothing will suspend this key broker-side: hold it here. No has-guard:
            // a second request on the pair is rejected by the blocked check above, so this write
            // is always the pair's first.
            if (orderingKey !== undefined) {
              blockedOnTopic.set(JSON.stringify([destination.topicName, orderingKey]), {
                index,
                type: request.type,
              });
            }
            // oxlint-disable-next-line typescript/prefer-promise-reject-errors -- rejects with the caught value unchanged, whatever it is
            return Promise.reject(error);
          }
        }),
      );

      const failures = settled.flatMap<PublishFailure>((result, index) =>
        result.status === 'rejected'
          ? [{ index, type: requests[index].type, cause: result.reason }]
          : [],
      );
      if (failures.length > 0) {
        // Resumed only now, with every publish settled. The whole batch is queued on a key before
        // the first failure is observable, so lifting the suspension any earlier could release a
        // later message in this same batch ahead of the one that failed.
        resumeFailed(attempted, failures);

        const published = settled.flatMap<PublishSuccess>((result, index) =>
          result.status === 'fulfilled' ? [{ index, messageId: result.value }] : [],
        );
        throw new PartialPublishError(published, failures);
      }

      return settled.map((result) => (result as PromiseFulfilledResult<string>).value);
    },
  };
}

/**
 * The two envelope fields with no sensible default.
 *
 * Refused for the same reason an empty `id` is: a silent pass leaves the caller worse off than one
 * who never tried. Both produce an envelope that `parseEnvelope` rejects outright, so the mistake
 * would otherwise surface at the far end of the pipe — as dead-letters on somebody else's
 * subscription — rather than at the publish that made it.
 */
function assertPublishable<T>(request: PublishRequest<T>, configuredSource: string): void {
  if (request.type.trim() === '') {
    throw new Error(
      'werken: PublishRequest.type is empty. It is the routing key consumers match on, so an event ' +
        'without one can never be delivered to a handler.',
    );
  }

  const source = request.source ?? configuredSource;
  if (source.trim() === '') {
    throw new Error(
      'werken: ce-source is empty. Set EventPublisherOptions.source, or pass PublishRequest.source — ' +
        "it names the producing system and is half of every consumer's idempotency key.",
    );
  }
}

// Pub/Sub's documented per-message limits.
const MAX_ATTRIBUTES = 100;
const MAX_ATTRIBUTE_NAME_BYTES = 256;
const MAX_ATTRIBUTE_VALUE_BYTES = 1024;

/**
 * Refused before the SDK sees the message. The broker enforces the same limits, but a rejection from
 * there also fails every message queued behind this one on its ordering key.
 */
function assertWithinAttributeLimits(attributes: Record<string, string>): void {
  const entries = Object.entries(attributes);
  if (entries.length > MAX_ATTRIBUTES) {
    throw new Error(
      `werken: the event needs ${entries.length} attributes; Pub/Sub accepts at most ${MAX_ATTRIBUTES}. ` +
        'Move some extensions into the payload.',
    );
  }
  for (const [name, value] of entries) {
    const nameBytes = Buffer.byteLength(name, 'utf8');
    if (nameBytes > MAX_ATTRIBUTE_NAME_BYTES) {
      throw new Error(
        `werken: attribute name ${JSON.stringify(name)} is ${nameBytes} bytes; Pub/Sub accepts at most ` +
          `${MAX_ATTRIBUTE_NAME_BYTES}.`,
      );
    }
    const valueBytes = Buffer.byteLength(value, 'utf8');
    if (valueBytes > MAX_ATTRIBUTE_VALUE_BYTES) {
      throw new Error(
        `werken: attribute ${name} is ${valueBytes} bytes; Pub/Sub accepts at most ` +
          `${MAX_ATTRIBUTE_VALUE_BYTES}. Move it into the payload.`,
      );
    }
  }
}

/** `JSON.stringify` answers undefined for undefined, a function or a symbol, whatever its type says. */
function encodeJson(data: unknown): Buffer {
  const json = JSON.stringify(data) as string | undefined;
  if (json === undefined) {
    throw new Error(
      `werken: PublishRequest.data is ${typeof data}, which has no JSON form. Pass null for an event ` +
        'without a payload.',
    );
  }
  return Buffer.from(json);
}

/**
 * Lifts the W3C trace context from the ambient OpenTelemetry context, so a consumer's span joins the
 * producer's trace. Absent OTel, or outside a span, this contributes nothing.
 */
function currentTraceContext(): { traceparent?: string; tracestate?: string } {
  const api = loadOtelApi();
  if (api === undefined) return {};
  try {
    const carrier: Record<string, string> = {};
    api.propagation.inject(api.context.active(), carrier);
    const { traceparent, tracestate } = carrier;
    // tracestate is optional vendor data, so an oversized one is dropped rather than failing the
    // publish over something the caller did not write.
    return tracestate && Buffer.byteLength(tracestate, 'utf8') <= MAX_ATTRIBUTE_VALUE_BYTES
      ? { traceparent, tracestate }
      : { traceparent };
  } catch {
    return {};
  }
}

const DEFAULT_CONTENT_TYPE = 'application/json';

/**
 * Deliberately shallow: `type/subtype` with optional parameters, enough to catch a mistake before
 * it reaches the wire as an invalid CloudEvent, without reimplementing RFC 2045 parameter parsing.
 *
 * Only spaces and tabs may precede the parameters, and no line break may appear anywhere. `\s`
 * there used to admit a trailing newline — the shape a media type read from a file or an env var
 * arrives in — so `application/json\n` reached the wire while the same value with a parameter was
 * refused.
 */
const MEDIA_TYPE = /^[A-Za-z0-9!#$%&'*+.^_`|~-]+\/[A-Za-z0-9!#$%&'*+.^_`|~-]+[ \t]*(;[^\r\n]*)?$/;

function normaliseEncoded(encoded: EncodedPayload): { data: Buffer; datacontenttype: string } {
  if (Buffer.isBuffer(encoded)) return { data: encoded, datacontenttype: DEFAULT_CONTENT_TYPE };

  // Surrounding whitespace is refused rather than trimmed: the value is the encoder's own claim,
  // and quietly rewriting it would hide the bug that produced it.
  const declared = encoded.datacontenttype;
  if (declared !== declared.trim() || !MEDIA_TYPE.test(declared)) {
    throw new Error(
      `werken: encode returned datacontenttype ${JSON.stringify(encoded.datacontenttype)}, ` +
        'which is not a media type. Expected something like "application/protobuf".',
    );
  }
  return { data: encoded.data, datacontenttype: encoded.datacontenttype };
}
