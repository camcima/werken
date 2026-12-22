/**
 * The subset of `@google-cloud/pubsub`'s `Message` this transport relies on.
 *
 * Declared structurally rather than imported so the pipeline can be unit-tested without
 * constructing a real `Message` (which needs a live `Subscriber`), and so the SDK stays a peer
 * dependency rather than a hard one.
 */
export interface IncomingMessage {
  readonly id: string;
  readonly attributes: Readonly<Record<string, string>>;
  readonly data: Buffer;
  readonly publishTime: Date;
  /** Pub/Sub reports 0 when the subscription has no dead-letter policy. */
  readonly deliveryAttempt?: number;
  /** Pub/Sub reports "" when unset. */
  readonly orderingKey?: string;
  ack(): void;
  nack(): void;
}

/**
 * What a handler receives alongside its payload. Everything a consumer should need about the
 * delivery, so `raw` stays unnecessary.
 */
export interface CloudEventContext {
  readonly id: string;
  readonly source: string;
  readonly type: string;
  readonly subject?: string;
  /**
   * Occurrence time — `ce-time` when the producer sent one, otherwise the Pub/Sub publish time.
   *
   * `ce-time` is the producer's own claim and is bounded only by RFC 3339 syntax: any instant from
   * year 0000 to 9999 is accepted, and nothing checks it against when the message was actually
   * published. Do not anchor ordering, conflict resolution or retention on it — a guard like
   * `updated_at <= ctx.time` lets a single far-future value freeze a row for good. Use
   * `publishTime`, which Pub/Sub assigns, wherever the time has to be trusted.
   */
  readonly time: Date;
  readonly ingestionTime?: Date;
  readonly dataschema?: string;
  readonly datacontenttype: string;
  readonly traceparent?: string;
  /**
   * Unknown `ce-*` attributes, prefix stripped. A null-prototype object, since a producer chooses
   * the names: use `Object.hasOwn(ctx.extensions, name)` or `name in ctx.extensions` rather than
   * methods on it, or spread it into a plain object.
   */
  readonly extensions: Readonly<Record<string, string>>;

  /** Delivery attempt, 1-based and normalised — Pub/Sub's own 0 becomes 1. */
  readonly deliveryAttempt: number;
  readonly orderingKey?: string;
  /** When Pub/Sub accepted the message. Assigned by the broker, so unlike `time` a producer cannot choose it. */
  readonly publishTime: Date;
  readonly messageId: string;
  readonly subscription: string;

  /**
   * Aborted when this attempt passes the handler deadline (`handlerTimeoutMs`, or
   * `push.handlerTimeoutMs`). The message has been nacked by then and may already be running again,
   * so pass this to your I/O to stop work whose result no longer decides anything. The transport
   * always sets it; optional so a context built by hand in a test need not.
   */
  readonly signal?: AbortSignal;

  /** Escape hatch. Using it couples the handler to Pub/Sub — prefer extending this context. */
  readonly raw: IncomingMessage;
}
