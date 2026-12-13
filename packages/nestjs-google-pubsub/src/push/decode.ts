import type { IncomingHttpHeaders } from 'node:http';

export type PushFormat = 'wrapped' | 'unwrapped';

export interface PushHttpRequest {
  readonly headers: IncomingHttpHeaders;
  readonly body: Buffer;
}

/** One push request, normalised so the pipeline cannot tell it from a pulled message. */
export interface PushDelivery {
  readonly format: PushFormat;
  readonly attributes: Readonly<Record<string, string>>;
  readonly data: Buffer;
  readonly messageId: string;
  readonly publishTime: Date;
  /** As sent by Pub/Sub: `projects/{p}/subscriptions/{s}`. */
  readonly subscription?: string;
  readonly deliveryAttempt?: number;
  readonly orderingKey?: string;
}

export type PushFormatErrorCode =
  | 'unrecognised-format'
  | 'malformed-json'
  | 'invalid-base64'
  | 'invalid-attributes'
  | 'missing-metadata';

/**
 * The request is not a push delivery this transport can read. The handler answers 400, which makes
 * Pub/Sub retry and eventually dead-letter it, so the cause is a fixed code and message: the body
 * is producer-controlled and may hold personal data, and an error that echoed it would put that
 * data in logs and in the 400 response.
 */
export class PushFormatError extends Error {
  constructor(
    readonly code: PushFormatErrorCode,
    message: string,
  ) {
    super(message);
    this.name = 'PushFormatError';
  }
}

/**
 * Header names Pub/Sub uses to carry message metadata on an unwrapped push request.
 *
 * Unverified against the Pub/Sub docs for `x-goog-pubsub-delivery-attempt`; the other four
 * (message id, publish time, subscription name, ordering key) match the payload-unwrapping page.
 */
export const PUSH_METADATA_HEADERS = {
  messageId: 'x-goog-pubsub-message-id',
  publishTime: 'x-goog-pubsub-publish-time',
  subscription: 'x-goog-pubsub-subscription-name',
  deliveryAttempt: 'x-goog-pubsub-delivery-attempt',
  orderingKey: 'x-goog-pubsub-ordering-key',
} as const;

const JSON_CONTENT_TYPE = /^application\/(?:[\w.+-]+\+)?json\s*(?:;|$)/i;

/**
 * Anything outside the schema and CloudEvents namespaces is transport noise (`authorization`,
 * `user-agent`, trace headers). Copying it into the attributes would let a caller-set header
 * impersonate a message attribute, and would leak credentials into handler context.
 *
 * Exported so the test harness sends exactly the headers this reads; a copy there could drift and
 * test a format the decoder no longer accepts.
 */
export const PUSH_ATTRIBUTE_HEADER = /^(?:ce-|googclient_)/;

/**
 * Turns a push HTTP request into a `PushDelivery`.
 *
 * Detection order matters. A `ce-specversion` header means the subscription uses payload
 * unwrapping with metadata: the body is the raw message and may itself be JSON shaped like a
 * wrapped envelope, so it must never be parsed as one. Otherwise a JSON body with `message.data`
 * or `message.attributes` is the standard wrapped envelope. Anything else is refused rather than
 * guessed at, because an unwrapped body without metadata has no id or attributes to route on.
 */
export function decodePushRequest(request: PushHttpRequest): PushDelivery {
  if (header(request.headers, 'ce-specversion') !== undefined) {
    return decodeUnwrapped(request);
  }
  if (JSON_CONTENT_TYPE.test(header(request.headers, 'content-type') ?? '')) {
    return decodeWrapped(request.body);
  }
  throw new PushFormatError('unrecognised-format', 'push request is not a recognised format');
}

/** The final segment of `projects/{p}/subscriptions/{s}`, or the input when it has no slash. */
export function shortSubscriptionName(subscription: string): string {
  return subscription.slice(subscription.lastIndexOf('/') + 1);
}

function decodeUnwrapped({ headers, body }: PushHttpRequest): PushDelivery {
  const attributes: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers)) {
    if (!PUSH_ATTRIBUTE_HEADER.test(name) || value === undefined) continue;
    const raw = Array.isArray(value) ? value.join(', ') : value;
    Object.defineProperty(attributes, name, {
      value: fromLatin1(raw),
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }

  const messageId = header(headers, PUSH_METADATA_HEADERS.messageId);
  const publishTime = parseTime(header(headers, PUSH_METADATA_HEADERS.publishTime));
  if (!messageId || !publishTime) {
    throw new PushFormatError('missing-metadata', 'push request is missing message metadata');
  }

  return {
    format: 'unwrapped',
    attributes,
    data: body,
    messageId,
    publishTime,
    subscription: header(headers, PUSH_METADATA_HEADERS.subscription) || undefined,
    deliveryAttempt: parseAttempt(header(headers, PUSH_METADATA_HEADERS.deliveryAttempt)),
    // Producer-chosen like an attribute, so it can be non-ASCII and needs the same re-decoding.
    orderingKey: fromLatin1(header(headers, PUSH_METADATA_HEADERS.orderingKey) ?? '') || undefined,
  };
}

/**
 * Node exposes header bytes as latin1; Pub/Sub sends producer-chosen values as UTF-8, so a value
 * such as `Zürich` would arrive as mojibake and no longer match what was published.
 */
function fromLatin1(value: string): string {
  return Buffer.from(value, 'latin1').toString('utf8');
}

function decodeWrapped(body: Buffer): PushDelivery {
  let parsed: unknown;
  try {
    parsed = JSON.parse(body.toString('utf8'));
  } catch {
    throw new PushFormatError('malformed-json', 'push request body is not valid JSON');
  }

  const envelope = asRecord(parsed);
  const message = asRecord(envelope?.message);
  if (!envelope || !message || (message.data === undefined && message.attributes === undefined)) {
    throw new PushFormatError('unrecognised-format', 'push request is not a recognised format');
  }

  const messageId = message.messageId ?? message.message_id;
  const publishTime = parseTime(message.publishTime ?? message.publish_time);
  if (typeof messageId !== 'string' || messageId === '' || !publishTime) {
    throw new PushFormatError('missing-metadata', 'push request is missing message metadata');
  }

  return {
    format: 'wrapped',
    attributes: parseAttributes(message.attributes),
    data: decodeBase64(message.data),
    messageId,
    publishTime,
    subscription: typeof envelope.subscription === 'string' ? envelope.subscription : undefined,
    deliveryAttempt:
      typeof envelope.deliveryAttempt === 'number' && Number.isInteger(envelope.deliveryAttempt)
        ? envelope.deliveryAttempt
        : undefined,
    orderingKey:
      typeof message.orderingKey === 'string' && message.orderingKey !== ''
        ? message.orderingKey
        : undefined,
  };
}

/**
 * `Buffer.from(s, 'base64')` silently drops characters it does not understand, so a corrupt
 * payload would decode to wrong bytes and fail later, far from the cause. Checking the alphabet
 * and padding up front turns that into a 400 that names the real problem.
 */
function decodeBase64(value: unknown): Buffer {
  if (value === undefined || value === '') return Buffer.alloc(0);
  if (
    typeof value !== 'string' ||
    value.length % 4 !== 0 ||
    !/^[A-Za-z0-9+/]*={0,2}$/.test(value)
  ) {
    throw new PushFormatError('invalid-base64', 'push message data is not valid base64');
  }
  return Buffer.from(value, 'base64');
}

function parseAttributes(value: unknown): Record<string, string> {
  if (value === undefined) return {};
  const record = asRecord(value);
  if (!record) {
    throw new PushFormatError('invalid-attributes', 'push message attributes are not an object');
  }
  const entries = Object.entries(record);
  if (entries.some(([, v]) => typeof v !== 'string')) {
    throw new PushFormatError('invalid-attributes', 'push message attributes must be strings');
  }
  // `fromEntries` defines own properties, so an attribute named `__proto__` stays data.
  return Object.fromEntries(entries) as Record<string, string>;
}

function parseTime(value: unknown): Date | undefined {
  if (typeof value !== 'string' || value === '') return undefined;
  const time = new Date(value);
  return Number.isNaN(time.getTime()) ? undefined : time;
}

/** `Number('abc')` is NaN and would surface as a delivery attempt that no comparison can use. */
function parseAttempt(value: string | undefined): number | undefined {
  if (value === undefined || !/^\d+$/.test(value)) return undefined;
  return Number(value);
}

function header(headers: IncomingHttpHeaders, name: string): string | undefined {
  const value = headers[name];
  return Array.isArray(value) ? value[0] : value;
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}
