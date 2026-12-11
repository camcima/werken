import { CE_PREFIX, ENVELOPE_ATTRIBUTES } from './attributes.js';
import { EnvelopeValidationError } from './errors.js';
import type { CloudEventEnvelope, PubSubAttributes } from './types.js';

const SPEC_VERSION = '1.0';
const DEFAULT_DATACONTENTTYPE = 'application/json';

const REQUIRED = ['ce-specversion', 'ce-id', 'ce-source', 'ce-type'] as const;

/**
 * RFC 3339 date-time. Deliberately stricter than `Date.parse`, which accepts things like
 * "August 2, 2026" and locale-dependent forms — admitting those into a field whose purpose is a
 * globally comparable instant is how lateness maths silently goes wrong.
 */
const RFC_3339 =
  /^(\d{4})-(\d{2})-(\d{2})[Tt](\d{2}):(\d{2}):(\d{2})(\.\d+)?([Zz]|[+-]\d{2}:\d{2})$/;

/**
 * Days in `month` (1-based) of `year`, accounting for leap years.
 *
 * setUTCFullYear rather than Date.UTC: Date.UTC maps years 0-99 to 1900-1999, which would judge
 * year 0000 (a leap year) by 1900's calendar (not one).
 */
function daysInMonth(year: number, month: number): number {
  const date = new Date(0);
  date.setUTCFullYear(year, month, 0);
  return date.getUTCDate();
}

function requireAttribute(attributes: PubSubAttributes, key: string): string {
  const value = attributes[key];
  if (value === undefined || value === '') {
    throw new EnvelopeValidationError(
      'missing-attribute',
      key,
      `required CloudEvents attribute ${key} is missing`,
    );
  }
  return value;
}

function optionalTimestamp(attributes: PubSubAttributes, key: string): Date | undefined {
  const raw = attributes[key];
  if (raw === undefined || raw === '') return undefined;

  const match = RFC_3339.exec(raw);
  if (match === null) {
    throw new EnvelopeValidationError(
      'invalid-attribute',
      key,
      `${key} must be an RFC 3339 timestamp, got ${JSON.stringify(raw)}`,
    );
  }

  // Date silently rolls impossible calendar dates forward ("2026-02-30" becomes 2026-03-02), which
  // would put an instant the producer never sent into the envelope. Reject rather than roll.
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month)) {
    throw new EnvelopeValidationError(
      'invalid-attribute',
      key,
      `${key} is not a real calendar date: ${JSON.stringify(raw)}`,
    );
  }

  // Hour 24 needs the same treatment for the same reason: RFC 3339 forbids it, and Date accepts it
  // by rolling to the following midnight — so "…T24:00:00Z" would enter the envelope as the next
  // day. Minute and second 60 would also fail the Date guard below, but checking all three here is
  // what makes the range explicit rather than incidental.
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  if (hour > 23 || minute > 59 || second > 59) {
    throw new EnvelopeValidationError(
      'invalid-attribute',
      key,
      `${key} is not a real time of day: ${JSON.stringify(raw)}`,
    );
  }

  const parsed = new Date(raw);
  if (Number.isNaN(parsed.getTime())) {
    throw new EnvelopeValidationError(
      'invalid-attribute',
      key,
      `${key} is not a valid timestamp: ${JSON.stringify(raw)}`,
    );
  }
  return parsed;
}

/**
 * Every `ce-` attribute the envelope has no named field for, preserved verbatim on `extensions`. A
 * bare `ce-` names nothing and is skipped.
 *
 * A null-prototype object, because the names are the producer's. On an ordinary object an extension
 * called `hasOwnProperty` or `toString` would shadow the inherited method, and a consumer calling it
 * would throw a TypeError the pipeline treats as transient — a redelivery loop from one attribute.
 * With nothing inherited there is nothing to shadow, and every name is still kept. Use
 * `Object.hasOwn(extensions, name)` or `name in extensions`, or spread it into an ordinary object.
 *
 * Defined rather than assigned, so the guarantee does not hang on the prototype alone: assigning
 * `extensions["__proto__"]` on an object that had one would hit the prototype setter and discard the
 * value.
 */
function extensionsFrom(attributes: PubSubAttributes): Record<string, string> {
  const extensions = Object.create(null) as Record<string, string>;
  for (const [key, value] of Object.entries(attributes)) {
    if (!key.startsWith(CE_PREFIX)) continue;
    const name = key.slice(CE_PREFIX.length);
    if (name !== '' && !ENVELOPE_ATTRIBUTES.has(name)) {
      Object.defineProperty(extensions, name, {
        value,
        enumerable: true,
        writable: true,
        configurable: true,
      });
    }
  }
  return extensions;
}

/**
 * Pub/Sub has no single spelling for the content type in binary mode. Werken writes
 * `ce-datacontenttype`, as the examples in Google's binding draft do; the CloudEvents Go SDK writes
 * a plain `Content-Type`, and the same draft's text says to read `content-type`. Accept all three,
 * preferring the prefixed one, so a protobuf event from another SDK is not labelled JSON.
 */
function datacontenttypeFrom(attributes: PubSubAttributes): string {
  return (
    attributes['ce-datacontenttype'] ||
    attributes['content-type'] ||
    attributes['Content-Type'] ||
    DEFAULT_DATACONTENTTYPE
  );
}

export function parseEnvelope(attributes: PubSubAttributes): CloudEventEnvelope {
  for (const key of REQUIRED) {
    requireAttribute(attributes, key);
  }

  const specversion = attributes['ce-specversion'];
  if (specversion !== SPEC_VERSION) {
    throw new EnvelopeValidationError(
      'unsupported-specversion',
      'ce-specversion',
      `unsupported CloudEvents specversion ${JSON.stringify(specversion)}, expected ${SPEC_VERSION}`,
    );
  }

  return {
    specversion,
    id: attributes['ce-id'],
    source: attributes['ce-source'],
    type: attributes['ce-type'],
    subject: attributes['ce-subject'] || undefined,
    time: optionalTimestamp(attributes, 'ce-time'),
    datacontenttype: datacontenttypeFrom(attributes),
    dataschema: attributes['ce-dataschema'] || undefined,
    traceparent: attributes['ce-traceparent'] || undefined,
    tracestate: attributes['ce-tracestate'] || undefined,
    ingestiontime: optionalTimestamp(attributes, 'ce-ingestiontime'),
    extensions: extensionsFrom(attributes),
  };
}
