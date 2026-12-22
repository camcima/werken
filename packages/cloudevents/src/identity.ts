import { EnvelopeValidationError } from './errors.js';

const CONTROL_CHARACTER = /\p{Cc}/u;

/**
 * The rule for a required attribute, shared so the parser and the serializer cannot disagree.
 *
 * Only `""` counts as missing; whitespace is a value. Control characters are refused because
 * CloudEvents 1.0 bars them from strings, and because these fields are used as identity: PostgreSQL
 * `text` cannot hold U+0000, so a consumer looking the event up would fail as if its database were
 * down and have the message redelivered without end.
 */
export function requireAttribute(value: string | undefined, key: string): string {
  if (value === undefined || value === '') {
    throw new EnvelopeValidationError(
      'missing-attribute',
      key,
      `required CloudEvents attribute ${key} is missing`,
    );
  }
  if (CONTROL_CHARACTER.test(value)) {
    throw new EnvelopeValidationError(
      'invalid-attribute',
      key,
      `${key} must not contain control characters, got ${JSON.stringify(value)}`,
    );
  }
  return value;
}
