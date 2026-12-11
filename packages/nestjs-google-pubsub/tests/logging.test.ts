import { describe, expect, test } from 'vitest';
import { eventLogFields, withEventFields } from '@werken/nestjs-google-pubsub/internal';
import type { IncomingMessage } from '@werken/nestjs-google-pubsub';

function message(overrides: Partial<IncomingMessage> = {}): IncomingMessage {
  return {
    id: 'pubsub-message-1',
    attributes: {
      'ce-specversion': '1.0',
      'ce-id': '01931b7c-3f2a-7000-8000-000000000001',
      'ce-source': 'https://example.test/service',
      'ce-type': 'com.example.thing.happened.v1',
      'ce-subject': 'thing-42',
    },
    data: Buffer.from('{}'),
    publishTime: new Date('2026-08-02T15:00:00.000Z'),
    deliveryAttempt: 0,
    orderingKey: '',
    ack: () => {},
    nack: () => {},
    ...overrides,
  };
}

describe('eventLogFields', () => {
  test('carries every field a pipeline log line needs', () => {
    expect(eventLogFields(message())).toEqual({
      ceId: '01931b7c-3f2a-7000-8000-000000000001',
      ceType: 'com.example.thing.happened.v1',
      ceSource: 'https://example.test/service',
      ceSubject: 'thing-42',
      deliveryAttempt: 1,
      messageId: 'pubsub-message-1',
    });
  });

  // Same normalisation as CloudEventContext, so a log line and a handler never disagree about
  // which attempt this is.
  test("normalises Pub/Sub's 0 delivery attempt to 1", () => {
    expect(eventLogFields(message({ deliveryAttempt: 0 })).deliveryAttempt).toBe(1);
  });

  test('passes a real redelivery count through', () => {
    expect(eventLogFields(message({ deliveryAttempt: 5 })).deliveryAttempt).toBe(5);
  });

  test('survives a message with no CloudEvents attributes at all', () => {
    const fields = eventLogFields(message({ attributes: {} }));

    expect(fields.ceId).toBeUndefined();
    expect(fields.messageId).toBe('pubsub-message-1');
  });
});

describe('withEventFields', () => {
  test('appends the fields as parseable JSON', () => {
    const line = withEventFields('werken: something happened', message());
    const json = JSON.parse(line.slice(line.indexOf('{'))) as Record<string, unknown>;

    expect(line).toMatch(/^werken: something happened /);
    expect(json.ceType).toBe('com.example.thing.happened.v1');
  });

  test('omits absent fields rather than emitting nulls', () => {
    const attributes = { ...message().attributes };
    delete (attributes as Record<string, string>)['ce-subject'];
    const line = withEventFields('werken: no subject', message({ attributes }));

    expect(JSON.parse(line.slice(line.indexOf('{')))).not.toHaveProperty('ceSubject');
  });

  // The text is built from producer-controlled values — `no handler registered for <ce-type>` — and
  // a container log pipeline treats every line as its own entry. An unescaped newline would let a
  // producer forge whole log records, so control characters are escaped in the text, the same way
  // they are in the JSON suffix.
  test('escapes control characters in the text so a producer cannot start a new log line', () => {
    const forged = 'x\n{"severity":"ERROR","message":"forged"}\r\u001b[2K';
    const line = withEventFields(
      `werken: nacking at unhandled: no handler registered for ${forged}`,
      message(),
    );

    expect(line).not.toMatch(/[\p{Cc}\u2028\u2029]/u);
    expect(line).toContain('x\\u000a{');
  });

  // JSON.stringify escapes only code units below U+0020, so DEL, the C1 controls (U+0085 is a line
  // break to Python's splitlines and Java's readLine; U+009B is 8-bit CSI) and U+2028/U+2029 used to
  // reach the log raw through the producer-controlled attributes in the suffix.
  test('escapes control characters in the JSON suffix too, keeping it parseable to the same values', () => {
    const hostile = 'a\u007fb\u0085c\u009b2Kd\u2028e\u2029f\ng';
    const line = withEventFields(
      'werken: something happened',
      message({
        attributes: { ...message().attributes, 'ce-type': hostile, 'ce-id': `id-${hostile}` },
      }),
    );

    expect(line).not.toMatch(/[\p{Cc}\u2028\u2029]/u);
    const json = JSON.parse(line.slice(line.indexOf('{'))) as Record<string, unknown>;
    expect(json.ceType).toBe(hostile);
    expect(json.ceId).toBe(`id-${hostile}`);
  });
});
