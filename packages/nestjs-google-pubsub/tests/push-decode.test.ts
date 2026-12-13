import { describe, expect, test } from 'vitest';
import { toPubSubAttributes } from '@werken/cloudevents';
import {
  PUSH_METADATA_HEADERS,
  PushFormatError,
  decodePushRequest,
  shortSubscriptionName,
} from '@werken/nestjs-google-pubsub/internal';

const attrs: Record<string, string> = {
  ...toPubSubAttributes({
    specversion: '1.0',
    id: '01931b7c-3f2a-7000-8000-000000000001',
    source: 'https://example.test/service',
    type: 'com.example.thing.happened.v1',
    datacontenttype: 'application/json',
    extensions: {},
  }),
  googclient_schemaname: 'projects/p/schemas/s',
};

const b64 = (s: string) => Buffer.from(s).toString('base64');
const PUBLISH_TIME = '2026-12-13T10:00:00.123Z';

function wrapped(message: Record<string, unknown>, extra: Record<string, unknown> = {}) {
  return {
    headers: { 'content-type': 'application/json' } as Record<string, string>,
    body: Buffer.from(JSON.stringify({ message, ...extra })),
  };
}

function codeOf(fn: () => unknown): string | undefined {
  try {
    fn();
  } catch (error) {
    expect(error).toBeInstanceOf(PushFormatError);
    return (error as PushFormatError).code;
  }
  return undefined;
}

describe('decodePushRequest, wrapped', () => {
  test('decodes every field', () => {
    const request = wrapped(
      {
        data: b64('{"a":1}'),
        attributes: attrs,
        messageId: 'm1',
        publishTime: PUBLISH_TIME,
        orderingKey: 'k',
      },
      { subscription: 'projects/p/subscriptions/s', deliveryAttempt: 3 },
    );
    const delivery = decodePushRequest(request);
    expect(delivery.format).toBe('wrapped');
    expect(delivery.data.toString()).toBe('{"a":1}');
    expect(delivery.attributes).toEqual(attrs);
    expect(delivery.messageId).toBe('m1');
    expect(delivery.publishTime).toEqual(new Date(PUBLISH_TIME));
    expect(delivery.subscription).toBe('projects/p/subscriptions/s');
    expect(delivery.deliveryAttempt).toBe(3);
    expect(delivery.orderingKey).toBe('k');
  });

  test('accepts snake_case message_id and publish_time', () => {
    const delivery = decodePushRequest(
      wrapped({ data: b64('x'), attributes: attrs, message_id: 'm1', publish_time: PUBLISH_TIME }),
    );
    expect(delivery.messageId).toBe('m1');
    expect(delivery.publishTime).toEqual(new Date(PUBLISH_TIME));
  });

  test('accepts a content type with parameters', () => {
    const request = wrapped({ attributes: attrs, messageId: 'm1', publishTime: PUBLISH_TIME });
    request.headers['content-type'] = 'application/json; charset=utf-8';
    expect(decodePushRequest(request).format).toBe('wrapped');
  });

  test('treats absent data as empty', () => {
    const delivery = decodePushRequest(
      wrapped({ attributes: attrs, messageId: 'm1', publishTime: PUBLISH_TIME }),
    );
    expect(delivery.data.length).toBe(0);
  });

  test.each(['not base64!!', 'abc'])('rejects invalid base64 %j', (data) => {
    const request = wrapped({
      data,
      attributes: attrs,
      messageId: 'm1',
      publishTime: PUBLISH_TIME,
    });
    expect(codeOf(() => decodePushRequest(request))).toBe('invalid-base64');
  });

  test('rejects a non-string attribute value', () => {
    const request = wrapped({
      data: b64('x'),
      attributes: { ...attrs, n: 5 },
      messageId: 'm1',
      publishTime: PUBLISH_TIME,
    });
    expect(codeOf(() => decodePushRequest(request))).toBe('invalid-attributes');
  });

  test('rejects a missing messageId', () => {
    const request = wrapped({ data: b64('x'), attributes: attrs, publishTime: PUBLISH_TIME });
    expect(codeOf(() => decodePushRequest(request))).toBe('missing-metadata');
  });

  test('rejects an unparseable publishTime', () => {
    const request = wrapped({
      data: b64('x'),
      attributes: attrs,
      messageId: 'm1',
      publishTime: 'yesterday',
    });
    expect(codeOf(() => decodePushRequest(request))).toBe('missing-metadata');
  });

  test('rejects malformed JSON', () => {
    const request = {
      headers: { 'content-type': 'application/json' },
      body: Buffer.from('{'),
    };
    expect(codeOf(() => decodePushRequest(request))).toBe('malformed-json');
  });
});

describe('decodePushRequest, unwrapped', () => {
  const H = PUSH_METADATA_HEADERS;
  const headers = (): Record<string, string> => ({
    ...attrs,
    [H.messageId]: 'm2',
    [H.publishTime]: PUBLISH_TIME,
    [H.subscription]: 'projects/p/subscriptions/s',
    [H.deliveryAttempt]: '2',
    [H.orderingKey]: 'ok',
    authorization: 'Bearer secret',
    'user-agent': 'CloudPubSub-Google',
    traceparent: '00-abc-def-01',
    'x-cloud-trace-context': 'abc/1',
  });

  test('reads metadata from headers and keeps only ce-* and googclient_*', () => {
    const body = Buffer.from([1, 2, 3]);
    const delivery = decodePushRequest({ headers: headers(), body });
    expect(delivery.format).toBe('unwrapped');
    expect(delivery.attributes).toEqual(attrs);
    expect(delivery.data).toEqual(body);
    expect(delivery.messageId).toBe('m2');
    expect(delivery.publishTime).toEqual(new Date(PUBLISH_TIME));
    expect(delivery.subscription).toBe('projects/p/subscriptions/s');
    expect(delivery.deliveryAttempt).toBe(2);
    expect(delivery.orderingKey).toBe('ok');
  });

  test('ce-specversion wins over a wrapped-looking JSON body', () => {
    const body = Buffer.from(JSON.stringify({ message: { data: b64('x') } }));
    const delivery = decodePushRequest({
      headers: { ...headers(), 'content-type': 'application/json' },
      body,
    });
    expect(delivery.format).toBe('unwrapped');
    expect(delivery.data).toEqual(body);
  });

  test('re-decodes latin1 header values as UTF-8', () => {
    const delivery = decodePushRequest({
      headers: { ...headers(), 'ce-subject': Buffer.from('Zürich').toString('latin1') },
      body: Buffer.from('x'),
    });
    expect(delivery.attributes['ce-subject']).toBe('Zürich');
  });

  // The ordering key is producer-chosen too, and reaches the header as the same UTF-8 bytes. Read
  // raw, `Zürich €` would arrive as mojibake and no longer match the key the producer ordered by.
  test('re-decodes a latin1 ordering key header as UTF-8', () => {
    const delivery = decodePushRequest({
      headers: { ...headers(), [H.orderingKey]: Buffer.from('Zürich €').toString('latin1') },
      body: Buffer.from('x'),
    });
    expect(delivery.orderingKey).toBe('Zürich €');
  });

  test('ignores a non-numeric delivery attempt', () => {
    const delivery = decodePushRequest({
      headers: { ...headers(), [H.deliveryAttempt]: 'abc' },
      body: Buffer.from('x'),
    });
    expect(delivery.deliveryAttempt).toBeUndefined();
  });

  test('rejects an unwrapped request without a message id', () => {
    const h = headers();
    delete h[H.messageId];
    expect(codeOf(() => decodePushRequest({ headers: h, body: Buffer.from('x') }))).toBe(
      'missing-metadata',
    );
  });

  test('rejects a raw body with no CloudEvents headers', () => {
    const request = { headers: { 'x-goog-pubsub-message-id': 'm' }, body: Buffer.from('raw') };
    expect(codeOf(() => decodePushRequest(request))).toBe('unrecognised-format');
  });

  test('error messages never echo the body', () => {
    const request = {
      headers: { 'content-type': 'application/json' },
      body: Buffer.from('{"secret":'),
    };
    expect(() => decodePushRequest(request)).toThrow(PushFormatError);
    try {
      decodePushRequest(request);
    } catch (error) {
      expect((error as Error).message).not.toContain('secret');
    }
  });
});

describe('shortSubscriptionName', () => {
  test('returns the last path segment', () => {
    expect(shortSubscriptionName('projects/p/subscriptions/s')).toBe('s');
    expect(shortSubscriptionName('s')).toBe('s');
  });
});
