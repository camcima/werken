import { describe, expect, test } from 'vitest';
import {
  DEFAULT_PUSH_PATH,
  assertValidOptions,
  resolveDelivery,
  resolvePushOptions,
} from '@werken/nestjs-google-pubsub/internal';
import type { WerkenTransportOptions } from '@werken/nestjs-google-pubsub';

const valid: WerkenTransportOptions = { projectId: 'p', subscription: 's' };
const withPush = (push: unknown) => ({ ...valid, push }) as WerkenTransportOptions;

describe('resolveDelivery', () => {
  test('the option wins over the environment', () => {
    expect(resolveDelivery({ delivery: 'push' } as never, { WERKEN_DELIVERY: 'pull' })).toBe(
      'push',
    );
  });

  test('falls back to WERKEN_DELIVERY, then pull', () => {
    expect(resolveDelivery({} as never, { WERKEN_DELIVERY: 'push' })).toBe('push');
    expect(resolveDelivery({} as never, {})).toBe('pull');
  });

  test('an empty variable counts as unset', () => {
    expect(resolveDelivery({} as never, { WERKEN_DELIVERY: '' })).toBe('pull');
  });

  test('rejects any other value', () => {
    expect(() => resolveDelivery({} as never, { WERKEN_DELIVERY: 'both' })).toThrow(
      'werken: delivery must be one of pull, push, got "both"',
    );
    expect(() => resolveDelivery({ delivery: 'x' } as never, {})).toThrow(
      'werken: delivery must be one of pull, push, got "x"',
    );
  });
});

describe('resolvePushOptions', () => {
  test('applies the defaults', () => {
    expect(resolvePushOptions({} as never)).toEqual({
      path: DEFAULT_PUSH_PATH,
      handlerTimeoutMs: 60000,
      maxBodyBytes: 14680064,
      auth: undefined,
    });
  });

  test('auth is enabled by an audience unless switched off', () => {
    const verifier = { verify: async () => ({}) };
    const on = resolvePushOptions(
      withPush({ auth: { audience: 'a', allowedServiceAccounts: ['s@x'], verifier } }),
    );
    expect(on.auth).toEqual({ audience: 'a', allowedServiceAccounts: ['s@x'], verifier });
    const off = resolvePushOptions(withPush({ auth: { enabled: false, audience: 'a' } }));
    expect(off.auth).toBeUndefined();
  });

  test('carries explicit values through', () => {
    const r = resolvePushOptions(
      withPush({
        path: '/p',
        handlerTimeoutMs: 5,
        maxBodyBytes: 10,
        allowedSubscriptions: ['projects/p/subscriptions/s'],
      }),
    );
    expect(r).toMatchObject({
      path: '/p',
      handlerTimeoutMs: 5,
      maxBodyBytes: 10,
      allowedSubscriptions: ['projects/p/subscriptions/s'],
    });
  });
});

describe('assertValidOptions in push mode', () => {
  const bad = (push: unknown, message: string) =>
    expect(() => assertValidOptions(withPush(push), 'push')).toThrow(message);

  test('auth enabled without an audience', () => {
    bad({ auth: { enabled: true } }, 'push.auth.audience');
  });

  test('auth enabled needs a non-empty service account list', () => {
    bad({ auth: { audience: 'a' } }, 'push.auth.allowedServiceAccounts');
    bad(
      { auth: { audience: 'a', allowedServiceAccounts: [] } },
      'push.auth.allowedServiceAccounts',
    );
  });

  test('every allow-list entry must be a non-blank string', () => {
    const auth = (allowedServiceAccounts: unknown) => ({ audience: 'a', allowedServiceAccounts });
    bad({ auth: auth([undefined]) }, 'push.auth.allowedServiceAccounts[0]');
    bad({ auth: auth(['s@x', '']) }, 'push.auth.allowedServiceAccounts[1]');
    bad({ allowedSubscriptions: [undefined] }, 'push.allowedSubscriptions[0]');
    bad({ allowedSubscriptions: ['s', ' '] }, 'push.allowedSubscriptions[1]');
  });

  test('a partial auth block without an audience is refused rather than silently off', () => {
    bad({ auth: { allowedServiceAccounts: ['s@x'] } }, 'in-app auth would be silently off');
    bad({ auth: { verifier: { verify: async () => ({}) } } }, 'in-app auth would be silently off');
  });

  test('push mode refuses to start without an auth decision', () => {
    const missing = 'push mode needs push.auth';
    expect(() => assertValidOptions(valid, 'push')).toThrow(missing);
    bad({ path: '/p' }, missing);
    bad({ auth: {} }, missing);
  });

  test('auth can be turned off deliberately', () => {
    expect(() =>
      assertValidOptions(
        withPush({ auth: { enabled: false, allowedServiceAccounts: ['s@x'] } }),
        'push',
      ),
    ).not.toThrow();
    expect(() =>
      assertValidOptions(withPush({ path: '/p', auth: { enabled: false } }), 'push'),
    ).not.toThrow();
  });

  test('the handler timeout is capped at the maximum ack deadline', () => {
    bad({ handlerTimeoutMs: 600001 }, 'push.handlerTimeoutMs must be at most 600000');
    expect(() =>
      assertValidOptions(withPush({ handlerTimeoutMs: 600000, auth: { enabled: false } }), 'push'),
    ).not.toThrow();
  });

  test('numeric limits must be positive integers', () => {
    bad({ handlerTimeoutMs: -1 }, 'push.handlerTimeoutMs');
    bad({ maxBodyBytes: 1.5 }, 'push.maxBodyBytes');
  });

  test('path must start with a slash', () => {
    bad({ path: 'x' }, 'push.path must start with "/"');
  });

  test('allowedSubscriptions must be a non-empty list', () => {
    bad({ allowedSubscriptions: [] }, 'push.allowedSubscriptions');
  });

  test('a complete configuration passes', () => {
    expect(() =>
      assertValidOptions(
        withPush({ auth: { audience: 'a', allowedServiceAccounts: ['s@x'] }, path: '/p' }),
        'push',
      ),
    ).not.toThrow();
  });

  test('pull ignores push options', () => {
    expect(() => assertValidOptions(withPush({ handlerTimeoutMs: -1 }))).not.toThrow();
    expect(() =>
      assertValidOptions(
        withPush({
          handlerTimeoutMs: 600001,
          allowedSubscriptions: [''],
          auth: { allowedServiceAccounts: [undefined] },
        }),
        'pull',
      ),
    ).not.toThrow();
  });
});
