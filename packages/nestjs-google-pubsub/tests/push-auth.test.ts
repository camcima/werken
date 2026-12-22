import { describe, expect, test, vi } from 'vitest';
import type { PushTokenClaims, PushTokenVerifier } from '@werken/nestjs-google-pubsub';
import { PushVerifierUnavailableError } from '@werken/nestjs-google-pubsub';
import { PushAuthError, authenticatePush } from '@werken/nestjs-google-pubsub/internal';

const AUD = 'https://worker.example.test/internal/pubsub/push';
const SA = 'push@project.iam.gserviceaccount.com';

const goodClaims: PushTokenClaims = {
  iss: 'https://accounts.google.com',
  aud: AUD,
  email: SA,
  email_verified: true,
};

function config(claims: PushTokenClaims | Error = goodClaims) {
  const verify = vi.fn(async () => {
    if (claims instanceof Error) throw claims;
    return claims;
  });
  const verifier: PushTokenVerifier = { verify };
  return { verify, cfg: { audience: AUD, allowedServiceAccounts: [SA], verifier } };
}

async function reasonOf(promise: Promise<void>): Promise<string> {
  try {
    await promise;
  } catch (error) {
    expect(error).toBeInstanceOf(PushAuthError);
    return (error as PushAuthError).reason;
  }
  throw new Error('expected a rejection');
}

describe('authenticatePush', () => {
  test.each([undefined, '', 'Basic abc'])('rejects %j as missing-token', async (header) => {
    const { cfg, verify } = config();
    expect(await reasonOf(authenticatePush(header, cfg))).toBe('missing-token');
    expect(verify).not.toHaveBeenCalled();
  });

  test('accepts a lowercase scheme and passes the bare token to the verifier', async () => {
    const { cfg, verify } = config();
    await authenticatePush('bearer TOKEN', cfg);
    expect(verify).toHaveBeenCalledWith('TOKEN', AUD);
  });

  test('turns any verifier error into invalid-token without the cause or library text', async () => {
    const { cfg } = config(new Error('Invalid token signature: TOKEN'));
    const error = await authenticatePush('Bearer TOKEN', cfg).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(PushAuthError);
    expect((error as PushAuthError).reason).toBe('invalid-token');
    expect(String(error)).not.toContain('TOKEN');
    expect((error as PushAuthError).message).toBe('push token rejected: invalid-token');
    expect((error as PushAuthError).cause).toBeUndefined();
  });

  test('tells a verifier that could not run from a token that failed', async () => {
    const { cfg } = config(new PushVerifierUnavailableError());
    expect(await reasonOf(authenticatePush('Bearer TOKEN', cfg))).toBe('verifier-unavailable');
  });

  test('rejects a foreign issuer', async () => {
    const { cfg } = config({ ...goodClaims, iss: 'https://evil.example' });
    expect(await reasonOf(authenticatePush('Bearer t', cfg))).toBe('wrong-issuer');
  });

  test('accepts the bare Google issuer form', async () => {
    const { cfg } = config({ ...goodClaims, iss: 'accounts.google.com' });
    await expect(authenticatePush('Bearer t', cfg)).resolves.toBeUndefined();
  });

  test('rejects the wrong audience, and accepts one inside an audience array', async () => {
    const wrong = config({ ...goodClaims, aud: 'https://other' });
    expect(await reasonOf(authenticatePush('Bearer t', wrong.cfg))).toBe('wrong-audience');
    const missing = config({ ...goodClaims, aud: undefined });
    expect(await reasonOf(authenticatePush('Bearer t', missing.cfg))).toBe('wrong-audience');
    const listed = config({ ...goodClaims, aud: ['https://other', AUD] });
    await expect(authenticatePush('Bearer t', listed.cfg)).resolves.toBeUndefined();
  });

  test('rejects an email outside the allow-list', async () => {
    const { cfg } = config({ ...goodClaims, email: 'other@project.iam.gserviceaccount.com' });
    expect(await reasonOf(authenticatePush('Bearer t', cfg))).toBe('email-not-allowed');
  });

  test('rejects an unverified or missing email_verified', async () => {
    const no = config({ ...goodClaims, email_verified: false });
    expect(await reasonOf(authenticatePush('Bearer t', no.cfg))).toBe('email-unverified');
    const missing = config({ ...goodClaims, email_verified: undefined });
    expect(await reasonOf(authenticatePush('Bearer t', missing.cfg))).toBe('email-unverified');
  });

  test('resolves when every claim is valid', async () => {
    const { cfg } = config();
    await expect(authenticatePush('Bearer t', cfg)).resolves.toBeUndefined();
  });
});
