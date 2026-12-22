import { createSign, generateKeyPairSync } from 'node:crypto';
import { describe, expect, test } from 'vitest';
import { PushVerifierUnavailableError } from '@werken/nestjs-google-pubsub';
import { createGoogleOidcVerifier } from '@werken/nestjs-google-pubsub/internal';

const AUD = 'https://worker.example.test/internal/pubsub/push';
const ISS = 'https://accounts.google.com';

const pair = () =>
  generateKeyPairSync('rsa', {
    modulusLength: 2048,
    publicKeyEncoding: { type: 'spki', format: 'pem' },
    privateKeyEncoding: { type: 'pkcs8', format: 'pem' },
  });
const trusted = pair();
const stranger = pair();

const b64url = (value: object | Buffer): string =>
  (Buffer.isBuffer(value) ? value : Buffer.from(JSON.stringify(value))).toString('base64url');

function signJwt(header: object, payload: object, privateKey: string): string {
  const signingInput = `${b64url(header)}.${b64url(payload)}`;
  const signature = createSign('RSA-SHA256').update(signingInput).sign(privateKey);
  return `${signingInput}.${b64url(signature)}`;
}

const now = Math.floor(Date.now() / 1000);
const claims = (over: object = {}) => ({
  iss: ISS,
  aud: AUD,
  email: 'push@project.iam.gserviceaccount.com',
  email_verified: true,
  iat: now - 3000,
  exp: now + 3600,
  ...over,
});
const header = { alg: 'RS256', kid: 'kid1', typ: 'JWT' };
const verifier = createGoogleOidcVerifier({
  getCerts: async () => ({ kid1: trusted.publicKey }),
});

// Rejection tests assert only that it rejects: Task 6 never logs the message, and the library text
// embeds the JWT, so no test should come to depend on it.
describe('createGoogleOidcVerifier', () => {
  test('accepts a valid token, including one issued 50 minutes ago', async () => {
    const token = signJwt(header, claims(), trusted.privateKey);
    await expect(verifier.verify(token, AUD)).resolves.toMatchObject({
      iss: ISS,
      aud: AUD,
      email: 'push@project.iam.gserviceaccount.com',
      email_verified: true,
    });
  });

  test('rejects a token signed by a different key', async () => {
    const token = signJwt(header, claims(), stranger.privateKey);
    await expect(verifier.verify(token, AUD)).rejects.toThrow();
  });

  test('rejects an expired token', async () => {
    const token = signJwt(header, claims({ exp: now - 600, iat: now - 4200 }), trusted.privateKey);
    await expect(verifier.verify(token, AUD)).rejects.toThrow();
  });

  test('rejects the wrong audience', async () => {
    const token = signJwt(header, claims({ aud: 'https://other' }), trusted.privateKey);
    await expect(verifier.verify(token, AUD)).rejects.toThrow();
  });

  test('reports a failed certificate fetch as unavailable, not as a bad token', async () => {
    const offline = createGoogleOidcVerifier({
      getCerts: () => Promise.reject(new Error('ENOTFOUND www.googleapis.com')),
    });
    await expect(offline.verify('a.b.c', AUD)).rejects.toThrow(PushVerifierUnavailableError);
  });

  test('rejects a malformed token', async () => {
    await expect(verifier.verify('a.b', AUD)).rejects.toThrow();
  });
});
