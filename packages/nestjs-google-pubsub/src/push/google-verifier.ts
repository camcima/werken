import { optionalRequire } from '../optional-require.cjs';
import {
  GOOGLE_ISSUERS,
  PushVerifierUnavailableError,
  type PushTokenClaims,
  type PushTokenVerifier,
} from './auth.js';

/**
 * The slice of `google-auth-library` this file uses, typed structurally. It is an optional peer,
 * so there must be no static import: a consumer who runs pull mode, or supplies their own
 * verifier, never installs it.
 */
interface GoogleAuthLibrary {
  OAuth2Client: new () => {
    getFederatedSignonCertsAsync(): Promise<{ certs: Record<string, string> }>;
    verifySignedJwtWithCertsAsync(
      jwt: string,
      certs: Record<string, string>,
      requiredAudience: string,
      issuers: string[],
    ): Promise<{ getPayload(): PushTokenClaims | undefined }>;
  };
}

/**
 * The default {@link PushTokenVerifier}: Google's signing keys, checked by `google-auth-library`.
 *
 * Throws when called, not when imported, if the library is missing — so a push consumer that
 * relies on it fails at startup with a message saying what to install.
 *
 * The library's errors embed the JWT; callers must not log them. `authenticatePush` drops them.
 */
export function createGoogleOidcVerifier(
  options: { getCerts?: () => Promise<Record<string, string>> } = {},
): PushTokenVerifier {
  const library = optionalRequire('google-auth-library') as GoogleAuthLibrary | undefined;
  if (!library) {
    throw new Error(
      'werken: push.auth needs the optional peer dependency google-auth-library — install it, or set push.auth.verifier',
    );
  }
  const client = new library.OAuth2Client();
  // The library caches the certificate fetch per Cache-Control, so this is not a network call
  // per request.
  const getCerts =
    options.getCerts ?? (async () => (await client.getFederatedSignonCertsAsync()).certs);

  return {
    async verify(token, audience) {
      let certs: Record<string, string>;
      try {
        certs = await getCerts();
      } catch {
        throw new PushVerifierUnavailableError();
      }
      const ticket = await client.verifySignedJwtWithCertsAsync(token, certs, audience, [
        ...GOOGLE_ISSUERS,
      ]);
      const payload = ticket.getPayload();
      if (!payload) throw new Error('token has no payload');
      return payload;
    },
  };
}
