/** The claims Werken inspects on a push token, after the verifier has checked signature and expiry. */
export interface PushTokenClaims {
  readonly iss?: string;
  readonly aud?: string | readonly string[];
  readonly email?: string;
  readonly email_verified?: boolean;
}

/** Verifies the OIDC token Pub/Sub attaches to push requests. */
export interface PushTokenVerifier {
  /** Verifies the signature and expiry; rejects on any failure. Claims are checked by Werken afterwards. */
  verify(token: string, audience: string): Promise<PushTokenClaims>;
}

export type PushAuthFailure =
  | 'missing-token'
  | 'invalid-token'
  | 'verifier-unavailable'
  | 'wrong-issuer'
  | 'wrong-audience'
  | 'email-not-allowed'
  | 'email-unverified';

/**
 * Thrown by a {@link PushTokenVerifier} that could not judge the token at all, such as when the
 * signing keys cannot be fetched. The request is then answered 503 rather than 401, so an outage does
 * not read as an attack. Takes no detail, for the same reason `PushAuthError` keeps none.
 */
export class PushVerifierUnavailableError extends Error {
  constructor() {
    super('push token verifier unavailable');
    this.name = 'PushVerifierUnavailableError';
  }
}

/**
 * A rejected push request. Carries only a fixed reason code.
 *
 * Deliberately no `cause`: the verifier library embeds the full JWT in its error messages, so
 * chaining the original error would let a logger or error reporter downstream write a bearer
 * token to disk. The reason code is all the handler needs to answer 401 and log.
 */
export class PushAuthError extends Error {
  constructor(readonly reason: PushAuthFailure) {
    super(`push token rejected: ${reason}`);
    this.name = 'PushAuthError';
  }
}

/** Both spellings Google uses for the `iss` of an ID token. */
export const GOOGLE_ISSUERS: readonly string[] = [
  'https://accounts.google.com',
  'accounts.google.com',
];

/**
 * Checks the `Authorization: Bearer <token>` header Pub/Sub attaches to push requests.
 *
 * The verifier proves the signature and expiry; this function then pins who the token is for
 * (issuer, audience) and who it is from (a verified email on the allow-list). Without the email
 * check any Google-signed token minted for this audience — by any service account — would pass.
 */
export async function authenticatePush(
  authorization: string | undefined,
  config: {
    audience: string;
    allowedServiceAccounts: readonly string[];
    verifier: PushTokenVerifier;
  },
): Promise<void> {
  // The scheme is case-insensitive (RFC 9110), so `bearer` must work as well as `Bearer`.
  const match = /^Bearer\s+(\S+)\s*$/i.exec(authorization ?? '');
  if (!match) throw new PushAuthError('missing-token');

  let claims: PushTokenClaims;
  try {
    claims = await config.verifier.verify(match[1], config.audience);
  } catch (error) {
    if (error instanceof PushVerifierUnavailableError) {
      throw new PushAuthError('verifier-unavailable');
    }
    // Any other verifier failure collapses to one code and the original error is dropped: its text
    // contains the JWT (see PushAuthError).
    throw new PushAuthError('invalid-token');
  }

  if (claims.iss === undefined || !GOOGLE_ISSUERS.includes(claims.iss)) {
    throw new PushAuthError('wrong-issuer');
  }
  const audiences = typeof claims.aud === 'string' ? [claims.aud] : (claims.aud ?? []);
  if (!audiences.includes(config.audience)) throw new PushAuthError('wrong-audience');
  if (claims.email === undefined || !config.allowedServiceAccounts.includes(claims.email)) {
    throw new PushAuthError('email-not-allowed');
  }
  // An unverified email is attacker-chosen text; only `email_verified: true` makes the allow-list
  // match meaningful.
  if (claims.email_verified !== true) throw new PushAuthError('email-unverified');
}
