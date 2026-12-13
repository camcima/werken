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
