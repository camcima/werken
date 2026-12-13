# Werken: Pub/Sub push subscription support

Dec 13, 2026 · @Carlos Cima

## Context and goal

Werken gains a push delivery mode so a service can receive Pub/Sub messages as authenticated HTTP requests and scale to zero on Cloud Run. The existing `@EventPattern` handlers, idempotency store, tracing and drain behaviour must work unchanged in both modes.

Today Werken is a NestJS custom transport that implements CloudEvents binary mode over Pub/Sub using pull subscriptions. A pulling client needs an always-on instance with CPU allocated outside requests, which forces instance-based billing even for services that receive a handful of messages a day. With push, Pub/Sub calls the service, Cloud Run's request-based autoscaler starts instances on demand, and idle services cost close to nothing.

The outcome to aim for: choosing pull or push is a deployment setting (subscription type plus one Werken option), never a change to handler code.

**Instructions for the implementer:** read the current Werken source before writing code. Reuse its existing decoder, handler registry, idempotency port, tracing helpers and test harness. Where this spec proposes a name or a shape that conflicts with what exists, follow the existing code and note the deviation in the PR description.

## Scope and non-goals

The change adds an HTTP ingress for push deliveries and everything needed to run it safely; it does not manage subscriptions or change the publisher.

**In scope**

- An HTTP route that accepts Pub/Sub push requests and dispatches them to the existing handler registry.
- Decoding of the wrapped push format and the unwrapped format with metadata into the same internal message the pull path produces.
- Optional in-app verification of the push OIDC token.
- Mapping of handler outcomes to HTTP status codes (ack and nack).
- Idempotency, tracing, logging and drain-on-SIGTERM for push deliveries.
- A delivery mode option (`pull`, `push`) selectable from configuration or environment.
- Test harness support, a parity test suite, README section and an infrastructure example.

**Non-goals**

- Creating or updating subscriptions. Terraform owns them.
- Exactly-once delivery. Pub/Sub supports it only for pull subscriptions; push consumers rely on the idempotency store.
- Handlers that run longer than the subscription ack deadline (10 minutes maximum). Long work belongs in Cloud Tasks or a Cloud Run job.
- Eventarc's Pub/Sub trigger envelope (see open questions).
- Changes to how Werken publishes, beyond confirming which attribute names it uses.

## Design overview

Push is a second entry point into the pipeline pulled messages already go through. Only the entry (receive, verify, decode) and the exit (ack call or HTTP status) differ between modes.

&#91;embedded content: Werken delivery paths · pull and push share one core\]

Everything inside the shared core is reused, not reimplemented. If a piece of the pull path is currently coupled to the StreamingPull client (for example ack calls made deep in the pipeline), refactor it so the pipeline returns an outcome and each entry point turns that outcome into an ack, a nack or an HTTP status.

## Message decoding

Every push request must decode into the exact internal message object the pull path builds, so a handler cannot tell which mode delivered it. Werken supports two push formats and rejects a third.

| Format                     | Subscription flags                                   | Body                                                                                                                                                                                       | Attributes and metadata                                                    | Werken support                                 |
| -------------------------- | ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------- | ---------------------------------------------- |
| Wrapped (Pub/Sub default)  | none                                                 | JSON: `message.data` (base64), `message.attributes`, `message.messageId`, `message.publishTime`, `message.orderingKey`, `subscription`, `deliveryAttempt` when a dead-letter policy is set | inside the JSON body                                                       | Yes, default                                   |
| Unwrapped with metadata    | `--push-no-wrapper --push-no-wrapper-write-metadata` | raw message data                                                                                                                                                                           | attributes as plain headers, Pub/Sub metadata as `x-goog-pubsub-*` headers | Yes                                            |
| Unwrapped without metadata | `--push-no-wrapper`                                  | raw message data                                                                                                                                                                           | none                                                                       | No: rejected, the CloudEvent cannot be rebuilt |

**Detection.** Detect the format per request, not from configuration:

1. JSON content type and a body with `message.data` or `message.attributes` → wrapped.
2. A `ce-specversion` header → unwrapped with metadata (CloudEvents HTTP binary mode).
3. Anything else → 400, logged as a configuration error.

**Mapping.**

- Wrapped: base64-decode `message.data` and pass `message.attributes` through the same attribute-to-CloudEvent mapping the pull path uses.
- Unwrapped with metadata: if Werken publishes CloudEvents attributes with the `ce-` prefix (as the CloudEvents Pub/Sub binding does), the headers already form a CloudEvents HTTP binary-mode request. Read `ce-*` headers and `content-type`, case-insensitively. Confirm the attribute names in the publisher before relying on this.
- Pub/Sub metadata (message id, publish time, subscription, delivery attempt, ordering key) goes into the same message context fields the pull path fills. Verify the exact `x-goog-pubsub-*` header names against the Pub/Sub payload-unwrapping docs and pin them in fixtures.

**Limits and edge cases.**

- Many or large attributes can exceed server header limits in the unwrapped format; the wrapped format has no such limit, which is one reason it is the default.
- Enforce a body size limit on the route consistent with the Pub/Sub 10 MB message limit.
- A missing required CloudEvents attribute (`id`, `source`, `type`, `specversion`) returns 400, matching how the pull path treats an invalid event.

## Ack and nack semantics

A 2xx response acks the message; any other status is a nack that Pub/Sub retries according to the subscription's retry policy. The response is sent only after the handler settles: under request-based billing the instance gets no CPU once the response is out, so fire-and-forget processing is not allowed.

| Situation                                | HTTP status                                                        | Effect                                                          |
| ---------------------------------------- | ------------------------------------------------------------------ | --------------------------------------------------------------- |
| Handler resolved                         | 204                                                                | ack                                                             |
| Duplicate found in the idempotency store | 204, handler not called                                            | ack                                                             |
| No handler registered for the event type | Same outcome as the pull path for an unhandled event (ack or nack) | Keep both modes identical                                       |
| Body or CloudEvent cannot be decoded     | 400                                                                | nack; ends in the dead-letter topic after max delivery attempts |
| Token verification failed (in-app check) | 401                                                                | nack                                                            |
| Handler threw or timed out               | 500                                                                | nack, retried with backoff                                      |
| Server draining after SIGTERM            | 503                                                                | nack, redelivered to another instance                           |

**Rules.**

- Pub/Sub push has no "permanent failure" status. Poison messages rely on a dead-letter policy on the subscription; document that every push subscription must have one.
- Idempotency: use the existing idempotency store port with the same key as the pull path (CloudEvent `id` plus `source`, or whatever the pull path uses today). Mark the key only after the handler succeeds, exactly as the pull path does.
- Handler timeout: a configurable `handlerTimeoutMs`, default below the subscription ack deadline. On timeout return 500; the idempotency store absorbs the possible duplicate if the handler finished late.
- Concurrency: Cloud Run's concurrency and max-instances settings bound parallel deliveries. Werken adds no queue or flow control of its own in push mode.
- Expose `deliveryAttempt` (when present) on the message context so handlers and logs can see retries.

**Drain on SIGTERM.** Cloud Run sends SIGTERM and allows about 10 seconds before SIGKILL. In push mode: stop accepting new deliveries (503), wait for in-flight handlers up to the existing drain timeout, then flush telemetry. Reuse the existing drain logic rather than a second implementation.

## Authentication

Cloud Run IAM is the primary gate: the service requires authentication and only a dedicated push service account holds Cloud Run Invoker. Werken adds an optional in-app check of the same token as defence in depth, on by default when an audience is configured.

**How the token arrives.** Pub/Sub signs a Google OIDC JWT for the push service account and sends it as `Authorization: Bearer <token>`. Tokens can be up to an hour old, so do not reject on a tight `iat` window.

**In-app verification** (behind a small verifier port so tests never call Google):

- Verify the signature against Google's public certificates (for example `google-auth-library` `OAuth2Client.verifyIdToken`), with certificate caching.
- `iss` is `https://accounts.google.com` or `accounts.google.com`.
- `aud` equals the configured audience (by default the Cloud Run service URL).
- `email` is in the configured allow-list of push service accounts and `email_verified` is true.
- On failure return 401 and log the reason without the token.

**Interaction with application auth.** Golden-path services register a global guard for user authentication (Entra ID JWTs). The push route must be excluded from that guard, or every delivery gets a 401. Provide a documented way to do this (a public-route decorator, or registering the route outside the guarded scope) and cover it with a test.

**Never log** the `Authorization` header, the token, or the full request headers.

## Configuration API

One option selects the delivery mode; the push route lives in the main NestJS HTTP application and dispatches into the transport's handler registry, so there is a single source of truth for handlers.

**Shape (adapt names to the existing code):**

- The transport strategy gets `delivery: 'pull' | 'push'`, default `'pull'` so existing users see no change. It can be set from an environment variable (suggested `WERKEN_DELIVERY`) so Terraform, not code, decides the mode per environment.
- In `push` mode the strategy opens no StreamingPull connection and exposes an internal `dispatch(message, context)` that runs the same pipeline as a pulled message.
- A `WerkenPushModule` (or equivalent) registers the controller in the HTTP app and resolves the strategy's dispatcher. If the current architecture makes sharing the registry awkward, propose the cleanest seam in the PR rather than duplicating handler discovery.
- A `both` mode is not required; see open questions.

| Option                             | Default                              | Purpose                                         |
| ---------------------------------- | ------------------------------------ | ----------------------------------------------- |
| `delivery`                         | `pull`                               | Delivery mode                                   |
| `push.path`                        | `/internal/pubsub/push`              | Route path; outside the `/v1` public API prefix |
| `push.auth.enabled`                | `true` when `audience` is set        | In-app OIDC verification                        |
| `push.auth.audience`               | none                                 | Expected `aud`                                  |
| `push.auth.allowedServiceAccounts` | none (required when auth is enabled) | Allowed `email` claims                          |
| `push.allowedSubscriptions`        | any                                  | Optional allow-list of subscription names       |
| `push.handlerTimeoutMs`            | 60000                                | Per-delivery handler timeout                    |
| `push.maxBodyBytes`                | 10 MB                                | Request body limit                              |

Routing stays by CloudEvent `type` through the existing patterns. Several subscriptions may target the same route; the subscription name is carried in the message context for logs and the allow-list.

Validate configuration at startup and fail fast on invalid combinations (for example auth enabled with no allowed service accounts).

## Observability

A pushed message produces the same consumer span, log line and metrics as a pulled one, with no extra spans beyond the HTTP server span the app already creates. Telemetry must not depend on CPU between requests.

**Tracing.**

- Extract the producer context from the CloudEvents `traceparent`/`tracestate` attributes (body attributes when wrapped, headers when unwrapped) exactly as the pull path does.
- One CONSUMER span per delivery with the pull path's attributes plus the messaging semantic conventions: `messaging.system=gcp_pubsub`, `messaging.operation.type=process`, subscription name, message id, delivery attempt.
- Link or parent it to the HTTP server span consistently; document the choice. Do not add middleware or controller spans of Werken's own.

**Logging.**

- One `info` line per delivery: message id, CloudEvent type, subscription, delivery attempt, outcome, duration.
- Failures at `warn` (decode, auth) or `error` (handler) with the error message only. No payloads, no headers, and no stack traces for expected failures such as decode or auth errors.

**Metrics.** Deliveries by outcome, duplicates skipped, handler duration histogram, decode and auth failures. Reuse existing metric names with a `delivery` attribute instead of new metric names.

**Request-based billing.** CPU is only allocated while a request is in flight, so batched span and log export can stall between deliveries and be lost at shutdown. Required: force-flush tracer, meter and logger providers in the SIGTERM path. Document the trade-off and the expected delay. A per-request flush option is not required in this change.

## Testing and acceptance criteria

The change is done when the same handler suite passes in both delivery modes and every item below is checked.

**Tests to add.**

- Unit: decoder fixtures for wrapped, unwrapped with metadata, unwrapped without metadata (rejected) and malformed bodies; status mapping; verifier with locally generated keys behind the verifier port.
- Integration: extend the in-memory harness with a push helper that sends real HTTP requests to the Nest app (supertest) in each format, so tests do not need GCP.
- Parity: run the existing handler test suite once per delivery mode and assert identical handler calls, idempotency behaviour and spans.
- Guard exclusion: an app with a global auth guard still accepts push deliveries on the push route and still protects other routes.
- Drain: SIGTERM during an in-flight delivery completes it, returns 503 to new ones and flushes telemetry.

**Acceptance criteria.**

- [ ] `delivery: 'pull'` behaves exactly as before; existing tests pass unchanged.
- [ ] A handler written for pull receives an identical message and context in push mode.
- [ ] Wrapped and unwrapped-with-metadata requests decode correctly; unwrapped without metadata returns 400.
- [ ] Status codes follow the ack and nack table.
- [ ] Duplicates return 204 without calling the handler.
- [ ] Invalid, wrong-audience or disallowed-account tokens return 401 when in-app auth is on.
- [ ] No log line contains the token, the `Authorization` header or full request headers.
- [ ] Telemetry is flushed on SIGTERM.
- [ ] Startup fails fast on invalid push configuration.
- [ ] README documents push mode, the Cloud Run settings (request-based billing, min instances 0, Invoker for the push service account only, concurrency and max instances) and when to choose pull instead.
- [ ] An infrastructure example shows a push subscription with OIDC auth, a dead-letter policy and retry policy (Terraform, plus the equivalent `gcloud pubsub subscriptions create` flags `--push-endpoint`, `--push-auth-service-account`, and optionally `--push-no-wrapper --push-no-wrapper-write-metadata`).
- [ ] Changelog entry and a minor version bump (new feature, no breaking change).

## Open questions

These need a maintainer decision; the implementer should take the stated default and flag it in the PR.

1. **Default push format.** Default: wrapped (message id always present, no header size limits). Alternative: recommend unwrapped with metadata because it is CloudEvents HTTP binary mode on the wire.
2. **Publisher attribute names.** Does Werken publish CloudEvents attributes with the `ce-` prefix? If not, the unwrapped format needs a mapping step or stays unsupported.
3. **IAP-protected services.** Push requests carry a Google OIDC token, not an IAP session. Confirm how they pass IAP on Cloud Run, or recommend a separate event-receiver service per product. Default: document the separate service.
4. **Internal ingress.** Confirm that same-project Pub/Sub push reaches a Cloud Run service with internal ingress, and document the result.
5. **Unhandled event types.** Keep whatever the pull path does today; confirm it is the right behaviour for push too.
6. **A `both` mode.** Default: not built. Revisit if a service needs to migrate from pull to push without a window of double delivery handling.
7. **Eventarc.** Out of scope. Eventarc's Pub/Sub trigger wraps the message in its own CloudEvent; support it later only if a team asks.
