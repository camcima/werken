# Pub/Sub push delivery: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a `push` delivery mode to `WerkenPubSubTransport`. Pub/Sub then delivers messages as authenticated HTTP requests to a route in the service's Nest HTTP app. Handlers, idempotency, tracing and drain behave the same as with pull, and switching between `pull` and `push` needs only one option or environment variable.

**Architecture:** The pipeline already returns an `Outcome` and never calls `ack()` itself, so no ack refactor is needed. The pipeline gains `handleDetailed(message, subscription?)`, which says _why_ a message was nacked, and push maps that to an HTTP status. The push ingress is a plain Node `(req, res, next)` handler that the transport builds. `useWerkenPush(app, transport)` mounts it with `app.use(path, …)`. The transport still runs as a Nest (hybrid) microservice, so `@EventPattern` discovery is untouched and the transport remains the only handler registry. Mounting with `app.use` before `app.listen()` puts the route ahead of Nest's body parsers and outside guards, interceptors and the global prefix. This deliberately replaces the spec's `WerkenPushModule`; see Deviations.

**Tech Stack:** TypeScript (ESM + CJS builds, NodeNext), NestJS 11, pnpm workspaces, Vitest, oxlint/oxfmt, knip, lefthook, OpenTelemetry API (optional peer), `google-auth-library` (new optional peer, used only for in-app token verification), `@nestjs/platform-express` (new devDependency, tests only).

**Spec:** `docs/superpowers/specs/2026-12-13-pubsub-push-delivery-design.md`

**Branch:** create `feat/pubsub-push-delivery` off `main` (`0a6b62f`) via superpowers:using-git-worktrees before Task 1.

## Global Constraints

- **`delivery: 'pull'` behaves exactly as before, and existing tests pass unmodified.** The only exceptions allowed are additive span attributes (Task 5) and a `skipIf` on a harness test that cannot apply to push, with the reason in a comment (Task 8).
- **Mode resolution:** an explicit `delivery` option wins, then `process.env.WERKEN_DELIVERY`, then `'pull'`. Any other value throws `werken: delivery must be one of pull, push, got "<v>"` when the transport is constructed.
- **Spec defaults, copied exactly:** `push.path` = `/internal/pubsub/push`, `push.handlerTimeoutMs` = `60000`, and `push.auth.enabled` = `true` when `audience` is set. `push.allowedSubscriptions` defaults to any. The exception is `push.maxBodyBytes`, which defaults to `14 * 1024 * 1024`; see Deviations.
- **Status codes:** 204 ack (including duplicate, dead-lettered, and unhandled under the default `'ack'` policy); 400 for an undecodable request, an invalid envelope or an undecodable body; 401 for auth; 403 for a subscription not on the allow-list; 404 when push is disabled or the path does not match; 405 for anything other than POST; 413 for an oversized body; 500 for handler failure, timeout or an unavailable dependency; 503 while starting or draining.
- **Never log** the `Authorization` header, the token, any `google-auth-library` error text (it embeds the JWT: `oauth2client.js:692,732`), full request headers or payloads. Rejection logs carry fixed reason codes only.
- **New dependencies, and only these:** `google-auth-library` as an _optional_ peer (`^11.0.0`) of `@werken/nestjs-google-pubsub`, loaded through `optionalRequire` (`src/optional-require.cjs`). Add it to root devDependencies (`^11.3.4`, already in the lockfile) and to knip's `ignoreDependencies`. Add `@nestjs/platform-express` (`^11.2.12`) to root devDependencies. **No supertest**: tests use Node's built-in `fetch` against a real listening server.
- **Express only.** The handler uses only `node:http` request/response primitives, but `useWerkenPush` and the tests target `@nestjs/platform-express`. Fastify users mount `transport.pushRequestHandler()` themselves; this is documented and not tested.
- **Public surface:** `src/index.ts` adds only `useWerkenPush` and the types `DeliveryMode`, `PushFormat`, `PushOptions`, `PushAuthOptions`, `PushTokenVerifier`, `PushTokenClaims`, `PushRequestHandler`. Everything else new goes through `src/internal.ts`. New public members on `WerkenPubSubTransport`: `delivery`, `pushPath` and `pushRequestHandler()`.
- **Neutrality:** `pnpm run lint:neutrality` bans employer and domain nouns in `packages/*/src`. Don't name any company in source; "Cloud Run" and "Entra ID" are fine.
- **Comment style:** match the existing source. Comments explain _why_ and _what failure is avoided_, at the density of `transport.ts`. Read `transport.ts:472-525` before writing comments.
- **Coverage floors** (`vitest.config.ts`): statements 97, branches 95, functions 94, lines 98. New code must keep the unit run above them.
- **Changelog and version:** do not hand-edit `CHANGELOG.md` or any `version`. `pnpm run release` generates both from Conventional Commit squash titles. The PR title is `feat(nestjs-google-pubsub): push delivery mode`, which a 0.x release turns into a minor bump.
- **Verification commands** (from `package.json`): `pnpm run build` (checks `src`), `pnpm run typecheck` (checks tests), `pnpm run lint`, `pnpm run format:check`, `pnpm run lint:dead-code`, `pnpm test`. `typecheck` and `build` cover different files, so run both. Before trusting a test result, run `git status` and delete any stray compiled `.js` next to `.ts` under `packages/*/src`.
- **Commits:** Conventional Commits, scope `nestjs-google-pubsub` (or `cloudevents`/`docs`), checked by commitlint. Put a blank line before the trailers.

## Deviations from the spec (copy into the PR description)

1. **No `WerkenPushModule`.** A Nest controller cannot work here for two reasons. First, its path is fixed at class definition, but `push.path` lives in the transport options. Second, Nest's global JSON parser runs before any controller with a 100 kB limit, which rejects real push bodies. Instead, `useWerkenPush(app, transport)` calls `app.use(path, handler)` before `app.listen()`, which also takes the route outside the guarded scope. The spec lists that as an acceptable alternative to a public-route decorator.
2. **Detection order.** The spec checks the wrapped format first. The plan checks for a `ce-specversion` header first, then the wrapped JSON shape. Otherwise an unwrapped CloudEvent whose JSON payload happens to contain a `message.data` field would be misread as wrapped. Pub/Sub never sends `ce-*` headers with a wrapped request.
3. **`maxBodyBytes` defaults to 14 MiB, not 10 MB.** A 10 MB message base64-encodes to about 13.4 MB in the wrapped format, so a 10 MB limit would reject legitimate messages.
4. **The `delivery` metric attribute is added only in push mode.** Adding `delivery="pull"` would change every existing pull series and break `tests/telemetry.test.ts:276`, which both conflict with acceptance criterion 1. Pull series have no `delivery` attribute.
5. **Telemetry flush covers the tracer and meter providers only.** Werken logs through Nest's `Logger`, not the OpenTelemetry logs API, and `@opentelemetry/api-logs` is not a dependency. The flush also happens only in push mode, so pull is unchanged; flushing in pull is a possible follow-up.
6. **The per-delivery `info` log line is push-only.** Pull logs nothing per successful message today, and adding a line there would change pull behaviour.
7. **Changelog and version** are produced by release-it at release time, not in this PR.
8. **No supertest.** The tests use native `fetch` against a listening app, which needs no new dependency.
9. **Hybrid shutdown order is a known limitation.** `NestApplication.close()` runs `onModuleDestroy` hooks, then closes the HTTP server, then closes microservices (`@nestjs/core/nest-application.js:49-57`, `nest-application-context.js:119-124`). So in a hybrid app, user providers are destroyed before the transport drains. The HTTP server close does wait for in-flight push responses, which `handlerTimeoutMs` bounds. This is documented in the README and raised for maintainers; fixing it needs a Nest-level hook and is out of scope.
10. **An invalid CloudEvent follows `validation.onInvalidEnvelope`, as in pull.** The spec table says 400. With the default policy and a `deadLetterTopic` configured, the message is copied to the dead-letter topic and answered with 204. It gets 400 only when the policy nacks, or when no dead-letter topic exists. The spec asks for parity with pull, and pull dead-letters these messages.
11. **Open-question defaults:** (1) wrapped is the recommended format. (2) Werken already publishes `ce-`-prefixed attributes (`packages/cloudevents/src/to-attributes.ts:266-279`), so unwrapped with metadata needs no mapping. (3) The README documents a separate event-receiver service for IAP-protected products. (4) Internal ingress is documented as _unverified by this change_. (5) An unhandled type follows `onUnhandledPattern` (default `'ack'`, so 204). (6) There is no `both` mode. (7) Eventarc is out of scope.

## Review Focus

1. **Token leaking through library errors.** A malformed or wrongly signed token makes `google-auth-library` throw an error whose message contains the full JWT. Expected: 401, and no log line contains the token. Tested in Task 4 and Task 6.
2. **Large wrapped bodies.** A message close to the 10 MB Pub/Sub limit arrives as more than 13 MB of JSON. Expected: accepted under the default limit, 413 above `maxBodyBytes`, and no oversized body buffered past the limit. Tested in Task 6.
3. **Handler timeout followed by late completion.** The 500 has already been sent when the handler finishes. Expected: no second write to the response (no `ERR_HTTP_HEADERS_SENT`), the idempotency marker is still recorded, and the redelivery is acked as a duplicate. Tested in Task 6 and Task 7.
4. **Client disconnect mid-handler.** Pub/Sub abandons a push request at its ack deadline. Expected: no unhandled error, the handler runs to completion, and the marker is recorded. Tested in Task 6.
5. **`useWerkenPush` called after `app.init()`/`listen()`.** Nest's JSON parser has already consumed the stream, so waiting for `end` would hang. Expected: an immediate 500 and one `error` log naming the fix. Tested in Task 7.

---

## File Structure

| File                                                                                                     | Change          | Responsibility                                                                                                           |
| -------------------------------------------------------------------------------------------------------- | --------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `packages/nestjs-google-pubsub/src/pipeline.ts`                                                          | Modify          | `handleDetailed()`, `PipelineResult`, `PipelineFailure`, per-message subscription override.                              |
| `packages/nestjs-google-pubsub/src/options.ts`                                                           | Modify          | `DeliveryMode`, `PushOptions`, `resolveDelivery`, `resolvePushOptions`, push validation in `assertValidOptions`.         |
| `packages/nestjs-google-pubsub/src/push/decode.ts`                                                       | Create          | Push HTTP request to `PushDelivery`; `PushFormatError`. Pure, with no Nest or SDK imports.                               |
| `packages/nestjs-google-pubsub/src/push/auth.ts`                                                         | Create          | `PushTokenVerifier` port, claim checks, `PushAuthError`.                                                                 |
| `packages/nestjs-google-pubsub/src/push/google-verifier.ts`                                              | Create          | Default verifier on `google-auth-library` with injectable certificates.                                                  |
| `packages/nestjs-google-pubsub/src/push/handler.ts`                                                      | Create          | Node HTTP handler: checks, body limit, status mapping, timeout, per-delivery logging.                                    |
| `packages/nestjs-google-pubsub/src/push/mount.ts`                                                        | Create          | `useWerkenPush(app, transport)`.                                                                                         |
| `packages/nestjs-google-pubsub/src/telemetry.ts`                                                         | Modify          | Push `delivery` attribute, semantic-convention span attributes, HTTP span link, `recordPushRejected`, `flush`.           |
| `packages/nestjs-google-pubsub/src/transport.ts`                                                         | Modify          | Mode-aware startup, `pushRequestHandler()`, private `dispatchPush`, push drain and flush, `isHealthy`/`unwrap` per mode. |
| `packages/nestjs-google-pubsub/src/testing/harness.ts`                                                   | Modify          | `delivery` and `pushFormat` options, real HTTP emission, `pushUrl`, `status` on records.                                 |
| `packages/nestjs-google-pubsub/src/index.ts`, `src/internal.ts`                                          | Modify          | Exports as listed in Global Constraints.                                                                                 |
| `packages/nestjs-google-pubsub/package.json`, root `package.json`, `knip.ts`, `.github/workflows/ci.yml` | Modify          | Dependencies, `test:parity` script, Nest canary step.                                                                    |
| `packages/nestjs-google-pubsub/tests/push-*.test.ts`                                                     | Create          | One test file per new unit, plus the transport, guard, drain and parity suites.                                          |
| `README.md`, `examples/push-infrastructure/`                                                             | Modify / Create | Push documentation; Terraform and `gcloud` example.                                                                      |

---

### Task 1: Pipeline reports why it nacked, and accepts a per-message subscription

**Files:**

- Modify: `packages/nestjs-google-pubsub/src/pipeline.ts`
- Modify: `packages/nestjs-google-pubsub/src/internal.ts` (export the two new types)
- Test: `packages/nestjs-google-pubsub/tests/pipeline-detailed.test.ts` (create)

**Interfaces:**

- Consumes: nothing.
- Produces (in `pipeline.ts`):

  ```ts
  export type PipelineFailure =
    | 'invalid-envelope' | 'undecodable' | 'schema-unavailable'
    | 'idempotency-unavailable' | 'handler-failed' | 'dead-letter-unavailable' | 'unhandled';
  export interface PipelineResult { readonly outcome: Outcome; readonly failure?: PipelineFailure }
  // on MessagePipeline:
  handleDetailed(message: IncomingMessage, subscription?: string): Promise<PipelineResult>;
  handle(message: IncomingMessage): Promise<Outcome>; // unchanged signature: (await handleDetailed(message)).outcome
  ```

  `failure` is present if and only if `outcome === 'nack'`. When `subscription` is given, it replaces `options.subscription` everywhere the pipeline uses it: `buildContext`, telemetry `recordReceived` and `withMessageSpan`, and `DeadLetterRequest.subscription`.

- [ ] **Step 1: Write the failing tests** in `tests/pipeline-detailed.test.ts`. Build `MessagePipeline` directly, as `tests/pipeline.test.ts` does. One test per mapping:
  - envelope missing `ce-id` with `onInvalidEnvelope: 'nack'` → `{ outcome: 'nack', failure: 'invalid-envelope' }`
  - the same envelope, default policy, no dead-letter publisher → `failure: 'invalid-envelope'`
  - body `'{not json'` with `onDecodeFailure: 'nack'` → `'undecodable'`
  - codec whose `decode` rejects with `new WriterSchemaUnavailableError(...)` → `'schema-unavailable'`
  - idempotency store whose `has` rejects → `'idempotency-unavailable'`
  - handler throws `new Error('x')` → `'handler-failed'`
  - handler throws `TerminalEventError` with no publisher → `'handler-failed'`
  - dead-letter publisher whose `publish` rejects, with an invalid envelope → `'dead-letter-unavailable'`
  - unmatched type with `onUnhandledPattern: 'nack'` → `'unhandled'`
  - success → `{ outcome: 'ack' }` with `failure` undefined; dead-lettered → `{ outcome: 'dead-letter' }`
  - `handleDetailed(msg, 'push-sub')` → the handler's `ctx.subscription === 'push-sub'`, and the dead-letter publisher receives `subscription: 'push-sub'`
  - `handle(msg)` still resolves to a bare `Outcome` string (`expect(await p.handle(m)).toBe('ack')`)

- [ ] **Step 2: Run the tests and confirm they fail.** Run `pnpm exec vitest run packages/nestjs-google-pubsub/tests/pipeline-detailed.test.ts`. Expected: FAIL with `handleDetailed is not a function`.

- [ ] **Step 3: Implement.** Thread a `subscription: string` parameter from `handleDetailed` through `run`, `dispatch` and `reject`, replacing each `this.options.subscription` read. `reject()` returns `PipelineResult`: policy `nack` or no publisher gives the failure derived from the stage (`envelope` → `invalid-envelope`; `decode` → `schema-unavailable` when the error is a `WriterSchemaUnavailableError`, otherwise `undecodable`, so pass the failure in explicitly from `dispatch`; `handler` → `handler-failed`; `unhandled` → `unhandled`). A failed publish gives `dead-letter-unavailable`. The `inProcess` coalescing map holds `Promise<PipelineResult>`. Telemetry still receives `result.outcome` (or `'skipped_duplicate'`), so metric values don't change.

- [ ] **Step 4: Run the new tests and the whole existing pipeline suite.** Run `pnpm exec vitest run packages/nestjs-google-pubsub/tests/pipeline*.test.ts packages/nestjs-google-pubsub/tests/transport.test.ts`. Expected: everything passes, with no existing test edited.

- [ ] **Step 5: Commit.** Message: `refactor(nestjs-google-pubsub): pipeline reports why it nacked`.

---

### Task 2: Delivery mode and push options

**Files:**

- Modify: `packages/nestjs-google-pubsub/src/options.ts`
- Test: `packages/nestjs-google-pubsub/tests/push-options.test.ts` (create)

**Interfaces:**

- Consumes: nothing. (`PushTokenVerifier` is declared in Task 4; import it with `import type` from `./push/auth.js`. Write Task 4's interface first if executing out of order.)
- Produces (in `options.ts`):

  ```ts
  export type DeliveryMode = 'pull' | 'push';
  export interface PushAuthOptions {
    enabled?: boolean; audience?: string; allowedServiceAccounts?: readonly string[];
    /** Test seam and escape hatch; default is the Google OIDC verifier. */
    verifier?: PushTokenVerifier;
  }
  export interface PushOptions {
    path?: string; auth?: PushAuthOptions; allowedSubscriptions?: readonly string[];
    handlerTimeoutMs?: number; maxBodyBytes?: number;
  }
  // added to WerkenTransportOptions:
  delivery?: DeliveryMode; push?: PushOptions;

  export interface ResolvedPushOptions {
    readonly path: string; readonly handlerTimeoutMs: number; readonly maxBodyBytes: number;
    readonly allowedSubscriptions?: readonly string[];
    readonly auth?: { readonly audience: string; readonly allowedServiceAccounts: readonly string[]; readonly verifier?: PushTokenVerifier };
  }
  export function resolveDelivery(options: WerkenTransportOptions, env: NodeJS.ProcessEnv): DeliveryMode;
  export function resolvePushOptions(options: WerkenTransportOptions): ResolvedPushOptions; // auth undefined when disabled
  export const DEFAULT_PUSH_PATH = '/internal/pubsub/push';
  ```

  `assertValidOptions` validates `push.*` **only when the resolved mode is `push`**. That keeps pull validation byte-identical, so `assertValidOptions` takes the mode as a second argument: `assertValidOptions(options, delivery = 'pull')`.

- [ ] **Step 1: Write the failing tests.**
  - `resolveDelivery({ delivery: 'push' } as never, { WERKEN_DELIVERY: 'pull' })` → `'push'` (the option wins)
  - `resolveDelivery({} as never, { WERKEN_DELIVERY: 'push' })` → `'push'`; with an empty env → `'pull'`
  - `WERKEN_DELIVERY: ''` → `'pull'` (an empty env var counts as unset, the same rule as `deadLetterTopic` in `options.ts:278-282`)
  - `WERKEN_DELIVERY: 'both'` → throws `werken: delivery must be one of pull, push, got "both"`
  - `resolvePushOptions({})` → `{ path: '/internal/pubsub/push', handlerTimeoutMs: 60000, maxBodyBytes: 14680064, auth: undefined }`
  - `push.auth.audience` set and `enabled` unset → `auth` is defined; `enabled: false` with an audience → `auth` undefined
  - The `assertValidOptions(o, 'push')` failures, each naming its path:
    - `push.auth.enabled` is true but `push.auth.audience` is missing
    - `push.auth.allowedServiceAccounts` must be a non-empty list when auth is enabled
    - `push.handlerTimeoutMs` and `push.maxBodyBytes` must be a positive integer
    - `push.path` must start with "/"
    - `push.allowedSubscriptions` must be a non-empty list
  - `assertValidOptions({ ...valid, push: { handlerTimeoutMs: -1 } })` with the default mode does **not** throw (pull ignores `push`)

- [ ] **Step 2: Run the tests and confirm they fail.** Run `pnpm exec vitest run packages/nestjs-google-pubsub/tests/push-options.test.ts`. Expected: FAIL, the imports are not exported.

- [ ] **Step 3: Implement** in `options.ts`. Reuse `positiveInteger` and `nonBlankString`. `DEFAULT_PUSH_MAX_BODY_BYTES = 14 * 1024 * 1024`, with a comment giving the base64 reason. Export the new types from `src/index.ts`, and export `resolveDelivery` and `resolvePushOptions` from `src/internal.ts`.

- [ ] **Step 4: Run the tests and confirm they pass.** Run the same command, plus `tests/transport.test.ts` and `tests/lifecycle.test.ts`. Expected: PASS.

- [ ] **Step 5: Commit.** Message: `feat(nestjs-google-pubsub): delivery mode and push options`.

---

### Task 3: Push request decoder

**Files:**

- Create: `packages/nestjs-google-pubsub/src/push/decode.ts`
- Test: `packages/nestjs-google-pubsub/tests/push-decode.test.ts`, with fixtures inline at the top of the file

**Interfaces:**

- Consumes: `SCHEMA_ATTRIBUTES` from `src/schema/attributes.ts`.
- Produces:

  ```ts
  export type PushFormat = 'wrapped' | 'unwrapped';
  export interface PushHttpRequest { readonly headers: import('node:http').IncomingHttpHeaders; readonly body: Buffer }
  export interface PushDelivery {
    readonly format: PushFormat;
    readonly attributes: Readonly<Record<string, string>>;
    readonly data: Buffer;
    readonly messageId: string;
    readonly publishTime: Date;
    /** As sent by Pub/Sub: `projects/{p}/subscriptions/{s}`. */
    readonly subscription?: string;
    readonly deliveryAttempt?: number;
    readonly orderingKey?: string;
  }
  export type PushFormatErrorCode =
    | 'unrecognised-format' | 'malformed-json' | 'invalid-base64' | 'invalid-attributes' | 'missing-metadata';
  export class PushFormatError extends Error { readonly code: PushFormatErrorCode } // name 'PushFormatError'
  export function decodePushRequest(request: PushHttpRequest): PushDelivery;
  export function shortSubscriptionName(subscription: string): string; // last path segment
  export const PUSH_METADATA_HEADERS: {
    readonly messageId: 'x-goog-pubsub-message-id'; readonly publishTime: 'x-goog-pubsub-publish-time';
    readonly subscription: 'x-goog-pubsub-subscription-name'; readonly deliveryAttempt: 'x-goog-pubsub-delivery-attempt';
    readonly orderingKey: 'x-goog-pubsub-ordering-key';
  };
  ```

  `PushFormat` is exported publicly from `index.ts`; everything else goes through `internal.ts`.

- [ ] **Step 1: Pin the metadata header names.** Open https://cloud.google.com/pubsub/docs/payload-unwrapping (it now redirects to `docs.cloud.google.com`). Confirm the five `x-goog-pubsub-*` names above, the publish-time format, and whether the subscription header holds a full path or a short name. Also confirm the wrapped body's field names: `message.messageId`/`message_id`, `message.publishTime`/`publish_time`, `message.orderingKey`, `subscription`, and `deliveryAttempt`. If anything differs, use the documented value in `PUSH_METADATA_HEADERS` and record the difference in the PR description. These names could not be fetched while writing this plan.

- [ ] **Step 2: Write the failing tests.** Build each fixture from `toPubSubAttributes(...)`, so the attribute names are the ones Werken actually publishes.
  - **Wrapped:** body `{ message: { data: b64('{"a":1}'), attributes: attrs, messageId: 'm1', publishTime: '2026-12-13T10:00:00.123Z', orderingKey: 'k' }, subscription: 'projects/p/subscriptions/s', deliveryAttempt: 3 }` with `content-type: application/json` → `format: 'wrapped'`; `data` equals `'{"a":1}'`; `attributes` deep-equal `attrs`; `messageId: 'm1'`; `publishTime` equal to that Date; `subscription: 'projects/p/subscriptions/s'`; `deliveryAttempt: 3`; `orderingKey: 'k'`
  - wrapped using the snake_case `message_id` / `publish_time` only → same result
  - wrapped with `content-type: application/json; charset=utf-8` → accepted
  - wrapped with `attributes` but no `data` → `data.length === 0`
  - wrapped with `data: 'not base64!!'` → `PushFormatError` with code `'invalid-base64'`; `data` length not a multiple of 4 → the same
  - wrapped with an attribute value `5` (a number) → `'invalid-attributes'`
  - wrapped without `messageId` → `'missing-metadata'`; with `publishTime: 'yesterday'` → `'missing-metadata'`
  - body `'{'` with a JSON content type → `'malformed-json'`
  - **Unwrapped with metadata:** body is raw bytes, headers carry each `ce-*` attribute and `googclient_schemaname`, plus the five `x-goog-pubsub-*` headers, and also `authorization`, `user-agent`, `traceparent` and `x-cloud-trace-context` → `format: 'unwrapped'`. `attributes` contains exactly the `ce-*` and `googclient_*` headers; none of `authorization`, `traceparent` or `user-agent` leak into it
  - unwrapped: a `ce-specversion` header with a JSON body shaped like a wrapped one → still `'unwrapped'` (Deviation 2)
  - unwrapped: `ce-subject` sent as the raw UTF-8 bytes of `Zürich` (Node exposes them as a latin1 string; build it with `Buffer.from('Zürich').toString('latin1')`) → `attributes['ce-subject'] === 'Zürich'`
  - unwrapped: `x-goog-pubsub-delivery-attempt: 'abc'` → `deliveryAttempt` undefined (not NaN)
  - **Unwrapped without metadata** (raw body, no `ce-specversion`, no wrapped shape) → `'unrecognised-format'`
  - `shortSubscriptionName('projects/p/subscriptions/s') === 's'`; `shortSubscriptionName('s') === 's'`

- [ ] **Step 3: Run the tests and confirm they fail.** Run `pnpm exec vitest run packages/nestjs-google-pubsub/tests/push-decode.test.ts`. Expected: FAIL, the module does not exist.

- [ ] **Step 4: Implement `decodePushRequest`** in `src/push/decode.ts`. The detection order is: a `ce-specversion` header → unwrapped; otherwise a JSON content type plus `message.data` or `message.attributes` → wrapped; otherwise throw `unrecognised-format`. Strict base64 is `/^[A-Za-z0-9+/]*={0,2}$/` with `length % 4 === 0`, because `Buffer.from(s, 'base64')` silently drops invalid characters. Unwrapped header values are re-decoded with `Buffer.from(v, 'latin1').toString('utf8')`. Build `attributes` as a plain object holding only the `ce-` and `googclient_` names. The error messages are fixed strings and never echo body content. Export everything as listed in Interfaces.

- [ ] **Step 5: Run the tests and confirm they pass.** Run the same command. Expected: PASS.

- [ ] **Step 6: Commit.** Message: `feat(nestjs-google-pubsub): decode wrapped and unwrapped push requests`.

---

### Task 4: Push authentication

**Files:**

- Create: `packages/nestjs-google-pubsub/src/push/auth.ts`, `packages/nestjs-google-pubsub/src/push/google-verifier.ts`
- Modify: `packages/nestjs-google-pubsub/package.json` (optional peer), root `package.json` (devDependency), `knip.ts` (`ignoreDependencies`, with a comment mirroring the `@opentelemetry/api` one), `pnpm-lock.yaml` (via `pnpm install`)
- Test: `packages/nestjs-google-pubsub/tests/push-auth.test.ts`, `packages/nestjs-google-pubsub/tests/push-google-verifier.test.ts`

**Interfaces:**

- Consumes: `optionalRequire` from `src/optional-require.cjs`.
- Produces:

  ```ts
  // auth.ts — PushTokenVerifier and PushTokenClaims are public (index.ts)
  export interface PushTokenClaims {
    readonly iss?: string; readonly aud?: string | readonly string[];
    readonly email?: string; readonly email_verified?: boolean;
  }
  export interface PushTokenVerifier {
    /** Verifies the signature and expiry; rejects on any failure. Claims are checked by Werken afterwards. */
    verify(token: string, audience: string): Promise<PushTokenClaims>;
  }
  export type PushAuthFailure =
    | 'missing-token' | 'invalid-token' | 'wrong-issuer' | 'wrong-audience' | 'email-not-allowed' | 'email-unverified';
  export class PushAuthError extends Error { readonly reason: PushAuthFailure } // message is `push token rejected: ${reason}`
  export const GOOGLE_ISSUERS: readonly string[]; // ['https://accounts.google.com', 'accounts.google.com']
  export function authenticatePush(
    authorization: string | undefined,
    config: { audience: string; allowedServiceAccounts: readonly string[]; verifier: PushTokenVerifier },
  ): Promise<void>;
  // google-verifier.ts
  export function createGoogleOidcVerifier(options?: {
    getCerts?: () => Promise<Record<string, string>>; // kid -> PEM
  }): PushTokenVerifier; // throws at call time if google-auth-library is not installed
  ```

- [ ] **Step 1: Write the failing tests for `authenticatePush`** in `push-auth.test.ts`, using a fake verifier.
  - `undefined`, `''` and `'Basic abc'` → `PushAuthError` with reason `'missing-token'`
  - `'bearer TOKEN'` (lowercase scheme) → the verifier is called with `'TOKEN'`
  - verifier rejects with `new Error('Invalid token signature: TOKEN')` → reason `'invalid-token'`, and `String(error)` does not contain `'TOKEN'`
  - `iss: 'https://evil.example'` → `'wrong-issuer'`
  - `aud: 'https://other'` → `'wrong-audience'`; `aud: ['https://other', AUD]` → passes
  - `email` not in the list → `'email-not-allowed'`; `email_verified: false` or missing → `'email-unverified'`
  - all claims valid → resolves

- [ ] **Step 2: Write the failing tests for the Google verifier** in `push-google-verifier.test.ts`. Use `generateKeyPairSync('rsa', { modulusLength: 2048 })` and a local `signJwt(header, payload, privateKey)` helper (base64url, `createSign('RSA-SHA256')`). Pass `getCerts: async () => ({ kid1: publicKeyPem })`.
  - a valid token (`kid: 'kid1'`, `iss`, `aud`, `email`, `email_verified: true`, `exp` = now + 3600, `iat` = now − 3000) → resolves with the payload claims. A 50-minute-old `iat` is accepted, per the spec's one-hour rule
  - a token signed by a different key → rejects
  - an expired token (`exp` = now − 600) → rejects
  - the wrong audience → rejects
  - `'a.b'` (malformed) → rejects
  - for each rejection, the test does not depend on the message text, because Task 6 never logs it

- [ ] **Step 3: Run the tests and confirm they fail.** Run `pnpm exec vitest run packages/nestjs-google-pubsub/tests/push-auth.test.ts packages/nestjs-google-pubsub/tests/push-google-verifier.test.ts`. Expected: FAIL.

- [ ] **Step 4: Add the dependency.** In `packages/nestjs-google-pubsub/package.json`, add `"google-auth-library": "^11.0.0"` under `peerDependencies` and `{ "optional": true }` under `peerDependenciesMeta`. Add `"google-auth-library": "^11.3.4"` to the root `devDependencies`. Run `pnpm install`. Expected: the lockfile resolves to `11.3.4` and pnpm downloads nothing new.

- [ ] **Step 5: Implement both files.** `authenticatePush` catches _any_ verifier error and throws `PushAuthError('invalid-token')` without the cause, so nothing downstream can log the library text. `createGoogleOidcVerifier` loads the library with `optionalRequire('google-auth-library')`, and if it is absent throws `werken: push.auth needs the optional peer dependency google-auth-library — install it, or set push.auth.verifier`. It builds one `new OAuth2Client()` and calls `verifySignedJwtWithCertsAsync(token, certs, audience, GOOGLE_ISSUERS)`, then returns `ticket.getPayload()`. The default `getCerts` is `(await client.getFederatedSignonCertsAsync()).certs`; the library caches these per `Cache-Control`. Export `authenticatePush`, `PushAuthError` and `createGoogleOidcVerifier` from `internal.ts`.

- [ ] **Step 6: Run the tests and confirm they pass.** Run the same command, then `pnpm run lint:dead-code`. Expected: PASS, and knip is clean.

- [ ] **Step 7: Commit.** Message: `feat(nestjs-google-pubsub): verify push OIDC tokens in-app`.

---

### Task 5: Telemetry for push

**Files:**

- Modify: `packages/nestjs-google-pubsub/src/telemetry.ts`, `packages/nestjs-google-pubsub/src/pipeline.ts` (pass `deliveryAttempt` into `withMessageSpan`)
- Test: `packages/nestjs-google-pubsub/tests/push-telemetry.test.ts` (create; `tests/telemetry.test.ts` stays unmodified)

**Interfaces:**

- Consumes: `DeliveryMode` (Task 2).
- Produces:

  ```ts
  // TelemetryOptions gains:
  delivery?: DeliveryMode; // default 'pull'
  // MessageSpanInput gains:
  readonly deliveryAttempt?: number;
  // Telemetry gains:
  recordPushRejected(status: number, reason: string): void; // counter 'werken.push.rejected'
  flush(timeoutMs: number): Promise<void>;                   // never rejects
  ```

- [ ] **Step 1: Write the failing tests** with `InMemorySpanExporter` and an injected `MeterProvider`, following the setup in `tests/telemetry.test.ts`.
  - `delivery: 'push'`: `received`, `outcome`, `handler.duration`, `decode.failures`, `inflight` and `lateness` data points carry `delivery: 'push'`
  - `delivery: 'pull'` (and unset): those data points have **no** `delivery` key (Deviation 4)
  - the span has `messaging.operation.type: 'process'`, `messaging.destination.subscription.name: <subscription>` and `messaging.gcp_pubsub.message.delivery_attempt: 3` (when given), and keeps the existing `messaging.operation` and `messaging.destination.name`
  - push: `werken.delivery: 'push'` is on the span; pull: absent
  - **Parent and link rule:** with an active parent span P and an envelope with no `traceparent`, the span's parent is P and there are no links. With an active P _and_ an envelope `traceparent` T, the parent is T and `links[0].context.spanId === P.spanId`. With no active span and T, the parent is T and there are no links
  - `recordPushRejected(401, 'invalid-token')` → `werken.push.rejected` with `{ status: 401, reason: 'invalid-token', delivery: 'push' }`
  - `flush(1000)` calls `forceFlush` on the meter provider and on the tracer provider's delegate (`ProxyTracerProvider#getDelegate()`). It resolves when `forceFlush` rejects, and resolves within about 1000 ms when `forceFlush` never settles
  - a disabled facade (`enabled: false`): `flush` resolves and `recordPushRejected` is a no-op

- [ ] **Step 2: Run the tests and confirm they fail.** Run `pnpm exec vitest run packages/nestjs-google-pubsub/tests/push-telemetry.test.ts`. Expected: FAIL.

- [ ] **Step 3: Implement.** Use a `labels(extra)` helper that adds `delivery` only when `delivery === 'push'`. For the link, read `api.trace.getSpanContext(api.context.active())` _before_ `propagation.extract`, and add `links` only when the envelope has a `traceparent` and the active context is valid (`api.trace.isSpanContextValid`). Add a code comment stating the parent/link rule; the README repeats it in Task 9. `flush` duck-types `forceFlush` on each provider, uses `Promise.allSettled` raced against `timeoutMs`, and clears its timer. Pass `deliveryAttempt: message.deliveryAttempt || 1` from `pipeline.ts` `run()`.

- [ ] **Step 4: Run the tests and confirm they pass,** together with the unmodified existing suites. Run `pnpm exec vitest run packages/nestjs-google-pubsub/tests/push-telemetry.test.ts packages/nestjs-google-pubsub/tests/telemetry.test.ts packages/nestjs-google-pubsub/tests/pipeline-telemetry.test.ts`. Expected: PASS.

- [ ] **Step 5: Commit.** Message: `feat(nestjs-google-pubsub): push telemetry attributes, link and flush`.

---

### Task 6: Push HTTP request handler

**Files:**

- Create: `packages/nestjs-google-pubsub/src/push/handler.ts`
- Test: `packages/nestjs-google-pubsub/tests/push-handler.test.ts`. Mount the handler on a bare `http.createServer` listening on port 0 and send requests with `fetch`; no Nest is involved.

**Interfaces:**

- Consumes: `decodePushRequest`, `shortSubscriptionName`, `PushDelivery` (Task 3); `authenticatePush`, `PushAuthError` (Task 4); `PipelineResult` (Task 1); `Telemetry['recordPushRejected']` (Task 5); `escapeControlCharacters` (`src/logging.ts`).
- Produces:

  ```ts
  export type PushRequestHandler = (
    req: import('node:http').IncomingMessage,
    res: import('node:http').ServerResponse,
    next?: (error?: unknown) => void,
  ) => void; // public type (index.ts)
  export type PushIngressState = 'disabled' | 'starting' | 'ready' | 'draining';
  export interface PushHandlerDeps {
    readonly path: string;
    readonly state: () => PushIngressState;
    readonly maxBodyBytes: number;
    readonly handlerTimeoutMs: number;
    readonly allowedSubscriptions?: readonly string[];
    /** Present only when in-app auth is enabled. Rejects with PushAuthError. */
    readonly authenticate?: (authorization: string | undefined) => Promise<void>;
    readonly fallbackSubscription: string;
    /** `abandon` answers 503 if no response has been sent yet; the transport's drain calls it. */
    readonly dispatch: (
      delivery: PushDelivery,
      subscription: string,
      abandon: () => void,
    ) => Promise<PipelineResult>;
    readonly recordRejected: (status: number, reason: string) => void;
    readonly logger: { log(m: string): void; warn(m: string): void; error(m: string): void };
  }
  export function createPushRequestHandler(deps: PushHandlerDeps): PushRequestHandler;
  export function statusForResult(result: PipelineResult): 204 | 400 | 500;
  ```

- [ ] **Step 1: Write the failing tests.** Use a `deps()` factory with a `vi.fn` dispatch returning `{ outcome: 'ack' }` and a recording logger. Unless a test says otherwise, requests are POSTed to `deps.path` with a valid wrapped body from Task 3's fixture builder.
  - `statusForResult`: `ack` and `dead-letter` → 204; `nack` with `invalid-envelope` or `undecodable` → 400; every other failure → 500
  - **Request checks, in order:**
    - a pathname other than `path` → `next()` is called if provided, otherwise 404. A query string on `path` is still a match. Use `originalUrl ?? url` so an Express mount works
    - GET → 405 with an `allow: POST` header
    - `state: 'disabled'` → `next()` (or 404); `'starting'` and `'draining'` → 503
    - with `authenticate` set: a rejection with `PushAuthError('invalid-token')` → 401, `recordRejected(401, 'invalid-token')`, and dispatch not called
    - auth runs **before** the body is read: an unauthenticated request with `content-length` > `maxBodyBytes` gets 401, not 413
    - `content-length` > `maxBodyBytes` → 413 without reading the body. A chunked body exceeding the limit → 413, and the server stops buffering at the limit (assert that a `data` listener counter never exceeds `maxBodyBytes + chunk size`)
    - a decode failure → 400 and `recordRejected(400, 'unrecognised-format')`, plus one `warn` naming the code and the configuration fix ("use the wrapped format or --push-no-wrapper-write-metadata")
    - `allowedSubscriptions: ['s']` with a wrapped body for `projects/p/subscriptions/other` → 403. An entry `'projects/p/subscriptions/s'` matches the full path; an entry `'s'` matches the short name
  - **Dispatch:**
    - called with `(delivery, 's', abandon)` for subscription `projects/p/subscriptions/s`. When a delivery carries no subscription, the subscription is `fallbackSubscription`
    - result `{ outcome: 'nack', failure: 'handler-failed' }` → 500
  - **Timeout (Review Focus 3):** `handlerTimeoutMs: 50` and a dispatch resolving after 200 ms → the response is 500 at about 50 ms, one `error` log contains `timed out after 50ms`, and nothing throws when dispatch later resolves (track with `process.on('uncaughtException')` and assert no calls)
  - **Drain abandon:** a dispatch that calls `abandon()` and then resolves `ack` → the response is 503, and the late result does not write
  - **Client disconnect (Review Focus 4):** abort the `fetch` with `AbortController` while dispatch is pending, then resolve dispatch → no throw and no unhandled rejection, and the dispatch promise still ran to completion
  - **Logging:** each dispatched delivery produces exactly one `log` line starting with `werken: push delivery` whose JSON suffix has `messageId`, `ceType`, `subscription`, `deliveryAttempt`, `status`, `outcome` and `durationMs`
  - **Review Focus 1:** across all the auth and decode rejection tests, no logged line contains the bearer token, `authorization`, or the body's base64 data. Use a token string such as `eyJSECRET.part.sig` and assert `!line.includes('eyJSECRET')`
  - **Review Focus 2:** with the default limit (14 MiB), a wrapped body of about 13.5 MB (a 10 MB payload, base64-encoded) → dispatch receives `data.length === 10_000_000`

- [ ] **Step 2: Run the tests and confirm they fail.** Run `pnpm exec vitest run packages/nestjs-google-pubsub/tests/push-handler.test.ts`. Expected: FAIL.

- [ ] **Step 3: Implement `createPushRequestHandler`.** Keep a per-request `responded` flag, and route every write through `respond(status)`, which no-ops once the flag is set or `res.writableEnded`. Read the body with a byte counter, `req.destroy()` past the limit, and answer 413 with `connection: close`. Run the timeout with `setTimeout` and `clearTimeout` in `finally`. Decide the status before writing the log line. `handler.ts` imports nothing from Nest.

- [ ] **Step 4: Run the tests and confirm they pass.** Run the same command. Expected: PASS, and no open handles are reported.

- [ ] **Step 5: Commit.** Message: `feat(nestjs-google-pubsub): push HTTP ingress handler`.

---

### Task 7: Push mode in the transport, `useWerkenPush`, drain and flush

**Files:**

- Modify: `packages/nestjs-google-pubsub/src/transport.ts`, `src/index.ts`, `src/internal.ts`
- Create: `packages/nestjs-google-pubsub/src/push/mount.ts`
- Modify: root `package.json` (add `@nestjs/platform-express` to devDependencies), `.github/workflows/ci.yml:343` (add `@nestjs/platform-express@latest` to the canary's `pnpm add`)
- Test: `packages/nestjs-google-pubsub/tests/push-transport.test.ts`, which uses real Nest hybrid apps built with `Test.createTestingModule(...).compile()`, then `createNestApplication()`, then `connectMicroservice({ strategy })`

**Interfaces:**

- Consumes: everything in Tasks 1–6.
- Produces:

  ```ts
  // on WerkenPubSubTransport (public):
  readonly delivery: DeliveryMode;          // resolved in the constructor via resolveDelivery(options, process.env)
  readonly pushPath: string;                // resolvePushOptions(options).path
  pushRequestHandler(): PushRequestHandler; // memoised; state 'disabled' in pull mode
  // private:
  private dispatchPush(delivery: PushDelivery, subscription: string, abandon: () => void): Promise<PipelineResult>;
  // mount.ts (public):
  export function useWerkenPush(app: { use(path: string, handler: PushRequestHandler): unknown }, transport: WerkenPubSubTransport): void;
  ```

  Push-mode behaviour:
  - `start()` shares validation, the handler check, router construction, client creation and pipeline construction with pull. It skips `client.subscription()` and the scoped-existence check, builds the verifier when auth is enabled (a custom `push.auth.verifier`, otherwise `createGoogleOidcVerifier()`, which throws here if the library is missing), and then sets the ingress state to `'ready'`.
  - `createTelemetry` receives `delivery`.
  - `dispatchPush` builds an `IncomingMessage` from `PushDelivery` with `id = messageId`, `orderingKey ?? ''`, `ack` a no-op and `nack = abandon`. It puts the message in `inFlight`, wraps the call in `addInFlight(±1)`, and calls `pipeline.handleDetailed(message, subscription)`. `subscription` is already the short name.
  - `drain()` reuses steps 1–4 unchanged. Step 3's `message.nack()` is what answers leftover push requests with 503. In push mode only, it adds `await this.telemetry.flush(Math.min(5_000, timeoutMs))` after step 3 and before step 4. The flush is unconditional in push, because spans buffered between requests would otherwise be lost.
  - `isHealthy()` in push mode returns `state === 'ready'`. `unwrap()` in push mode throws `werken: push delivery has no subscription to unwrap`.
  - Pull mode is unchanged and reports state `'disabled'`.

- [ ] **Step 1: Write the failing tests.** Use a `bootPush(options, { guard? })` helper that compiles a module containing a `@EventPattern(TYPE)` controller with a recording store, then:

  ```ts
  const app = moduleRef.createNestApplication({ logger: false });
  const transport = new WerkenPubSubTransport({
    projectId: 'p',
    subscription: 's',
    delivery: 'push',
    createClient: () => fakeClient,
    ...options,
  });
  app.connectMicroservice({ strategy: transport });
  useWerkenPush(app, transport);
  await app.startAllMicroservices();
  await app.listen(0, '127.0.0.1');
  ```

  - **End-to-end wrapped:** a POST of a wrapped body → 204. The handler receives the payload, `ctx.subscription === 's'`, `ctx.deliveryAttempt === 3` and `ctx.messageId === 'm1'`
  - **End-to-end unwrapped** with metadata headers → 204, and the context matches the wrapped case
  - **No StreamingPull:** `fakeClient.subscription` is never called in push mode
  - **Pull mode, same bootstrap:** `delivery: 'pull'` with `useWerkenPush` mounted → a POST to the push path returns 404 (Nest's not-found handler) and `fakeClient.subscription` _is_ called. The same `main.ts` works in both modes
  - **Env var:** `WERKEN_DELIVERY=push` with no `delivery` option → `transport.delivery === 'push'`. Restore the env in `afterEach`
  - **Duplicate:** posting the same `ce-id` and `ce-source` twice with an `InMemoryIdempotencyStore` → both 204, and the handler runs once
  - **Unhandled type** → 204, the same as pull's default `'ack'`
  - **Timeout then redelivery (Review Focus 3):** `handlerTimeoutMs: 50` with a handler that awaits 150 ms → 500. Wait 200 ms, POST the same event again → 204, and the handler call count is 1
  - **Global guard exclusion:** register `{ provide: APP_GUARD, useClass: DenyAllGuard }`, where `canActivate` returns false, plus an HTTP `@Get('/v1/things')` controller. The push POST → 204, and `GET /v1/things` → 403
  - **Global prefix:** `app.setGlobalPrefix('v1')` before `listen` → the push route still answers at `/internal/pubsub/push`
  - **Late mount (Review Focus 5):** call `useWerkenPush` after `await app.init()` → a push POST answers 500 within 1 s (not a hang), and one `error` is logged containing `useWerkenPush must be called before app.init()/listen()`. Detect this in the handler when `req.readableEnded` is true or `(req as { body?: unknown }).body !== undefined` before reading
  - **Drain (spec acceptance):** start a delivery whose handler awaits a deferred promise. Call `transport.close()` without awaiting it. A second POST meanwhile → 503. Resolve the deferred → the first request gets 204, `close()` resolves, and the `forceFlush` spy on a `BasicTracerProvider` registered with `trace.setGlobalTracerProvider` in the test was called once. The transport does not take an injected meter provider, so only the tracer flush is asserted here; Task 5 covers the meter flush
  - **Drain timeout:** `shutdownDrainTimeoutMs: 50` with a handler that never settles → that request gets 503 at about 50 ms, and `close()` resolves
  - **Auth wiring:** `push.auth: { audience: AUD, allowedServiceAccounts: [SA], verifier: fakeVerifier }` → a request without a token gets 401; a valid token gets 204
  - **Auth without the library:** `vi.mock` the optional require so it returns undefined, enable auth without a `verifier` → `listen` rejects with the `google-auth-library` message
  - **Startup fails fast:** `push.auth.enabled: true` without an audience → `startAllMicroservices()` rejects naming `push.auth.audience`
  - `isHealthy()` is true after listen and false after `close()`; `unwrap()` throws the push message

- [ ] **Step 2: Add the devDependency and confirm the tests fail.** Run `pnpm add -D -w @nestjs/platform-express@^11.2.12`, then `pnpm exec vitest run packages/nestjs-google-pubsub/tests/push-transport.test.ts`. Expected: FAIL, because `useWerkenPush` is not exported.

- [ ] **Step 3: Implement** the transport changes and `mount.ts` as described in Interfaces. Export `useWerkenPush` from `index.ts`. In the CI canary step, add `@nestjs/platform-express@latest` next to the other `@latest` Nest packages so the hybrid tests run against the same major.

- [ ] **Step 4: Run the full unit run and confirm it passes.** Run `pnpm test`. Expected: PASS, including every pre-existing transport, lifecycle and harness test, unmodified.

- [ ] **Step 5: Commit.** Message: `feat(nestjs-google-pubsub): push delivery mode in the transport`.

---

### Task 8: Harness push support and the parity suite

**Files:**

- Modify: `packages/nestjs-google-pubsub/src/testing/harness.ts`, `src/testing/index.ts` (type exports)
- Modify: root `package.json` scripts
- Test: `packages/nestjs-google-pubsub/tests/push-parity.test.ts` (create), plus `packages/nestjs-google-pubsub/tests/harness.test.ts` and `examples/*/tests/shipment-events.consumer.test.ts`, re-run in push mode

**Interfaces:**

- Consumes: `useWerkenPush`, `DeliveryMode`, `PushFormat` (Tasks 2, 3, 7).
- Produces:

  ```ts
  // WerkenTestHarnessOptions gains:
  readonly delivery?: DeliveryMode;   // default: process.env.WERKEN_HARNESS_DELIVERY, then 'pull'
  readonly pushFormat?: PushFormat;   // default 'wrapped'
  // EmitOptions gains:
  readonly pushFormat?: PushFormat;
  // HarnessRecord gains:
  readonly status?: number;           // HTTP status, push only
  // WerkenTestHarness gains:
  readonly pushUrl?: string;          // push only
  ```

  The harness always passes `delivery` explicitly to the transport, so a stray `WERKEN_DELIVERY` in the developer's shell cannot flip a pull test. In push mode it uses `moduleRef.createNestApplication({ logger: false })`, `connectMicroservice`, `useWerkenPush`, `startAllMicroservices()` and then `listen(0, '127.0.0.1')`. `emit` and `emitRaw` POST to `pushUrl`, with subscription `projects/werken-harness/subscriptions/werken-harness-subscription` (whose short name equals the pull subscription) and the `id` as the message id. A 2xx status goes to `acked`, anything else to `nacked`. `drain()` calls `transport.close()` and `close()` calls `app.close()`. The `stopped` guard covers both modes.

- [ ] **Step 1: Write `tests/push-parity.test.ts`.** Use `describe.each([['pull', undefined], ['push', 'wrapped'], ['push', 'unwrapped']])` over the module from `tests/harness.test.ts` (copy it; do not import from a test file). For every scenario, record handler calls, `acked`/`nacked`/`deadLettered` ids, and finished spans from an `InMemorySpanExporter` registered globally in `beforeAll`. Store each mode's record in a module-level map. Scenarios:
  - success
  - the handler throws
  - `TerminalEventError` → dead-lettered with stage `handler`
  - the same id twice → handler once, both acked
  - an unhandled type
  - `emitRaw` without `ce-id` → dead-lettered with stage `envelope`
  - a payload with `subject`, `deliveryAttempt: 3`, `orderingKey: 'k'` and `extensions: { tenant: 't1' }`

  A final `test('modes are indistinguishable to handlers')` asserts that the pull record deep-equals each push record. The comparison covers each `CloudEventContext` with `raw` removed. For span parity it compares `{ name, kind, attributes }` with `werken.delivery` removed. It also compares ack/nack/dead-letter ids and handler call counts.

- [ ] **Step 2: Add the scripts.** Set `"test": "vitest run && pnpm run test:parity"` and `"test:parity": "WERKEN_HARNESS_DELIVERY=push vitest run packages/nestjs-google-pubsub/tests/harness.test.ts examples/minimal-consumer/tests/shipment-events.consumer.test.ts examples/advanced-consumer/tests/shipment-events.consumer.test.ts"`. CI already runs `pnpm test`, so it picks the scripts up.

- [ ] **Step 3: Run the tests and confirm they fail.** Run `pnpm exec vitest run packages/nestjs-google-pubsub/tests/push-parity.test.ts && pnpm run test:parity`. Expected: FAIL, because the harness ignores `delivery`.

- [ ] **Step 4: Implement the harness changes** described in Interfaces. Build the wrapped and unwrapped request bodies in a local `toPushRequest(attributes, body, extra, format)` helper. It must produce exactly the shapes the Task 3 fixtures pin, so reuse `PUSH_METADATA_HEADERS`.

- [ ] **Step 5: Run the suite in both modes.** Run `pnpm test`. Expected: PASS in both runs. If a harness test is inherently pull-only (for example, one asserting on `ctx.raw` being the SDK-shaped message), gate _only that test_ with `test.skipIf(process.env.WERKEN_HARNESS_DELIVERY === 'push')` and a one-line reason, and list it in the PR description.

- [ ] **Step 6: Commit.** Message: `test(nestjs-google-pubsub): run the handler suite in both delivery modes`.

---

### Task 9: README, infrastructure example, final verification

**Files:**

- Modify: `README.md`, adding a `## Push delivery` section after `## Message pipeline` (README line 212) and a line in `## Testing` about `delivery` and `WERKEN_HARNESS_DELIVERY`
- Modify: `packages/nestjs-google-pubsub/README.md`, adding a one-paragraph pointer to the root section
- Create: `examples/push-infrastructure/main.tf`, `examples/push-infrastructure/README.md`

**Interfaces:**

- Consumes: the public API from Tasks 2–8.
- Produces: documentation only.

- [ ] **Step 1: Write `## Push delivery`.** It needs these subsections:
  - **When to choose push and when pull:** push for low or bursty volume and scale-to-zero; pull for sustained throughput, flow control, exactly-once, or handlers longer than the ack deadline
  - **Bootstrap:** the hybrid `main.ts` from Task 7 Step 1, with `app.enableShutdownHooks()`, `useWerkenPush` _before_ `listen`, and `WERKEN_DELIVERY` as the switch
  - **Formats:** the spec's format table; wrapped is recommended. Unwrapped mode carries only `ce-*` and `googclient_*` attributes, so a dead-lettered copy loses any other attribute
  - **Status codes:** the table from Global Constraints
  - **Authentication:** Cloud Run IAM first; the `push.auth` options; the fact that the route sits outside Nest guards, interceptors and the global prefix
  - **Cloud Run settings:** request-based billing, min instances 0, Invoker only for the push service account, concurrency and max instances as the only flow control, and `handlerTimeoutMs` below the subscription ack deadline
  - **Every push subscription needs a dead-letter policy:** push has no permanent-failure status
  - **Telemetry:** the parent/link rule; the `delivery` attribute exists only on push series; the flush on SIGTERM and the trade-off that spans between deliveries are exported only at shutdown or by the exporter's schedule while CPU is allocated
  - **Shutdown in a hybrid app:** Deviation 9, written for users
  - **IAP and internal ingress:** recommend a separate event-receiver service for IAP-protected products; internal ingress is not verified by this change

- [ ] **Step 2: Write `examples/push-infrastructure/main.tf`.** Include `google_service_account` push-invoker, `google_cloud_run_v2_service_iam_member` (`roles/run.invoker` for that account only), the topic, the dead-letter topic, and `google_pubsub_subscription` with `push_config { push_endpoint, oidc_token { service_account_email, audience } }`, `ack_deadline_seconds = 120`, `dead_letter_policy { max_delivery_attempts = 10 }`, `retry_policy { minimum_backoff = "10s", maximum_backoff = "600s" }`, and a commented-out `no_wrapper { write_metadata = true }`. Grant the Pub/Sub service agent `roles/pubsub.publisher` on the dead-letter topic and `roles/pubsub.subscriber` on the subscription. The README shows the equivalent `gcloud pubsub subscriptions create` with `--push-endpoint`, `--push-auth-service-account`, `--push-auth-token-audience`, `--dead-letter-topic`, `--max-delivery-attempts`, `--min-retry-delay` and `--max-retry-delay`, and optionally `--push-no-wrapper --push-no-wrapper-write-metadata`.

- [ ] **Step 3: Run the full verification.** Run `git status` (no stray `.js` under `packages/*/src`), then `pnpm run build && pnpm run typecheck && pnpm run lint && pnpm run format:check && pnpm run lint:dead-code && pnpm test && pnpm run test:coverage`. Expected: every command exits 0, and coverage is at or above 97/95/94/98.

- [ ] **Step 4: Commit.** Message: `docs: push delivery, Cloud Run settings and infrastructure example`.

- [ ] **Step 5: Write the PR description** from `.github/PULL_REQUEST_TEMPLATE.md`. Include the full **Deviations from the spec** list above, any harness test gated in Task 8 Step 5, and any header-name correction from Task 3 Step 1.
