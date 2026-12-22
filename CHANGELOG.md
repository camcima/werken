# Changelog

## [0.10.0](https://github.com/camcima/werken/compare/v0.9.1...v0.10.0) (2026-12-22)

Two things: werken can now receive Pub/Sub push requests over HTTP, and failures that used to be
silent are now visible. Several defaults and startup checks changed with the second one, so read this
section before upgrading.

**Upgrade for this one if a handler can hang.** Concurrent deliveries of one event share a single
attempt, so a handler that never settled captured every redelivery of that event until the process
restarted. An attempt now has a deadline, after which the message is nacked and its redelivery runs
afresh.

**Check before you upgrade**

- **Pull handlers have a deadline.** `handlerTimeoutMs` defaults to `ackDeadline.maxExtensionMs`, 10
  minutes unless you set it. Past it the message is nacked and `ctx.signal` is aborted. A handler that
  ignores the signal keeps running and can overlap its redelivery.
- **The shutdown drain is shorter.** `shutdownDrainTimeoutMs` defaults to 8 seconds instead of 30, to
  finish inside the 10 seconds Cloud Run allows. If your platform allows longer, set it explicitly.
- **Control characters in `ce-id`, `ce-source` or `ce-type` make an event invalid.** Consumers apply
  `validation.onInvalidEnvelope` to it, and `publish()` refuses to send it.
- **More configuration is refused at startup:** a blank `projectId` or `subscription`, and a
  `shutdownDrainTimeoutMs` too large for a timer, which used to fire at once and nack everything.
- **`publish()` checks Pub/Sub's attribute limits before sending,** and refuses `data` that has no JSON
  form, such as `undefined`.
- **Expect new log lines.** Every dead-letter is logged as a warning. Messages dropped by an `ack` policy
  are logged at most once per stage per minute.

**Do this when you upgrade**

- Register `WerkenExceptionFilter` on the microservice. Without it, Nest replaces a handler's error with
  `Internal server error` before werken can log it.
- Handle the transport's new `disconnect` event by exiting. It means the pull stream ended for good, for
  example because the subscription was deleted. Until now the worker stayed up and received nothing.

The [quick start](https://github.com/camcima/werken#quick-start) shows both.

**Also**

- [Push delivery](https://github.com/camcima/werken#push-delivery) is opt-in, through `delivery: 'push'`
  or `WERKEN_DELIVERY=push`. Verifying push tokens in-app needs the new optional peer
  `google-auth-library` 11.
- `verifySubscription: true` fails startup when the subscription does not exist.
- Outcomes gain the value `coalesced`, for a delivery that shared a running attempt. A nacked message's
  span carries `werken.failure` and an error status.
- The publisher carries `tracestate` along with `traceparent`.

### Features

* bound handler time and make failures visible ([#39](https://github.com/camcima/werken/issues/39)) ([2600a60](https://github.com/camcima/werken/commit/2600a606cc51ec4eb02ec5dfb41aec96070e6570))
* **nestjs-google-pubsub:** push delivery mode ([#32](https://github.com/camcima/werken/issues/32)) ([c1c1cf9](https://github.com/camcima/werken/commit/c1c1cf94d3b46bfa56bca019570236e8703b341a))

## [0.9.1](https://github.com/camcima/werken/compare/v0.9.0...v0.9.1) (2026-12-04)

No changes for consumers: the published code is identical to 0.9.0. Both fixes below are to this
repository's release process, and nothing needs checking before upgrading.

### Bug Fixes

* **release:** refuse release:publish when the version is already tagged ([b283775](https://github.com/camcima/werken/commit/b283775a11dbb4871592fd2acbb3956c644331b5))
* **release:** run the npm publish outside release-it so it gets a terminal ([fd7cd4c](https://github.com/camcima/werken/commit/fd7cd4cc3f929c8e26584d94e8b680f65cc828ac))

## [0.9.0](https://github.com/camcima/werken/compare/v0.8.0...v0.9.0) (2026-12-04)

One change, and it is to a peer dependency: werken now requires `@google-cloud/pubsub` 6. Nothing in
werken's own API changes.

**Check before you upgrade**

- **Upgrade `@google-cloud/pubsub` to 6.x alongside werken.** The peer range moves from `^5.0.0` to
  `^6.0.0`. pubsub 6's only breaking change is a minimum of Node 22, which werken already required,
  so a consumer already on Node 22 or later needs no other change. Every SDK behaviour werken relies
  on — graceful drain, flow control, ack deadlines, schema lookups, ordered publishing — was
  re-checked against 6.4.1 and is unchanged.

**Also**

- pubsub 6 brings `@opentelemetry/core` 2.x, which fixes CVE-2026-54285 (unbounded `baggage`
  extraction) in your dependency tree. werken never extracts baggage, but other code in your process
  might.
- werken is now tested on Node 22, 24 and 26.
- The NestJS peer range is unchanged at `^11.0.0`. NestJS 11.2.5 and later fix two
  `@nestjs/microservices` advisories (GHSA-m8vh-jmq9-5rjg, GHSA-96h4-vgxj-gvm2); staying on a current
  11.x is recommended.

### Features

* **pubsub:** require @google-cloud/pubsub 6 and move NestJS to 11.2.12 ([f300424](https://github.com/camcima/werken/commit/f3004247579ee19d159cbb0a9d193660fba6ded0))

## [0.8.0](https://github.com/camcima/werken/compare/v0.7.1...v0.8.0) (2026-12-04)

A minor rather than a patch, although every commit below is a `fix:`. Several of them refuse
configuration that used to start, or dead-letter messages that used to be nacked or acked, so the
number is the signal to read this section before upgrading.

**Upgrade for this one if you dead-letter from a schema-attached topic.** Pub/Sub rejects a publish
carrying an attribute key that begins with `goog`, and every message from a schema-attached topic
arrives with Pub/Sub's own `googclient_schema*` attributes. The dead-letter publish forwarded them
verbatim, so in production it failed for those messages and the poison message redelivered
forever. The emulator accepts such keys, so this never showed in testing.

**Check before you upgrade**

- **More configuration is refused at startup.** A transport with no `@EventPattern` handler — which
  used to ack and discard every message while reporting healthy — now fails to start, as do a blank
  `deadLetterTopic` (for example `PUBSUB_DEAD_LETTER_TOPIC=` declared but empty) and, when
  `idempotency` is configured, a missing or blank `idempotency.consumer`.
- **Dead-lettered copies no longer carry `goog`-prefixed attributes.** The schema the original was
  delivered with comes through as `werken-dl-schema-name`, `werken-dl-schema-revision` and
  `werken-dl-schema-encoding` instead. Redrive tooling that read `googclient_schema*` from the
  dead-letter topic must read these.
- **Schema attributes are validated, not trusted.** The name must look like
  `projects/<project>/schemas/<id>`, the revision like a plain id, and the encoding must be exactly
  `JSON` or `BINARY` (lower-case `json` used to be accepted). A malformed set now fails as a decode
  failure and takes `validation.onDecodeFailure` (default dead-letter) instead of nacking forever.
- **A writer schema the Schema Service reports as NOT_FOUND dead-letters.** It used to count as
  "unavailable" and take `onSchemaUnavailable` (default nack). A missing revision cannot become
  readable on redelivery; outages, timeouts and permission errors still nack.
- **An Avro BINARY body with trailing bytes after the record dead-letters** instead of being acked.
- **Stricter input checks throw.** `toPubSubAttributes` (and `harness.emit(..., { id: "" })`) throw
  `EnvelopeValidationError` for an empty id, source or type; a custom `encode` returning a padded or
  newline-terminated `datacontenttype` throws; and a `topicResolver` returning anything but a
  non-blank string gets werken's "no topic resolved" error instead of reaching the SDK.
- **The lateness histogram skips implausible `ce-time` values.** Negative lateness (producer clock
  skew) and lateness beyond 31 days are counted on a new `werken.event.lateness.skipped{route,
  reason}` counter instead of being recorded.

**Also**

- `InMemoryIdempotencyStore` sweeps expired markers automatically as it grows, so a long-lived
  process no longer keeps every marker it ever wrote; a new opt-in `maxEntries` caps the live set.
  A live marker is never evicted unless you set it.
- The JSON part of every pipeline log line now escapes C1 controls and U+2028/U+2029, closing the
  remaining log-forging gap; schema names and revisions in log lines are escaped too.
- A throwing `close` or `error` listener no longer breaks `close()` or the worker, and a message
  that was already acked is never nacked afterwards.
- Skipped duplicates now log at debug, which never reached the logger before.
- The test harness accepts `idempotency: { store: undefined }` without dropping to the no-op store,
  and closes its module when startup fails.
- `ctx.time` is documented as producer-asserted; `ctx.publishTime` is the broker's.

### Bug Fixes

* **cloudevents:** refuse to serialise an empty id, source or type ([638cda3](https://github.com/camcima/werken/commit/638cda31bd3d33ceadfa6b88e3b871ec598c09da))
* **example:** dead-letter shipment events stamped ahead of their publish time ([f0cd765](https://github.com/camcima/werken/commit/f0cd765908a59edb17a203588ef0d810febfa81d))
* **example:** escape C1 controls and line separators in the dispatch log line ([00afc69](https://github.com/camcima/werken/commit/00afc693f5cdb811383370bbb175866475e5bb9d))
* **example:** give the pg pool an error listener so an idle-client failure is survived ([7f1e2e7](https://github.com/camcima/werken/commit/7f1e2e7d457b191ef7c7ce6e3226c190c75319fa))
* **example:** require GCP_PROJECT_ID in the publisher instead of asserting it ([514ea64](https://github.com/camcima/werken/commit/514ea6462e0674c3cec46a927d80499fb33ca49e))
* **example:** require provisioning targets and verify the schema and topic settings ([937958d](https://github.com/camcima/werken/commit/937958d30eb16b6f10f517abd5ed7939fcbe63cb))
* **example:** use a Map for publisher topics and dead-letter unmatched types ([747c299](https://github.com/camcima/werken/commit/747c299a31664bb9b38d7d6c81ec620b33e74b1d))
* **pubsub:** dead-letter a writer schema the Schema Service reports as not found ([513ac27](https://github.com/camcima/werken/commit/513ac27bdfa0622dfd3e476182fb97a47ebf5547))
* **pubsub:** escape control characters in the log line's JSON suffix ([9b7b0c6](https://github.com/camcima/werken/commit/9b7b0c624d5ec1854cb567aa184d9159531a9b91))
* **pubsub:** harden settle-once, listeners, the harness and the in-memory store ([a89e2c6](https://github.com/camcima/werken/commit/a89e2c64a23c18c005c76c62500ac4d712c6c78c))
* **pubsub:** keep implausible ce-time out of the lateness histogram ([8c24ae7](https://github.com/camcima/werken/commit/8c24ae798e09a66a7933d51db73c5777087e31a4))
* **pubsub:** key the schema cache by a structured revision, escape it in logs ([39753af](https://github.com/camcima/werken/commit/39753af393aea495ffeb4882cf5a553496190bde))
* **pubsub:** make the in-memory store's LRU bound opt-in ([3db5cc0](https://github.com/camcima/werken/commit/3db5cc03f4c721564f6ba744850676e0f7af3c4c))
* **pubsub:** refuse handler-less transports and blank config at startup ([48ddb5e](https://github.com/camcima/werken/commit/48ddb5e99a30a5fd3c3a72602c4cea3c42a8997f))
* **pubsub:** reject a topic resolver result that is not a non-blank string ([eec9644](https://github.com/camcima/werken/commit/eec964403cef0308e936837ffca91f8d4096485c))
* **pubsub:** reject padded media types and document idempotency key trust ([0cd58c1](https://github.com/camcima/werken/commit/0cd58c116f813cb2825ae810fd2eb55a2b2586da))
* **pubsub:** reject trailing bytes after an Avro record ([6a4cf49](https://github.com/camcima/werken/commit/6a4cf49df0919fe975bb9b0d12d0bca12d6fe5f8))
* **pubsub:** stop forwarding goog-prefixed attributes in dead-letter publishes ([d4f95e5](https://github.com/camcima/werken/commit/d4f95e5276d8c708d114af55bdbcf7cdb99d1b90))
* **pubsub:** sweep expired in-memory idempotency markers automatically ([f6a0495](https://github.com/camcima/werken/commit/f6a0495c70fa5df167eee9d810a540e31affc10c))
* **pubsub:** validate schema attributes instead of trusting them ([011ebf9](https://github.com/camcima/werken/commit/011ebf9b6ffa36db84a86cc2f302575c54c070a5))

## [0.7.1](https://github.com/camcima/werken/compare/v0.7.0...v0.7.1) (2026-12-04)

### Bug Fixes

* **pubsub:** keep the acks of handlers that finish during a graceful drain ([a9b47bd](https://github.com/camcima/werken/commit/a9b47bdba18acb54d60b2dc13b71ceb5a0591c68))

## [0.7.0](https://github.com/camcima/werken/compare/v0.6.0...v0.7.0) (2026-12-03)

A minor rather than a patch, although every commit below is a `fix:`. Five of the fixes can stop a
consumer from starting or make existing code throw, so the number is the signal to read this section
before upgrading.

**Check before you upgrade**

- **Rejection policies are validated at startup.** An unknown value for `onUnhandledPattern` or any
  `validation.*` policy (`"acknowledge"`, `"ACK"`) used to be treated as `"dead-letter"`; it now
  fails startup, naming the option. So does a policy set explicitly to `"dead-letter"` with no
  `deadLetterTopic`, which could only ever nack. The defaults are unchanged and still nack without a
  topic.
- **`idempotency.ttlMs` must be a safe integer.** The SQL store binds it as `bigint`, so a fraction
  failed every record — and a failed record is acked anyway, which silently disabled
  de-duplication. A non-integer now fails at startup.
- **`listen()` after `close()` now fails.** A closed transport cannot be restarted. Before, it
  subscribed anyway and left a consumer no later `close()` could stop — reachable when a SIGTERM
  during a slow bootstrap drives `close()` before `app.listen()`.
- **On a BINARY topic with `schemaRegistry.strict: false`, an unfetchable writer schema now nacks.**
  Plain JSON cannot read Avro binary, so the fallback used to fail as an ordinary decode error and
  dead-letter every in-flight message during a Schema Service outage. It now takes
  `validation.onSchemaUnavailable` (default nack). JSON-encoded topics still fall back.
- **`ctx.extensions` has no prototype.** Extension names come from the producer, so one called
  `hasOwnProperty` or `toString` could shadow the method and throw in consumer code. Code that calls
  methods on `ctx.extensions`, or converts it to a string, now throws on every message: use
  `Object.hasOwn(ctx.extensions, name)` or `name in ctx.extensions`, or spread it into a plain
  object. Every extension is still kept.

**Also**

- `flowControl` fields given as `undefined` keep werken's defaults (50 messages, 20 MiB) instead of
  falling through to the SDK's 1000 messages and 100 MiB.
- A dead-letter publish stays within Pub/Sub's limits: attributes named after `Object.prototype`
  members no longer exceed the 100-attribute count, and the unserialisable-detail marker is capped
  at 1024 bytes. Either used to make the publish fail and the message nack forever.
- `@opentelemetry/api` is looked up once per process when it is not installed, instead of on every
  publish.
- Control characters in log text are escaped, so producer-controlled `ce-type` and `ce-id` values
  cannot forge log lines, and an invalid JSON body is no longer quoted in the rejection reason.
- The test harness accepts an `idempotency.executor`, and attributes each dead-letter to the message
  it came from.
- A `ce-time` of 29 February 0000 is accepted.
- `PublishOptions.topic` documents that destinations must come from a bounded set: each distinct
  name keeps an SDK Topic for the publisher's lifetime.

### Bug Fixes

* close the silent failure modes a security review found in the library ([0f90f0e](https://github.com/camcima/werken/commit/0f90f0e7e816bd005615a797510bdc77b525dc1b))
* **deps:** clear the osv-scanner advisories published since October ([8996bf4](https://github.com/camcima/werken/commit/8996bf406511d1b4f3780ab76ca6d5f011638d3e))
* **example:** validate payloads, require the dead-letter topic, route by kind ([f71a5bd](https://github.com/camcima/werken/commit/f71a5bd6e804b887f818737f0a3f227da75a9ac1))

## [0.6.0](https://github.com/camcima/werken/compare/v0.5.0...v0.6.0) (2026-09-27)

A minor rather than a major, as with 0.2.0: the one breaking change is to a type, and the others
tighten behaviour that was already wrong. Read this section before upgrading.

**Check before you upgrade**

- **Publishing an extension named after an envelope attribute now throws.** That covers
  `specversion`, `id`, `source`, `type`, `subject`, `time`, `datacontenttype`, `dataschema`,
  `traceparent`, `tracestate`, `ingestiontime` and the empty name. Before, a required one was
  silently overwritten, and an optional one was written as that attribute whenever the field was
  absent. `toPubSubAttributes` and the Nest publisher both throw `EnvelopeValidationError` with
  `invalid-attribute`.
- **`CloudEventEnvelope.specversion` is now typed as `"1.0"`.** Type-only. Code that builds an
  envelope from a `string` variable has to narrow it.
- **`datacontenttype` can change for messages from other producers.** A message without
  `ce-datacontenttype` but with a `content-type` or `Content-Type` attribute now reports that value
  instead of `application/json`. The CloudEvents Go SDK sends the latter. Decoding is unchanged; only
  the value handlers see on `ctx.datacontenttype` differs.

**Also**

- An invalid `Date` in `time` or `ingestiontime` now raises `EnvelopeValidationError` instead of a
  bare `RangeError`.
- A `ce-__proto__` attribute is preserved on `extensions` instead of being lost. A bare `ce-` is
  ignored.

### ⚠ BREAKING CHANGES

* **cloudevents:** CloudEventEnvelope.specversion is now the literal type "1.0".
  Code that builds an envelope from a string-typed variable needs to narrow it.

### Bug Fixes

* **cloudevents:** keep ce-__proto__ and drop a bare ce- attribute ([760f555](https://github.com/camcima/werken/commit/760f555a2ebfae4218942c328e8411eb45e2fa71))
* **cloudevents:** keep toPubSubAttributes inside its own error model ([ff7d973](https://github.com/camcima/werken/commit/ff7d973cc4f587797ad6d438c83eccaa207639fc))
* **cloudevents:** read the content type other Pub/Sub producers write ([7a7be4a](https://github.com/camcima/werken/commit/7a7be4a03fe6292bf2c5f735490fcd12c1502317))
* **cloudevents:** reject extensions named after envelope attributes ([c4a0fa0](https://github.com/camcima/werken/commit/c4a0fa06c92e911d29e08daa5019fa6c2a051230))
* **deps:** bump vitest, fast-uri and js-yaml past new advisories ([402edb2](https://github.com/camcima/werken/commit/402edb2037c17458055df7c7852442995349e2fe))

## [0.5.0](https://github.com/camcima/werken/compare/v0.4.1...v0.5.0) (2026-08-19)

A minor rather than a patch, although every commit below is a `fix:`. Three of them change
behaviour a running consumer can notice, and two add public API — so the number is the signal to
read this section before upgrading.

**Check before you upgrade**

- **A `@MessagePattern` handler now fails at startup.** Nest registers request/response and event
  handlers into the same map, and this transport has no reply path, so such a handler used to run
  with its return value silently discarded. It is now refused when the transport starts. If a
  consumer boots with one, it will not start until the decorator becomes `@EventPattern`.
- **An unfetchable writer schema now nacks instead of dead-lettering.** A Schema Service outage no
  longer converts every in-flight message into a manual redrive. If you were relying on the old
  outcome, set `validation.onSchemaUnavailable: "dead-letter"`. Only reachable with
  `schemaRegistry.strict` left on.
- **Publishing with an empty `type` or `source` now throws.** Previously it produced an envelope
  that every CloudEvents consumer rejects, so the failure surfaced downstream as dead-letters
  rather than at the publish that caused it.

**New**

- `validation.onSchemaUnavailable` (default `nack`), and `WriterSchemaUnavailableError` is now
  exported so the case can be told apart from a body that is genuinely unreadable.
- `werken-dl-dropped-attributes` on a dead-lettered message, when the original's own attributes had
  to be dropped to fit Pub/Sub's 100-attribute limit.
- `emitRaw` in the test harness takes the same delivery options as `emit`.

### Bug Fixes

* **cloudevents:** reject hour 24 in an RFC 3339 timestamp ([cf713c6](https://github.com/camcima/werken/commit/cf713c657be3c1a51ba8691912709b677763eba5))
* **deps:** raise the nanoid override to 3.3.18 for GHSA-2v37-7h3g-55p8 ([50fa7dd](https://github.com/camcima/werken/commit/50fa7dd9018a8fdf25d53df970f9d5eb671cf8ee))
* **pubsub:** bound dead-letter provenance to Pub/Sub's attribute limits ([f204f8e](https://github.com/camcima/werken/commit/f204f8e00c8056088dd7fdfd8ea805e3f47a70a4))
* **pubsub:** harden the transport's message and shutdown paths ([68d71df](https://github.com/camcima/werken/commit/68d71df78b0855eaa11db05949c1237e3952f68d))
* **pubsub:** nack rather than dead-letter an unfetchable writer schema ([c5d4087](https://github.com/camcima/werken/commit/c5d40872d5cd0c0ae43be08a18af759ccd2aea27))
* **pubsub:** refuse a @MessagePattern handler at startup ([fd187f9](https://github.com/camcima/werken/commit/fd187f92facd44c96387b766515af1cc2eafe31a))
* **pubsub:** validate the envelope fields a publish cannot default ([38425a1](https://github.com/camcima/werken/commit/38425a110de63468da7e15a48008e7379caed5b1))
* **testing:** let emitRaw take the same delivery options as emit ([0090215](https://github.com/camcima/werken/commit/0090215bc084bffd2acf3b39accd80f062b1194c))
* **testing:** resolve the ./testing subpath under node10 type resolution ([4b32c0c](https://github.com/camcima/werken/commit/4b32c0c0b6e6d4ddee5f6301301bca5207b0ba27)), references [#8](https://github.com/camcima/werken/issues/8)

### Performance Improvements

* **pubsub:** resolve the OpenTelemetry API and dead-letter topic once ([a34c1a2](https://github.com/camcima/werken/commit/a34c1a2c5a135ea5a0e83f96db912a82968c2950))

## [0.4.1](https://github.com/camcima/werken/compare/v0.4.0...v0.4.1) (2026-08-09)

### Bug Fixes

* **publisher:** hold back an ordering key in-batch after a pre-queue failure ([efaed79](https://github.com/camcima/werken/commit/efaed791a506d817f1d066ecf6f526ada98efd99))

## [0.4.0](https://github.com/camcima/werken/compare/v0.3.0...v0.4.0) (2026-08-07)

### Features

* **pubsub:** let callers supply ingestiontime ([71f83f5](https://github.com/camcima/werken/commit/71f83f5c2fdbaa4c62a5e8e6eb110a99220b086c))
* **pubsub:** let callers supply the CloudEvents id ([e92cc84](https://github.com/camcima/werken/commit/e92cc842a983527f40fad4e0e36117b077f9ee0c))

### Bug Fixes

* **deps:** override nanoid to 3.3.17 for GHSA-2v37-7h3g-55p8 ([5d0b90e](https://github.com/camcima/werken/commit/5d0b90eb12e6a3a5ee610d12612097e5844e87db))
* **pubsub:** resume only the ordering keys a publish actually reached ([6759d5f](https://github.com/camcima/werken/commit/6759d5fd1324a35a9c463d856484d7db6cb82802))
* **pubsub:** resume publishing on an ordering key after a failed publish ([ae4c5ea](https://github.com/camcima/werken/commit/ae4c5ea2f6cdd395dac44cad029dc5e001cc503c))

## [0.3.0](https://github.com/camcima/werken/compare/v0.2.0...v0.3.0) (2026-08-04)

### Features

* **example:** add a publisher example ([f4e1b9a](https://github.com/camcima/werken/commit/f4e1b9a4994ad33665d8fe5edd06a010afdd8d5b))
* **example:** add the advanced consumer's domain and routing ([f9ca337](https://github.com/camcima/werken/commit/f9ca337b7c62f9ebf78d0094f88fda1a5c6fa73c))
* **example:** add the advanced consumer's Postgres adapters ([c97d906](https://github.com/camcima/werken/commit/c97d906d0494b46d3d5c133b08279bf73ffaace3))
* **example:** wire the advanced consumer's transport and provisioning ([519de6a](https://github.com/camcima/werken/commit/519de6ae6b4a5314e2fbfedb52115a3fdf8586c0))

### Bug Fixes

* **example:** enable message ordering on the shipment subscription ([e9afee7](https://github.com/camcima/werken/commit/e9afee748542dca7cbf039924d19ab661fe3d987))
* **example:** fail loudly on every missing env var, and await the worker ([b36948b](https://github.com/camcima/werken/commit/b36948b55f6ee5909095953a9304d30667f8d9c0)), references [#2](https://github.com/camcima/werken/issues/2)
* **example:** guard the projection against out-of-order events ([ab3024f](https://github.com/camcima/werken/commit/ab3024f6fdab482419803f5f9213420cae34e6e1))
* **release:** restrict publication to real packages ([e8cb214](https://github.com/camcima/werken/commit/e8cb214b90baa21b978754abfc22589e6bcade75))

## [0.2.0](https://github.com/camcima/werken/compare/v0.1.0...v0.2.0) (2026-08-04)

### ⚠ BREAKING CHANGES

* **pubsub:** idempotencyKeyToString now emits JSON rather than fields
  joined by U+001F. Only stores keyed on the flattened form are affected — the
  documented Redis and MongoDB adapters — and the effect is that existing markers
  no longer match, so a redelivery in flight during the upgrade may be
  reprocessed. The SQL store keys on separate columns and is unaffected.

  - **Key encoding.** The separator was not escaped, so a ce-id or consumer
    containing it could flatten two different keys to one string, and the symptom
    is an event silently dropped as a duplicate rather than an error anyone sees.
    JSON escapes the boundaries instead of hoping they never occur.
  - **Duplicate routes.** PatternRouter caught Nest's chained-handler
    representation but not two entries passed directly: an exact duplicate
    overwrote the first, a duplicate wildcard kept it, and either way a handler
    registered in good faith never ran. Now rejected, naming the pattern.
  - **Option validation.** Negative, zero, NaN and non-integer values were
    accepted and surfaced later as surprising SDK, timer or SQL behaviour — a NaN
    flow-control limit the SDK silently replaces with its own default, a zero TTL
    that expires an idempotency marker the instant it is written. Validated once
    at startup, each message naming its exact option path.
  - **CI.** Top-level `permissions: contents: read`, and third-party actions
    pinned to commit SHAs with the version kept as a comment. A tag can be moved
    to point at new code; a SHA cannot.
* **pubsub:** metric labels are renamed from `type` to `route` and carry
  the registered pattern rather than the raw ce-type; the consumer span is named
  `{subscription} process` rather than `{ce-type} process`; and
  MessagePipelineOptions.resolveHandler becomes resolveRoute, returning
  `{ handler, pattern }`.

  ce-type is producer-controlled and a wildcard route matches an open-ended set
  of them, so labelling five instruments and the span name on it let one
  misbehaving or dynamic producer mint unbounded metric series and span
  operation names. The registered pattern is bounded by what this consumer
  registered, so PatternRouter.resolve now reports which pattern matched and the
  pipeline labels on that. Messages that reached no route are labelled
  `<unmatched>`, and invalid envelopes `<invalid>`. The event type is still on
  the span, as an attribute, where high cardinality is expected and priced.

  Coverage had two holes, both in the messages most useful for spotting contract
* **pubsub:** the barrel no longer exports MessagePipeline, PatternRouter,
  AvroCodec, SchemaRevisionCache, createTelemetry, buildContext, the
  resource-name helpers, toSubscriberOptions, the logging helpers, the schema
  attribute helpers, or the DEFAULT_* tuning constants.

  The barrel exported the entire engine while the README documented a handful of
  entry points, so most of the published surface was supported by accident:
  impossible to change safely and impossible to write a reference for. Narrowing
  it is only cheap while nobody depends on it, which is now.

  What remains is what the README documents — the transport, the publisher,
  dead-lettering, idempotency, the option and context types, the errors worth
  catching by type, and the structural SDK types needed to supply your own client
  or dead-letter publisher. A Public API section lists all of it.

  The internals move to src/internal.ts, which is deliberately absent from the
  package's `exports` map: Node refuses to resolve
  @werken/nestjs-google-pubsub/internal from an installed copy, verified —
  ERR_PACKAGE_PATH_NOT_EXPORTED. So the boundary is enforced by the resolver
  rather than by convention. This repo's tests reach it through a vitest alias
  and a tsconfig path, neither of which ships.

### Features

* **pubsub:** let an encoder declare the media type it produced ([3442134](https://github.com/camcima/werken/commit/3442134bf787c86482797eeb900f7f25b2e2f53b))

### Bug Fixes

* address Copilot review on the publisher docs and harness key ([0329784](https://github.com/camcima/werken/commit/03297844a7de2b7c5a69f073476497b2ce1ee48d))
* **example:** make the worked example build and start ([3d17cff](https://github.com/camcima/werken/commit/3d17cff63260425e3ed4ef652144061d9cff5ad8))
* **pubsub:** act on tryRecord's result instead of discarding it ([ff7f944](https://github.com/camcima/werken/commit/ff7f944bea27da7c1fb7ae3a205902a20b819e32))
* **pubsub:** bound telemetry cardinality and cover every message ([db4895b](https://github.com/camcima/werken/commit/db4895b9387220e963588e91be6868b830e81143))
* **pubsub:** close the remaining hardening gaps ([4a9ea18](https://github.com/camcima/werken/commit/4a9ea18d16128a03a6bb93938557ee37d92a927d))
* **pubsub:** close what startup created when startup fails ([d9045ad](https://github.com/camcima/werken/commit/d9045ad372d215a7a012528d34ea733fbd609e47))
* **pubsub:** keep terminal detail and the ordering key when dead-lettering ([3ed228e](https://github.com/camcima/werken/commit/3ed228e5b58add601b68205b1b65b6a110ed6ab2))
* **pubsub:** narrow strict mode to the failure it documents ([1be45f4](https://github.com/camcima/werken/commit/1be45f4ca43bbd3b1461bd4d80c5e7acfbfcf854))
* **pubsub:** report the subscription a message actually came from ([ef88ead](https://github.com/camcima/werken/commit/ef88eade64edc01074ed2cd69b3b881d6e4fe4e7))
* **pubsub:** validate the envelope before in-process de-duplication ([3981157](https://github.com/camcima/werken/commit/398115722b69cfd79b2f15c40ff283ad1f50f6a4))
* **testing:** make the harness safe under concurrent emits ([5abd6fc](https://github.com/camcima/werken/commit/5abd6fc68f491fe82e707a671ee8fc35b005d51f))

### Code Refactoring

* **pubsub:** narrow the public API to what is documented ([761c8e1](https://github.com/camcima/werken/commit/761c8e1e0fbf108813e8f12e99b1a950db1675c6))

## 0.1.0 (2026-08-03)

### Features

* **cloudevents:** add CloudEvents 1.0 envelope binding and validation ([3e23cc0](https://github.com/camcima/werken/commit/3e23cc04203cbb66984b971feb520645058a95fa))
* **pubsub:** add EventPublisher ([9eff651](https://github.com/camcima/werken/commit/9eff651cba2429ee3c2bc6fe44f57dba2800ce4e))
* **pubsub:** add lifecycle, flow control and drain on shutdown ([c14d7be](https://github.com/camcima/werken/commit/c14d7be2defdda3dce23deecc5d41f00251731d2))
* **pubsub:** add Nest transport with schema, dead-lettering and idempotency ([565ce86](https://github.com/camcima/werken/commit/565ce86cd146e03a5551330a5d7a5babceb21da4))
* **pubsub:** add resource prefixing for shared dev projects ([18fd217](https://github.com/camcima/werken/commit/18fd2171f2778c9e776cd5631fce60741b7cec78))
* **pubsub:** add tracing, metrics and structured logging ([b4d4b03](https://github.com/camcima/werken/commit/b4d4b0339ba8930dfe9f80e5a63308cb5bb099b9))
* **pubsub:** add wildcard routing, worked example and migration guide ([761a21c](https://github.com/camcima/werken/commit/761a21ce84a8f6d41ba0382403a99d5a56f9b6fc))

### Bug Fixes

* **docs:** centre the logo by hugging its viewBox to the artwork ([9c21672](https://github.com/camcima/werken/commit/9c2167203d6552921432b9755ede5092fdeb737c))
* **pubsub:** close out low-severity findings and documentation parity ([87c8778](https://github.com/camcima/werken/commit/87c87780b8f39258b8f3549a4ceb51fef76d2d46))
* **pubsub:** emit the schema cache metric and close untested paths ([1d92f29](https://github.com/camcima/werken/commit/1d92f298ac5c3c25d446ca1f338e1859a0dafe1e))
* **pubsub:** harden shutdown, bound the router cache and report partial batch failures ([3013fb7](https://github.com/camcima/werken/commit/3013fb74e82129439b545dc0db0a80f3fa61c432))
* **pubsub:** wire up telemetry and stop the harness dropping events ([57e5ece](https://github.com/camcima/werken/commit/57e5eceb1d39c3928b7e038c7fde4caec07293cb))
