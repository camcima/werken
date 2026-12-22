<div align="center">

<picture>
  <img alt="werken" src="assets/logo.svg" width="340">
</picture>

<br>

[![CI](https://github.com/camcima/werken/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/camcima/werken/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/camcima/werken/graph/badge.svg)](https://codecov.io/gh/camcima/werken)
[![npm version](https://img.shields.io/npm/v/@werken/nestjs-google-pubsub)](https://www.npmjs.com/package/@werken/nestjs-google-pubsub)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.9%2B-blue.svg)](https://www.typescriptlang.org/)
[![Node.js](https://img.shields.io/badge/Node.js-22%20%7C%2024-green.svg)](https://nodejs.org/)

</div>

A NestJS transport for Google Cloud Pub/Sub that speaks [CloudEvents 1.0](https://cloudevents.io/).
Write an event consumer as an ordinary Nest controller and get schema resolution, envelope
validation, idempotency, dead-lettering, distributed tracing and clean shutdown without writing any
of them yourself.

> [!IMPORTANT]
> **Your producers must emit CloudEvents.** Werken routes on the `ce-type` message attribute, so a
> Pub/Sub message that arrives without a CloudEvents 1.0 envelope cannot be handled at all — it is
> dead-lettered rather than delivered. In practice that means four Pub/Sub attributes; your payload
> itself is untouched and can be anything. See [Event requirements](#event-requirements).

_Werken_ is Mapudungun for **messenger** — the emissary who carries word between communities.

```ts
@Controller()
export class ShipmentEventsConsumer {
  constructor(
    private readonly dispatch: DispatchShipment,
    private readonly shipments: ShipmentLookup,
  ) {}

  @EventPattern('com.example.shipment.ready.v1')
  async onShipmentReady(@Payload() data: ShipmentReadyV1, @Ctx() ctx: CloudEventContext) {
    const shipment = await this.shipments.find(data.shipmentId);
    if (shipment === undefined) {
      throw new TerminalEventError(`unknown shipment ${data.shipmentId}`);
    }
    await this.dispatch.execute({ shipment, carrier: data.carrier, occurredAt: ctx.time });
  }
}
```

Returning acks. Throwing nacks. `TerminalEventError` dead-letters. Everything else — decoding,
de-duplication, tracing, draining — happens around the handler.

**On this page:** [What is CloudEvents?](#what-is-cloudevents) ·
[Why adopt it](#why-adopt-cloudevents) · [What Werken does for you](#what-werken-does-for-you) ·
[How it works](#how-it-works) · [Features](#features) · [Quick start](#quick-start) ·
[Message pipeline](#message-pipeline) · [Push delivery](#push-delivery) ·
[Idempotency](#idempotency) · [Routing](#routing) · [Schemas](#schemas) · [Testing](#testing) ·
[Publishing](#publishing) · [Observability](#observability)

## What is CloudEvents?

[CloudEvents](https://cloudevents.io/) is a specification from the Cloud Native Computing
Foundation (a graduated CNCF project) for describing events in a common way. It does not dictate
your payload. It standardises the small set of metadata every event needs anyway: what happened,
where, when, and a unique identity.

| Attribute         | Required | Meaning                                                                |
| ----------------- | -------- | ---------------------------------------------------------------------- |
| `specversion`     | yes      | The CloudEvents version, `1.0`                                         |
| `id`              | yes      | Unique within the source; together with `source`, the event's identity |
| `source`          | yes      | The system the event came from, as a URI-reference                     |
| `type`            | yes      | What happened, e.g. `com.example.order.placed.v1`                      |
| `time`            | no       | When it happened                                                       |
| `subject`         | no       | The thing it happened to, e.g. an order id                             |
| `datacontenttype` | no       | How the payload is encoded: JSON, Avro, protobuf, …                    |
| `dataschema`      | no       | The schema the payload follows                                         |

On Pub/Sub, CloudEvents uses **binary content mode**: each attribute becomes a `ce-`-prefixed
message attribute, and the message body is your payload, byte for byte. Nothing wraps your data.

```mermaid
flowchart LR
  subgraph attrs["Attributes = envelope"]
    direction TB
    a1["ce-specversion = 1.0"] ~~~ a2["ce-id = 0193b1c4-7e2a-7000-…"]
    a2 ~~~ a3["ce-source = orders-service"]
    a3 ~~~ a4["ce-type = com.example.order.placed.v1"]
    a4 ~~~ a5["ce-time, ce-subject, ce-traceparent, …"]
  end
  subgraph body["Body = your payload"]
    b1["{ orderId: 'abc', total: 42 }<br/>JSON, Avro or protobuf bytes"]
  end
  attrs ~~~ body
```

## Why adopt CloudEvents

- **One shape for every event.** Every team's events carry the same metadata under the same names.
  A consumer never has to learn a producer's home-grown envelope before it can route or log a
  message.
- **Route without opening the payload.** `type` says what happened, so a consumer picks a handler
  from an attribute. It never has to parse a body it may not even be able to read.
- **Deduplication comes for free.** `source` plus `id` identifies an event uniquely, which is
  exactly the key an at-least-once system like Pub/Sub needs to suppress redeliveries.
- **Traces that cross services.** The distributed tracing extension carries the W3C
  `traceparent`, so a consumer's span continues the producer's trace instead of starting a new one.
- **Your payload stays yours.** `datacontenttype` and `dataschema` describe the bytes rather than
  replace them. JSON, Avro and protobuf all fit.
- **Portable across languages and platforms.** There are official SDKs for Go, Java, JavaScript,
  Python, C#, Rust and more, and platforms such as Knative Eventing, Google Eventarc and Azure Event
  Grid speak CloudEvents natively. An event you publish today can be read by tools you have not
  chosen yet.
- **Adoption is cheap.** In binary mode it is four message attributes. Producers do not restructure
  their payloads.

## What Werken does for you

Adopting CloudEvents on Pub/Sub by hand means writing the same infrastructure in every consumer:
parsing and validating the envelope, routing on `ce-type`, suppressing duplicates, decoding Avro,
dead-lettering poison messages, continuing traces, draining on shutdown. Werken is that
infrastructure, packaged as a NestJS transport. You write the handler; Werken does the rest.

| Concern         | On your own                                                              | With Werken                                                                  |
| --------------- | ------------------------------------------------------------------------ | ---------------------------------------------------------------------------- |
| Envelope        | Parse `ce-*` attributes, validate required fields and timestamps         | Validated before your code runs; invalid messages follow a policy you choose |
| Routing         | A `switch` on the type string, kept in sync by hand                      | `@EventPattern('com.example.order.placed.v1')`, with wildcards               |
| Duplicates      | Design a store, pick the key, get the ordering of check and record right | Pluggable store keyed on consumer, `source` and `id`; Postgres built in      |
| Payload         | JSON parsing, or Avro writer/reader schema resolution and caching        | Plain JSON, or Avro resolved against the Pub/Sub Schema Service              |
| Poison messages | Retry until the subscription gives up                                    | `TerminalEventError` dead-letters at once, with the reason and provenance    |
| Tracing         | Extract `traceparent`, start and end spans, record metrics               | One consumer span per message continuing the producer's trace, plus metrics  |
| Shutdown        | Stop pulling, wait for in-flight work, nack the rest                     | Graceful drain on `SIGTERM`                                                  |
| Cloud Run push  | An HTTP endpoint, token checks, status codes that mean ack or nack       | `useWerkenPush(app, transport)`; same handlers as pull                       |
| Publishing      | Generate ids and times, set attributes, propagate the trace              | `createEventPublisher` stamps all of it                                      |
| Testing         | An emulator, or mocks of the SDK                                         | An in-memory harness with real Nest DI, in pull or push mode                 |

## How it works

Werken sits between Pub/Sub and your Nest controllers. Messages arrive by pull (a long-lived
StreamingPull connection) or by push (Pub/Sub calls an HTTP route), and both enter the same
pipeline. What your handler does decides the outcome.

```mermaid
flowchart LR
  P["Producer<br/>createEventPublisher"] -->|"ce-* attributes + payload"| T[("Pub/Sub topic")]
  T --> S["Subscription"]
  S -->|"pull: StreamingPull"| W
  S -->|"push: HTTPS + OIDC token"| W
  subgraph W["Werken transport"]
    direction TB
    E["Validate the envelope"] --> R["Route on ce-type"]
    R --> I["Skip duplicates"]
    I --> D["Decode JSON or Avro"]
  end
  W --> H["Your @EventPattern handler"]
  W -.-> DLT[("Dead-letter topic")]
  W -.-> IS[("Idempotency store")]
  W -.-> OT["OpenTelemetry"]
```

One event's journey, end to end:

```mermaid
sequenceDiagram
  autonumber
  participant Pub as Publisher
  participant PS as Pub/Sub
  participant W as Werken
  participant St as Idempotency store
  participant H as Your handler
  Pub->>PS: publish(type, data), stamping ce-id, ce-time and traceparent
  PS->>W: deliver, by pull or push
  W->>W: validate the envelope, find the handler for ce-type
  W->>St: already processed? (consumer, source, id)
  alt seen before
    W-->>PS: ack as a skipped duplicate
  else new
    W->>W: decode the payload
    W->>H: handler(data, ctx)
    alt returns
      H-->>W: done
      W->>St: record as processed
      W-->>PS: ack
    else throws
      H-->>W: error
      W-->>PS: nack, Pub/Sub redelivers
    else throws TerminalEventError
      H-->>W: terminal
      W->>W: publish to the dead-letter topic
      W->>St: record as processed
      W-->>PS: ack
    end
  end
```

## Features

- **CloudEvents 1.0 on the wire** — binary content mode, so any CloudEvents consumer in any language
  can read your events. No framework envelope wrapped around the payload.
- **Outcome by return value** — `return` to ack, `throw` to nack and retry, `TerminalEventError` to
  dead-letter immediately without burning the retry budget.
- **Explicit dead-lettering** — publishes to a topic you configure, preserving the original body and
  attributes and adding provenance (reason, stage, source subscription, timestamp, structured
  detail and the original ordering key). Not the
  subscription's retry policy, which only triggers after every retry is exhausted.
- **Avro schema resolution** — fetches the _writer_ schema by revision from the Pub/Sub Schema
  Service and resolves it against your compiled _reader_ type. Cached by revision id, single-flight,
  LRU- and TTL-bounded, fails closed.
- **Idempotency** — a pluggable store with a driver-free Postgres implementation, plus documented
  adapters for pg, Kysely, Drizzle, Prisma, TypeORM, Redis and MongoDB.
- **Wildcard routing** — exact, suffix wildcard and catch-all patterns with deterministic precedence.
  Ambiguous or unsupported patterns fail at startup, never silently.
- **OpenTelemetry** — one `CONSUMER` span per message continuing the producer's trace, child spans
  for decode and handler, and nine metrics including event lateness. Optional peer dependency;
  degrades to a no-op when absent.
- **Pull or push** — pull over StreamingPull for sustained throughput, or receive Pub/Sub push
  requests over HTTP so Cloud Run can scale to zero. One option or environment variable switches
  between them; handlers do not change.
- **A publisher that speaks the same contract** — `createEventPublisher` generates time-ordered ids,
  stamps `ce-time`, propagates the trace and resolves the topic from the event type.
- **Graceful drain** — on `SIGTERM`, stops taking work, waits out in-flight handlers, then nacks the
  remainder so they are redelivered promptly rather than waiting for the ack deadline to lapse.
- **Testable without GCP** — an in-memory harness with real Nest DI. No broker, no credentials, no
  emulator.
- **Dual ESM + CJS** — every entry point importable from both.

## Packages

| Package                                                                             | Description                                                                                                                  |
| ----------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| [`@werken/cloudevents`](packages/cloudevents)                                       | CloudEvents 1.0 envelope types, validation and Pub/Sub attribute binding. Zero runtime dependencies, no GCP or Nest imports. |
| [`@werken/nestjs-google-pubsub`](packages/nestjs-google-pubsub)                     | The transport, publisher, Avro codec and idempotency.                                                                        |
| [`@werken/nestjs-google-pubsub/testing`](packages/nestjs-google-pubsub/src/testing) | In-memory test harness. A subpath rather than a package, so it can never version-skew from the transport it wraps.           |

## Event requirements

Werken consumes **CloudEvents 1.0 in binary content mode**: the envelope travels in Pub/Sub message
attributes and the body is your payload, untouched. Every message must carry four attributes:

| Attribute        | Notes                                                                 |
| ---------------- | --------------------------------------------------------------------- |
| `ce-specversion` | Must be exactly `1.0`. Any other value, including `0.3`, is rejected. |
| `ce-id`          | Unique within the source. Half of the idempotency key.                |
| `ce-source`      | The producing system, as a URI-reference. The other half of that key. |
| `ce-type`        | The routing key — what `@EventPattern` matches on.                    |

Everything else is optional and degrades sensibly: `ce-datacontenttype` falls back to a plain
`content-type` attribute, as the CloudEvents Go SDK writes it, and then to `application/json`.
`ce-time` falls back to the Pub/Sub publish time, and any unrecognised `ce-*` attribute is
preserved verbatim on `ctx.extensions` rather than dropped.

`ctx.time` is therefore whatever the producer asserted, bounded only by RFC 3339 syntax — any instant
from year 0000 to 9999 parses. Do not anchor ordering, conflict resolution or retention on it (an
`updated_at <= ctx.time` guard lets one far-future `ce-time` freeze a row for good). `ctx.publishTime`
is assigned by Pub/Sub and is the time to trust.

`ctx.extensions` has no prototype. The names come from the producer, so an extension called
`hasOwnProperty` or `toString` would otherwise shadow the method and throw when your code called it.
Use `Object.hasOwn(ctx.extensions, "tenantid")` or `"tenantid" in ctx.extensions`, or
`{ ...ctx.extensions }` if you need an ordinary object.

**Your payload is not constrained.** Werken parses the body as JSON, or decodes it as Avro when you
configure `schemaRegistry` — and with your own `encode`, it can be any format you like, declared
honestly: return `{ data, datacontenttype }` and the event says what the bytes actually are.
Producers do not restructure their events to adopt this; they set four attributes alongside them.

### If a message arrives without an envelope

It is never delivered to a handler. `validation.onInvalidEnvelope` decides its fate — `dead-letter`
(the default), `nack`, or `ack` to drop it — and that is the whole range of outcomes. There is no
hook to substitute a different envelope format: parsing runs before routing, decode and everything
else.

This is deliberate rather than incidental. Routing has no key without `ce-type`, and duplicate
suppression has nothing to deduplicate by without `ce-source` and `ce-id`.

### Producers you do not control

In increasing order of cost:

- **Have them set the four attributes.** Much the cheapest option — no payload change, and no need
  to take a dependency on this library to do it.
- **Put a transform in front**, consuming from their topic and republishing with the envelope
  attached.
- **Use [`@werken/cloudevents`](packages/cloudevents) directly** and drive the Pub/Sub SDK yourself.
  It is standalone, with zero dependencies and no GCP or Nest imports.

If your events are not CloudEvents and are not going to become CloudEvents, then Werken is the wrong
tool and there is a better one:
[`nestjs-google-pubsub-microservice`](https://github.com/p-fedyukovich/nestjs-google-pubsub-microservice)
is a community Nest transport for Pub/Sub, MIT-licensed, that takes no position on the wire format.
What you give up is what the envelope pays for — routing on `ce-type`, idempotency keyed on source
and id, and a trace that continues from the producer.

## Installation

```bash
pnpm add @werken/nestjs-google-pubsub @google-cloud/pubsub
# optional, for tracing and metrics
pnpm add @opentelemetry/api
```

## Quick start

```ts
// main.worker.ts — Cloud Run worker pools have no HTTP endpoint,
// so this is a microservice, not an HTTP app.
const transport = new WerkenPubSubTransport({
  projectId: process.env.GCP_PROJECT_ID!,
  subscription: process.env.PUBSUB_SUBSCRIPTION!,
  deadLetterTopic: process.env.PUBSUB_DEAD_LETTER_TOPIC,
  idempotency: { consumer: 'shipment-dispatch' },
  telemetry: { serviceName: 'shipment-dispatch' },
});
const app = await NestFactory.createMicroservice(WorkerModule, {
  strategy: transport,
  bufferLogs: true,
});

// Without this, a handler's error reaches the logs as "Internal server error".
app.useGlobalFilters(new WerkenExceptionFilter());

// The stream ended for good: exit, so the platform starts a fresh instance.
transport.on('disconnect', () => {
  void app.close().finally(() => process.exit(1));
});

// Without this, Nest never calls the transport's close(), so scale-down kills
// in-flight handlers and every interrupted message is reprocessed.
app.enableShutdownHooks();

await app.listen();
```

Two runnable examples:

- **[`examples/minimal-consumer`](examples/minimal-consumer)** — the smallest possible consumer. A
  13-line handler with business logic only.
- **[`examples/advanced-consumer`](examples/advanced-consumer)** — what a production consumer needs:
  Avro schema resolution, Postgres idempotency, wildcard routing and dead-lettering. Paired with
  **[`examples/publisher`](examples/publisher)** for the writing side.

## How it differs from Nest's own abstraction

Werken is a `CustomTransportStrategy`, so it lives inside Nest's microservices abstraction rather
than replacing it — you keep controllers, DI, `@EventPattern`, guards, interceptors and pipes. What
changes is the wire format and the delivery contract.

|                    | Nest default                          | Werken                      |
| ------------------ | ------------------------------------- | --------------------------- |
| Wire format        | `{ pattern, data }` envelope          | CloudEvents 1.0 binary mode |
| Routing key        | inside the payload                    | `ce-type` attribute         |
| Readable by        | Nest only                             | any CloudEvents consumer    |
| Handler throws     | logged, message acked                 | nacked and redelivered      |
| Error identity     | replaced with `Internal server error` | kept (see below)            |
| Duplicate patterns | chained, only the first runs          | fails at startup            |

Two of those rows are behaviours of the default abstraction that will silently lose messages in a
naive transport, and both took real work to defeat:

- **Handlers resolve to Observables, and awaiting one is a no-op** — so a transport written the
  obvious way acks a throwing handler and loses the message.
- **`RpcExceptionsHandler` replaces any non-`RpcException` error** with
  `{ status: 'error', message: 'Internal server error' }` before the transport sees it. That is why
  `TerminalEventError` extends `RpcException`. For every other error, register
  `WerkenExceptionFilter`; without it the message is still nacked, but Werken's log line and span can
  only say `Internal server error`.

**→ [The full comparison, with the source that proves each claim](docs/vs-nestjs-microservices.md)**

## Message pipeline

Every message passes through these stages. Any stage can terminate it with an outcome.

```mermaid
flowchart TD
  A["Receive"] --> B{"Valid envelope?"}
  B -- no --> B1["validation.onInvalidEnvelope<br/>default: dead-letter"]
  B -- yes --> C{"Handler for ce-type?"}
  C -- no --> C1["onUnhandledPattern<br/>default: ack"]
  C -- yes --> D["Open the CONSUMER span<br/>parented on ce-traceparent"]
  D --> E{"Already processed?"}
  E -- yes --> E1["Ack, counted as a skipped duplicate"]
  E -- no --> F{"Payload decodes?"}
  F -- "body unreadable" --> F1["validation.onDecodeFailure<br/>default: dead-letter"]
  F -- "writer schema unfetchable" --> F2["validation.onSchemaUnavailable<br/>default: nack"]
  F -- yes --> G["Invoke the handler"]
  G -- returns --> G1["Record idempotency, then ack"]
  G -- throws --> G2["Nack, Pub/Sub redelivers"]
  G -- "throws TerminalEventError" --> G3["Dead-letter, record, then ack"]
```

Decode has two policies rather than one because it can fail for two unrelated reasons. A body this
consumer cannot read — not valid JSON, not decodable against its schema, no reader type for it — is
terminal, and dead-lettering it is right: redelivery will not make those bytes readable. A writer
schema that could not be _fetched_ says nothing about the message; the next delivery will very
likely decode it, so it nacks rather than turning a Schema Service blip into a manual redrive of
everything in flight during it. Catch `WriterSchemaUnavailableError` to tell them apart yourself.

Policies are checked at startup. An unknown value (`"acknowledge"`, `"ACK"`) is refused rather than
treated as dead-letter, and so is a policy set explicitly to `"dead-letter"` with no
`deadLetterTopic`, since that can only ever nack. The defaults are exempt: without a topic they nack
by design, and the pipeline logs an error naming the missing topic each time. A blank
`deadLetterTopic` (`""`, or whitespace — what a declared-but-empty env var produces) is refused too,
as is a missing or blank `idempotency.consumer`.

A message that leaves without being processed is logged as a warning with its stage and reason: every
dead-letter, and for a policy of `ack` at most one line per stage per minute, with a count of the ones
held back.

A transport with no `@EventPattern` handler at all also fails startup. That is almost always a
controller missing from its module's `controllers` array, and left running it would ack and discard
every message on the subscription under the default `onUnhandledPattern: 'ack'`.

Two orderings in there are deliberate and worth knowing:

- **The idempotency check precedes decode.** A duplicate should not pay the decode cost, and a
  message already processed successfully must still be acked even if its schema has since become
  unreadable.
- **Idempotency is recorded after the handler succeeds and before the ack.** Recording earlier risks
  silently swallowing a message whose handler then failed; recording after the ack risks a crash in
  between. Neither is eliminable — this is at-least-once — which is exactly why handlers must remain
  idempotent regardless.

### Handler errors

Nest replaces an ordinary error with `Internal server error` before any transport sees it.
`WerkenExceptionFilter` passes the original through, so the `handler failed` line and the span carry
its message, and the line its stack frames. Register it on the microservice, which in a hybrid app is
what `connectMicroservice` returns:

```ts
const worker = app.connectMicroservice({ strategy: transport });
worker.useGlobalFilters(new WerkenExceptionFilter());
```

Do not register it on the HTTP application itself, where Nest's own filter is what writes the error
response. In a test-harness module, put `@UseFilters(WerkenExceptionFilter)` on the controller.

### Handler deadline

An attempt that takes longer than `handlerTimeoutMs` is nacked and `ctx.signal` is aborted. In pull
mode the default is `ackDeadline.maxExtensionMs` (10 minutes unless set), which is when the client
library stops extending the lease and Pub/Sub redelivers regardless. Push has its own,
`push.handlerTimeoutMs`.

The deadline cannot stop your code; only your code can, by passing the signal on:

```ts
await fetch(url, { signal: ctx.signal });
```

A handler that ignores it keeps running and may overlap the redelivery. If it finishes, its idempotency
marker is still recorded.

### When the stream ends

The client library closes the stream for good on an error it will not retry, such as a deleted
subscription or a revoked permission. The transport then logs an error, reports `disconnected` on its
`status` and emits `disconnect`. It does not resubscribe and does not exit the process, so handle the
event as in the [quick start](#quick-start).

Set `verifySubscription: true` to fail startup when the subscription does not exist. It is off by
default because it needs the `pubsub.subscriptions.get` permission.

### What a dead-lettered message carries

The original body and attributes, untouched — except attributes whose key begins with `goog`, which
Pub/Sub refuses on publish — plus provenance:

| Attribute                       | Value                                                       |
| ------------------------------- | ----------------------------------------------------------- |
| `werken-dl-reason`              | Why it was terminal                                         |
| `werken-dl-stage`               | `envelope`, `decode`, `handler` or `unhandled`              |
| `werken-dl-source-subscription` | The subscription it was read from, prefix already resolved  |
| `werken-dl-timestamp`           | When it was dead-lettered, ISO 8601                         |
| `werken-dl-detail`              | JSON of the `detail` a `TerminalEventError` carried, if any |
| `werken-dl-ordering-key`        | The original ordering key, if it had one                    |
| `werken-dl-dropped-attributes`  | Count of the original's attributes dropped to fit, if any   |
| `werken-dl-schema-name`         | The original's `googclient_schemaname`, if it had a schema  |
| `werken-dl-schema-revision`     | The original's `googclient_schemarevisionid`, likewise      |
| `werken-dl-schema-encoding`     | The original's `googclient_schemaencoding`, likewise        |

`throw new TerminalEventError("unknown shipment", { shipmentId })` puts `{"shipmentId":"..."}` in
`werken-dl-detail`, so the context you attached is there when you come to triage it.

Pub/Sub's per-message limits are enforced here rather than discovered at the broker, because a
dead-letter publish that fails comes back as a nack and redelivers the poison message into the same
failure. An attribute is capped at 1024 bytes, so detail larger than that is replaced by
`{"truncated":true,"bytes":N}` — truncating JSON mid-string would leave something nothing can
parse — and detail that cannot be serialised at all becomes `{"unserialisable":true,...}`. An
oversized `werken-dl-reason` is cut on a character boundary and marked `…[truncated]`. A message is
capped at 100 attributes, so if the original was already at the limit its own attributes are
dropped — provenance first, then the `ce-*` envelope that redrive republishes from — and
`werken-dl-dropped-attributes` reports how many went.
Neither ever fails the publish: losing the message is worse than losing its diagnostics.

The `goog` rule is the same kind of limit. Every message from a schema-attached topic arrives with
Pub/Sub's own `googclient_schema*` attributes, and a publish carrying any key that starts with
`goog` is rejected with `INVALID_ARGUMENT` — so forwarding them verbatim would make every
dead-letter from such a topic fail and redeliver forever. They are dropped, and the schema details
come through as `werken-dl-schema-*` instead, since the body is still written against that schema.
The emulator accepts these keys, so this only ever showed in production.

The ordering key is carried as **provenance, not as a live ordering key**. Republishing under a real
one would require the dead-letter topic to be built with `messageOrdering` and would serialise
dead-letter publishes per key — a slow path made slower exactly when things are already wrong.
Redrive tooling reads the attribute and restores order itself.

## Push delivery

By default Werken pulls: it holds a StreamingPull connection open, which needs an instance that is
always running with CPU allocated outside requests. In push mode Pub/Sub calls your service over
HTTP instead, so Cloud Run can scale it to zero and bill per request. Handlers, idempotency,
dead-lettering and tracing are the same code in both modes; choosing one is a deployment setting.

```mermaid
flowchart LR
  subgraph pull["Pull: an always-on worker"]
    S1["Subscription"] -->|"StreamingPull"| W1["WerkenPubSubTransport"]
  end
  subgraph push["Push: scales to zero"]
    S2["Subscription"] -->|"HTTPS POST + OIDC token"| IAM["Cloud Run IAM"]
    IAM --> R["Route mounted by useWerkenPush"]
    R --> W2["WerkenPubSubTransport"]
  end
  W1 --> P["Same pipeline, same handlers"]
  W2 --> P
```

### When to choose push and when pull

| Choose push when                                  | Choose pull when                           |
| ------------------------------------------------- | ------------------------------------------ |
| Volume is low or bursty                           | Throughput is sustained                    |
| You want to scale to zero and pay per request     | You need consumer-side flow control        |
| Cloud Run's concurrency and max instances suffice | You need exactly-once delivery (pull only) |
| Handlers finish well inside the ack deadline      | Handlers can outlast the ack deadline      |

Push has no lease extension: the ack deadline (10 minutes at most) is a hard ceiling on a handler.
Longer work belongs in Cloud Tasks or a Cloud Run job.

### Bootstrap

A push service is an HTTP application with the transport connected as a microservice. This
bootstrap serves both modes, and `WERKEN_DELIVERY` is the switch. An explicit `delivery` option wins
over it, and any value but `pull` or `push` fails when the transport is constructed.

```ts
import { NestFactory } from '@nestjs/core';
import {
  WerkenExceptionFilter,
  WerkenPubSubTransport,
  useWerkenPush,
} from '@werken/nestjs-google-pubsub';

const app = await NestFactory.create(AppModule, { bufferLogs: true });

const transport = new WerkenPubSubTransport({
  projectId: process.env.GCP_PROJECT_ID!,
  subscription: process.env.PUBSUB_SUBSCRIPTION!,
  // delivery: 'push' | 'pull'. Defaults to WERKEN_DELIVERY, then 'pull'.
  deadLetterTopic: process.env.PUBSUB_DEAD_LETTER_TOPIC,
  idempotency: { consumer: 'shipment-dispatch' },
  push: {
    auth: {
      audience: process.env.PUSH_AUDIENCE!,
      allowedServiceAccounts: [process.env.PUSH_SERVICE_ACCOUNT!],
    },
  },
});

const worker = app.connectMicroservice({ strategy: transport });
worker.useGlobalFilters(new WerkenExceptionFilter());
app.enableShutdownHooks();

// Before init and listen. See the warning below.
useWerkenPush(app, transport);

await app.startAllMicroservices();
await app.listen(process.env.PORT ?? 8080);
```

In pull mode `useWerkenPush` mounts a route that passes every request on as if it were absent, and
the `push` block is ignored, so a stale one cannot break a pull deployment.

> [!WARNING]
> **Call `useWerkenPush` before `app.init()` or `app.listen()`.** The route has to run ahead of
> Nest's JSON body parser (its 100 kB default refuses real push bodies) and of its not-found
> handler. Called after `listen()` it throws. Called after `init()` but before `listen()` it is
> **not detected**: every push gets a silent 404, which Pub/Sub retries until the message
> dead-letters or expires. Called behind a body parser, the first delivery answers 500 and logs an
> error naming the fix.

The route is mounted with `app.use`, not as a controller, because a controller's path is fixed at
class definition while `push.path` is an option, and Nest's JSON parser would run first. This works
on Express (`@nestjs/platform-express`). On Fastify, mount `transport.pushRequestHandler()`
yourself; it uses only `node:http` primitives, but it is not tested there.

| Option                             | Default                             | Purpose                                                     |
| ---------------------------------- | ----------------------------------- | ----------------------------------------------------------- |
| `delivery`                         | `WERKEN_DELIVERY`, then `pull`      | `pull` or `push`                                            |
| `push.path`                        | `/internal/pubsub/push`             | Route to answer on; starts with `/`, no `?` or `#`          |
| `push.auth`                        | none; **required in push mode**     | An `audience`, or `enabled: false`; startup refuses neither |
| `push.auth.audience`               | none                                | Expected token `aud`; setting it turns verification on      |
| `push.auth.enabled`                | `true` when `audience` is set       | `false` turns verification off deliberately                 |
| `push.auth.allowedServiceAccounts` | none; required when auth is enabled | Allowed `email` claims                                      |
| `push.auth.verifier`               | Google OIDC verifier                | Replaces the token verifier (tests, escape hatch)           |
| `push.allowedSubscriptions`        | any                                 | Full or short subscription names allowed to push            |
| `push.handlerTimeoutMs`            | `60000`                             | Per-attempt deadline; past it the request answers 500       |
| `push.maxBodyBytes`                | `14 * 1024 * 1024` (14 MiB)         | Largest accepted request body                               |

Invalid push options fail startup. `maxBodyBytes` is 14 MiB rather than 10 MB because a 10 MB message
is about 13.4 MB once base64-encoded in the wrapped format.

### Formats

The format is detected per request, not configured.

| Format                     | Subscription flags                                   | Werken support                      |
| -------------------------- | ---------------------------------------------------- | ----------------------------------- |
| Wrapped (Pub/Sub default)  | none                                                 | Yes, recommended                    |
| Unwrapped with metadata    | `--push-no-wrapper --push-no-wrapper-write-metadata` | Yes                                 |
| Unwrapped without metadata | `--push-no-wrapper`                                  | No: 400, it has no id or attributes |

A request with a `ce-specversion` header is unwrapped; otherwise a JSON body is read as wrapped.
Wrapped is recommended because the message id is always present and attributes are not subject to
header-size limits. In unwrapped mode only `ce-*` and `googclient_*` headers become attributes, so a
dead-lettered copy of an unwrapped message loses any other attribute.

Unwrapped metadata comes from `x-goog-pubsub-*` headers. Four of them (message id, publish time,
subscription name, ordering key) are documented by Google. `x-goog-pubsub-delivery-attempt` is not
on that page; if Pub/Sub does not send it, `ctx.deliveryAttempt` is 1 in unwrapped mode.

### Status codes

A 2xx acknowledges. Anything else is a nack that Pub/Sub retries per the subscription's retry
policy. The response is sent only after the handler settles, because under request-based billing the
instance has no CPU once it has answered.

| Status | When                                                                                              |
| ------ | ------------------------------------------------------------------------------------------------- |
| 204    | Handler resolved; duplicate; dead-lettered; unhandled type under the default `onUnhandledPattern` |
| 400    | Undecodable request, invalid envelope or undecodable body, when the policy nacks                  |
| 401    | In-app token verification failed                                                                  |
| 403    | Subscription not in `push.allowedSubscriptions`                                                   |
| 404    | Push is disabled (pull mode), or the path does not match                                          |
| 405    | Method other than POST                                                                            |
| 413    | Body over `push.maxBodyBytes`                                                                     |
| 500    | Handler threw, timed out, or a dependency was unavailable                                         |
| 503    | Starting or draining, or the token verifier could not run (its signing keys were unreachable)     |

An invalid envelope or undecodable body follows `validation.onInvalidEnvelope` and
`onDecodeFailure`, as in pull. With the default `dead-letter` policy and a `deadLetterTopic`, the
message is copied there and answered 204; it gets 400 only if the policy nacks or no topic exists.
A request that is not a recognisable push format at all is always 400.

A handler that outlives `push.handlerTimeoutMs` gets a 500, has `ctx.signal` aborted and keeps
running. If it finishes before the redelivery arrives, its idempotency marker makes that one a
duplicate; if not, the redelivery runs the handler again alongside it. A client that hangs
up mid-handler changes nothing: the handler completes and the marker is recorded.

Each delivery logs one `info` line (`messageId`, `ceType`, `subscription`, `deliveryAttempt`,
`status`, `outcome`, `durationMs`). Most rejections log a warning with a fixed reason code. The
`Authorization` header, the token and request headers are never logged.

### Authentication

Cloud Run IAM is the primary gate: the service requires authentication, and only the push service
account holds `roles/run.invoker`. Never deploy a push service with `--allow-unauthenticated`.

Werken can also check the same OIDC token in-app. Setting `push.auth.audience` turns it on, and it
then requires a valid signature, a Google issuer, the configured audience, and a verified `email` on
`allowedServiceAccounts`. Verification needs the optional peer `google-auth-library` (`^11.0.0`). It
is loaded at startup, so a missing install fails startup rather than the first request.

> [!WARNING]
> **Push mode fails closed: startup refuses a push transport with no auth decision.** Set
> `push.auth.audience` and `push.auth.allowedServiceAccounts` to verify tokens in-app, which is the
> recommended production setup. To rely on Cloud Run IAM alone, you have to say so with
> `push.auth: { enabled: false }`. Werken then logs a warning at startup, because the route is
> protected only by the service's IAM setting: if the service is ever deployed with unauthenticated
> access, anyone can post events to it. A `push.auth` block with neither an `audience` nor
> `enabled: false` also fails startup, including one that sets only `allowedServiceAccounts` or
> `verifier`.

The route is mounted ahead of Nest's guards, interceptors and global prefix, so a global
authentication guard (an Entra ID JWT guard, say) neither rejects Pub/Sub nor sees the request, and
`setGlobalPrefix` does not move it. Point the subscription's endpoint at `push.path` exactly.

### Cloud Run settings

- **Request-based billing, minimum instances 0.**
- **Invoker for the push service account only.** No other principal gets `roles/run.invoker`.
- **Concurrency and max instances are the only flow control.** Werken adds no queue in push mode.
- **Subscription ack deadline above `push.handlerTimeoutMs`.** Pub/Sub's default push ack deadline
  is 10 seconds, below the 60 second `handlerTimeoutMs` default. Left there, Pub/Sub gives up on a
  request after 10 seconds and redelivers while the first handler is still running. Set the
  subscription's `--ack-deadline` (600 seconds at most) above `handlerTimeoutMs`, so Werken answers
  500 before Pub/Sub stops waiting. Werken refuses a `handlerTimeoutMs` above 600000.
- **Cloud Run request timeout above `push.handlerTimeoutMs`.** Otherwise Cloud Run cuts the request
  off first, and the failure Pub/Sub sees has no Werken log line to explain it.
- **Memory for the largest message, times concurrency.** A large message peaks at a few times
  `maxBodyBytes` per concurrent request, because the raw body, the parsed envelope and the decoded
  data are held at once. Size memory for that times `--concurrency`, or lower `maxBodyBytes` if
  your messages are smaller.

```bash
gcloud run deploy shipment-worker --image "$IMAGE" --region europe-west1 \
  --no-allow-unauthenticated \
  --cpu-throttling \
  --min-instances 0 \
  --concurrency 10 \
  --max-instances 5 \
  --timeout 120 \
  --memory 1Gi \
  --set-env-vars WERKEN_DELIVERY=push
```

`--cpu-throttling` is request-based billing. `gcloud run services update` takes the same flags for an
existing service. Concurrency times max instances is the most deliveries that run at once.

With in-app auth off, the `subscription` metric label and the span name come from the request body,
so whoever can reach the route chooses them. Cloud Run IAM keeps that to Pub/Sub; enabling in-app
auth or setting `push.allowedSubscriptions` bounds it in the application as well.

[`examples/push-infrastructure`](examples/push-infrastructure) has Terraform and the equivalent
`gcloud` commands.

### Every push subscription needs a dead-letter policy

Push has no permanent-failure status: Werken's 400 and 500 both mean "retry". Poison messages reach
a dead-letter topic only through the subscription's own dead-letter policy
(`max_delivery_attempts`). Without one, a message that never succeeds is retried until it expires.
Werken's `deadLetterTopic` still applies to terminal outcomes Werken decides itself, such as
`TerminalEventError`.

### Telemetry

A pushed message produces the same consumer span, log line and metrics as a pulled one. The
producer's `ce-traceparent` is the span's parent when present, since it joins the event's own trace,
and the active span (the HTTP server span for the request) becomes a link so the request stays
reachable. With no traceparent the active span is the parent and nothing is linked. The link also
applies in pull mode when a span happens to be active.

- Push-only series carry `delivery="push"`, and spans carry `werken.delivery`. Pull series have no
  `delivery` attribute, so existing dashboards are unchanged.
- `werken.push.rejected` counts requests answered before reaching the pipeline, by `status` and
  `reason`.
- Spans carry `messaging.operation.type` and, when known,
  `messaging.gcp_pubsub.message.delivery_attempt`.

Under request-based billing CPU is throttled between requests, so batched exports can stall and be
lost. On SIGTERM a push instance force-flushes the tracer and meter providers, bounded to 5 seconds
or `shutdownDrainTimeoutMs`, whichever is lower. Spans and metrics produced between deliveries are
otherwise exported only when the exporter's schedule fires while CPU is allocated, so expect them
late, or at shutdown. Logs go through Nest's `Logger` and are not part of this flush.

### Shutdown in a hybrid app

On SIGTERM, `enableShutdownHooks` calls `app.close()`, which works in this order:

1. **`onModuleDestroy` hooks run.** Your providers are torn down first, so a handler still running
   may find its database pool closed. Keep teardown in `onApplicationShutdown`, or make it tolerate
   late calls.
2. **The HTTP server closes.** It refuses new connections at once and waits for in-flight push
   requests, which `handlerTimeoutMs` bounds. Each connection that had a request in flight then sits
   out its keep-alive idle time (Node's `keepAliveTimeout`, 5 seconds by default) before the close
   completes.
3. **Only then does the transport close.** It drains anything still in flight, up to
   `shutdownDrainTimeoutMs`, and flushes telemetry.

So on this path push deliveries do not see a 503: new connections are refused instead, which
Pub/Sub retries like any other failure. The 503, drain and flush sequence happens when
`transport.close()` runs while the HTTP server is still serving.

Cloud Run allows about 10 seconds between SIGTERM and stopping the instance. In-flight handlers plus
keep-alive idle time can delay the telemetry flush past that, and whatever it had not exported is
lost. To stay inside the grace period:

- **Pass `forceCloseConnections: true` to `NestFactory.create`.** Nest then destroys open sockets
  when it closes the server, so there is no keep-alive wait. It destroys sockets with a request in
  flight too: Pub/Sub sees a dropped connection and redelivers, while the handler runs on and the
  transport still drains it, so if it finishes, its idempotency marker turns the redelivery into a
  duplicate.
- **Keep handler run time well inside the grace period**, rather than counting on
  `handlerTimeoutMs` (60 seconds by default) to bound shutdown.

### IAP and internal ingress

Push requests carry a Google OIDC token, not an IAP session, so a service protected by IAP cannot
receive them. Run a separate event-receiver service for such a product. Whether a same-project push
reaches a service with **internal ingress** is not verified by this change; test it before relying
on it.

## Documentation

| Guide                                                            | What it covers                                               |
| ---------------------------------------------------------------- | ------------------------------------------------------------ |
| [Migrating an existing consumer](docs/migration.md)              | What to delete, and the one behaviour change that bites      |
| [Werken vs. Nest microservices](docs/vs-nestjs-microservices.md) | Every difference, with the source that proves it             |
| [Idempotency schema](docs/idempotency-schema.sql)                | DDL for your own migration pipeline                          |
| [Worked example: minimal](examples/minimal-consumer)             | A 13-line handler with tests that need no GCP                |
| [Worked example: advanced](examples/advanced-consumer)           | Avro, Postgres idempotency, wildcard routing, dead-lettering |
| [Worked example: publisher](examples/publisher)                  | The writing side: `createEventPublisher`, ordering, batches  |

---

## Idempotency

Pub/Sub is **at-least-once**. Even with exactly-once _delivery_ enabled, exactly-once _processing_
is not something a broker can give you, so Werken records which events it has already handled.

> **Handlers must remain idempotent regardless.** The store narrows the window; it does not close
> it. See [what the store does and does not guarantee](#what-the-store-does-and-does-not-guarantee).

### The port

Everything plugs in through one interface:

```ts
interface IdempotencyStore {
  tryRecord(key: IdempotencyKey, ttlMs: number, ctx: CloudEventContext): Promise<boolean>;
  has(key: IdempotencyKey, ctx: CloudEventContext): Promise<boolean>;
}
```

For Postgres you do not implement that. Use the built-in SQL store, which has **no database driver
dependency** — it needs exactly one operation:

```ts
interface SqlExecutor {
  execute(sql: string, params: readonly unknown[]): Promise<{ rowCount: number }>;
}
```

`rowCount` is **the number of rows the statement returned**. The store issues a `SELECT` and an
`INSERT … RETURNING`, so that is the only thing an adapter ever has to report — for most drivers,
`rows.length`.

> **This is the one thing to get right.** The failure is silent, not loud, and it goes both ways:
>
> - An adapter that always returns `0` makes `has` report every message as new, so **de-duplication
>   is off** — every duplicate is reprocessed. `tryRecord` then reports every write as already
>   present, so each message also logs a spurious duplicate warning.
> - An adapter that always returns a **positive** count is the dangerous one: `has` reports every
>   message as already processed, so every message is acked **without the handler ever running**.
>
> The snippets below were checked against each driver's actual type definitions, not written from
> memory.

### Schema

Werken never runs DDL. Copy [`docs/idempotency-schema.sql`](docs/idempotency-schema.sql) into your
own migration pipeline. Pruning expired rows is also yours to schedule — `pruneExpiredSql(table?)`
returns the statement.

### Wiring it up

```ts
new WerkenPubSubTransport({
  projectId: process.env.GCP_PROJECT_ID!,
  subscription: process.env.PUBSUB_SUBSCRIPTION!,
  idempotency: {
    consumer: 'order-projections', // identifies THIS consumer in the key
    executor: () => myExecutor, // resolved per message — see below
    table: 'werken_processed_events', // optional
  },
});
```

`consumer` is part of the key on purpose: two services consuming the same event must each process
it once, not once between them.

The full key is `(consumer, ce-source, ce-id)`, and the last two are whatever the producer wrote.
Pub/Sub does not attest who published a message, so **every principal that can publish to a topic
is fully trusted to choose those values**: one that reuses another producer's `ce-source` and
`ce-id` can get that producer's real event skipped as a duplicate on every subscription that reads
the topic. When producers are not mutually trusted, give each its own topic, or scope publish IAM so
each can only reach its own.

Concurrent deliveries that share a key are also coalesced **in process, whether or not a store is
configured**: while one delivery of `(consumer, ce-source, ce-id)` is being handled, another arriving
at the same instance waits for it and takes its outcome, without running the handler. That closes the
check-then-record window for Pub/Sub's own concurrent redeliveries. It also means a producer that
reuses a `ce-id` across distinct events — a CloudEvents contract violation — can have the second
one acked unprocessed if both are in flight together, even with no store at all.

The executor is resolved **per message**, which is what lets you move from Mode A to Mode B later
without changing anything else.

---

## SQL adapters

Five lines each. Every snippet is complete — imports and construction included.

### node-postgres (`pg`)

`QueryResult.rowCount` is typed `number | null`, so the `?? 0` is load-bearing.

```ts
import { Pool } from 'pg';
import type { SqlExecutor } from '@werken/nestjs-google-pubsub';

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
// Required, not optional: pg emits 'error' when an idle pooled client loses its backend, and with
// no listener that throws and kills the worker without draining. The pool replaces the client.
pool.on('error', (error) => console.error('idle Postgres client failed', error));

const executor: SqlExecutor = {
  execute: async (sql, params) => {
    const result = await pool.query(sql, params as unknown[]);
    return { rowCount: result.rowCount ?? 0 };
  },
};
```

### Kysely

**Do not use `numAffectedRows` here.** Kysely's own typings say it is "defined for insert, update,
delete and merge queries" — it is `undefined` for the `SELECT` that `has()` issues, so
`Number(numAffectedRows ?? 0)` would silently disable de-duplication. `rows.length` is correct for
both statements, because both `RETURN`.

```ts
import { CompiledQuery, Kysely, PostgresDialect } from 'kysely';
import type { SqlExecutor } from '@werken/nestjs-google-pubsub';

const db = new Kysely<never>({ dialect: new PostgresDialect({ pool }) });

const executor: SqlExecutor = {
  execute: async (sql, params) => {
    const result = await db.executeQuery(CompiledQuery.raw(sql, params as unknown[]));
    return { rowCount: result.rows.length };
  },
};
```

### Drizzle

**`sql.raw()` takes a string and nothing else** — it cannot bind `$1`, so building the statement
with it would force string interpolation. Go through `db.$client`, which is the underlying driver,
and note the two drivers return genuinely different shapes.

With **node-postgres** (`$client` is a `pg` `Pool`):

```ts
import { drizzle } from 'drizzle-orm/node-postgres';
import type { SqlExecutor } from '@werken/nestjs-google-pubsub';

const db = drizzle(process.env.DATABASE_URL!);

const executor: SqlExecutor = {
  execute: async (sql, params) => {
    const result = await db.$client.query(sql, params as unknown[]);
    return { rowCount: result.rowCount ?? 0 };
  },
};
```

With **postgres-js** (`$client` is a `postgres` instance; the result is a `RowList`, which is an
array that also carries `.count`):

```ts
import { drizzle } from 'drizzle-orm/postgres-js';
import postgres from 'postgres';
import type { SqlExecutor } from '@werken/nestjs-google-pubsub';

const db = drizzle(postgres(process.env.DATABASE_URL!));

const executor: SqlExecutor = {
  execute: async (sql, params) => {
    const rows = await db.$client.unsafe(sql, params as never[]);
    return { rowCount: rows.count };
  },
};
```

> `.count` and `.length` agree here only because both statements `RETURN` rows. For an `INSERT`
> without `RETURNING`, postgres-js gives `.length === 0` but a correct `.count` — which is exactly
> how this goes subtly wrong if the SQL is ever changed.

### Prisma

**Use `$queryRawUnsafe`, not `$executeRawUnsafe`.** `$executeRawUnsafe` returns an affected-row
count but cannot run the `SELECT` that `has()` issues. Since both statements `RETURN` rows,
`$queryRawUnsafe` handles both.

```ts
import { PrismaClient } from '@prisma/client';
import type { SqlExecutor } from '@werken/nestjs-google-pubsub';

const prisma = new PrismaClient();

const executor: SqlExecutor = {
  execute: async (sql, params) => {
    const rows = await prisma.$queryRawUnsafe<unknown[]>(sql, ...params);
    return { rowCount: rows.length };
  },
};
```

### TypeORM

`dataSource.query()` returns **raw rows, not a count** — there is no `affected` property on it. With
`RETURNING` on both statements, `rows.length` is the answer. (`QueryRunner.query(sql, params, true)`
returns a structured result with `affected`, but you do not need it here.)

```ts
import { DataSource } from 'typeorm';
import type { SqlExecutor } from '@werken/nestjs-google-pubsub';

const dataSource = await new DataSource({
  type: 'postgres',
  url: process.env.DATABASE_URL,
}).initialize();

const executor: SqlExecutor = {
  execute: async (sql, params) => {
    const rows = await dataSource.query<unknown[]>(sql, params as unknown[]);
    return { rowCount: rows.length };
  },
};
```

---

## Non-SQL stores

Redis and MongoDB **do not use `SqlExecutor`**. There is no SQL to execute, so implement
`IdempotencyStore` directly — both methods, `tryRecord` and `has`.

### Redis — `SET NX` with a TTL

`SET key value NX PX ttl` returns `"OK"` when it set the key and `null` when it already existed,
which is precisely `tryRecord`'s contract. The TTL is on the key itself, so expiry needs no pruning
job.

```ts
import { createClient } from 'redis';
import { idempotencyKeyToString } from '@werken/nestjs-google-pubsub';
import type { IdempotencyStore } from '@werken/nestjs-google-pubsub';

const redis = createClient({ url: process.env.REDIS_URL });
await redis.connect();

const store: IdempotencyStore = {
  tryRecord: async (key, ttlMs) =>
    (await redis.set(`werken:${idempotencyKeyToString(key)}`, '1', { NX: true, PX: ttlMs })) ===
    'OK',
  has: async (key) => (await redis.exists(`werken:${idempotencyKeyToString(key)}`)) === 1,
};
```

Redis can never support Mode B: there is no shared transaction with your business write.

### MongoDB — unique index and duplicate-key errors

Insert into a collection with a unique index on the key and treat error code `11000` (duplicate key)
as "already processed". A TTL index on `expiresAt` handles expiry, so again no pruning job.

```ts
// One-off, in your migrations:
//   db.werken_processed_events.createIndex({ key: 1 }, { unique: true })
//   db.werken_processed_events.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 })
import { MongoClient } from 'mongodb';
import { idempotencyKeyToString } from '@werken/nestjs-google-pubsub';
import type { IdempotencyStore } from '@werken/nestjs-google-pubsub';

const collection = (await new MongoClient(process.env.MONGO_URL!).connect())
  .db()
  .collection('werken_processed_events');

const store: IdempotencyStore = {
  tryRecord: async (key, ttlMs) => {
    try {
      await collection.insertOne({
        key: idempotencyKeyToString(key),
        expiresAt: new Date(Date.now() + ttlMs),
      });
      return true;
    } catch (error) {
      if ((error as { code?: number }).code === 11000) return false; // duplicate key
      throw error;
    }
  },
  has: async (key) =>
    (await collection.countDocuments({ key: idempotencyKeyToString(key) }, { limit: 1 })) > 0,
};
```

Unlike Redis, MongoDB _can_ reach Mode B through a session/transaction.

Pass either one as `idempotency: { consumer, store }`. `store` and `executor` are mutually
exclusive — supplying both throws at startup rather than silently picking one.

---

## What the store does and does not guarantee

### Mode A — best-effort de-duplication (what you get today)

Return a pool-backed executor. The dedup insert runs in **its own transaction**, separate from
whatever your handler wrote.

**Mode A does not eliminate duplicate processing.** The pipeline records the marker after your
handler succeeds and before the ack. If the process dies in that window, the side effect has
happened but the marker has not — and the redelivery runs your handler again.

Recording earlier would be worse: a marker written before the handler would silently swallow a
message whose handler then failed. Neither ordering is safe, because at-least-once delivery does not
admit a safe one.

### Mode B — transactional inbox (later)

Return an executor scoped to the transaction your handler is about to use, so the dedup insert
commits atomically with the business write. Same `SqlExecutor`, same config shape — only what your
`executor` callback hands back changes.

> Mode B is not wired up yet. The port is shaped for it; the pipeline still calls `tryRecord` after
> the handler returns, which means the handler's transaction must still be open at that point for
> the two writes to be atomic. That sequencing is unresolved.

> The producer-side dual — making a publisher's events survive a republish with their identity
> intact — is [the transactional outbox](#transactional-outbox), and that _is_ supported. It does
> not unblock Mode B; the two are independent.

### Therefore

**Handlers must be idempotent regardless of which mode you use, and regardless of whether
exactly-once delivery is enabled on the subscription.** Exactly-once delivery is a guarantee about
_delivery_, not about _processing_. Werken narrows the duplicate window; your handler closes it.

---

## Routing

`@EventPattern` matches on the CloudEvents `ce-type`, in three shapes:

| Pattern                       | Matches                                                                                      |
| ----------------------------- | -------------------------------------------------------------------------------------------- |
| `com.example.order.placed.v1` | exactly that type                                                                            |
| `com.example.*`               | one or more trailing segments — `com.example.a` and `com.example.a.b`, but not `com.example` |
| `*`                           | anything                                                                                     |

**Exactly one handler runs per message.** Exact beats wildcard; among wildcards the longest literal
prefix wins; the catch-all is last. Precedence does not depend on registration order.

Three failures are deliberately made loud at startup rather than left to production:

- **Two handlers for one pattern.** Nest chains duplicate event handlers, so the second would
  register successfully and then never run. Werken refuses to start instead.
- **A wildcard anywhere but the final segment.** `com.*.thing` is rejected, because a pattern that
  silently never matches is much harder to notice than a boot error.
- **A `@MessagePattern` handler.** Nest registers request/response and event handlers into the same
  map. This transport carries events and has no reply path, so such a handler would run and have its
  return value discarded. Use `@EventPattern`.

---

## Schemas

Werken resolves the **writer** schema by revision from the Pub/Sub Schema Service and decodes it
into the compiled **reader** type your service imports:

```ts
schemaRegistry: {
  readerTypeFor: (schemaName) => readerTypes[schemaName],
  strict: true, // default — fail closed rather than guess
}
```

Behaviour that matters:

- **Cached by revision id, never by schema name.** Producers move between revisions independently, so
  a name-keyed cache would decode new bytes against a stale writer schema — silent corruption rather
  than a loud failure.
- **Single-flight.** Concurrent misses on one revision make a single Schema Service call, not one per
  in-flight message. Failures are not cached, so a transient outage cannot pin a revision.
- **Bounded.** LRU plus TTL, so corrections get picked up.
- **An unknown revision is normal**, not an error — a producer rolling out ahead of its consumers is
  the expected steady state. Logged at debug.
- **`strict` covers one failure, not all of them.** It decides what happens when the writer schema
  cannot be _fetched_ — a Schema Service outage, a timeout, a client without schema support.
  `strict: false` decodes the body as plain JSON in that case, trading correctness
  for availability. It does **not** loosen anything else: a missing reader type, a definition that is
  not valid Avro, and a writer the reader cannot resolve stay fatal whatever `strict` says, because
  there the schema is known and the message still cannot be read correctly.
- **The `strict: false` fallback is JSON-only, and hands over the wire form.** A BINARY body is Avro
  binary, which plain JSON cannot read, so on a BINARY topic an unfetchable schema still takes
  `validation.onSchemaUnavailable`. On a JSON topic the handler gets Avro JSON as-is: a nullable
  union arrives as `{"string": "v"}` rather than `"v"`, and `bytes`, `fixed` and `long` fields are not
  converted. Handlers on such schemas must tolerate both forms while the fallback is active.
- **An unfetchable writer schema nacks, it does not dead-letter.** With `strict` left on, or on a
  BINARY topic, that failure reaches the pipeline as `WriterSchemaUnavailableError` and takes
  `validation.onSchemaUnavailable` (default `nack`) rather than `onDecodeFailure`. Nothing is known
  to be wrong with the message, so redelivering costs a retry while dead-lettering costs a manual
  redrive of everything in flight during the outage.
- **A writer schema that does not exist dead-letters.** When the Schema Service answers NOT_FOUND,
  the reference cannot become valid on redelivery: on a schema-attached topic Pub/Sub validated the
  message against that revision, so it has been deleted since; on a topic without a schema, Pub/Sub
  sets no schema attributes, so the reference did not come from Pub/Sub. It fails as a decode failure and takes
  `validation.onDecodeFailure` (default `dead-letter`), whatever `strict` says.
- **Schema metadata is all-or-nothing.** On a schema-attached topic Pub/Sub sets the schema name,
  revision and encoding together, so a partial set is rejected rather than treated as an
  unschematised topic, and an encoding that is neither `JSON` nor `BINARY` is rejected rather than
  guessed at.
- **Schema metadata is checked, not trusted.** Pub/Sub reserves attribute keys beginning with `goog`
  and rejects a publish that sets one, so in production the `googclient_schema*` attributes come
  from Pub/Sub. The emulator does not enforce that: on a topic with **no** schema it delivers
  publisher-set values as sent. So, whatever the broker, each one must have the shape Pub/Sub gives it — a name of the
  form `projects/<project>/schemas/<schema>`, a plain revision id, and exactly `JSON` or `BINARY` —
  and a message that fails is malformed: it takes `validation.onDecodeFailure` (default
  `dead-letter`), not `onSchemaUnavailable`, since redelivering it can never help.
- **Match the full schema name in `readerTypeFor`.** A shape check cannot tell a well-formed but
  bogus schema reference from a real one, and the name is what picks the writer schema a body
  is read against. Look the name up exactly, as above, rather than matching a suffix.

> ⚠️ **Pub/Sub's `JSON` encoding is Avro JSON, not plain JSON.** A nullable union is
> `{"string":"SCL"}`, not `"SCL"`, and plain JSON is _rejected_ outright by a schema-attached topic.
> Prefer non-null fields with defaults over nullable unions: it keeps payloads readable and evolves
> more cleanly. This was verified empirically — the integration tests publish both forms.

---

## Sharing a development project

Pub/Sub delivers each message to **exactly one** subscriber of a subscription. When several
developers point at the same dev project and the same subscription, they consume each other's
messages. Nothing errors — it presents as flaky, intermittent delivery, and it reliably costs
someone an afternoon before they work out what is happening.

`resourcePrefix` gives each developer their own resource names inside the shared project:

```ts
new WerkenPubSubTransport({
  projectId: process.env.GCP_PROJECT_ID!,
  subscription: 'orders-consumer',
  deadLetterTopic: 'orders-dead-letters',
  // Recommended: the developer's username, from the environment.
  resourcePrefix: process.env.WERKEN_RESOURCE_PREFIX,
});
```

With `WERKEN_RESOURCE_PREFIX=alice` that consumer subscribes to `alice-orders-consumer` and
dead-letters to `alice-orders-dead-letters`.

The prefix is applied to whatever each side names — a consumer's `subscription` and
`deadLetterTopic`, a publisher's resolved topic. Those are different resources, so scoping one side
without deciding what the other does is how you get a consumer that looks configured and receives
nothing. Pick one of the two topologies below; mixing them does not work.

### This is for shared development projects only

- **Unset or empty is a no-op**, and that is the production path. With no prefix, names are passed
  through untouched and not validated — they are yours, not ours to police.
- **It refuses to run in production.** Setting `resourcePrefix` while `NODE_ENV=production` fails at
  startup, because a scoped production consumer subscribes to a name nothing publishes to and
  silently receives nothing forever. `allowUnsafeResourcePrefix: true` overrides this if you really
  mean it.
- **It logs at WARN on startup**, naming the resolved resources. Silent name rewriting is exactly
  what costs an hour to diagnose when someone forgets the env var is set in their shell.
- **The resolved name is what gets reported**, not the one you configured. `ctx.subscription`, the
  `subscription` label on metrics, and the `werken-dl-source-subscription` provenance attribute all
  read `alice-orders-consumer`, so diagnostics name the resource that actually delivered the message.
- **Invalid prefixes fail at startup**, not at first publish, with the full resolved name in the
  error. Pub/Sub names must be 3-255 characters, start with a letter, avoid a leading `goog`, and
  use only letters, digits, `-`, `.`, `_`, `~`, `+` or `%`.

### Topology 1: shared topic, per-developer subscriptions

Prefix the **consumer only**, and leave `resourcePrefix` unset on the publisher so it keeps writing
to the shared `orders`. Every developer's subscription hangs off that one topic, which is what lets
each of them receive their own copy of the same events — including whatever a shared producer, or a
teammate, publishes.

```bash
PREFIX="$USER"
gcloud pubsub topics create "$PREFIX-orders-dead-letters" --project "$GCP_PROJECT_ID"
gcloud pubsub subscriptions create "$PREFIX-orders-consumer" \
  --topic orders --project "$GCP_PROJECT_ID"
```

This is the usual choice: it solves the problem this section opened with — several developers
stealing messages from one another's subscription — while keeping one shared stream of events.

### Topology 2: fully isolated publisher and consumer

Set the same prefix on **both** sides, and attach each scoped subscription to the **matching scoped
topic**. A developer then sees only the events they published themselves, which is what you want for
a test that must not be perturbed by anyone else's traffic.

```bash
PREFIX="$USER"
gcloud pubsub topics create "$PREFIX-orders" "$PREFIX-orders-dead-letters" --project "$GCP_PROJECT_ID"
gcloud pubsub subscriptions create "$PREFIX-orders-consumer" \
  --topic "$PREFIX-orders" --project "$GCP_PROJECT_ID"
```

> **The failure mode both topologies exist to avoid** is a scoped subscription attached to a topic
> nothing publishes to: a prefixed publisher writing to `alice-orders` while `alice-orders-consumer`
> reads the shared `orders`, or the reverse. Neither errors. The consumer starts, reports healthy,
> and receives nothing.

### You must create the scoped resources yourself

**Werken never provisions topics or subscriptions** — that belongs in Terraform or your platform
catalogue, in dev as much as in production. If the scoped subscription does not exist, startup fails
naming the exact resource that is missing rather than sitting there healthy and idle.

---

## Testing

The harness runs your real module through real Nest DI and the real pipeline. Only the broker is
in-memory: no network, no credentials, no emulator.

```ts
const harness = await createWerkenTestHarness({
  module: WorkerModule,
  overrides: [{ provide: ShipmentLookup, useValue: fakeShipments }],
});

await harness.emit('com.example.shipment.ready.v1', payload, { subject: 'known-1' });

expect(harness.acked).toHaveLength(1);
expect(harness.deadLettered).toHaveLength(0);
```

Also available: `emitRaw(attributes, body)` for envelope-level tests, `drain()` to simulate
shutdown, deterministic clock injection via `now`, and `get(token)` to reach into the module.

To run the same tests over push delivery, pass `delivery: 'push'` or set
`WERKEN_HARNESS_DELIVERY=push`. The harness then starts a real Nest HTTP app on a loopback port,
mounts the route with `useWerkenPush` and POSTs each emitted message to it, wrapped by default
(`pushFormat: 'unwrapped'` for the other format). A 2xx counts as an ack, anything else as a nack.
The harness configures `push.auth: { enabled: false }`, since it sends no Pub/Sub token.
Push mode needs `@nestjs/platform-express` installed; the harness does not import it, Nest loads it
when the app is created, and if it is missing Nest logs the package to install and exits the test
process. `WERKEN_DELIVERY` is deliberately ignored by the harness, so a variable left set in your
shell cannot change what a test exercises.

For anything that talks to a real dependency, use an integration test — the Pub/Sub emulator
supports schemas, so schema resolution, dead-lettering and publishing can all be exercised end to
end without a GCP project.

---

## Publishing

```ts
const publisher = createEventPublisher({
  source: 'https://example.com/orders',
  client: new PubSub({ projectId }),
  topicResolver: (type) => topicMap[type],
  encode: (type, data) => Buffer.from(readerTypes[type].toString(data)), // Avro JSON
});

await publisher.publish({
  type: 'com.example.order.placed.v1',
  data: { orderId: 'abc' },
  subject: 'abc',
});
```

`encode` returning bare bytes declares `application/json`, which is right for the Avro-JSON case
above. For anything else, say so — otherwise a standards-aware consumer picks its decoder from a
lie:

```ts
const publisher = createEventPublisher({
  source: 'https://example.com/orders',
  client: new PubSub({ projectId }),
  topicResolver: (type) => topicMap[type],
  encode: (type, data) => ({
    data: protobufFor(type).encode(data).finish(),
    datacontenttype: 'application/protobuf',
  }),
});
```

The publisher generates a time-ordered UUIDv7 `ce-id`, stamps `ce-time` and `ingestiontime`
separately, lifts `traceparent` from the ambient OpenTelemetry context, and resolves the destination
topic from the event type. One `Topic` is built per destination and reused, so the SDK's own
batching actually engages.

`id` and `ingestiontime` can both be supplied on the request when those defaults are wrong — which
is what a [transactional outbox](#transactional-outbox) needs, since its events are minted in one
transaction and published by a relay some time later. Supplying an empty `id` throws rather than
quietly generating one: a caller who believes they pinned an id and did not is worse off than one
who never tried.

### Ordering

Ordering is **off** unless you ask for it. With `ordering: true` the publisher derives each message's
ordering key from `subject` (an explicit `orderingKey` on the request still wins), and builds its
`Topic` with `messageOrdering` — which declares the intent, though the SDK builds its ordered queue
from each message's key regardless (in 6.x it reads the option only to refuse publish hedging):

```ts
const publisher = createEventPublisher({
  source: 'https://example.com/orders',
  client: new PubSub({ projectId }),
  topicResolver: (type) => topicMap[type],
  ordering: true, // without this, `subject` is not used as an ordering key
});
```

Without `ordering: true`, `subject` is not used as an ordering key — but an explicit `orderingKey` on
the request still is. The SDK builds its ordered queue from the key on the message alone, so those
publishes are serialised per key and the key is suspended if one fails, exactly as with
`ordering: true`. All the flag changes is whether Werken derives the key from `subject` for you.

Ordered **delivery** is a separate matter: it needs message ordering enabled on the **subscription**,
a broker-side setting Werken does not manage. Without it you get ordered publishing and unordered
delivery — and the publish succeeds all the same, with no error to notice.

#### When a keyed publish fails

Pub/Sub suspends an ordering key the moment a publish on it fails with a non-retryable error. The
SDK then rejects every message already queued on that key **and every future one**, until the key is
explicitly resumed. Werken resumes it for you — but resuming is not the whole story:

> **Retry the failures before publishing anything further on that key.** A resumed key accepts new
> messages immediately, so a message published after the failure can go out ahead of the one that
> failed. Werken cannot sequence that for you; only the caller knows what the failed message was.

An outbox relay gets this right without trying: it claims rows in id order and republishes the
unmarked ones on the next tick, so a failed message is always re-sent before anything behind it. An
ad-hoc caller does not, and has to order the retry itself.

The resume happens **after the whole batch has settled**, not from the failing publish's own error
path. Within one `publishBatch` every message that reaches the SDK is queued before the first
failure is observable, so resuming earlier could release a later message in that same batch ahead
of the one that failed — the exact inversion `ordering` was turned on to prevent.

A publish can also fail **before** anything reaches the SDK: an unresolvable topic, an empty `id`,
a throwing `encode`, a `datacontenttype` that is not a media type. Nothing is queued then, so
nothing suspends the key and the SDK has nothing to hold the key's later messages behind.
`publishBatch` holds them back itself: later same-batch requests on that key are not attempted and
land in `failures` with an `OrderingKeyBlockedError` as their `cause`, naming the request that
blocked the key. When the failed request's topic resolved, the hold covers that one (topic, key)
stream — the same key on another topic is a different stream and is not held. When the topic never
resolved, the stream cannot be named, so the key is held on every topic: a false hold is a
retryable failure, a false pass is a silent inversion.

That guarantee is per batch. A `publish` issued concurrently on the same key from elsewhere in the
process is not sequenced against it, so the resume can release that one ahead of the failure you are
about to retry — which is the case the caveat above exists to cover.

Resuming needs `resumePublishing` on the `Topic`. The real SDK has it; a custom `createClient`
returning a `TopicLike` without it still typechecks, and the key simply stays suspended.

### Batches

`publishBatch` issues every publish before awaiting any — in request order, which together with
[holding back keys that failed pre-broker](#when-a-keyed-publish-fails) is what preserves ordering
per ordering key — and returns the message ids:

```ts
const ids = await publisher.publishBatch([
  { type: 'com.example.order.placed.v1', data: { orderId: 'abc' }, subject: 'abc' },
  { type: 'com.example.order.placed.v1', data: { orderId: 'def' }, subject: 'def' },
]);
```

Pub/Sub has no multi-message transaction, so a batch can fail part-way with the earlier messages
already published and impossible to unsend. That throws `PartialPublishError`, which names both
sides so you can retry **only** the failures — retrying the whole batch would duplicate everything
that already went out:

```ts
try {
  await publisher.publishBatch(requests);
} catch (error) {
  if (error instanceof PartialPublishError) {
    error.published; // [{ index, messageId }] — already sent, do not resend
    error.failures; // [{ index, type, cause }] — safe to retry
    for (const { cause } of error.failures) {
      if (cause instanceof OrderingKeyBlockedError) {
        // Held back, not broken: this request was never attempted and there is nothing
        // to fix on it. Retrying the failures in index order clears it along with the
        // failure that blocked it.
        cause.orderingKey; // the held stream
        cause.blockedBy; // { index, type } of the request whose failure blocked it
      }
    }
  }
  throw error;
}
```

Requests that failed before reaching the broker — an unresolvable topic, an empty `id`, a throwing
`encode` — land in `error.failures` alongside broker rejections, and so do the requests
`publishBatch` [declined to attempt](#when-a-keyed-publish-fails) because such a failure blocked
their ordering key; those carry an `OrderingKeyBlockedError` as their `cause`. `publishBatch`
throws `PartialPublishError` whenever anything failed, including when _nothing_ succeeded. So that
one `catch` is the complete recovery path; there is no second thrown type to handle — and retrying
the failures in index order re-sends every key's stream in order.

### Transactional outbox

A service cannot publish to Pub/Sub and commit to its database atomically. The outbox pattern works
around that: write the state change and an outbox row in **one** transaction, then let a separate
relay publish the unpublished rows.

The relay publishes first and marks second. That order is deliberate — it guarantees duplicates and
forbids loss, and duplicates are the recoverable direction. What makes them harmless is generating
the CloudEvents id **inside the ingest transaction** and storing it on the row, so a relay that
crashes between publishing and marking republishes under the _same_ `ce-id` and consumer
de-duplication collapses the two into one. Leave the id to be generated at publish time and that
republish is a second, distinct event that nothing suppresses.

**Ingest** — one transaction, and the id is part of the row:

```ts
await sql.transaction(async (tx) => {
  await tx.query('update orders set status = $2 where id = $1', [orderId, 'placed']);
  await tx.query(
    'insert into outbox (event_id, type, subject, payload, created_at) values ($1, $2, $3, $4, now())',
    [uuidv7(), 'com.example.order.placed.v1', orderId, JSON.stringify({ orderId })],
  );
});
```

**Relay** — claim, publish, mark:

```ts
await sql.transaction(async (tx) => {
  const { rows } = await tx.query(
    `select id, event_id, type, subject, payload, created_at
       from outbox
      where published_at is null
      order by event_id
      limit 100
        for update skip locked`,
  );
  if (rows.length === 0) return;

  const requests = rows.map((row) => ({
    id: row.event_id, // the whole point: stable across a republish
    type: row.type,
    subject: row.subject,
    data: row.payload,
    ingestiontime: row.created_at, // when the platform learned of it, not when the relay got to it
  }));

  let publishedRows = rows;
  try {
    await publisher.publishBatch(requests);
  } catch (error) {
    if (!(error instanceof PartialPublishError)) throw error;
    // `index` is the position in `requests`, which is the position in `rows`. This is what the
    // index is for: without it there is no way to tell which rows reached the topic, and the only
    // safe fallback would be to mark none and republish the whole batch — duplicating everything
    // that already went out.
    publishedRows = error.published.map(({ index }) => rows[index]);
  }

  if (publishedRows.length > 0) {
    await tx.query('update outbox set published_at = now() where id = any($1)', [
      publishedRows.map((row) => row.id),
    ]);
  }
});
```

Rows that failed keep `published_at is null` and are claimed again on the next tick. Because the
claim is ordered by `event_id` and UUIDv7 sorts in generation order, a failed message is always
re-sent before anything queued behind it — which is exactly what the
[ordering caveat](#when-a-keyed-publish-fails) asks of you, satisfied for free by a single relay
instance.

`FOR UPDATE SKIP LOCKED` is what lets several relay replicas run without claiming the same rows, and
it trades that ordering property away: replica B skips the rows replica A has locked and publishes a
later message on the same key while A's failed ones wait for the next tick — and Pub/Sub does not
order across distinct publisher clients regardless. One relay keeps the ordering; several buy
throughput. Handlers still have to be idempotent: this narrows the duplicate window, it does not
close it.

### Extension attributes

`extensions` becomes `ce-*` Pub/Sub message attributes, and Pub/Sub's per-message attribute limits
are hard — they cannot be raised by a quota request:

| Limit                  | Value      |
| ---------------------- | ---------- |
| Attributes per message | 100        |
| Attribute key size     | 256 bytes  |
| Attribute value size   | 1024 bytes |

These are separate from the 10 MB message data limit. Two things eat into them before your first
extension: Werken's own envelope spends up to 11 of the 100 attributes — `ce-specversion`, `ce-id`,
`ce-source`, `ce-type`, `ce-datacontenttype`, `ce-subject`, `ce-time`, `ce-ingestiontime`,
`ce-dataschema`, `ce-traceparent`, `ce-tracestate` — and the `ce-` prefix costs 3 bytes of every
256-byte key. An event over any limit is refused by `publish()` before anything is sent.

**When structured metadata does not fit, move it into the payload.** Provenance records, quality
scores and completeness metrics are the usual culprits: they are objects, and `extensions` is
`Record<string, string>`, so the tempting move is to `JSON.stringify` one into a single attribute.

That works until the 1024 bytes run out, and it costs you something specific in the meantime: **a
Pub/Sub subscription filter cannot see inside a JSON string.** Filters match attributes by equality,
prefix and presence against whole values — there is no JSON parsing. Putting `{"tier":"gold"}` in
one attribute means no subscription can filter on the tier, which is precisely the capability binary
content mode exists to provide.

Keep in `extensions` what you might route or filter on: flat, small, and one value per attribute.
Put the rest in the body, where it is neither capped at 1024 bytes nor pretending to be filterable.

## Observability

One `CONSUMER` span named `{subscription} process`, continuing the producer's trace from
`ce-traceparent`, with child spans for decode and handler. The event type is on the span as the
`cloudevents.event_type` attribute rather than in its name, because a span name is a
low-cardinality aggregation key and `ce-type` is producer-controlled.

The coverage rule is simple: **a span for every message with a valid envelope, a metric for every
message.**

- **A message no handler matches** gets both. That is contract drift, and a span joining the
  producer's trace is how it gets noticed rather than silently acked.
- **An invalid envelope** gets metrics but no span: there is no envelope to trust, so nothing to
  parent a span on. It also shows up in the logs and, by default, in the dead-letter topic.

| Metric                          | Type            | Labels                  |
| ------------------------------- | --------------- | ----------------------- |
| `werken.messages.received`      | counter         | `route`, `subscription` |
| `werken.messages.outcome`       | counter         | `route`, `outcome`      |
| `werken.handler.duration`       | histogram       | `route`                 |
| `werken.decode.failures`        | counter         | `route`, `reason`       |
| `werken.schema.cache`           | counter         | `result`                |
| `werken.messages.inflight`      | up-down counter | `subscription`          |
| `werken.event.lateness`         | histogram       | `route`                 |
| `werken.event.lateness.skipped` | counter         | `route`, `reason`       |
| `werken.push.rejected`          | counter         | `status`, `reason`      |

`outcome` is `ack`, `nack`, `dead-letter`, `skipped_duplicate`, or `coalesced` for a delivery that
arrived while the same event was already being handled and shared its result. The span carries the same
value as `werken.outcome`; a nack also sets `werken.failure` to its cause (`handler-failed`,
`timed-out`, …) and marks the span as an error.

In push mode, `received`, `outcome`, `handler.duration`, `decode.failures`, `inflight`,
`event.lateness` and `push.rejected` also carry `delivery="push"`. Pull series have no `delivery`
label, so existing dashboards keep working. `werken.push.rejected` counts push requests turned away before
the pipeline: failed authentication, an undecodable request, a subscription not on the allow-list,
or an oversized body.

### Why `route` and not `ce-type`

`route` is the **pattern you registered** — `com.example.order.*`, or the exact type for an exact
registration. `ce-type` is chosen by the producer, and a wildcard route matches an open-ended set of
them, so labelling on it lets one misbehaving or dynamic producer mint unbounded metric series and
drive up your observability bill. Two bounded sentinels cover the rest:

| `route`       | Meaning                                           |
| ------------- | ------------------------------------------------- |
| `<unmatched>` | Valid envelope, but no registered pattern matched |
| `<invalid>`   | The envelope failed validation                    |

If you need per-type breakdown, take it from the span attribute, where high cardinality is expected
and priced accordingly.

`werken.event.lateness` (`now - ce-time`, in seconds) is deliberately included: for events that
routinely arrive long after they happened, the distribution of lateness is an operational signal in
its own right, not just a debugging aid. `ce-time` is the producer's claim, though, and only its
format is checked, so a lateness below zero or above 31 days (Pub/Sub's maximum retention) is left
out of the histogram — one wrong clock would otherwise skew it for good — and counted on
`werken.event.lateness.skipped` instead, with `reason` `future` or `too_old`.

Every pipeline log line carries `ce-id`, `ce-type`, `ce-source`, `ce-subject`, `deliveryAttempt` and
`messageId` as embedded JSON, which Cloud Logging parses into queryable fields.

> Spans only propagate if a `ContextManager` is registered — the OpenTelemetry Node SDK does this for
> you. Without one, `context.active()` always returns root and child spans come out unparented.

## Public API

Everything below is exported from `@werken/nestjs-google-pubsub`, documented here, and covered by
semver. The test harness is at `@werken/nestjs-google-pubsub/testing`.

| Consuming                                                          | Publishing                         | Dead-lettering                         | Idempotency                                                              |
| ------------------------------------------------------------------ | ---------------------------------- | -------------------------------------- | ------------------------------------------------------------------------ |
| `WerkenPubSubTransport`                                            | `createEventPublisher`             | `TerminalEventError`                   | `createSqlIdempotencyStore`                                              |
| `WerkenTransportOptions`                                           | `EventPublisherOptions`            | `PubSubDeadLetterPublisher`            | `InMemoryIdempotencyStore`, `NoopIdempotencyStore`                       |
| `CloudEventContext`, `IncomingMessage`                             | `PublishRequest`, `PublishOptions` | `DeadLetterPublisher`                  | `IdempotencyStore`, `IdempotencyKey`                                     |
| `EventHandler`, `Outcome`, `RejectionPolicy`                       | `EncodedPayload`                   | `DeadLetterRequest`, `DeadLetterStage` | `SqlExecutor`, `SqlIdempotencyStoreOptions`                              |
| `ValidationOptions`, `FlowControlOptions`, `SchemaRegistryOptions` | `PartialPublishError`              | `DEAD_LETTER_ATTRIBUTES`               | `idempotencyKeyToString`, `pruneExpiredSql`, `DEFAULT_IDEMPOTENCY_TABLE` |

Also for consuming: `WerkenExceptionFilter`, `useWerkenPush`, and for a custom
`push.auth.verifier`, `PushVerifierUnavailableError`: throw it when the verifier could not judge the
token, and the request gets a 503 instead of a 401.

Plus the errors worth catching by type — `SchemaDecodeError`, `WriterSchemaUnavailableError`,
`ResourcePrefixError`,
`InvalidPatternError`, `AmbiguousPatternError` — and the structural SDK types you need only if you
supply your own `createClient` or dead-letter publisher: `PubSubClientLike`, `SubscriptionLike`,
`TopicLike`, `SchemaLike`.

**What is deliberately not exported.** The engine — the message pipeline, pattern router, Avro
codec, schema revision cache, telemetry facade, context builder and resource-name helpers. They are
in `src/internal.ts`, which is absent from the package's `exports` map, so Node refuses to resolve
`@werken/nestjs-google-pubsub/internal` from an installed copy (`ERR_PACKAGE_PATH_NOT_EXPORTED`) —
this repo's own tests reach it through a build-time alias.

That is a deliberate 0.x decision. A published surface nothing documents is one nobody can change
safely, and it is cheaper to widen later than to narrow after people depend on it. If you need
something that is not here, open an issue and it gets exported with documentation and a test rather
than by accident.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Note that pnpm 11 does not run lifecycle scripts by default,
so git hooks need `pnpm run hooks:install` explicitly.

## Licence

MIT
