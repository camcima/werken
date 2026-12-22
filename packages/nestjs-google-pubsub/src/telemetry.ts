import type { Link, Meter, MeterProvider, Span, Tracer } from '@opentelemetry/api';
import type { DeliveryMode } from './options.js';
import { errorMessage } from './errors.js';
import { loadOtelApi } from './otel.js';
import type { Outcome } from './pipeline.js';

/** The envelope fields telemetry needs, so this module does not depend on the full type. */
interface TelemetryEnvelope {
  readonly id: string;
  readonly type: string;
  readonly source: string;
  readonly subject?: string;
  readonly traceparent?: string;
  readonly tracestate?: string;
}

interface MessageSpanInput {
  readonly envelope: TelemetryEnvelope;
  readonly subscription: string;
  readonly messageId: string;
  /** The registered pattern that matched, or a bounded sentinel when none did. */
  readonly route: string;
  /**
   * Pub/Sub's delivery attempt, 1-based. Pub/Sub reports it only for a subscription with a
   * dead-letter policy; the pipeline passes 1 otherwise, so the attribute is always set in practice.
   */
  readonly deliveryAttempt?: number;
}

export interface TelemetryOptions {
  /** Default true. When false, every call is a no-op with no OpenTelemetry involvement. */
  enabled?: boolean;
  serviceName: string;
  /** Injectable for tests; defaults to the globally registered provider. */
  meterProvider?: MeterProvider;
  /**
   * Default `'pull'`. Only `'push'` adds a `delivery` label, so every existing pull series and
   * dashboard keeps its exact label set instead of splitting into a second, unlabelled series.
   */
  delivery?: DeliveryMode;
}

type SchemaCacheResult = 'hit' | 'miss';

/** What a message span reads off its work: the pipeline's result, or its duplicate sentinel. */
type MessageSpanResult = string | { readonly outcome: string; readonly failure?: string };

export interface Telemetry {
  withMessageSpan<T extends MessageSpanResult>(
    input: MessageSpanInput,
    work: () => Promise<T>,
  ): Promise<T>;
  withChildSpan<T>(name: string, work: () => Promise<T>): Promise<T>;
  /**
   * Every metric below is labelled by `route` — the registered pattern, or a bounded sentinel for
   * a message that matched none. Never the raw `ce-type`: that is producer-controlled, and a
   * wildcard route matches an open-ended set of them, so labelling on it lets one misbehaving
   * producer mint unbounded metric series.
   */
  recordReceived(route: string, subscription: string): void;
  recordOutcome(route: string, outcome: Outcome | 'skipped_duplicate' | 'coalesced'): void;
  recordHandlerDuration(route: string, milliseconds: number): void;
  recordDecodeFailure(route: string, reason: string): void;
  recordSchemaCache(result: SchemaCacheResult): void;
  addInFlight(subscription: string, delta: number): void;
  /**
   * Records `now - occurredAt` in seconds, unless it is negative or beyond 31 days: `occurredAt` is
   * the producer's `ce-time`, so an implausible value is counted as skipped instead of recorded.
   */
  recordLateness(route: string, occurredAt: Date, now?: Date): void;
  /** Counts a push request refused before it reached the pipeline. `reason` is a fixed code. */
  recordPushRejected(status: number, reason: string): void;
  /**
   * Force-flushes the meter and tracer providers, bounded by `timeoutMs`. Never rejects: a drain
   * on SIGTERM must not hang or fail because an exporter endpoint is slow or down, and Cloud Run
   * kills the instance shortly after, so unexported telemetry is lost either way.
   */
  flush(timeoutMs: number): Promise<void>;
}

const NOOP: Telemetry = {
  withMessageSpan: (_input, work) => work(),
  withChildSpan: (_name, work) => work(),
  recordReceived: () => {},
  recordOutcome: () => {},
  recordHandlerDuration: () => {},
  recordDecodeFailure: () => {},
  recordSchemaCache: () => {},
  addInFlight: () => {},
  recordLateness: () => {},
  recordPushRejected: () => {},
  flush: async () => {},
};

/**
 * Builds the telemetry facade.
 *
 * `@opentelemetry/api` is an optional peer dependency, so it is loaded lazily and everything
 * degrades to a no-op when it is absent — a consumer that does not want tracing should not have to
 * install it, and must not crash for skipping it.
 */
export function createTelemetry(options: TelemetryOptions): Telemetry {
  if (options.enabled === false) return NOOP;

  const otel = loadOtel();
  if (otel === undefined) return NOOP;

  const { api, SpanKind, SpanStatusCode } = otel;
  const tracer: Tracer = api.trace.getTracer(options.serviceName);
  const meter: Meter = (options.meterProvider ?? api.metrics).getMeter(options.serviceName);

  const received = meter.createCounter('werken.messages.received');
  const outcomes = meter.createCounter('werken.messages.outcome');
  const handlerDuration = meter.createHistogram('werken.handler.duration', { unit: 'ms' });
  const decodeFailures = meter.createCounter('werken.decode.failures');
  const schemaCache = meter.createCounter('werken.schema.cache');
  const inFlight = meter.createUpDownCounter('werken.messages.inflight');
  const lateness = meter.createHistogram('werken.event.lateness', { unit: 's' });
  const latenessSkipped = meter.createCounter('werken.event.lateness.skipped');
  const pushRejected = meter.createCounter('werken.push.rejected');

  const push = options.delivery === 'push';
  // `delivery` is added only for push, so pull's label sets are byte-for-byte what they were.
  const labels = <T extends Record<string, string | number>>(extra: T) =>
    push ? { ...extra, delivery: 'push' } : extra;

  // Instruments come from a caller-supplied provider and run beside the message, not as part of it: one
  // that throws must cost a data point, never an outcome.
  const guarded =
    <A extends unknown[]>(record: (...args: A) => void) =>
    (...args: A): void => {
      try {
        record(...args);
      } catch {
        /* a lost measurement is the lesser failure */
      }
    };

  return {
    async withMessageSpan(input, work) {
      // Continues the producer's trace when it sent one; W3C extraction is what joins the two
      // halves of an event's journey in the trace view.
      const carrier: Record<string, string> = {};
      if (input.envelope.traceparent !== undefined)
        carrier['traceparent'] = input.envelope.traceparent;
      if (input.envelope.tracestate !== undefined)
        carrier['tracestate'] = input.envelope.tracestate;
      //
      // Parent and link rule: the producer's traceparent is the parent when present, because it
      // joins the event's own trace. In push mode the active context holds the HTTP server span
      // that carried the request; when a traceparent displaces it as parent, that span is attached
      // as a link so the delivery request stays reachable instead of being orphaned. With no
      // traceparent the active span stays the parent and nothing is linked (it already is the
      // parent); with no active span there is nothing to link.
      const active = api.context.active();
      const activeSpan = api.trace.getSpanContext(active);
      const parent = api.propagation.extract(active, carrier);
      const links: Link[] =
        input.envelope.traceparent !== undefined &&
        activeSpan !== undefined &&
        api.trace.isSpanContextValid(activeSpan)
          ? [{ context: activeSpan }]
          : [];

      // Named for the subscription, not the event type: a span name is a low-cardinality
      // aggregation key, and ce-type is producer-controlled. The type is still on the span, as an
      // attribute, where high cardinality is expected and cheap.
      return await tracer.startActiveSpan(
        `${input.subscription} process`,
        {
          kind: SpanKind.CONSUMER,
          ...(links.length === 0 ? {} : { links }),
          attributes: {
            'messaging.system': 'gcp_pubsub',
            'messaging.operation': 'process',
            'messaging.operation.type': 'process',
            'messaging.destination.subscription.name': input.subscription,
            'messaging.destination.name': input.subscription,
            'messaging.message.id': input.messageId,
            'cloudevents.event_id': input.envelope.id,
            'cloudevents.event_type': input.envelope.type,
            'cloudevents.event_source': input.envelope.source,
            'werken.route': input.route,
            ...(push ? { 'werken.delivery': 'push' } : {}),
            ...(input.deliveryAttempt === undefined
              ? {}
              : { 'messaging.gcp_pubsub.message.delivery_attempt': input.deliveryAttempt }),
            ...(input.envelope.subject === undefined
              ? {}
              : { 'cloudevents.event_subject': input.envelope.subject }),
          },
        },
        parent,
        async (span: Span) => {
          try {
            const result = await work();
            const { outcome, failure }: { outcome: string; failure?: string } =
              typeof result === 'string' ? { outcome: result } : result;
            span.setAttribute('werken.outcome', outcome);
            if (failure !== undefined) {
              span.setAttribute('werken.failure', failure);
              span.setStatus({ code: SpanStatusCode.ERROR, message: failure });
            }
            return result;
          } catch (error) {
            span.recordException(error as Error);
            span.setStatus({ code: SpanStatusCode.ERROR, message: errorMessage(error) });
            throw error;
          } finally {
            span.end();
          }
        },
      );
    },

    async withChildSpan(name, work) {
      return await tracer.startActiveSpan(name, async (span: Span) => {
        try {
          return await work();
        } catch (error) {
          span.recordException(error as Error);
          span.setStatus({ code: SpanStatusCode.ERROR, message: errorMessage(error) });
          throw error;
        } finally {
          span.end();
        }
      });
    },

    recordReceived: guarded((route, subscription) =>
      received.add(1, labels({ route, subscription })),
    ),
    recordOutcome: guarded((route, outcome) => outcomes.add(1, labels({ route, outcome }))),
    recordHandlerDuration: guarded((route, milliseconds) =>
      handlerDuration.record(milliseconds, labels({ route })),
    ),
    recordDecodeFailure: guarded((route, reason) =>
      decodeFailures.add(1, labels({ route, reason })),
    ),
    recordSchemaCache: guarded((result) => schemaCache.add(1, { result })),
    addInFlight: guarded((subscription, delta) => inFlight.add(delta, labels({ subscription }))),
    recordLateness: guarded((route, occurredAt, now = new Date()) => {
      const seconds = (now.getTime() - occurredAt.getTime()) / 1000;
      // ce-time is producer-asserted and only format-checked, so one message from a broken or
      // hostile clock could otherwise move the histogram's sum by millennia and ruin every mean and
      // percentile an alert reads for this route. Counted rather than dropped silently, so a
      // producer whose clock has gone wrong still shows up.
      if (seconds < 0 || seconds > MAX_RECORDED_LATENESS_SECONDS) {
        latenessSkipped.add(1, { route, reason: seconds < 0 ? 'future' : 'too_old' });
        return;
      }
      lateness.record(seconds, labels({ route }));
    }),
    recordPushRejected: guarded((status, reason) =>
      pushRejected.add(1, { status, reason, delivery: 'push' }),
    ),
    flush: async (timeoutMs) => {
      const providers = [
        options.meterProvider ?? api.metrics.getMeterProvider(),
        api.trace.getTracerProvider(),
      ];
      let timer: NodeJS.Timeout | undefined;
      try {
        await Promise.race([
          Promise.allSettled(providers.map((provider) => forceFlush(provider))),
          new Promise<void>((resolve) => {
            timer = setTimeout(resolve, timeoutMs);
          }),
        ]);
      } finally {
        clearTimeout(timer);
      }
    },
  };
}

/**
 * The largest lateness the histogram accepts: 31 days, Pub/Sub's maximum message retention.
 *
 * Beyond it the value cannot be a delivery delay worth alerting on, only a wrong clock. Negative
 * lateness — an event that claims to have happened after it arrived — is refused for the same
 * reason; even small producer clock skew is better left out of a distribution than recorded as a
 * value no real delivery can produce.
 */
const MAX_RECORDED_LATENESS_SECONDS = 31 * 24 * 60 * 60;

interface LoadedOtel {
  api: typeof import('@opentelemetry/api');
  SpanKind: typeof import('@opentelemetry/api').SpanKind;
  SpanStatusCode: typeof import('@opentelemetry/api').SpanStatusCode;
}

let cached: LoadedOtel | null | undefined;

function loadOtel(): LoadedOtel | undefined {
  if (cached !== undefined) return cached ?? undefined;
  const api = loadOtelApi();
  cached =
    api === undefined ? null : { api, SpanKind: api.SpanKind, SpanStatusCode: api.SpanStatusCode };
  return cached ?? undefined;
}

/**
 * Flushes a provider by duck-typing `forceFlush`, unwrapping the API's proxy provider first: the
 * globally registered provider is a proxy whose own surface has no `forceFlush`, and the SDK
 * provider behind it is the one that exports. Throws synchronously are folded into a rejection so
 * the caller's `allSettled` sees one failure shape.
 */
async function forceFlush(provider: unknown): Promise<void> {
  const target = (provider as { getDelegate?: () => unknown }).getDelegate?.() ?? provider;
  const flushable = target as { forceFlush?: () => Promise<void> };
  await flushable.forceFlush?.();
}
