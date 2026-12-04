/** Pub/Sub message attributes, as delivered. */
export type PubSubAttributes = Readonly<Record<string, string>>;

/**
 * A CloudEvents 1.0 envelope, bound from Pub/Sub message attributes (binary content mode).
 * Carries no payload — the domain payload is the message body.
 */
export interface CloudEventEnvelope {
  /** The only version `parseEnvelope` accepts, so the only one this package will write. */
  readonly specversion: "1.0";
  readonly id: string;
  readonly source: string;
  readonly type: string;
  readonly subject?: string;
  /**
   * Occurrence time. Undefined when the producer omitted `ce-time`; the transport substitutes the
   * Pub/Sub publish time, which this package deliberately does not know about.
   *
   * Producer-asserted and unbounded: `parseEnvelope` checks that it is a real RFC 3339 instant, not
   * that it is plausible, so anything from year 0000 to 9999 comes through. Never anchor ordering,
   * conflict resolution or retention on it; the broker-assigned publish time (`ctx.publishTime` in
   * `@werken/nestjs-google-pubsub`) is the one a producer cannot choose.
   */
  readonly time?: Date;
  readonly datacontenttype: string;
  readonly dataschema?: string;
  readonly traceparent?: string;
  readonly tracestate?: string;
  /** Extension attribute: when the platform learned about the event, as opposed to when it happened. */
  readonly ingestiontime?: Date;
  /**
   * Unknown `ce-*` attributes, prefix stripped. Never dropped.
   *
   * From `parseEnvelope`, a null-prototype object: the names are producer-chosen, so an extension
   * called `hasOwnProperty` or `toString` cannot shadow a method. Use `Object.hasOwn(extensions,
   * name)` or `name in extensions` rather than methods on the object, or spread it into a plain one.
   */
  readonly extensions: Readonly<Record<string, string>>;
}
