import avro from 'avsc';
import { escapeControlCharacters } from '../logging.js';
import { SchemaRevisionCache } from './cache.js';

/** Schema metadata Pub/Sub attaches to a message. See `SCHEMA_ATTRIBUTES` for the wire names. */
export interface SchemaMessageMeta {
  readonly name?: string;
  readonly revision?: string;
  readonly encoding?: string;
}

export class SchemaDecodeError extends Error {
  constructor(
    message: string,
    readonly cause?: unknown,
  ) {
    super(message);
    this.name = 'SchemaDecodeError';
  }
}

export interface AvroCodecOptions {
  /** Fetches a writer schema definition by revision-qualified name (`name@revisionId`). */
  fetchWriterSchema: (revisionQualifiedName: string) => Promise<string>;
  /**
   * The compiled reader type for a schema, from the types the consumer imports — never from the
   * registry. Returning undefined means this consumer cannot read the schema at all.
   */
  readerTypeFor: (schemaName: string) => avro.Type | undefined;
  /**
   * Fail closed when the writer schema cannot be *fetched*. Default true. `false` falls back to
   * plain JSON for that failure alone, and only on a JSON-encoded topic — every other resolution
   * failure stays fatal. See `SchemaRegistryOptions.strict`.
   */
  strict?: boolean;
  maxCachedRevisions?: number;
  cacheTtlMs?: number;
  now?: () => number;
  logger?: Pick<Console, 'debug' | 'warn'>;
  /** Called once per schema lookup, so the cache hit rate can be reported as a metric. */
  onCacheResult?: (result: 'hit' | 'miss') => void;
}

/** One revision of one schema, as Pub/Sub names it on a message. */
export interface SchemaRevisionRef {
  readonly name: string;
  readonly revision: string;
}

/**
 * The cache key for a schema revision.
 *
 * JSON rather than `name@revision`: joining the two with a delimiter is not injective once either
 * half can contain it, and these values come off the message. `{name: "a@b", revision: "c"}` and
 * `{name: "a", revision: "b@c"}` would share a key and so a cached writer type. Schema metadata is
 * shape-checked before it gets here, but the key should not depend on that check to be correct.
 */
export function schemaRevisionKey(ref: SchemaRevisionRef): string {
  return JSON.stringify([ref.name, ref.revision]);
}

/**
 * The `name@revisionId` form the Schema Service accepts, built only at that boundary and in text
 * meant for people. It is never parsed back into its halves.
 */
function revisionQualifiedName(ref: SchemaRevisionRef): string {
  return `${ref.name}@${ref.revision}`;
}

/**
 * The same, for log lines and error messages. These values come off the message, and a raw newline
 * in a log line lets a producer forge whole records; see `escapeControlCharacters`.
 */
function describeRevision(ref: SchemaRevisionRef): string {
  return escapeControlCharacters(revisionQualifiedName(ref));
}

/** The writer and reader types plus the resolver that reads writer bytes into the reader's shape. */
interface ResolvedSchema {
  writerType: avro.Type;
  readerType: avro.Type;
  resolver: avro.Resolver;
}

export class AvroCodec {
  private readonly cache: SchemaRevisionCache<ResolvedSchema, SchemaRevisionRef>;
  private readonly strict: boolean;

  constructor(private readonly options: AvroCodecOptions) {
    this.strict = options.strict ?? true;
    this.cache = new SchemaRevisionCache<ResolvedSchema, SchemaRevisionRef>({
      fetch: (ref) => this.resolve(ref),
      keyOf: schemaRevisionKey,
      maxEntries: options.maxCachedRevisions,
      ttlMs: options.cacheTtlMs,
      now: options.now,
      onResult: options.onCacheResult,
    });
  }

  async decode(body: Buffer, meta: SchemaMessageMeta): Promise<unknown> {
    // No schema attached to the topic is a distinct case from an unknown revision: the first means
    // an unschematised topic, the second a producer running ahead of this consumer.
    const schema = classifySchemaMeta(meta);
    if (schema === undefined) {
      return parsePlainJson(body);
    }

    const ref: SchemaRevisionRef = { name: schema.name, revision: schema.revision };
    const described = describeRevision(ref);
    let resolved: ResolvedSchema;
    try {
      resolved = await this.cache.get(ref);
    } catch (error) {
      // `strict` governs exactly one failure: the writer schema could not be fetched, which is an
      // availability problem. A missing reader type, a definition that is not valid Avro, and a
      // writer the reader cannot resolve are all cases where the schema is known and this consumer
      // still cannot read the message correctly — falling back there would hand the handler raw
      // Avro-JSON shapes, or silently mis-read any field the writer changed. Those stay fatal
      // whatever `strict` says, because they are correctness failures, not availability ones.
      //
      // The fallback is also JSON-only. A BINARY body is Avro binary, which plain JSON can never
      // read, so falling back there would only replace this marked availability failure with an
      // unmarked parse failure — and the pipeline would dead-letter a perfectly decodable message
      // under onDecodeFailure instead of nacking it under onSchemaUnavailable.
      if (
        this.strict ||
        schema.encoding !== 'JSON' ||
        !(error instanceof WriterSchemaUnavailableError)
      ) {
        // Name the cause: "could not resolve" alone does not distinguish a client without schema
        // support from a schema with no definition from a Schema Service outage, and those need
        // different responses.
        throw error instanceof SchemaDecodeError
          ? error
          : new SchemaDecodeError(
              `could not resolve writer schema ${described}: ${asMessage(error)}`,
              error,
            );
      }
      this.options.logger?.warn(
        `werken: falling back to plain JSON for ${described}: ${asMessage(error)}`,
      );
      return parsePlainJson(body);
    }

    try {
      if (schema.encoding === 'JSON') {
        // Pub/Sub's JSON encoding is standard Avro JSON, where a nullable union is
        // {"string":"v"} and not "v". fromString applies those rules; JSON.parse would not.
        // Round-tripping through the writer's binary form is how the resolver gets applied.
        const writerValue: unknown = resolved.writerType.fromString(body.toString('utf8'));
        return readThroughResolver(resolved, resolved.writerType.toBuffer(writerValue));
      }
      return readThroughResolver(resolved, body);
    } catch (error) {
      throw new SchemaDecodeError(`could not decode message against ${described}`, error);
    }
  }

  private async resolve(ref: SchemaRevisionRef): Promise<ResolvedSchema> {
    const readerType = this.options.readerTypeFor(ref.name);
    if (readerType === undefined) {
      throw new SchemaDecodeError(
        `no reader type registered for schema ${escapeControlCharacters(ref.name)}`,
      );
    }

    // An unknown revision is the normal steady state while a producer rolls out ahead of its
    // consumers, so this is debug rather than warn.
    this.options.logger?.debug(`werken: resolving writer schema ${describeRevision(ref)}`);

    let definition: string;
    try {
      definition = await this.options.fetchWriterSchema(revisionQualifiedName(ref));
    } catch (error) {
      // NOT_FOUND is an answer, not an outage. On a topic with a schema, Pub/Sub validated the
      // message against this exact revision and overwrites any publisher-supplied reference (verified
      // against the emulator), so a missing revision has been deleted since. On a topic without one,
      // Pub/Sub sets no schema attributes at all, so the reference did not come from Pub/Sub — which
      // only a broker that skips Pub/Sub's ban on publisher-set `goog` keys, like the emulator,
      // allows. Neither becomes readable on redelivery: a decode failure, not a reason to nack forever.
      if (isNotFound(error)) {
        throw new SchemaDecodeError(
          `writer schema ${escapeControlCharacters(describeRevision(ref))} does not exist`,
          error,
        );
      }
      // Marked, so decode() can tell this apart from everything else that can go wrong here. It is
      // the only failure `strict: false` is allowed to fall back on.
      throw new WriterSchemaUnavailableError(describeRevision(ref), error);
    }

    const writerType = avro.Type.forSchema(JSON.parse(definition) as avro.Schema);
    return { writerType, readerType, resolver: readerType.createResolver(writerType) };
  }
}

/**
 * The writer schema could not be fetched: a Schema Service outage, a timeout, a permission problem,
 * or a client without schema support. An availability problem rather than evidence that the message
 * cannot be read, which is why it is the one case `strict: false` may fall back on. A revision the
 * Schema Service reports as NOT_FOUND is not this: it fails as a plain SchemaDecodeError.
 *
 * Exported because the distinction outlives this module: `MessagePipeline` routes it through
 * `validation.onSchemaUnavailable` (default nack) rather than `onDecodeFailure`, since redelivering
 * costs a retry while dead-lettering a decodable message costs a manual redrive.
 */
export class WriterSchemaUnavailableError extends SchemaDecodeError {
  constructor(revisionQualifiedName: string, cause: unknown) {
    super(`could not fetch writer schema ${revisionQualifiedName}: ${asMessage(cause)}`, cause);
    this.name = 'WriterSchemaUnavailableError';
  }
}

/**
 * Sorts the `googclient_*` attributes into "no schema attached" or a complete, well-formed set.
 *
 * In production these come from Pub/Sub: its documentation reserves attribute keys beginning with
 * `goog`, and the service rejects a publish that carries one. They are still checked rather than
 * trusted. The emulator does not enforce that rule — on a topic with no schema it delivers
 * publisher-set values exactly as sent, `@`, newlines and all (see
 * schema-forged-attributes.integration.test.ts) — and the checks cost nothing, so werken does not
 * depend on which broker it is talking to. On a schema-attached topic the emulator, like Pub/Sub,
 * overwrites them with the real metadata, setting all three together.
 *
 * So two checks run before anything is built from them. A partial set does not mean an
 * unschematised topic — it means metadata that did not come from Pub/Sub's schema support, and
 * picking a decoder on a guess is how a message gets read against the wrong shape. And each value
 * must have the shape Pub/Sub gives it, so a value that did not come from Pub/Sub cannot smuggle a delimiter into the
 * revision-qualified name sent to the Schema Service or a control character into a log line.
 *
 * Both failures are a plain SchemaDecodeError, deliberately not WriterSchemaUnavailableError. The
 * message itself is malformed and will be malformed on every redelivery, so it belongs with
 * onDecodeFailure (dead-letter by default); onSchemaUnavailable defaults to nack, which would
 * redeliver it forever.
 *
 * What a shape check cannot do is tell a well-formed but bogus reference from a real one. That
 * still resolves against the Schema Service and fails or succeeds there, which is why a
 * `readerTypeFor` should match the full schema name it expects rather than a suffix.
 */
function classifySchemaMeta(
  meta: SchemaMessageMeta,
): { name: string; revision: string; encoding: Encoding } | undefined {
  const { name, revision, encoding } = meta;
  const set = [name, revision, encoding].filter((value) => value !== undefined && value !== '');
  if (set.length === 0) return undefined;

  if (isBlank(name) || isBlank(revision) || isBlank(encoding)) {
    throw new SchemaDecodeError(
      `incomplete schema metadata (name=${quote(name)}, revision=${quote(revision)}, ` +
        `encoding=${quote(encoding)}): Pub/Sub sets all three together, so a partial set ` +
        'cannot be decoded safely',
    );
  }

  // Exact, not case-folded: Pub/Sub sends these upper-case, so any other spelling did not come from
  // it. Previously anything that was not JSON took the binary branch, so a typo or a future encoding
  // would be decoded as Avro binary rather than reported.
  if (encoding !== 'JSON' && encoding !== 'BINARY') {
    throw new SchemaDecodeError(
      `unsupported schema encoding ${quote(encoding)}: expected JSON or BINARY`,
    );
  }
  if (!SCHEMA_NAME.test(name)) {
    throw new SchemaDecodeError(
      `malformed schema name ${quote(name)}: expected projects/<project>/schemas/<schema>`,
    );
  }
  if (!SCHEMA_REVISION.test(revision)) {
    throw new SchemaDecodeError(
      `malformed schema revision ${quote(revision)}: expected letters, digits, "-" or "_" (at most 64)`,
    );
  }
  return { name, revision, encoding };
}

/**
 * A schema resource name. The schema id follows Pub/Sub's own rule for one — a letter, then 2 to
 * 254 letters, digits or `-._~+%` — so every schema Pub/Sub would create passes. The project is
 * looser than GCP's rule, which also admits domain-scoped projects (`example.com:project`) and the
 * names emulator users pick; what matters is that it cannot contain a `/` or an `@`.
 */
const SCHEMA_NAME =
  /^projects\/[A-Za-z0-9][A-Za-z0-9._:-]{0,99}\/schemas\/[A-Za-z][A-Za-z0-9._~+%-]{2,254}$/;

/**
 * A schema revision id. Pub/Sub's are eight lower-case hex digits, on the emulator and in
 * production alike, but nothing documents that as a contract; holding them to it would dead-letter
 * every message the day the format changed. This is only as strict as safety needs: no `@` or `/`
 * to change the meaning of `name@revision`, no whitespace or control characters, and a sane length.
 */
const SCHEMA_REVISION = /^[A-Za-z0-9_-]{1,64}$/;

/** A message-derived value quoted for an error message, which can end up in a log line. */
function quote(value: string | undefined): string {
  return escapeControlCharacters(JSON.stringify(value) ?? 'undefined');
}

type Encoding = 'JSON' | 'BINARY';

function isBlank(value: string | undefined): value is undefined {
  return value === undefined || value === '';
}

function readThroughResolver(resolved: ResolvedSchema, buffer: Buffer): unknown {
  // Decoding goes through the READER type with the resolver — calling this on the writer type
  // throws "invalid resolver", because the resolver belongs to the reader.
  //
  // `noCheck` stays false. Setting it skips avsc's trailing-data check, so a valid record followed
  // by garbage would decode as a success and be acked with the rest of the body silently dropped.
  // The price is that writer-only trailing fields are read and skipped rather than left unread,
  // which only costs time on the forward-compatibility path.
  return resolved.readerType.fromBuffer(buffer, resolved.resolver, false);
}

function parsePlainJson(body: Buffer): unknown {
  if (body.length === 0) return undefined;
  try {
    return JSON.parse(body.toString('utf8'));
  } catch (error) {
    throw new SchemaDecodeError('message body is not valid JSON', error);
  }
}

function asMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** gRPC status 5. The Pub/Sub client surfaces Schema Service errors with a numeric `code`. */
const GRPC_NOT_FOUND = 5;

function isNotFound(error: unknown): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    (error as { code?: unknown }).code === GRPC_NOT_FOUND
  );
}
