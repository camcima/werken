import avro from 'avsc';
import { describe, expect, test, vi } from 'vitest';
import { SchemaDecodeError, WriterSchemaUnavailableError } from '@werken/nestjs-google-pubsub';
import { AvroCodec, schemaRevisionKey } from '@werken/nestjs-google-pubsub/internal';

const WRITER_V1 = {
  type: 'record',
  name: 'Thing',
  fields: [
    { name: 'id', type: 'string' },
    { name: 'station', type: ['null', 'string'], default: null },
  ],
};

/** v2 adds a field the reader does not know about — the normal producer-ahead case. */
const WRITER_V2 = {
  type: 'record',
  name: 'Thing',
  fields: [
    { name: 'id', type: 'string' },
    { name: 'station', type: ['null', 'string'], default: null },
    { name: 'addedByProducer', type: ['null', 'string'], default: null },
  ],
};

const READER = avro.Type.forSchema(WRITER_V1 as avro.Schema);

const NAME = 'projects/p/schemas/thing';
const REV1 = 'aaaa1111';
const REV2 = 'bbbb2222';

function codecWith(overrides: Partial<ConstructorParameters<typeof AvroCodec>[0]> = {}) {
  return new AvroCodec({
    fetchWriterSchema: async (key: string) =>
      JSON.stringify(key.endsWith(REV2) ? WRITER_V2 : WRITER_V1),
    readerTypeFor: () => READER,
    ...overrides,
  });
}

const meta = (encoding: 'JSON' | 'BINARY', revision = REV1) => ({ name: NAME, revision, encoding });

describe('BINARY encoding', () => {
  test('decodes a message written with the same revision', async () => {
    const writer = avro.Type.forSchema(WRITER_V1 as avro.Schema);
    const body = writer.toBuffer({ id: 'e1', station: 'SCL' });

    const decoded = await codecWith().decode(body, meta('BINARY'));

    expect(decoded).toEqual({ id: 'e1', station: 'SCL' });
  });

  test('resolves a newer writer revision down to the reader schema', async () => {
    const writer = avro.Type.forSchema(WRITER_V2 as avro.Schema);
    const body = writer.toBuffer({ id: 'e1', station: 'SCL', addedByProducer: 'ignored' });

    const decoded = await codecWith().decode(body, meta('BINARY', REV2));

    // The reader does not know addedByProducer, so resolution drops it rather than failing.
    expect(decoded).toEqual({ id: 'e1', station: 'SCL' });
  });
});

describe('trailing bytes', () => {
  // A valid record followed by anything else is a body this consumer only partly understands.
  // Reading the record and discarding the rest would ack a corrupted or tampered message as a
  // normal success instead of handing it to onDecodeFailure.
  test('rejects a binary body with bytes after the record', async () => {
    const writer = avro.Type.forSchema(WRITER_V1 as avro.Schema);
    const body = Buffer.concat([
      writer.toBuffer({ id: 'e1', station: 'SCL' }),
      Buffer.from([0x02, 0x41, 0x42]),
    ]);

    const decoding = codecWith().decode(body, meta('BINARY'));

    await expect(decoding).rejects.toThrow(SchemaDecodeError);
    await expect(decoding).rejects.not.toThrow(WriterSchemaUnavailableError);
  });

  // The check costs the lazy read: a writer-only trailing field is now read and skipped rather
  // than ignored, and resolution must still succeed.
  test('still resolves a newer writer whose extra field is the last one', async () => {
    const writer = avro.Type.forSchema(WRITER_V2 as avro.Schema);
    const body = writer.toBuffer({ id: 'e1', station: null, addedByProducer: 'x'.repeat(64) });

    expect(await codecWith().decode(body, meta('BINARY', REV2))).toEqual({
      id: 'e1',
      station: null,
    });
  });
});

describe('JSON encoding', () => {
  // SPIKE-1: Pub/Sub's JSON encoding is standard Avro JSON, where a nullable union is
  // {"string":"SCL"} and NOT "SCL". Parsing it as plain JSON silently mangles every union field.
  test('decodes standard Avro JSON, not plain JSON', async () => {
    const body = Buffer.from(JSON.stringify({ id: 'e1', station: { string: 'SCL' } }));

    const decoded = await codecWith().decode(body, meta('JSON'));

    expect(decoded).toEqual({ id: 'e1', station: 'SCL' });
  });

  test('rejects plain JSON that is not valid Avro JSON', async () => {
    const body = Buffer.from(JSON.stringify({ id: 'e1', station: 'SCL' }));

    await expect(codecWith().decode(body, meta('JSON'))).rejects.toThrow(SchemaDecodeError);
  });

  test('resolves a newer writer revision', async () => {
    const body = Buffer.from(
      JSON.stringify({ id: 'e1', station: { string: 'SCL' }, addedByProducer: null }),
    );

    const decoded = await codecWith().decode(body, meta('JSON', REV2));

    expect(decoded).toEqual({ id: 'e1', station: 'SCL' });
  });
});

describe('unschematised messages', () => {
  test('falls back to plain JSON when the topic has no schema attached', async () => {
    const body = Buffer.from(JSON.stringify({ anything: 'goes' }));

    const decoded = await codecWith().decode(body, {
      name: undefined,
      revision: undefined,
      encoding: undefined,
    });

    expect(decoded).toEqual({ anything: 'goes' });
  });
});

describe('strict mode', () => {
  test('fails closed when the writer schema cannot be fetched', async () => {
    const codec = codecWith({
      fetchWriterSchema: async () => {
        throw new Error('schema service unavailable');
      },
    });
    const body = avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({
      id: 'e1',
      station: null,
    });

    // Guessing here would decode against the reader schema alone and silently mis-read any field
    // the writer changed.
    await expect(codec.decode(body, meta('BINARY'))).rejects.toThrow(SchemaDecodeError);
  });

  test('throws when no reader type is registered for the schema', async () => {
    const codec = codecWith({ readerTypeFor: () => undefined });
    const body = avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({
      id: 'e1',
      station: null,
    });

    await expect(codec.decode(body, meta('BINARY'))).rejects.toThrow(SchemaDecodeError);
  });
});

/**
 * Verified against the emulator: on a schema-attached topic Pub/Sub sets googclient_schemaname,
 * googclient_schemarevisionid and googclient_schemaencoding together, for both JSON and BINARY
 * topics, overwriting anything the publisher sent. On a topic with no schema the emulator delivers
 * whatever the publisher set, verbatim (see schema-forged-attributes.integration.test.ts); real
 * Pub/Sub rejects publisher-set `goog` keys outright. A partial set
 * therefore did not come from Pub/Sub's schema support: it means something is wrong rather than
 * that the topic is unschematised, and guessing which half to trust is how a message gets read
 * against the wrong shape.
 */
describe('incoherent schema metadata', () => {
  const body = () => Buffer.from(JSON.stringify({ id: 'e1' }));

  test('refuses a schema name with no revision', async () => {
    await expect(codecWith().decode(body(), { name: NAME, encoding: 'JSON' })).rejects.toThrow(
      SchemaDecodeError,
    );
  });

  test('refuses a revision with no schema name', async () => {
    await expect(codecWith().decode(body(), { revision: REV1, encoding: 'JSON' })).rejects.toThrow(
      SchemaDecodeError,
    );
  });

  test('refuses a schema with no encoding', async () => {
    await expect(codecWith().decode(body(), { name: NAME, revision: REV1 })).rejects.toThrow(
      SchemaDecodeError,
    );
  });

  test('refuses an encoding on its own', async () => {
    await expect(codecWith().decode(body(), { encoding: 'JSON' })).rejects.toThrow(
      SchemaDecodeError,
    );
  });

  // Anything that is not JSON took the binary branch, so a typo or a future encoding would be
  // decoded as Avro binary rather than reported.
  test('refuses an encoding that is neither JSON nor BINARY', async () => {
    await expect(
      codecWith().decode(body(), { name: NAME, revision: REV1, encoding: 'PROTOCOL_BUFFER' }),
    ).rejects.toThrow(SchemaDecodeError);
  });

  test('still refuses incoherent metadata when strict is off', async () => {
    const codec = codecWith({ strict: false, logger: { debug: vi.fn(), warn: vi.fn() } });

    await expect(codec.decode(body(), { name: NAME, encoding: 'JSON' })).rejects.toThrow(
      SchemaDecodeError,
    );
  });
});

/**
 * Real Pub/Sub rejects publisher-set `goog` attribute keys, but the emulator delivers them verbatim
 * on a topic with no schema (see schema-forged-attributes.integration.test.ts). So they are checked
 * for the shape Pub/Sub gives them before anything is built from them, whatever the broker.
 *
 * A value of the wrong shape is a malformed message, not a schema that is temporarily out of reach:
 * it must fail as a plain SchemaDecodeError (onDecodeFailure, dead-letter by default) and never as
 * WriterSchemaUnavailableError, whose default is to nack — redelivering a message that can never
 * succeed, forever.
 */
describe('malformed schema metadata', () => {
  const body = () => Buffer.from(JSON.stringify({ id: 'e1' }));

  async function expectMalformed(metadata: {
    name?: string;
    revision?: string;
    encoding?: string;
  }) {
    const fetchWriterSchema = vi.fn(async () => JSON.stringify(WRITER_V1));
    const readerTypeFor = vi.fn(() => READER);
    const codec = codecWith({ fetchWriterSchema, readerTypeFor });

    const decoding = codec.decode(body(), metadata);

    await expect(decoding).rejects.toThrow(SchemaDecodeError);
    await expect(decoding).rejects.not.toThrow(WriterSchemaUnavailableError);
    // Rejected on sight: nothing derived from a malformed value reaches the consumer's reader
    // lookup or the Schema Service.
    expect(readerTypeFor).not.toHaveBeenCalled();
    expect(fetchWriterSchema).not.toHaveBeenCalled();
  }

  test.each([
    ['a bare schema id', 'thing'],
    ['a topic rather than a schema', 'projects/p/topics/thing'],
    ['an embedded revision', 'projects/p/schemas/thing@aaaa1111'],
    ['an extra path segment', 'projects/p/schemas/thing/extra'],
    ['a schema id Pub/Sub would refuse', 'projects/p/schemas/9thing'],
    ['an empty project', 'projects//schemas/thing'],
    ['a newline', 'projects/p/schemas/thing\nforged'],
    ['surrounding whitespace', ' projects/p/schemas/thing'],
  ])('refuses a schema name with %s', async (_, name) => {
    await expectMalformed({ name, revision: REV1, encoding: 'JSON' });
  });

  test.each([
    ['an @', 'aaaa@1111'],
    ['a slash', 'aaaa/1111'],
    ['a newline', 'aaaa\n1111'],
    ['whitespace', 'aaaa 1111'],
    ['an implausible length', 'a'.repeat(65)],
  ])('refuses a schema revision with %s', async (_, revision) => {
    await expectMalformed({ name: NAME, revision, encoding: 'JSON' });
  });

  // Pub/Sub sends the encoding upper-case. Anything else did not come from Pub/Sub.
  test.each(['json', 'Binary', ' JSON'])('refuses the encoding %j', async (encoding) => {
    await expectMalformed({ name: NAME, revision: REV1, encoding });
  });

  test('still refuses malformed metadata when strict is off', async () => {
    const codec = codecWith({ strict: false, logger: { debug: vi.fn(), warn: vi.fn() } });

    await expect(
      codec.decode(body(), { name: NAME, revision: 'x@y', encoding: 'JSON' }),
    ).rejects.toThrow(SchemaDecodeError);
  });

  // The positive side of the rules: what Pub/Sub really sends must keep decoding.
  test.each([
    ['an emulator schema', 'projects/werken-dev/schemas/werken-it-schema', 'ecd96f6b'],
    [
      'a domain-scoped project',
      'projects/example.com:shipping/schemas/shipment-events',
      '60c0a079',
    ],
    ['every character a schema id allows', 'projects/p/schemas/T.h_i~n+g%2-s', '0123abcd'],
  ])('accepts %s', async (_, name, revision) => {
    const fetchWriterSchema = vi.fn(async () => JSON.stringify(WRITER_V1));
    const codec = codecWith({ fetchWriterSchema });
    const encoded = avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({
      id: 'e1',
      station: null,
    });

    expect(await codec.decode(encoded, { name, revision, encoding: 'BINARY' })).toEqual({
      id: 'e1',
      station: null,
    });
    expect(fetchWriterSchema).toHaveBeenCalledWith(`${name}@${revision}`);
  });
});

/**
 * NOT_FOUND from the Schema Service is not an availability problem. On a topic with a schema,
 * Pub/Sub validated the message against that exact revision and overwrites any publisher-supplied
 * reference, so a missing revision was deleted since; on a topic without one, Pub/Sub sets no
 * schema attributes, so the reference did not come from Pub/Sub (only the emulator lets a publisher
 * set them). Neither becomes readable on redelivery, so both
 * fail as decode failures (dead-letter by default) instead of nacking forever.
 */
describe('a writer schema that does not exist', () => {
  const grpcError = (code: number, message: string) => Object.assign(new Error(message), { code });

  test('fails as a decode failure, not as an unavailable schema', async () => {
    const codec = codecWith({
      fetchWriterSchema: async () => {
        throw grpcError(5, '5 NOT_FOUND: Schema not found');
      },
    });

    const failure = await codec
      .decode(Buffer.from('{}'), meta('JSON'))
      .catch((error: unknown) => error);

    expect(failure).toBeInstanceOf(SchemaDecodeError);
    expect(failure).not.toBeInstanceOf(WriterSchemaUnavailableError);
    expect(String((failure as Error).message)).toMatch(/does not exist/);
  });

  // strict: false falls back only for availability failures, and this is not one.
  test('is not softened by strict: false', async () => {
    const codec = codecWith({
      strict: false,
      logger: { debug: vi.fn(), warn: vi.fn() },
      fetchWriterSchema: async () => {
        throw grpcError(5, '5 NOT_FOUND: Schema not found');
      },
    });

    await expect(
      codec.decode(Buffer.from(JSON.stringify({ id: 'e1' })), meta('JSON')),
    ).rejects.not.toBeInstanceOf(WriterSchemaUnavailableError);
  });

  test.each([
    [14, 'UNAVAILABLE'],
    [4, 'DEADLINE_EXCEEDED'],
    [7, 'PERMISSION_DENIED'],
  ])('still treats gRPC code %s (%s) as unavailable', async (code, name) => {
    const codec = codecWith({
      fetchWriterSchema: async () => {
        throw grpcError(code, `${code} ${name}`);
      },
    });

    await expect(codec.decode(Buffer.from('{}'), meta('JSON'))).rejects.toBeInstanceOf(
      WriterSchemaUnavailableError,
    );
  });
});

describe('caching', () => {
  test('fetches a revision once across many messages', async () => {
    const fetchWriterSchema = vi.fn(async () => JSON.stringify(WRITER_V1));
    const codec = codecWith({ fetchWriterSchema });
    const body = avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({
      id: 'e1',
      station: null,
    });

    await codec.decode(body, meta('BINARY'));
    await codec.decode(body, meta('BINARY'));
    await codec.decode(body, meta('BINARY'));

    expect(fetchWriterSchema).toHaveBeenCalledTimes(1);
  });

  test('fetches each revision separately', async () => {
    const fetchWriterSchema = vi.fn(async (key: string) =>
      JSON.stringify(key.endsWith(REV2) ? WRITER_V2 : WRITER_V1),
    );
    const codec = codecWith({ fetchWriterSchema });

    await codec.decode(
      avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({ id: 'a', station: null }),
      meta('BINARY'),
    );
    await codec.decode(
      avro.Type.forSchema(WRITER_V2 as avro.Schema).toBuffer({
        id: 'b',
        station: null,
        addedByProducer: null,
      }),
      meta('BINARY', REV2),
    );

    expect(fetchWriterSchema).toHaveBeenCalledTimes(2);
  });

  test('asks the Schema Service for the revision-qualified name', async () => {
    const fetchWriterSchema = vi.fn(async () => JSON.stringify(WRITER_V1));
    const codec = codecWith({ fetchWriterSchema });

    await codec.decode(
      avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({ id: 'e1', station: null }),
      meta('BINARY'),
    );

    // SPIKE-0 confirmed pubsub.schema() accepts `name@revisionId`.
    expect(fetchWriterSchema).toHaveBeenCalledWith(`${NAME}@${REV1}`);
  });
});

// The cache key used to be `${name}@${revision}`, split back apart on the first "@". Neither step is
// injective once either half can contain an "@", so two different revisions could share one cached
// writer type — the silent mis-decode that keying by revision exists to prevent.
describe('cache key', () => {
  test('keeps two references apart even when joining them with @ would not', () => {
    expect(schemaRevisionKey({ name: 'a@b', revision: 'c' })).not.toBe(
      schemaRevisionKey({ name: 'a', revision: 'b@c' }),
    );
  });

  test('gives the same reference the same key', () => {
    expect(schemaRevisionKey({ name: NAME, revision: REV1 })).toBe(
      schemaRevisionKey({ name: NAME, revision: REV1 }),
    );
  });

  test('hands readerTypeFor the schema name exactly as Pub/Sub sent it', async () => {
    const readerTypeFor = vi.fn(() => READER);
    const codec = codecWith({ readerTypeFor });

    await codec.decode(
      avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({ id: 'e1', station: null }),
      meta('BINARY'),
    );

    expect(readerTypeFor).toHaveBeenCalledWith(NAME);
  });
});

/**
 * The schema name and revision come off the message, so a raw control character in either would let
 * a producer forge log records. Whatever else rejects such a value, nothing the codec logs may carry
 * one through.
 */
describe('log lines', () => {
  test('escape control characters in the schema name and revision', async () => {
    const debug = vi.fn();
    const warn = vi.fn();
    const codec = codecWith({
      strict: false,
      logger: { debug, warn },
      fetchWriterSchema: async () => {
        throw new Error('schema service unavailable');
      },
    });

    await codec
      .decode(Buffer.from(JSON.stringify({ id: 'e1' })), {
        name: `${NAME}\nforged`,
        revision: `${REV1}\u2028forged`,
        encoding: 'JSON',
      })
      .catch(() => undefined);

    const lines = [...debug.mock.calls, ...warn.mock.calls].map(([line]) => String(line));
    for (const line of lines) expect(line).not.toMatch(/[\p{Cc}\u2028\u2029]/u);
  });
});

describe('cache result reporting', () => {
  test('forwards cache hits and misses so the schema cache metric can be fed', async () => {
    const results: string[] = [];
    const codec = codecWith({ onCacheResult: (result: string) => results.push(result) });
    const body = avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({
      id: 'e1',
      station: null,
    });

    await codec.decode(body, meta('BINARY'));
    await codec.decode(body, meta('BINARY'));

    expect(results).toEqual(['miss', 'hit']);
  });

  test('reports nothing for a message carrying no schema at all', async () => {
    const results: string[] = [];
    const codec = codecWith({ onCacheResult: (result: string) => results.push(result) });

    await codec.decode(Buffer.from(JSON.stringify({ plain: true })), {});

    expect(results).toEqual([]);
  });
});

/**
 * `strict: false` trades safety for availability: rather than refusing to decode when the writer
 * schema is unreachable, it falls back to reading the body as plain JSON. Worth testing precisely
 * because it is the opt-out from the guarantee the rest of this codec exists to provide.
 */
describe('non-strict fallback', () => {
  test('falls back to plain JSON when the writer schema cannot be fetched', async () => {
    const warn = vi.fn();
    const codec = codecWith({
      strict: false,
      logger: { debug: vi.fn(), warn },
      fetchWriterSchema: async () => {
        throw new Error('schema service unavailable');
      },
    });

    const decoded = await codec.decode(Buffer.from(JSON.stringify({ id: 'e1' })), meta('JSON'));

    expect(decoded).toEqual({ id: 'e1' });
    expect(warn).toHaveBeenCalledWith(expect.stringMatching(/falling back to plain JSON/));
  });

  // The fallback is not a universal safety net: a body written in Avro's binary encoding is not
  // JSON, so an unreachable schema is still fatal for a BINARY topic. It must stay the
  // availability failure it is, though — a plain SchemaDecodeError would send the message down
  // onDecodeFailure (dead-letter by default) instead of onSchemaUnavailable (nack).
  test('does not fall back on a binary body, and keeps the failure marked as unavailability', async () => {
    const warn = vi.fn();
    const codec = codecWith({
      strict: false,
      logger: { debug: vi.fn(), warn },
      fetchWriterSchema: async () => {
        throw new Error('schema service unavailable');
      },
    });
    const body = avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({
      id: 'e1',
      station: null,
    });

    await expect(codec.decode(body, meta('BINARY'))).rejects.toThrow(WriterSchemaUnavailableError);
    expect(warn).not.toHaveBeenCalledWith(expect.stringMatching(/falling back to plain JSON/));
  });

  // `strict` is documented as controlling what happens when the writer schema cannot be *fetched*.
  // Everything below is a different failure: the schema resolved fine and this consumer still
  // cannot read it correctly. Falling back would hand the handler Avro-JSON shapes, or silently
  // mis-read fields the writer changed — a correctness failure, not an availability trade.
  test('still fails on a missing reader type, which no fallback can substitute for', async () => {
    const codec = codecWith({
      strict: false,
      logger: { debug: vi.fn(), warn: vi.fn() },
      readerTypeFor: () => undefined,
    });

    await expect(
      codec.decode(Buffer.from(JSON.stringify({ id: 'e1' })), meta('JSON')),
    ).rejects.toThrow(SchemaDecodeError);
  });

  test('still fails when the writer schema definition is not valid Avro', async () => {
    const codec = codecWith({
      strict: false,
      logger: { debug: vi.fn(), warn: vi.fn() },
      fetchWriterSchema: async () =>
        JSON.stringify({ type: 'record', name: 'Broken', fields: 'not-a-list' }),
    });

    await expect(
      codec.decode(Buffer.from(JSON.stringify({ id: 'e1' })), meta('JSON')),
    ).rejects.toThrow(SchemaDecodeError);
  });

  test('still fails when the writer cannot be resolved into the reader', async () => {
    const codec = codecWith({
      strict: false,
      logger: { debug: vi.fn(), warn: vi.fn() },
      // A different record entirely: no resolution path exists from this writer to the reader.
      fetchWriterSchema: async () =>
        JSON.stringify({ type: 'record', name: 'Unrelated', fields: [{ name: 'x', type: 'int' }] }),
    });

    await expect(
      codec.decode(Buffer.from(JSON.stringify({ id: 'e1' })), meta('JSON')),
    ).rejects.toThrow(SchemaDecodeError);
  });

  test('names the underlying cause, so an operator can tell outage from misconfiguration', async () => {
    const codec = codecWith({
      fetchWriterSchema: async () => {
        throw new Error('schema service unavailable');
      },
    });
    const body = avro.Type.forSchema(WRITER_V1 as avro.Schema).toBuffer({
      id: 'e1',
      station: null,
    });

    await expect(codec.decode(body, meta('BINARY'))).rejects.toThrow(/schema service unavailable/);
  });
});

describe('unschematised bodies', () => {
  test('treats an empty body as an undefined payload rather than a parse failure', async () => {
    expect(await codecWith().decode(Buffer.alloc(0), {})).toBeUndefined();
  });

  test('reports a body that is not valid JSON', async () => {
    await expect(codecWith().decode(Buffer.from('{not json'), {})).rejects.toThrow(
      SchemaDecodeError,
    );
  });
});
