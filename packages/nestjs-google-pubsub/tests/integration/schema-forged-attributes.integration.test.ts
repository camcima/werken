import { Encodings, PubSub, SchemaTypes } from '@google-cloud/pubsub';
import avro from 'avsc';
import { afterAll, beforeAll, describe, expect, test } from 'vitest';
import { toPubSubAttributes } from '@werken/cloudevents';
import { DEAD_LETTER_ATTRIBUTES, WerkenPubSubTransport } from '@werken/nestjs-google-pubsub';
import { skipUnlessAvailable } from '@werken/test-support';
import { resetPubSubFixtures, tidyPubSubFixtures } from '@werken/test-support/pubsub';

const EMULATOR = process.env.PUBSUB_EMULATOR_HOST;
const PROJECT = process.env.PUBSUB_PROJECT_ID ?? 'werken-it';
const TYPE = 'com.example.forged.v1';

const SCHEMA = { type: 'record', name: 'Forged', fields: [{ name: 'id', type: 'string' }] };
const READER = avro.Type.forSchema(SCHEMA as avro.Schema);

/**
 * Who controls the `googclient_schema*` attributes werken picks a writer schema by.
 *
 * Pub/Sub's documentation reserves attribute keys beginning with `goog`, and the production service
 * rejects a publish carrying one (INVALID_ARGUMENT) — the reason werken's dead-letter publish strips
 * them. The emulator does not enforce that, so this suite pins what it actually does, and what
 * werken does with publisher-set values on a broker that lets them through.
 *
 * What the emulator does, as asserted below: it accepts publisher-set `googclient_*` keys on every
 * topic. On a topic with no schema it delivers them verbatim — `@`, newlines and all. On a topic
 * with a schema attached it overwrites them with the real schema metadata. Production Pub/Sub
 * would refuse the first publish outright; werken has to be safe on the more permissive behaviour,
 * so the last tests pin what it does with such a set whatever the broker turns out to do.
 */
describe.skipIf(skipUnlessAvailable('PUBSUB_EMULATOR_HOST', EMULATOR))(
  'forged schema attributes against the emulator',
  () => {
    // Fixed, and specific to this file. See @werken/test-support/pubsub for why these are not
    // suffixed per run and why beforeAll deletes before it creates.
    const schemaId = 'werken-forged-schema';
    const schemaTopicId = 'werken-forged-schema-topic';
    const schemaSubId = 'werken-forged-schema-sub';
    const plainTopicId = 'werken-forged-plain-topic';
    const plainSubId = 'werken-forged-plain-sub';
    const transportTopicId = 'werken-forged-transport-topic';
    const transportSubId = 'werken-forged-transport-sub';
    const deadLetterTopicId = 'werken-forged-dl-topic';
    const deadLetterSubId = 'werken-forged-dl-sub';
    const fixtures = {
      subscriptions: [schemaSubId, plainSubId, transportSubId, deadLetterSubId],
      topics: [schemaTopicId, plainTopicId, transportTopicId, deadLetterTopicId],
      schemas: [schemaId],
    };
    const schemaName = `projects/${PROJECT}/schemas/${schemaId}`;
    const pubsub = new PubSub({ projectId: PROJECT });
    let transport: WerkenPubSubTransport | undefined;

    beforeAll(async () => {
      await resetPubSubFixtures(pubsub, fixtures);
      await pubsub.createSchema(schemaId, SchemaTypes.Avro, JSON.stringify(SCHEMA));
      await pubsub.createTopic({
        name: schemaTopicId,
        schemaSettings: { schema: schemaName, encoding: Encodings.Json },
      });
      await pubsub.topic(schemaTopicId).createSubscription(schemaSubId);
      for (const [topicId, subId] of [
        [plainTopicId, plainSubId],
        [transportTopicId, transportSubId],
        [deadLetterTopicId, deadLetterSubId],
      ]) {
        await pubsub.createTopic(topicId);
        await pubsub.topic(topicId).createSubscription(subId);
      }
    });

    afterAll(async () => {
      await transport?.close();
      await tidyPubSubFixtures(pubsub, fixtures);
      await pubsub.close();
    });

    test('delivers publisher-set googclient_* attributes verbatim on a topic with no schema', async () => {
      const forged = {
        googclient_schemaname: `${schemaName}@smuggled`,
        googclient_schemarevisionid: 'dead\nbeef',
        googclient_schemaencoding: 'BINARY',
      };

      // A rejected publish would throw here, and would be the reservation the old comment claimed.
      await pubsub
        .topic(plainTopicId)
        .publishMessage({ data: Buffer.from('{}'), attributes: forged });
      const [delivered] = await receive(pubsub, plainSubId, 1);

      expect(delivered.attributes).toEqual(forged);
    }, 60_000);

    test('overwrites forged googclient_* attributes on a topic with a schema attached', async () => {
      const schema = await pubsub.schema(schemaId).get();

      await pubsub.topic(schemaTopicId).publishMessage({
        data: Buffer.from(JSON.stringify({ id: 'e1' })),
        attributes: {
          googclient_schemaname: 'projects/elsewhere/schemas/other',
          googclient_schemarevisionid: '00000000',
          googclient_schemaencoding: 'BINARY',
        },
      });
      const [delivered] = await receive(pubsub, schemaSubId, 1);

      expect(delivered.attributes).toEqual({
        googclient_schemaname: schemaName,
        googclient_schemarevisionid: schema.revisionId,
        googclient_schemaencoding: 'JSON',
      });
    }, 60_000);

    // The case that used to nack forever: a well-formed name plus a revision that cannot be one.
    // The codec rebuilt `name@revision`, split it back on the first `@`, matched the reader type,
    // then asked the Schema Service for a revision that does not exist — an "unavailable" writer
    // schema, which defaults to nack and so redelivered the message indefinitely. Malformed
    // metadata says nothing about schema availability; it is a message this consumer cannot read.
    test('dead-letters a message whose forged schema revision is malformed instead of nacking it', async () => {
      const handled: unknown[] = [];
      transport = new WerkenPubSubTransport({
        projectId: PROJECT,
        subscription: transportSubId,
        deadLetterTopic: deadLetterTopicId,
        schemaRegistry: { readerTypeFor: (name) => (name === schemaName ? READER : undefined) },
        createClient: () => new PubSub({ projectId: PROJECT }),
      });
      transport.addHandler(TYPE, ((data: unknown) => void handled.push(data)) as never, true);
      await new Promise<void>((resolve, reject) => {
        // oxlint-disable-next-line typescript/prefer-promise-reject-errors -- forwards the callback's `unknown` error unchanged
        transport?.listen((error?: unknown) => (error ? reject(error) : resolve()));
      });

      const deadLetters = receive(pubsub, deadLetterSubId, 1);
      await pubsub.topic(transportTopicId).publishMessage({
        data: Buffer.from(JSON.stringify({ id: 'e1' })),
        attributes: {
          ...toPubSubAttributes({
            specversion: '1.0',
            id: '01931b7c-3f2a-7000-8000-00000000f0g3',
            source: 'https://example.test/service',
            type: TYPE,
            datacontenttype: 'application/json',
            extensions: {},
          }),
          googclient_schemaname: schemaName,
          googclient_schemarevisionid: 'x@y',
          googclient_schemaencoding: 'JSON',
        },
      });
      const [dead] = await deadLetters;

      expect(dead.attributes[DEAD_LETTER_ATTRIBUTES.stage]).toBe('decode');
      expect(dead.attributes[DEAD_LETTER_ATTRIBUTES.reason]).toMatch(/schema revision/);
      expect(handled).toEqual([]);
    }, 60_000);

    // A well-formed forgery passes the shape check: a real schema name and a revision id that has
    // the right shape but does not exist. The Schema Service answers NOT_FOUND (verified against the
    // emulator: gRPC code 5), and that used to count as "unavailable" — nack, forever. Nothing about
    // it changes on redelivery, so it is now a decode failure and dead-letters.
    test('dead-letters a well-formed forged reference to a revision that does not exist', async () => {
      const handled: unknown[] = [];
      transport = new WerkenPubSubTransport({
        projectId: PROJECT,
        subscription: transportSubId,
        deadLetterTopic: deadLetterTopicId,
        schemaRegistry: { readerTypeFor: (name) => (name === schemaName ? READER : undefined) },
        createClient: () => new PubSub({ projectId: PROJECT }),
      });
      transport.addHandler(TYPE, ((data: unknown) => void handled.push(data)) as never, true);
      await new Promise<void>((resolve, reject) => {
        // oxlint-disable-next-line typescript/prefer-promise-reject-errors -- forwards the callback's `unknown` error unchanged
        transport?.listen((error?: unknown) => (error ? reject(error) : resolve()));
      });

      const deadLetters = receive(pubsub, deadLetterSubId, 1);
      await pubsub.topic(transportTopicId).publishMessage({
        data: Buffer.from(JSON.stringify({ id: 'e1' })),
        attributes: {
          ...toPubSubAttributes({
            specversion: '1.0',
            id: '01931b7c-3f2a-7000-8000-00000000f0g4',
            source: 'https://example.test/service',
            type: TYPE,
            datacontenttype: 'application/json',
            extensions: {},
          }),
          googclient_schemaname: schemaName,
          googclient_schemarevisionid: 'deadbeef',
          googclient_schemaencoding: 'JSON',
        },
      });
      const [dead] = await deadLetters;

      expect(dead.attributes[DEAD_LETTER_ATTRIBUTES.stage]).toBe('decode');
      expect(dead.attributes[DEAD_LETTER_ATTRIBUTES.reason]).toMatch(/does not exist/);
      expect(handled).toEqual([]);
      // What werken published, through a real broker: no goog-prefixed key (production Pub/Sub would
      // reject the whole publish), and the schema reference carried as werken's own provenance.
      expect(Object.keys(dead.attributes).filter((key) => /^goog/i.test(key))).toEqual([]);
      expect(dead.attributes[DEAD_LETTER_ATTRIBUTES.schemaName]).toBe(schemaName);
      expect(dead.attributes[DEAD_LETTER_ATTRIBUTES.schemaRevision]).toBe('deadbeef');
    }, 60_000);
  },
);

interface Delivered {
  attributes: Record<string, string>;
  data: string;
}

/** Pulls `count` messages off a subscription with a raw SDK subscriber, acking each. */
async function receive(
  pubsub: PubSub,
  subscriptionId: string,
  count: number,
): Promise<Delivered[]> {
  const subscription = pubsub.subscription(subscriptionId);
  const received: Delivered[] = [];
  try {
    return await new Promise<Delivered[]>((resolve, reject) => {
      const timer = setTimeout(
        () =>
          reject(
            new Error(`received ${received.length} of ${count} messages on ${subscriptionId}`),
          ),
        25_000,
      );
      subscription.on('message', (message) => {
        message.ack();
        received.push({ attributes: { ...message.attributes }, data: message.data.toString() });
        if (received.length >= count) {
          clearTimeout(timer);
          resolve(received);
        }
      });
      subscription.on('error', (error) => {
        clearTimeout(timer);
        reject(error);
      });
    });
  } finally {
    await subscription.close();
  }
}
