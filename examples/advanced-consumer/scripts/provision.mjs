import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { Encodings, PubSub, SchemaTypes } from '@google-cloud/pubsub';
import pg from 'pg';

/**
 * Every target is required rather than inferred, because this script creates resources and runs
 * DDL. Left unset, `new PubSub({ projectId: undefined })` resolves a project from Application
 * Default Credentials, and `new pg.Pool({ connectionString: undefined })` falls back to the libpq
 * defaults — so a bare `node scripts/provision.mjs` would provision whatever those happen to point
 * at and report success. `pnpm provision` goes through provision.sh, which sets the dev defaults.
 */
function requireEnv(name, hint) {
  const value = process.env[name];
  if (value === undefined || value === '') {
    throw new Error(`werken example: ${name} is not set. ${hint}`);
  }
  return value;
}

const VIA_WRAPPER =
  'Run `pnpm --filter @werken/example-advanced-consumer provision`, which sets the dev defaults.';
// Required even though the SDK never needs it to be: without it the client talks to real Pub/Sub,
// and an example's provisioning script must not be able to create resources in a real project by
// accident. Terraform or your platform catalogue owns those.
requireEnv(
  'PUBSUB_EMULATOR_HOST',
  `This script provisions the local emulator only. ${VIA_WRAPPER}`,
);
const PROJECT = requireEnv('GCP_PROJECT_ID', VIA_WRAPPER);
const DATABASE_URL = requireEnv('DATABASE_URL', VIA_WRAPPER);
const SCHEMA_ID = 'shipment-events';
const TOPIC = 'shipment-events';
const SUBSCRIPTION = 'shipment-projection';
const DEAD_LETTER = 'shipment-events-dead-letters';

const definition = readFileSync(
  fileURLToPath(new URL('../schema/shipment-events.avsc', import.meta.url)),
  'utf8',
);
const pubsub = new PubSub({ projectId: PROJECT });
const ignoreExists = (error) => {
  if (error.code !== 6) throw error;
};

const SCHEMA_NAME = `projects/${PROJECT}/schemas/${SCHEMA_ID}`;
const RECREATE =
  'Delete it and re-run this script — for the emulator, `docker compose down && docker compose up -d` ' +
  'is the quickest way.';

await pubsub.createSchema(SCHEMA_ID, SchemaTypes.Avro, definition).catch(ignoreExists);

// Checked rather than assumed: ALREADY_EXISTS above says nothing about what the existing schema
// holds. One left over from before an edit to the .avsc would keep validating publishes against the
// old shape, while the consumer compiles its reader type from the file on disk — reader and registry
// disagreeing with nothing reporting it. Compared as parsed JSON so whitespace does not count.
const existingSchema = await pubsub.schema(SCHEMA_ID).get();
if (
  JSON.stringify(JSON.parse(existingSchema.definition ?? 'null')) !==
  JSON.stringify(JSON.parse(definition))
) {
  throw new Error(
    `werken example: schema ${SCHEMA_ID} already exists with a different definition from ` +
      `schema/shipment-events.avsc. ${RECREATE}`,
  );
}

await pubsub
  .createTopic({ name: TOPIC, schemaSettings: { schema: SCHEMA_NAME, encoding: Encodings.Json } })
  .catch(ignoreExists);

// Checked for the same reason as the subscription below: `schemaSettings` is fixed when a topic is
// created, so a leftover topic without them would be reused as-is. Pub/Sub would then attach no
// schema attributes, the consumer would fall back to plain JSON instead of Avro resolution, and every
// `ready` event (an Avro union carrier) would dead-letter for a reason that points at the payload.
const [topicMetadata] = await pubsub.topic(TOPIC).getMetadata();
const schemaSettings = topicMetadata.schemaSettings;
if (schemaSettings?.schema !== SCHEMA_NAME || schemaSettings?.encoding !== Encodings.Json) {
  throw new Error(
    `werken example: topic ${TOPIC} already exists with schemaSettings ${JSON.stringify(schemaSettings ?? null)}, ` +
      `not schema ${SCHEMA_NAME} with ${Encodings.Json} encoding, and they cannot be changed on an ` +
      `existing topic. ${RECREATE}`,
  );
}
await pubsub.createTopic(DEAD_LETTER).catch(ignoreExists);

// Ordering has to be enabled on the *subscription*, not just at publish time. The publisher sets
// `ordering: true`, which makes `subject` the ordering key, but a subscription without this flag
// still fans the two events for one shipment out concurrently — so a cancellation can be projected
// before the ready that preceded it, and the ordering the example advertises is silently inert.
await pubsub
  .topic(TOPIC)
  .createSubscription(SUBSCRIPTION, { enableMessageOrdering: true })
  .catch(ignoreExists);

// Checked rather than assumed, because `enableMessageOrdering` is create-only: Pub/Sub (and the
// emulator) reject an update to it as immutable, so a subscription left over from before this flag
// was set here would keep delivering out of order with nothing to show for it.
const [metadata] = await pubsub.subscription(SUBSCRIPTION).getMetadata();
if (metadata.enableMessageOrdering !== true) {
  throw new Error(
    `werken example: subscription ${SUBSCRIPTION} already exists without message ordering, and it ` +
      `cannot be added to an existing subscription. ${RECREATE}`,
  );
}

await pubsub.close();

const pool = new pg.Pool({ connectionString: DATABASE_URL });
// `werken_processed_events` mirrors docs/idempotency-schema.sql, which is the canonical copy — the
// library never runs DDL. It never issues DELETEs either, so pruning is the consumer's job: nothing
// here or in the worker removes expired markers, and the table grows forever without a scheduled
//
//   DELETE FROM werken_processed_events WHERE expires_at < now();
//
// `pruneExpiredSql(table?)` is exported for exactly that statement. The expires_at index below
// serves both the read-side expiry filter and that delete.
await pool.query(`
  CREATE TABLE IF NOT EXISTS werken_processed_events (
    consumer     text        NOT NULL,
    source       text        NOT NULL,
    event_id     text        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    expires_at   timestamptz NOT NULL,
    PRIMARY KEY (consumer, source, event_id)
  );
  CREATE INDEX IF NOT EXISTS werken_processed_events_expires_at_idx
    ON werken_processed_events (expires_at);
  CREATE TABLE IF NOT EXISTS shipment_projection (
    shipment_id text PRIMARY KEY,
    status      text NOT NULL,
    carrier     text,
    updated_at  timestamptz NOT NULL
  );
`);
await pool.end();

console.log(
  `provisioned topic=${TOPIC} subscription=${SUBSCRIPTION} dead-letter=${DEAD_LETTER} + Postgres tables`,
);
