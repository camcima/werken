import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import avro from 'avsc';

/**
 * The READER schema — the shape this consumer was compiled against. Never the writer schema from
 * the registry: resolution is what lets a producer add a field without breaking us, and reading
 * with the writer's own type would silently adopt whatever it changed.
 */
const DEFINITION = readFileSync(
  fileURLToPath(new URL('../../schema/shipment-events.avsc', import.meta.url)),
  'utf8',
);

const SHIPMENT_EVENT = avro.Type.forSchema(JSON.parse(DEFINITION) as avro.Schema);

/**
 * Pub/Sub passes the fully-qualified schema name (`projects/p/schemas/name`). This service reads one
 * stream, so the one schema on its topic resolves to the one reader type; returning undefined makes
 * the codec fail closed, which is what we want for anything unexpected.
 *
 * The match is on the whole name, project included, not a suffix. On a topic with no schema the
 * schema attributes are whatever the publisher set, so a suffix match would let a message point the
 * codec at a `shipment-events` schema in some other project and have its body read against a writer
 * schema this stream never used.
 */
export function readerTypesFor(projectId: string): (schemaName: string) => avro.Type | undefined {
  const expected = `projects/${projectId}/schemas/shipment-events`;
  return (schemaName) => (schemaName === expected ? SHIPMENT_EVENT : undefined);
}
