import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { WerkenExceptionFilter, WerkenPubSubTransport } from '@werken/nestjs-google-pubsub';
import { WorkerModule, requireDatabaseUrl, requireEnv } from './worker.module.js';
import { createPgExecutor } from './adapters/outbound/pg-executor.js';
import { createPgPool } from './adapters/outbound/pg-pool.js';
import { readerTypesFor } from './schema/reader-types.js';

/**
 * Cloud Run worker pools have no HTTP endpoint and no port to bind, so this is a microservice with
 * a custom transport rather than an HTTP app (§7.1).
 */
async function bootstrap() {
  // Constructed here, not fetched out of a booted context: Nest eagerly instantiates every
  // singleton a module declares, so a pool provider that reads DATABASE_URL would also run under
  // the tests, which never touch Postgres. Owning it at the entry point is also what lets the same
  // instance reach both consumers below — the projection through DI, the dedup marker through the
  // executor — so they are genuinely Mode A against one database rather than two pools that happen
  // to share a URL.
  const pool = createPgPool(requireDatabaseUrl());

  const projectId = requireEnv('GCP_PROJECT_ID', 'The GCP project holding the subscription.');

  const transport = new WerkenPubSubTransport({
    projectId,
    subscription: requireEnv(
      'PUBSUB_SUBSCRIPTION',
      'Run `pnpm --filter @werken/example-advanced-consumer provision` first.',
    ),
    // Required like the rest: three policies below and the handler's TerminalEventError all resolve
    // to it, and without one every one of them nacks forever instead.
    deadLetterTopic: requireEnv(
      'PUBSUB_DEAD_LETTER_TOPIC',
      'Run `pnpm --filter @werken/example-advanced-consumer provision` first.',
    ),

    // Resolves the writer schema by revision and decodes into the reader type above. Strict by
    // default: a schema that cannot be read fails the message rather than guessing.
    schemaRegistry: { readerTypeFor: readerTypesFor(projectId) },

    // The projection and the dedup marker share one pool, so both are Mode A against one database.
    idempotency: {
      consumer: 'shipment-projection',
      executor: () => createPgExecutor(pool),
    },

    validation: { onInvalidEnvelope: 'dead-letter', onDecodeFailure: 'dead-letter' },
    // Dead-letter, not ack. The catch-all `com.example.shipment.*` route already takes every type
    // on this stream, so only off-contract types reach this policy — a producer's typo such as
    // `com.example.shipments.ready.v1`, say. Acking would destroy those with no log and no copy to
    // redrive; on the dead-letter topic they are visible, and recoverable once the producer is fixed.
    onUnhandledPattern: 'dead-letter',

    flowControl: { maxOutstandingMessages: 100, maxOutstandingBytes: 50 * 1024 * 1024 },
    ackDeadline: { initialMs: 60_000, maxExtensionMs: 600_000 },
    // Inside the 10 seconds Cloud Run allows after SIGTERM.
    shutdownDrainTimeoutMs: 8_000,

    telemetry: { serviceName: 'shipment-projection' },
  });

  const worker = await NestFactory.createMicroservice(WorkerModule.forRoot(pool), {
    strategy: transport,
    bufferLogs: true,
  });

  // Without this, a handler's error reaches the logs as "Internal server error".
  worker.useGlobalFilters(new WerkenExceptionFilter());

  // The stream ended for good, and nothing resubscribes: exit so the platform starts a fresh instance.
  transport.on('disconnect', () => {
    void worker.close().finally(() => process.exit(1));
  });

  // Without this, Nest never calls the transport's close(), so scale-down kills in-flight handlers
  // and every interrupted message is reprocessed from scratch (§5.6).
  worker.enableShutdownHooks();

  await worker.listen();
}

void bootstrap();
