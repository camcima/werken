import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { WerkenExceptionFilter, WerkenPubSubTransport } from '@werken/nestjs-google-pubsub';
import { WorkerModule } from './worker.module.js';

/**
 * Cloud Run worker pools have no HTTP endpoint and no port to bind, so this is a microservice with
 * a custom transport rather than an HTTP app (§7.1).
 */
async function bootstrap() {
  const transport = new WerkenPubSubTransport({
    projectId: requireEnv('GCP_PROJECT_ID'),
    subscription: requireEnv('PUBSUB_SUBSCRIPTION'),
    // Required, not optional: the handler's TerminalEventError depends on it. Without a topic every
    // terminal message nacks and redelivers until retention expires.
    deadLetterTopic: requireEnv('PUBSUB_DEAD_LETTER_TOPIC'),

    flowControl: { maxOutstandingMessages: 50, maxOutstandingBytes: 20 * 1024 * 1024 },

    idempotency: {
      consumer: 'shipment-dispatch',
      // Mode A: a pool-backed executor. See the README for the adapter for your driver.
      // executor: () => myExecutor,
    },

    // Development only. Unset in production, where it fails startup unless explicitly overridden.
    resourcePrefix: process.env.WERKEN_RESOURCE_PREFIX,

    telemetry: { serviceName: 'shipment-dispatch' },
  });

  const app = await NestFactory.createMicroservice(WorkerModule, {
    strategy: transport,
    bufferLogs: true,
  });

  // Without this, a handler's error reaches the logs as "Internal server error".
  app.useGlobalFilters(new WerkenExceptionFilter());

  // The stream ended for good, and nothing resubscribes: exit so the platform starts a fresh instance.
  transport.on('disconnect', () => {
    void app.close().finally(() => process.exit(1));
  });

  // Without this, Nest never calls the transport's close(), so scale-down kills in-flight handlers
  // and every interrupted message is reprocessed from scratch (§5.6).
  app.enableShutdownHooks();

  await app.listen();
}

function requireEnv(name: string): string {
  const value = process.env[name];
  if (value === undefined || value === '') throw new Error(`${name} is required`);
  return value;
}

void bootstrap();
