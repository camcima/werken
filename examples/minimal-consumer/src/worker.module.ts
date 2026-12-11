import { Module } from '@nestjs/common';
import { ShipmentEventsConsumer } from './adapters/inbound/shipment-events.consumer.js';
import { DispatchShipment, ShipmentLookup } from './domain/ports.js';

/** Stand-ins so the example runs on its own; a real service binds these to real adapters. */
class InMemoryShipmentLookup extends ShipmentLookup {
  // oxlint-disable-next-line typescript/require-await -- implements the async ShipmentLookup port
  async find(id: string) {
    return typeof id === 'string' && id.startsWith('known-')
      ? { id, destination: 'warehouse-3' }
      : undefined;
  }
}

class LoggingDispatchShipment extends DispatchShipment {
  // oxlint-disable-next-line typescript/require-await -- implements the async DispatchShipment port
  async execute(command: { shipment: { id: string }; carrier: string }) {
    // Quoted and escaped, because both values come from the message body: a raw line break in one
    // would let a producer forge whole log lines.
    console.log(
      `dispatched ${quoteForLog(command.shipment.id)} via ${quoteForLog(command.carrier)}`,
    );
  }
}

/**
 * JSON-quotes a value for a log line, then escapes what JSON.stringify leaves raw.
 *
 * JSON.stringify only escapes U+0000-U+001F. DEL, the C1 block (including NEL, U+0085) and the two
 * Unicode line separators pass through it untouched, and a log viewer that treats any of them as a
 * line break would show a producer-forged record. This is the same set the library's own log
 * escaping covers, written out here because that helper is not part of the package's public API.
 */
function quoteForLog(value: string): string {
  return JSON.stringify(value).replace(
    /[\p{Cc}\u2028\u2029]/gu,
    (character) => `\\u${character.charCodeAt(0).toString(16).padStart(4, '0')}`,
  );
}

@Module({
  controllers: [ShipmentEventsConsumer],
  providers: [
    { provide: ShipmentLookup, useClass: InMemoryShipmentLookup },
    { provide: DispatchShipment, useClass: LoggingDispatchShipment },
  ],
})
export class WorkerModule {}
