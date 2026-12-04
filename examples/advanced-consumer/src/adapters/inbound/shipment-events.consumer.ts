import { Controller } from "@nestjs/common";
import { Ctx, EventPattern, Payload } from "@nestjs/microservices";
import { TerminalEventError } from "@werken/nestjs-google-pubsub";
import type { CloudEventContext } from "@werken/nestjs-google-pubsub";
import { ShipmentProjection } from "../../domain/ports.js";

/**
 * How far an event's `ce-time` may run ahead of the broker-assigned publish time before it is
 * refused.
 *
 * The projection keeps whichever row carries the latest event time, and `ce-time` is set by the
 * producer. One event stamped far in the future — a producer with a skewed clock or a timezone bug,
 * or a deliberately poisoned message — would otherwise win that comparison against every later
 * event for the shipment, freezing the row with nothing reporting it. The publish time is assigned
 * by Pub/Sub, so the producer cannot move it; an event cannot genuinely have occurred after it was
 * published. Five minutes absorbs ordinary clock drift between the producer and the broker without
 * leaving room to pin a row for longer than that.
 */
const MAX_EVENT_TIME_SKEW_MS = 5 * 60_000;

interface ShipmentEventV1 {
  readonly shipmentId?: string;
  readonly carrier?: string | null;
}

@Controller()
export class ShipmentEventsConsumer {
  constructor(private readonly projection: ShipmentProjection) {}

  /**
   * Every revision of ready. The wildcard is per kind, not per stream, so a ready.v2 lands here
   * without a code change while the status still comes from what the event says happened.
   */
  @EventPattern("com.example.shipment.ready.*")
  async onShipmentReady(@Payload() data: unknown, @Ctx() ctx: CloudEventContext) {
    const event = requireShipmentEvent(data);
    await this.projection.apply({
      shipmentId: event.shipmentId,
      status: "ready",
      carrier: event.carrier ?? undefined,
      occurredAt: requirePlausibleEventTime(ctx),
    });
  }

  /** Every revision of cancelled, for the same reason. */
  @EventPattern("com.example.shipment.cancelled.*")
  async onShipmentCancelled(@Payload() data: unknown, @Ctx() ctx: CloudEventContext) {
    const event = requireShipmentEvent(data);
    await this.projection.apply({
      shipmentId: event.shipmentId,
      status: "cancelled",
      // Deliberately erases the carrier (the projection writes it as NULL): a cancelled shipment
      // has no carrier handling it, and leaving the old one there reads as though it still does.
      carrier: undefined,
      occurredAt: requirePlausibleEventTime(ctx),
    });
  }

  /**
   * Everything else on the stream: a kind this projection has no status for, such as a future
   * `delayed.v1`. The two routes above outrank this one because their literal prefix is longer.
   *
   * Dead-lettered rather than guessed at. Projecting an unknown kind as "ready" would quietly
   * resurrect cancelled shipments, and acking it would lose it; on the dead-letter topic it waits to
   * be redriven once the projection learns the new kind.
   */
  @EventPattern("com.example.shipment.*")
  onUnknownShipmentEvent(@Payload() _data: unknown, @Ctx() ctx: CloudEventContext) {
    throw new TerminalEventError(`no projection for ${ctx.type}`, { type: ctx.type });
  }
}

/**
 * Terminal, not transient: a payload with no usable shipment id will never acquire one on
 * redelivery, so retrying only burns the budget. The detail rides along into `werken-dl-detail`.
 *
 * The shape is checked before anything is read from it. A TypeError on a null payload, or a NOT
 * NULL violation from a null id reaching Postgres, would be transient as far as the pipeline can
 * tell — and would redeliver forever.
 */
function requireShipmentEvent(data: unknown): ShipmentEventV1 & { shipmentId: string } {
  const event = (typeof data === "object" && data !== null ? data : {}) as Record<string, unknown>;
  const { shipmentId, carrier } = event;
  if (typeof shipmentId !== "string" || shipmentId === "") {
    throw new TerminalEventError("payload carries no shipmentId", {
      received: typeof data === "object" && data !== null ? Object.keys(data) : typeof data,
    });
  }
  if (carrier !== undefined && carrier !== null && typeof carrier !== "string") {
    throw new TerminalEventError("payload carrier is not a string", { received: typeof carrier });
  }
  return { shipmentId, carrier };
}

/**
 * Terminal, not transient: the timestamp is part of the message, so a redelivery carries the same
 * one and would be refused again. Dead-lettered rather than clamped to the publish time, because a
 * producer stamping the future is a defect someone needs to see, and an event projected at a time it
 * never claimed would hide it.
 */
function requirePlausibleEventTime(ctx: CloudEventContext): Date {
  const aheadMs = ctx.time.getTime() - ctx.publishTime.getTime();
  if (aheadMs > MAX_EVENT_TIME_SKEW_MS) {
    throw new TerminalEventError("event time is ahead of its publish time", {
      time: ctx.time.toISOString(),
      publishTime: ctx.publishTime.toISOString(),
      maxSkewMs: MAX_EVENT_TIME_SKEW_MS,
    });
  }
  return ctx.time;
}
