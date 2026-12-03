import { describe, expect, test, vi } from "vitest";
import { createEventPublisher } from "@werken/nestjs-google-pubsub";
import type { PubSubClientLike } from "@werken/nestjs-google-pubsub";

/**
 * The branch the optional OpenTelemetry cache exists for: the package is not installed. It is a
 * separate file from otel-loading.test.ts because the cache is module state, and the repo itself
 * has `@opentelemetry/api` installed — so the only way to reach "not installed" is a mock that
 * reports it missing from the very first lookup.
 *
 * "Not installed" has to be remembered as an answer of its own. A cache that only remembers success
 * re-runs the failed `require` on every published message, which is exactly the cost it was added
 * to remove.
 */
const loads = vi.fn();
vi.mock("../src/optional-require.cjs", () => ({
  optionalRequire: (name: string) => {
    loads(name);
    return undefined;
  },
}));

describe("optional OpenTelemetry loading, package absent", () => {
  test("resolves the missing module once however many events are published", async () => {
    const publisher = createEventPublisher({
      source: "https://example.test/service",
      client: {
        topic: () => ({ publishMessage: async () => "msg-1" }),
        subscription: vi.fn(),
        close: async () => {},
      } as unknown as PubSubClientLike,
      topicResolver: (type) => type.replaceAll(".", "-"),
    });

    for (let i = 0; i < 25; i++) {
      await publisher.publish({ type: "com.example.thing.happened.v1", data: { i } });
    }

    const otelLoads = loads.mock.calls.filter(([name]) => name === "@opentelemetry/api");
    expect(otelLoads).toHaveLength(1);
  });
});
