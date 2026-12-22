import { describe, expect, test, vi } from 'vitest';
import { WerkenPubSubTransport } from '@werken/nestjs-google-pubsub';
import { skipUnlessAvailable } from '@werken/test-support';

const PROJECT = process.env.PUBSUB_PROJECT_ID ?? 'werken-it';

/** Against the real SDK, because when it gives up on a stream is the SDK's decision, not ours. */
describe.skipIf(skipUnlessAvailable('PUBSUB_EMULATOR_HOST', process.env.PUBSUB_EMULATOR_HOST))(
  'a subscription that does not exist',
  () => {
    function transportFor(verifySubscription: boolean) {
      const transport = new WerkenPubSubTransport({
        projectId: PROJECT,
        subscription: 'werken-it-never-created',
        verifySubscription,
      });
      transport.addHandler('com.example.a', () => Promise.resolve(undefined as never), true);
      const listen = () => new Promise<unknown>((resolve) => transport.listen(resolve));
      return { transport, listen };
    }

    test('ends as disconnected instead of an idle worker that looks connected', async () => {
      const { transport, listen } = transportFor(false);
      const statuses: string[] = [];
      transport.status.subscribe((s) => statuses.push(s));
      const disconnected = vi.fn();
      transport.on('disconnect', disconnected);
      try {
        expect(await listen()).toBeUndefined();
        await vi.waitFor(() => expect(disconnected).toHaveBeenCalledTimes(1), 10_000);
        expect(statuses).toEqual(['connected', 'disconnected']);
      } finally {
        await transport.close();
      }
    });

    test('fails startup with verifySubscription', async () => {
      const { listen } = transportFor(true);
      expect(String(await listen())).toMatch(/does not exist/);
    });
  },
);
