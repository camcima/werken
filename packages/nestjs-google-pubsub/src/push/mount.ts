import type { WerkenPubSubTransport } from '../transport.js';
import type { PushRequestHandler } from './handler.js';

/**
 * Mounts the transport's push route on a Nest (Express) application.
 *
 * Call it before `app.init()`/`app.listen()`. Express runs middleware in registration order, and
 * Nest registers its JSON body parser, its routes and its not-found handler during init — so a
 * route mounted first runs ahead of all three. That is the point: the parser's 100 kB default
 * would refuse real push bodies, and global guards, which apply only to controller routes, never
 * see a request Pub/Sub sends. A global prefix does not apply either, so the route stays exactly
 * where the push subscription's endpoint points.
 *
 * Mounted after init, the route lands behind Nest's not-found handler and every push is answered
 * 404 without reaching it. Mounted behind a body parser, it finds the body already read and
 * answers 500 with an error log naming this function.
 *
 * Safe in both modes. In pull mode the route passes every request on as if it were not mounted,
 * so one bootstrap serves both.
 */
export function useWerkenPush(
  app: { use(path: string, handler: PushRequestHandler): unknown },
  transport: WerkenPubSubTransport,
): void {
  app.use(transport.pushPath, transport.pushRequestHandler());
}
