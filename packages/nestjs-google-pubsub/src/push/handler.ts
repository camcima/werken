import type { IncomingMessage, ServerResponse } from 'node:http';
import type { PipelineResult } from '../pipeline.js';
import { escapeControlCharacters } from '../logging.js';
import { PushAuthError } from './auth.js';
import {
  PushFormatError,
  decodePushRequest,
  shortSubscriptionName,
  type PushDelivery,
} from './decode.js';

/** A plain Node request handler, so it mounts on Express, bare `http` or anything that passes `next`. */
export type PushRequestHandler = (
  req: IncomingMessage,
  res: ServerResponse,
  next?: (error?: unknown) => void,
) => void;

/**
 * `disabled` is pull mode, where the mounted route must behave as if it were not there. `starting`
 * and `draining` answer 503 so Pub/Sub retries against another instance.
 */
export type PushIngressState = 'disabled' | 'starting' | 'ready' | 'draining';

export interface PushHandlerDeps {
  readonly path: string;
  readonly state: () => PushIngressState;
  readonly maxBodyBytes: number;
  readonly handlerTimeoutMs: number;
  readonly allowedSubscriptions?: readonly string[];
  /** Present only when in-app auth is enabled. Rejects with PushAuthError. */
  readonly authenticate?: (authorization: string | undefined) => Promise<void>;
  readonly fallbackSubscription: string;
  /** `abandon` answers 503 if no response has been sent yet; the transport's drain calls it. */
  readonly dispatch: (
    delivery: PushDelivery,
    subscription: string,
    abandon: () => void,
  ) => Promise<PipelineResult>;
  readonly recordRejected: (status: number, reason: string) => void;
  readonly logger: { log(m: string): void; warn(m: string): void; error(m: string): void };
}

/**
 * Pub/Sub retries anything that is not a 2xx, so the status is the only acknowledgement channel.
 * A 400 is for messages that will never decode; retrying them cannot help, but it is what lets the
 * subscription's dead-letter policy take them. Everything else that failed is worth retrying.
 */
export function statusForResult(result: PipelineResult): 204 | 400 | 500 {
  if (result.outcome !== 'nack') return 204;
  return result.failure === 'invalid-envelope' || result.failure === 'undecodable' ? 400 : 500;
}

class BodyTooLargeError extends Error {}

type Reject = (status: number, reason: string, headers?: Record<string, string>) => void;

export function createPushRequestHandler(deps: PushHandlerDeps): PushRequestHandler {
  const { logger } = deps;
  let lateMountLogged = false;

  const handle = async (
    req: IncomingMessage,
    res: ServerResponse,
    next?: (error?: unknown) => void,
  ): Promise<void> => {
    // Late results, the timeout and a client that hung up all race to answer. Whoever gets there
    // first wins; writing twice would throw ERR_HTTP_HEADERS_SENT into a promise nobody awaits.
    let responded = false;
    const respond = (status: number, headers: Record<string, string> = {}): void => {
      if (responded || res.writableEnded || res.destroyed) {
        responded = true;
        return;
      }
      responded = true;
      res.statusCode = status;
      for (const [name, value] of Object.entries(headers)) res.setHeader(name, value);
      res.end();
    };
    const reject: Reject = (status, reason, headers) => {
      deps.recordRejected(status, reason);
      respond(status, headers);
    };
    const notHandled = (): void => {
      if (next) next();
      else respond(404);
    };

    // `originalUrl` survives an Express mount that strips the prefix from `url`.
    const rawUrl = (req as { originalUrl?: string }).originalUrl ?? req.url ?? '';
    const pathname = rawUrl.split(/[?#]/, 1)[0];
    if (pathname !== deps.path) return notHandled();

    // Before the method check: in pull mode the route must be indistinguishable from no route, so
    // a GET has to reach whatever the app would otherwise answer, not a 405 from a handler that is off.
    const state = deps.state();
    if (state === 'disabled') return notHandled();

    if (req.method !== 'POST') return respond(405, { allow: 'POST' });
    if (state !== 'ready') return reject(503, 'not-ready');

    // Something upstream already consumed the body, which is what happens when the route is mounted
    // behind a body parser. Waiting for 'end' would then hang until Pub/Sub's deadline, so answer
    // now; logged once per handler, because every delivery would hit it and the fix is the same.
    if (req.readableEnded || (req as { body?: unknown }).body !== undefined) {
      if (!lateMountLogged) {
        lateMountLogged = true;
        logger.error(
          'werken: the push request body was already read by other middleware — ' +
            'useWerkenPush must be called before app.init()/listen(), so the route runs ahead of ' +
            'the JSON body parser',
        );
      }
      return reject(500, 'body-already-read');
    }

    // Authentication comes before the body is touched: an unauthenticated caller must not be able
    // to make this process buffer megabytes, or learn the size limit from a 413.
    if (deps.authenticate) {
      try {
        await deps.authenticate(req.headers.authorization);
      } catch (error) {
        // Any rejection is a 401, except a verifier that could not run: it judged nothing. Only the fixed reason code is kept: the verifier library embeds
        // the whole JWT in its error messages, so the message must reach neither log nor client.
        const reason = error instanceof PushAuthError ? error.reason : 'invalid-token';
        logger.warn(`werken: push request rejected: ${reason}`);
        return reject(reason === 'verifier-unavailable' ? 503 : 401, reason);
      }
      // Verification can take a network round trip to fetch Google's keys. A client that hung up
      // meanwhile leaves a destroyed stream that never emits 'end' or 'error', so reading it would
      // park this request on listeners that never fire. Nobody is left to answer either.
      if (req.destroyed) return;
    }

    const declared = Number(req.headers['content-length']);
    if (declared > deps.maxBodyBytes) return tooLarge(req, res, reject, logger);

    let body: Buffer;
    try {
      body = await readBody(req, deps.maxBodyBytes);
    } catch (error) {
      if (error instanceof BodyTooLargeError) return tooLarge(req, res, reject, logger);
      // The client went away mid-upload; there is nobody left to answer.
      return respond(400);
    }

    let delivery: PushDelivery;
    try {
      delivery = decodePushRequest({ headers: req.headers, body });
    } catch (error) {
      const code = error instanceof PushFormatError ? error.code : 'unrecognised-format';
      logger.warn(
        `werken: push request rejected: ${code}. Use the wrapped format, or enable payload ` +
          `unwrapping with metadata (--push-no-wrapper-write-metadata) on the subscription`,
      );
      return reject(400, code);
    }

    const fullSubscription = delivery.subscription ?? deps.fallbackSubscription;
    const subscription = shortSubscriptionName(fullSubscription);
    const allowed = deps.allowedSubscriptions;
    if (allowed && !allowed.includes(fullSubscription) && !allowed.includes(subscription)) {
      logger.warn('werken: push request rejected: subscription-not-allowed');
      return reject(403, 'subscription-not-allowed');
    }

    const started = Date.now();
    let timer: NodeJS.Timeout | undefined;
    try {
      const settled = await new Promise<{ status: number; outcome: string }>((resolve) => {
        const abandon = (): void => resolve({ status: 503, outcome: 'abandoned' });
        timer = setTimeout(() => {
          logger.error(`werken: push handler timed out after ${deps.handlerTimeoutMs}ms`);
          resolve({ status: 500, outcome: 'timeout' });
        }, deps.handlerTimeoutMs);

        // A throw, a rejection and a late result all end here. The dispatch is never cancelled
        // (the handler may be mid-write), so its eventual outcome must have somewhere harmless to
        // go: resolve() is a no-op once the timeout or an abandon has won.
        Promise.resolve()
          .then(() => deps.dispatch(delivery, subscription, abandon))
          .then(
            (result) => resolve({ status: statusForResult(result), outcome: result.outcome }),
            (error: unknown) => {
              logger.error(`werken: push dispatch failed: ${errorText(error)}`);
              resolve({ status: 500, outcome: 'nack' });
            },
          );
      });

      // The status is decided before the line is written, so the log never disagrees with what
      // the client was told.
      const fields = {
        messageId: delivery.messageId,
        ceType: delivery.attributes['ce-type'],
        subscription,
        deliveryAttempt: delivery.deliveryAttempt ? delivery.deliveryAttempt : 1,
        status: settled.status,
        outcome: settled.outcome,
        durationMs: Date.now() - started,
      };
      // Guarded because the outcome is already final: a logger that throws here would otherwise
      // reach the outer catch and turn an ack into a 500, and Pub/Sub would redeliver a message
      // the handler already processed, on every attempt, for as long as the logger stays broken.
      try {
        logger.log(`werken: push delivery ${escapeControlCharacters(JSON.stringify(fields))}`);
      } catch {
        /* the status still goes out; losing one log line is the lesser failure */
      }
      respond(settled.status);
    } finally {
      clearTimeout(timer);
    }
  };

  return (req, res, next) => {
    handle(req, res, next).catch((error: unknown) => {
      // Last guard: this runs fire-and-forget, so a throw here would be an unhandled rejection.
      try {
        logger.error(`werken: push handler failed: ${errorText(error)}`);
      } catch {
        /* the logger is a candidate for having thrown */
      }
      if (!res.headersSent && !res.writableEnded && !res.destroyed) {
        res.statusCode = 500;
        res.end();
      }
    });
  };
}

function errorText(error: unknown): string {
  return escapeControlCharacters(error instanceof Error ? error.message : String(error));
}

/**
 * Answers 413 and only then drops the connection. Destroying the request first would reset the
 * socket before the status is written, and the sender would see a network error instead of a 413.
 */
function tooLarge(
  req: IncomingMessage,
  res: ServerResponse,
  reject: Reject,
  logger: PushHandlerDeps['logger'],
): void {
  logger.warn('werken: push request rejected: body-too-large');
  req.pause();
  res.once('close', () => req.destroy());
  reject(413, 'body-too-large', { connection: 'close' });
}

/** Buffers the body, giving up the moment the running total passes the limit. */
function readBody(req: IncomingMessage, limit: number): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    const cleanup = (): void => {
      req.off('data', onData);
      req.off('end', onEnd);
      req.off('error', onError);
    };
    const onData = (chunk: Buffer): void => {
      size += chunk.length;
      if (size > limit) {
        cleanup();
        req.pause();
        reject(new BodyTooLargeError());
        return;
      }
      chunks.push(chunk);
    };
    const onEnd = (): void => {
      cleanup();
      resolve(Buffer.concat(chunks, size));
    };
    const onError = (error: Error): void => {
      cleanup();
      reject(error);
    };
    req.on('data', onData);
    req.on('end', onEnd);
    req.on('error', onError);
  });
}
