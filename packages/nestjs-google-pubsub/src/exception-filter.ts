import { Catch } from '@nestjs/common';
import type { ExceptionFilter } from '@nestjs/common';

/**
 * Lets the transport see the error a handler actually threw.
 *
 * Without a filter, Nest logs an ordinary error itself and hands the transport
 * `{ status: 'error', message: 'Internal server error' }`, so Werken's log line and span, which carry
 * the event's id, cannot say what went wrong. The transport cannot undo that from its side: handlers
 * reach it already wrapped.
 *
 * Register it on the microservice (`app.useGlobalFilters(new WerkenExceptionFilter())`) or on a
 * consumer controller with `@UseFilters`. Not on an HTTP application: rethrowing there leaves the
 * request without Nest's error response.
 */
@Catch()
export class WerkenExceptionFilter implements ExceptionFilter {
  catch(exception: unknown): never {
    throw exception;
  }
}
