import { Pool } from 'pg';

/**
 * The one place the example builds a `pg` Pool, so no construction site can forget the listener.
 *
 * pg-pool emits 'error' when a client sitting idle in the pool loses its backend: a Postgres
 * restart, a failover, an idle-session timeout, an administrator terminating the connection. A Node
 * EventEmitter with no 'error' listener throws, and here it throws out of an I/O callback, so the
 * worker dies on the spot — no shutdown drain, every in-flight handler cut off mid-write.
 *
 * Logged and survived rather than treated as fatal. The pool has already discarded the broken
 * client and opens a fresh one on the next checkout, and an idle client's failure says nothing about
 * any message in flight. If the database really is gone, the next query fails inside a handler,
 * which nacks that message for redelivery — the loud failure still happens, just where it can be
 * attributed to a message instead of taking every other one down with it.
 */
export function createPgPool(connectionString: string): Pool {
  const pool = new Pool({ connectionString });
  pool.on('error', (error) => {
    console.error(
      'werken example: an idle Postgres client failed; the pool will replace it.',
      error,
    );
  });
  return pool;
}
