import { afterEach, describe, expect, test, vi } from 'vitest';
import type { Pool } from 'pg';
import { createPgPool } from '../src/adapters/outbound/pg-pool.js';

/**
 * pg-pool emits 'error' when a client sitting idle in the pool loses its backend — a Postgres
 * restart, an idle-session timeout, a terminated backend. An EventEmitter with no 'error' listener
 * throws that out of an I/O callback, which kills the worker without draining in-flight messages.
 *
 * Constructing a Pool does not connect, so none of this needs a database.
 */
describe('pg pool', () => {
  let pool: Pool | undefined;

  afterEach(async () => {
    vi.restoreAllMocks();
    await pool?.end();
    pool = undefined;
  });

  test('listens for idle-client errors', () => {
    pool = createPgPool('postgresql://user:pass@localhost:1/none');

    expect(pool.listenerCount('error')).toBeGreaterThan(0);
  });

  test('survives an idle-client error and reports it', () => {
    const reported = vi.spyOn(console, 'error').mockImplementation(() => {});
    pool = createPgPool('postgresql://user:pass@localhost:1/none');
    const target = pool;

    expect(() =>
      target.emit('error', new Error('terminating connection due to administrator command')),
    ).not.toThrow();
    expect(reported.mock.calls.flat().join(' ')).toContain(
      'terminating connection due to administrator command',
    );
  });
});
