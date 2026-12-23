import { Pool, PoolClient } from 'pg';

// ---------------------------------------------------------------------------
// Connection pool configuration
// ---------------------------------------------------------------------------

/**
 * Minimum connections kept alive in the pool.
 * Matches the Prisma minimum pool size so both clients compete for the same
 * underlying Postgres connections in predictable numbers.
 */
export const MIN_CONNECTIONS = 2;

/**
 * Maximum connections the pool may open simultaneously.
 * Sized to stay well within the Postgres default of 100 max_connections when
 * running multiple service replicas (2 API pods × 10 = 20 connections max).
 */
export const MAX_CONNECTIONS = 10;

const ROLE_DEFAULTS = { api: 10, indexer: 5, worker: 5 } as const;
export type DatabaseServiceRole = keyof typeof ROLE_DEFAULTS;

function poolSettings(env: NodeJS.ProcessEnv = process.env): { role: DatabaseServiceRole; max: number } {
  const rawRole = env.SERVICE_ROLE ?? 'api';
  if (!(rawRole in ROLE_DEFAULTS)) throw new Error('SERVICE_ROLE must be api, indexer, or worker');
  const role = rawRole as DatabaseServiceRole;
  const variable = `DB_POOL_MAX_${role.toUpperCase()}`;
  const rawMax = env[variable];
  const max = rawMax === undefined ? ROLE_DEFAULTS[role] : Number(rawMax);
  if (!Number.isInteger(max) || max < 1 || max > MAX_CONNECTIONS) {
    throw new Error(`${variable} must be an integer from 1 to ${MAX_CONNECTIONS}`);
  }
  const replicas = Number(env[`DB_REPLICAS_${role.toUpperCase()}`] ?? '1');
  const totalBudget = Number(env.DB_CONNECTION_BUDGET ?? '100');
  if (!Number.isInteger(replicas) || replicas < 1 || !Number.isInteger(totalBudget) || totalBudget < 1) {
    throw new Error('DB replica count and DB_CONNECTION_BUDGET must be positive integers');
  }
  if (max * replicas > totalBudget) throw new Error(`${variable} times DB_REPLICAS_${role.toUpperCase()} exceeds DB_CONNECTION_BUDGET`);
  return { role, max };
}

let pool: Pool | null = null;

/**
 * Returns the shared pg connection pool, creating it on first call.
 * Reads DATABASE_URL from the environment.
 *
 * Pool settings:
 *   min: 2  — keep at least 2 warm connections at all times
 *   max: 10 — cap at 10 concurrent connections per process
 *   idleTimeoutMillis: 30000  — release idle connections after 30 s
 *   connectionTimeoutMillis: 5000 — fail fast if no connection is available within 5 s
 */
export function getPool(): Pool {
  if (!pool) {
    const settings = poolSettings();
    const connectionString = process.env.DATABASE_URL;
    if (!connectionString) {
      throw new Error('DATABASE_URL environment variable is not set');
    }
    pool = new Pool({
      connectionString,
      min: Math.min(MIN_CONNECTIONS, settings.max),
      max: settings.max,
      idleTimeoutMillis: 30_000,
      connectionTimeoutMillis: 5_000,
    });

    // Surface unexpected pool errors to stderr so they appear in structured logs
    pool.on('error', (err: Error) => {
      process.stderr.write(
        `[db/pool] Unexpected error on idle client: ${err.message}\n`,
      );
    });
  }
  return pool;
}

/** Safe aggregate utilization counters for operations endpoints. */
export function getPoolMetrics(): { total: number; idle: number; waiting: number } | null {
  return pool ? { total: pool.totalCount, idle: pool.idleCount, waiting: pool.waitingCount } : null;
}

/**
 * Executes a function inside a single client transaction.
 * Automatically commits on success and rolls back on error.
 */
export async function withTransaction<T>(
  fn: (client: PoolClient) => Promise<T>,
): Promise<T> {
  const client = await getPool().connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Drains and closes the pg connection pool.
 * Called during graceful shutdown to ensure all in-flight queries complete
 * before the process exits.
 */
export async function closePool(): Promise<void> {
  if (pool) {
    await pool.end();
    pool = null;
  }
}
