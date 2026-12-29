import { Pool, type PoolConfig, type QueryResult } from 'pg';

type PGliteInstance = import('@electric-sql/pglite').PGlite;

const GLOBAL_PGLITE_KEY = Symbol.for('openmaic.pglite.singleton');
const globalStore = globalThis as typeof globalThis & {
  [GLOBAL_PGLITE_KEY]?: Promise<PGliteInstance>;
};

async function getPGliteInstance(dataDir: string): Promise<PGliteInstance> {
  if (!globalStore[GLOBAL_PGLITE_KEY]) {
    globalStore[GLOBAL_PGLITE_KEY] = (async () => {
      const { PGlite } = await import('@electric-sql/pglite');
      const db = new PGlite(dataDir);
      await db.waitReady;
      return db;
    })();
  }
  return globalStore[GLOBAL_PGLITE_KEY];
}

function createPGlitePool(connectionString: string): Pool {
  const dataDir = connectionString.replace(/^pglite:\/\//, '').trim() || './.openmaic-pglite';
  let lock = Promise.resolve();

  const runSerialized = async <T>(fn: (db: PGliteInstance) => Promise<T>): Promise<T> => {
    const prev = lock;
    let release!: () => void;
    lock = new Promise<void>((resolve) => {
      release = resolve;
    });
    await prev;
    try {
      const db = await getPGliteInstance(dataDir);
      return await fn(db);
    } finally {
      release();
    }
  };

  const execQuery = async (db: PGliteInstance, textOrConfig: unknown, values?: unknown[]): Promise<QueryResult> => {
    const text =
      typeof textOrConfig === 'string'
        ? textOrConfig
        : (textOrConfig as { text: string }).text;
    const params =
      typeof textOrConfig === 'string'
        ? values
        : (textOrConfig as { values?: unknown[] }).values ?? values;

    const res = await db.query(text, params);
    return {
      rows: res.rows as Record<string, unknown>[],
      rowCount: res.affectedRows ?? res.rows.length,
      command: '',
      oid: 0,
      fields: [],
    };
  };

  const poolLike = {
    query: (textOrConfig: unknown, values?: unknown[]) =>
      runSerialized((db) => execQuery(db, textOrConfig, values)),
    connect: async () => {
      let releaseClient!: () => void;
      const prev = lock;
      lock = new Promise<void>((resolve) => {
        releaseClient = resolve;
      });
      await prev;
      const db = await getPGliteInstance(dataDir);
      let released = false;
      return {
        query: (textOrConfig: unknown, values?: unknown[]) =>
          execQuery(db, textOrConfig, values),
        release: () => {
          if (!released) {
            released = true;
            releaseClient();
          }
        },
        on: () => {},
        removeListener: () => {},
      };
    },
    end: async () => {},
    on: () => poolLike,
    removeListener: () => poolLike,
  };

  return poolLike as unknown as Pool;
}

export function createPgPool(connectionString: string, options: Omit<PoolConfig, 'connectionString'> = {}): Pool {
  if (connectionString.trim().startsWith('pglite://')) {
    return createPGlitePool(connectionString);
  }
  return new Pool({
    connectionString,
    ...options,
  });
}
