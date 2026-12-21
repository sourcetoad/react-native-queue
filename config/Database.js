/* global globalThis */
/**
 * SQLite database bootstrap (react-native-nitro-sqlite).
 */
import { open } from 'react-native-nitro-sqlite';
import { Config } from './config';

/**
 * Schema migrations. Index N migrates the database from user_version N to N + 1.
 * Never edit an existing migration; append a new one instead.
 */
const MIGRATIONS = [
  [
    `CREATE TABLE IF NOT EXISTS jobs (
      id TEXT PRIMARY KEY NOT NULL,
      name TEXT NOT NULL,
      payload TEXT NOT NULL,
      data TEXT NOT NULL,
      priority INTEGER NOT NULL DEFAULT 0,
      active INTEGER NOT NULL DEFAULT 0,
      timeout INTEGER NOT NULL,
      created INTEGER NOT NULL,
      failed INTEGER NULL
    )`,
    'CREATE INDEX IF NOT EXISTS jobs_next_idx ON jobs (failed, priority DESC, created ASC)',
    'CREATE INDEX IF NOT EXISTS jobs_name_next_idx ON jobs (name, failed, priority DESC, created ASC)',
  ],
];

export const SCHEMA_VERSION = MIGRATIONS.length;

// How long a statement waits for a lock held by another connection before throwing SQLITE_BUSY.
export const BUSY_TIMEOUT_MS = 5000;

// Stored on globalThis so a Fast Refresh re-evaluation of this module reuses the
// open connection; nitro-sqlite throws when a managed connection is opened twice.
const GLOBAL_KEY = '__reactNativeQueueDatabase';

function migrate(db) {
  const currentVersion = db.execute('PRAGMA user_version').rows._array[0].user_version;

  for (let version = currentVersion; version < MIGRATIONS.length; version++) {
    db.executeBatch([
      ...MIGRATIONS[version].map((query) => ({ query })),
      { query: `PRAGMA user_version = ${version + 1}` },
    ]);
  }
}

/**
 * Convert a jobs table row into the job shape used by the queue (and previously by Realm).
 *
 * @param row {object} - Row from the jobs table.
 * @return {object} - Job object.
 */
export function rowToJob(row) {
  return {
    id: row.id,
    name: row.name,
    payload: row.payload,
    data: row.data,
    priority: row.priority,
    active: !!row.active,
    timeout: row.timeout,
    created: new Date(row.created),
    failed: row.failed === null || row.failed === undefined ? null : new Date(row.failed),
  };
}

export default class Database {
  /**
   * Get the singleton SQLite connection, opening and migrating it if needed.
   *
   * @return {object} - nitro-sqlite connection.
   */
  static getInstance() {
    if (!globalThis[GLOBAL_KEY]) {
      const db = open({ name: Config.SQLITE_NAME });

      try {
        // Wait (instead of failing immediately with SQLITE_BUSY) when another connection holds the
        // lock, e.g. a second JS runtime or app extension. Realm's write() waited the same way.
        db.execute(`PRAGMA busy_timeout = ${BUSY_TIMEOUT_MS}`);
        db.execute('PRAGMA journal_mode = WAL');
        migrate(db);
      } catch (error) {
        db.close();
        throw error;
      }

      globalThis[GLOBAL_KEY] = db;
    }

    return globalThis[GLOBAL_KEY];
  }

  /**
   * Close the singleton connection (mostly useful for tests).
   */
  static close() {
    const db = globalThis[GLOBAL_KEY];
    globalThis[GLOBAL_KEY] = null;

    if (db) {
      db.close();
    }
  }
}
