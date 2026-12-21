/**
 * One-time import of jobs persisted by react-native-queue <= 3.x (Realm) into SQLite.
 *
 * Realm is deprecated; this module (and the realm dependency) will be removed in a future major release.
 */
import Realm from 'realm';
import { Config } from './config';

const LegacyJobSchema = {
  name: 'Job',
  primaryKey: 'id',
  properties: {
    id: 'string',
    name: 'string',
    payload: 'string',
    data: 'string',
    priority: 'int',
    active: { type: 'bool', default: false },
    timeout: 'int',
    created: 'date',
    failed: 'date?',
  },
};

const legacyConfig = {
  path: Config.REALM_PATH,
  schemaVersion: Config.REALM_SCHEMA_VERSION,
  schema: [LegacyJobSchema],
};

let migrationPromise = null;

function toTime(value) {
  if (value === null || value === undefined) {
    return null;
  }

  return value instanceof Date ? value.getTime() : new Date(value).getTime();
}

async function runMigration(db, RealmImpl) {
  if (!RealmImpl || typeof RealmImpl.exists !== 'function' || !RealmImpl.exists(legacyConfig)) {
    return 0;
  }

  // Copy every job to a plain object before closing Realm (Realm objects are invalid after close).
  const realm = await RealmImpl.open(legacyConfig);
  let jobs;

  try {
    jobs = Array.from(realm.objects('Job'), (job) => ({
      id: job.id,
      name: job.name,
      payload: job.payload,
      data: job.data,
      priority: job.priority,
      timeout: job.timeout,
      created: toTime(job.created),
      failed: toTime(job.failed),
    }));
  } finally {
    realm.close();
  }

  if (jobs.length) {
    // INSERT OR IGNORE keeps this idempotent if a previous run crashed before deleting the Realm file.
    // Jobs are imported inactive: anything active in Realm was interrupted and should be retried.
    db.executeBatch([
      {
        query:
          'INSERT OR IGNORE INTO jobs (id, name, payload, data, priority, active, timeout, created, failed) VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?)',
        params: jobs.map((job) => [
          job.id,
          job.name,
          job.payload,
          job.data,
          job.priority,
          job.timeout,
          job.created,
          job.failed,
        ]),
      },
    ]);
  }

  // Only delete the legacy file once its jobs are safely committed to SQLite.
  RealmImpl.deleteFile(legacyConfig);

  return jobs.length;
}

/**
 * Import jobs from a legacy Realm queue file, if one exists, then delete it.
 *
 * Runs at most once per process. Never throws: on failure the error is logged, 0 is
 * returned, and the import is retried on the next call (e.g. next app launch).
 *
 * @param db {object} - nitro-sqlite connection with the jobs table.
 * @param RealmImpl {object} - Realm implementation (injectable for tests).
 * @return {Promise<number>} - Number of legacy jobs found.
 */
export function migrateLegacyRealmQueue(db, RealmImpl = Realm) {
  if (!migrationPromise) {
    migrationPromise = runMigration(db, RealmImpl).catch((error) => {
      console.error('react-native-queue: failed to import legacy Realm jobs.', error); // eslint-disable-line no-console
      migrationPromise = null;

      return 0;
    });
  }

  return migrationPromise;
}

/**
 * Reset the once-per-process guard (tests only).
 */
export function resetLegacyRealmMigration() {
  migrationPromise = null;
}
