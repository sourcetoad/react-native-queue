// Define globals for eslint.
/* global describe it beforeEach afterEach jest */

// Real Realm is never loaded: its Node binary download may be blocked, and a fake is injected instead.
jest.mock('realm', () => ({}));

// Load dependencies
import should from 'should'; // eslint-disable-line no-unused-vars
import { resetAllDatabases } from 'react-native-nitro-sqlite/mock';
import queueFactory from '../index';
import Worker from '../Models/Worker';
import Database from '../config/Database';
import { migrateLegacyRealmQueue, resetLegacyRealmMigration } from '../config/legacyRealmMigration';

function legacyJob(overrides = {}) {
  return {
    id: 'job-1',
    name: 'job-name',
    payload: JSON.stringify({ foo: 'bar' }),
    data: JSON.stringify({ attempts: 1 }),
    priority: 0,
    active: false,
    timeout: 25000,
    created: new Date(1000),
    failed: null,
    ...overrides,
  };
}

function fakeRealm(jobs, { exists = true } = {}) {
  const fake = {
    fileExists: exists,
    exists: jest.fn(() => fake.fileExists),
    open: jest.fn(async () => ({
      objects: jest.fn(() => jobs),
      close: jest.fn(),
    })),
    deleteFile: jest.fn(() => {
      fake.fileExists = false;
    }),
  };

  return fake;
}

function rows(db) {
  return Array.from(db.execute('SELECT * FROM jobs ORDER BY id').rows._array);
}

function resetAll() {
  Database.close();
  resetAllDatabases();
  resetLegacyRealmMigration();
  Worker.workers = {};
}

describe('Legacy Realm migration', function () {
  beforeEach(resetAll);
  afterEach(() => {
    resetAll();
    jest.restoreAllMocks();
  });

  it('does nothing when there is no legacy Realm file', async () => {
    const realm = fakeRealm([], { exists: false });

    (await migrateLegacyRealmQueue(Database.getInstance(), realm)).should.equal(0);
    realm.open.mock.calls.length.should.equal(0);
    realm.deleteFile.mock.calls.length.should.equal(0);
  });

  it('copies jobs, resets active, keeps failed, then deletes the Realm file', async () => {
    const realm = fakeRealm([
      legacyJob({ id: 'job-1', active: true }),
      legacyJob({ id: 'job-2', failed: new Date(5000), priority: 4 }),
    ]);
    const db = Database.getInstance();

    (await migrateLegacyRealmQueue(db, realm)).should.equal(2);

    const imported = rows(db);
    imported.length.should.equal(2);
    imported[0].should.have.properties({ id: 'job-1', active: 0, failed: null, created: 1000 });
    imported[1].should.have.properties({ id: 'job-2', active: 0, failed: 5000, priority: 4 });
    realm.deleteFile.mock.calls.length.should.equal(1);
  });

  it('a crash before deleting the Realm file does not duplicate jobs', async () => {
    jest.spyOn(console, 'error').mockImplementation(() => {});
    const realm = fakeRealm([legacyJob({ id: 'job-1' }), legacyJob({ id: 'job-2' })]);
    realm.deleteFile.mockImplementationOnce(() => {
      throw new Error('crash');
    });
    const db = Database.getInstance();

    // First attempt fails after inserting, but never throws.
    (await migrateLegacyRealmQueue(db, realm)).should.equal(0);
    rows(db).length.should.equal(2);

    // Retry imports again (INSERT OR IGNORE) and finally deletes the file.
    db.execute('UPDATE jobs SET data = ? WHERE id = ?', [
      '{"attempts":1,"failedAttempts":1}',
      'job-1',
    ]);
    (await migrateLegacyRealmQueue(db, realm)).should.equal(2);

    const imported = rows(db);
    imported.length.should.equal(2);
    imported[0].data.should.equal('{"attempts":1,"failedAttempts":1}');
    realm.deleteFile.mock.calls.length.should.equal(2);
  });

  it('runs at most once per process', async () => {
    const realm = fakeRealm([legacyJob()]);
    const db = Database.getInstance();

    await Promise.all([migrateLegacyRealmQueue(db, realm), migrateLegacyRealmQueue(db, realm)]);
    await migrateLegacyRealmQueue(db, realm);

    realm.exists.mock.calls.length.should.equal(1);
    realm.open.mock.calls.length.should.equal(1);
  });

  it('the package factory still returns a working queue', async () => {
    const queue = await queueFactory();
    queue.createJob('job-name', {}, {}, false);

    (await queue.getJobs()).length.should.equal(1);
  });
});
