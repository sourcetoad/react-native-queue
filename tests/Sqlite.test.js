// Define globals for eslint.
/* global describe it beforeEach afterEach jest */

// Pass-through wrapper so tests can observe the connection Database opens.
jest.mock('react-native-nitro-sqlite', () => {
  const actual = jest.requireActual('react-native-nitro-sqlite');
  return { ...actual, open: jest.fn(actual.open) };
});

// Load dependencies
import { open } from 'react-native-nitro-sqlite';
import should from 'should'; // eslint-disable-line no-unused-vars
import { resetAllDatabases } from 'react-native-nitro-sqlite/mock';
import QueueFactory from '../Models/Queue';
import Worker from '../Models/Worker';
import Database, { BUSY_TIMEOUT_MS } from '../config/Database';

function resetAll() {
  Database.close();
  resetAllDatabases();
  Worker.workers = {};
}

describe('SQLite storage', function () {
  beforeEach(resetAll);
  afterEach(resetAll);

  it('getJobs() returns jobs in the legacy job shape', async () => {
    const queue = await QueueFactory();
    queue.createJob('job-name', { foo: 'bar' }, { priority: 3, timeout: 100, attempts: 2 }, false);

    const jobs = await queue.getJobs();
    jobs.length.should.equal(1);

    const job = jobs[0];
    job.should.have.properties({
      name: 'job-name',
      payload: JSON.stringify({ foo: 'bar' }),
      data: JSON.stringify({ attempts: 2 }),
      priority: 3,
      active: false,
      timeout: 100,
      failed: null,
    });
    job.id.should.be.a.String();
    job.created.should.be.instanceOf(Date);
  });

  it('createJob() returns the id of the new job', async () => {
    const queue = await QueueFactory();
    const id = queue.createJob('job-name', {}, {}, false);

    id.should.be.a.String();
    (await queue.getJobs())[0].id.should.equal(id);
  });

  it('getConcurrentJobs() breaks priority/created ties by insertion order', async () => {
    const queue = await QueueFactory();
    queue.addWorker('job-name', () => {}, { concurrency: 5 });

    const ids = [];
    for (let i = 0; i < 5; i++) {
      ids.push(queue.createJob('job-name', { i }, {}, false));
    }

    // Force every job into the same millisecond.
    queue.db.execute('UPDATE jobs SET created = 1000');

    const jobs = await queue.getConcurrentJobs();
    jobs.map((job) => job.id).should.deepEqual(ids);
    jobs.forEach((job) => job.active.should.be.true());
  });

  it('jobs left active by a crash are retried by start() but skipped by start(lifespan)', async () => {
    const queue = await QueueFactory();
    const processed = [];
    queue.addWorker('job-name', (id) => {
      processed.push(id);
    });

    const id = queue.createJob('job-name', {}, { timeout: 100 }, false);
    queue.db.execute('UPDATE jobs SET active = 1 WHERE id = ?', [id]);

    await queue.start(10000);
    processed.should.deepEqual([]);
    (await queue.getJobs()).length.should.equal(1);

    await queue.start();
    processed.should.deepEqual([id]);
    (await queue.getJobs()).length.should.equal(0);
  });

  it('jobs persist across database connections', async () => {
    const queue = await QueueFactory();
    const id = queue.createJob('job-name', { foo: 'bar' }, {}, false);

    Database.close();

    const reopened = await QueueFactory();
    const jobs = await reopened.getJobs();
    jobs.length.should.equal(1);
    jobs[0].id.should.equal(id);
    jobs[0].payload.should.equal(JSON.stringify({ foo: 'bar' }));
  });

  it('schema migrations set user_version', async () => {
    const queue = await QueueFactory();
    const { rows } = queue.db.execute('PRAGMA user_version');

    rows._array[0].user_version.should.equal(1);
  });

  it('sets busy_timeout before switching to WAL', async () => {
    // better-sqlite3 (behind the Jest mock) already defaults to a 5000ms timeout, unlike native
    // SQLite (0ms), so check the statements Database sends rather than the resulting value.
    let connection = null;
    const actualOpen = jest.requireActual('react-native-nitro-sqlite').open;
    open.mockImplementationOnce((options) => {
      connection = actualOpen(options);
      jest.spyOn(connection, 'execute');
      return connection;
    });

    Database.getInstance().should.equal(connection);

    const queries = Array.from(connection.execute.mock.calls, (call) => call[0]);
    queries
      .slice(0, 2)
      .should.deepEqual([`PRAGMA busy_timeout = ${BUSY_TIMEOUT_MS}`, 'PRAGMA journal_mode = WAL']);
  });

  it('start() resets status to inactive when a database call throws', async () => {
    const queue = await QueueFactory();
    const processed = [];
    queue.addWorker('job-name', (id) => {
      processed.push(id);
    });
    const id = queue.createJob('job-name', {}, {}, false);

    const execute = queue.db.execute;
    queue.db.execute = () => {
      throw new Error('SQLITE_BUSY');
    };

    try {
      await queue.start().should.be.rejectedWith('SQLITE_BUSY');
    } finally {
      queue.db.execute = execute;
    }

    queue.status.should.equal('inactive');

    // The queue can be started again and processes the job.
    await queue.start();
    processed.should.deepEqual([id]);
  });

  it('flushQueue(name) binds the job name safely', async () => {
    const queue = await QueueFactory();
    const name = 'it\'s a "quoted" name';

    queue.createJob(name, {}, {}, false);
    queue.createJob('other', {}, {}, false);

    queue.flushQueue(name);

    const jobs = await queue.getJobs();
    jobs.length.should.equal(1);
    jobs[0].name.should.equal('other');
  });
});
