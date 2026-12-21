/**
 *
 * Queue Model
 *
 * Queue jobs table schema defined in ../config/Database
 *
 */
import Database, { rowToJob } from '../config/Database';
import uuid from 'react-native-uuid';
import Worker from './Worker';
import promiseReflect from 'promise-reflect';

export class Queue {
  /**
   *
   * Set initial class properties.
   *
   * @constructor
   */
  constructor() {
    this.db = null;
    this.worker = new Worker();
    this.status = 'inactive';
  }

  /**
   *
   * Initializes the queue by connecting to the SQLite database.
   *
   */
  async init() {
    if (this.db === null) {
      this.db = Database.getInstance();
    }
  }

  /**
   *
   * Add a worker function to the queue.
   *
   * Worker will be called to execute jobs associated with jobName.
   *
   * Worker function will receive job id and job payload as parameters.
   *
   * Example:
   *
   * function exampleJobWorker(id, payload) {
   *  console.log(id); // UUID of job.
   *  console.log(payload); // Payload of data related to job.
   * }
   *
   * @param jobName {string} - Name associated with jobs assigned to this worker.
   * @param worker {function} - The worker function that will execute jobs.
   * @param options {object} - Worker options. See README.md for worker options info.
   */
  addWorker(jobName, worker, options = {}) {
    this.worker.addWorker(jobName, worker, options);
  }

  /**
   *
   * Delete worker function from queue.
   *
   * @param jobName {string} - Name associated with jobs assigned to this worker.
   */
  removeWorker(jobName) {
    this.worker.removeWorker(jobName);
  }

  /**
   *
   * Creates a new job and adds it to queue.
   *
   * Queue will automatically start processing unless startQueue param is set to false.
   *
   * @param name {string} - Name associated with job. The worker function assigned to this name will be used to execute this job.
   * @param payload {object} - Object of arbitrary data to be passed into worker function when job executes.
   * @param options {object} - Job related options like timeout etc. See README.md for job options info.
   * @param startQueue - {boolean} - Whether or not to immediately begin prcessing queue. If false queue.start() must be manually called.
   * @return {string} - The id of the created job.
   */
  createJob(name, payload = {}, options = {}, startQueue = true) {
    if (!name) {
      throw new Error('Job name must be supplied.');
    }

    // Validate options
    if (options.timeout < 0 || options.attempts < 0) {
      throw new Error('Invalid job option.');
    }

    const id = uuid.v4();

    this.db.execute(
      'INSERT INTO jobs (id, name, payload, data, priority, active, timeout, created, failed) VALUES (?, ?, ?, ?, ?, 0, ?, ?, NULL)',
      [
        id,
        name,
        JSON.stringify(payload),
        JSON.stringify({
          attempts: options.attempts || 1,
        }),
        options.priority || 0,
        options.timeout >= 0 ? options.timeout : 25000,
        new Date().getTime(), // Not Date.now(), which callers (and tests) may stub.
      ],
    );

    // Start queue on job creation if it isn't running by default.
    if (startQueue && this.status === 'inactive') {
      this.start();
    }

    return id;
  }

  /**
   *
   * Start processing the queue.
   *
   * If queue was not started automatically during queue.createJob(), this
   * method should be used to manually start the queue.
   *
   * If queue.start() is called again when queue is already running,
   * queue.start() will return early with a false boolean value instead
   * of running multiple queue processing loops concurrently.
   *
   * Lifespan can be passed to start() in order to run the queue for a specific amount of time before stopping.
   * This is useful, as an example, for OS background tasks which typically are time limited.
   *
   * NOTE: If lifespan is set, only jobs with a timeout property at least 500ms less than remaining lifespan will be processed
   * during queue processing lifespan. This is to buffer for the small amount of time required to query the database for suitable
   * jobs, and to mark such jobs as complete or failed when job finishes processing.
   *
   * IMPORTANT: Jobs with timeout set to 0 that run indefinitely will not be processed if the queue is running with a lifespan.
   *
   * @param lifespan {number} - If lifespan is passed, the queue will start up and run for lifespan ms, then queue will be stopped.
   * @return {boolean|undefined} - False if queue is already started. Otherwise nothing is returned when queue finishes processing.
   */
  async start(lifespan = 0) {
    // If queue is already running, don't fire up concurrent loop.
    if (this.status === 'active') {
      return false;
    }

    this.status = 'active';

    // Always reset status, even if a database call throws (e.g. SQLITE_BUSY, disk full); otherwise
    // the queue would stay 'active' and start()/createJob() could never restart it until relaunch.
    try {
      // Get jobs to process
      const startTime = Date.now();
      let lifespanRemaining = null;
      let concurrentJobs = [];

      if (lifespan !== 0) {
        lifespanRemaining = lifespan - (Date.now() - startTime);
        lifespanRemaining = lifespanRemaining === 0 ? -1 : lifespanRemaining; // Handle exactly zero lifespan remaining edge case.
        concurrentJobs = await this.getConcurrentJobs(lifespanRemaining);
      } else {
        concurrentJobs = await this.getConcurrentJobs();
      }

      while (this.status === 'active' && concurrentJobs.length) {
        // Loop over jobs and process them concurrently.
        const processingJobs = concurrentJobs.map((job) => {
          return this.processJob(job);
        });

        // Promise Reflect ensures all processingJobs resolve so
        // we don't break await early if one of the jobs fails.
        await Promise.all(processingJobs.map(promiseReflect));

        // Get next batch of jobs.
        if (lifespan !== 0) {
          lifespanRemaining = lifespan - (Date.now() - startTime);
          lifespanRemaining = lifespanRemaining === 0 ? -1 : lifespanRemaining; // Handle exactly zero lifespan remaining edge case.
          concurrentJobs = await this.getConcurrentJobs(lifespanRemaining);
        } else {
          concurrentJobs = await this.getConcurrentJobs();
        }
      }
    } finally {
      this.status = 'inactive';
    }
  }

  /**
   *
   * Stop processing queue.
   *
   * If queue.stop() is called, queue will stop processing until
   * queue is restarted by either queue.createJob() or queue.start().
   *
   */
  stop() {
    this.status = 'inactive';
  }

  /**
   *
   * Get a collection of all the jobs in the queue.
   *
   * @param _sync {boolean} - Kept for API compatibility. SQLite reads are always consistent, so it has no effect.
   * @return {promise} - Promise that resolves to a collection of all the jobs in the queue.
   */
  async getJobs(_sync = false) {
    const { rows } = this.db.execute(
      'SELECT * FROM jobs ORDER BY priority DESC, created ASC, rowid ASC',
    );

    // Array.from (not .map) so the result is a plain array of this JS context.
    return Array.from(rows._array, rowToJob);
  }

  /**
   *
   * Get the next job(s) that should be processed by the queue.
   *
   * If the next job to be processed by the queue is associated with a
   * worker function that has concurrency X > 1, then X related (jobs with same name)
   * jobs will be returned.
   *
   * If queue is running with a lifespan, only jobs with timeouts at least 500ms < than REMAINING lifespan
   * AND a set timeout (ie timeout > 0) will be returned. See Queue.start() for more info.
   *
   * @param queueLifespanRemaining {number} - The remaining lifespan of the current queue process (defaults to indefinite).
   * @return {promise} - Promise resolves to an array of job(s) to be processed next by the queue.
   */
  async getConcurrentJobs(queueLifespanRemaining = 0) {
    const timeoutUpperBound = queueLifespanRemaining - 500 > 0 ? queueLifespanRemaining - 499 : 0; // Only get jobs with timeout at least 500ms < queueLifespanRemaining.

    // With a lifespan only inactive jobs with a timeout that fits are eligible. Without one, any non-failed
    // job is eligible, including jobs left active by a crash/app kill (so they are re-attempted).
    const where = queueLifespanRemaining
      ? 'active = 0 AND failed IS NULL AND timeout > 0 AND timeout < ?'
      : 'failed IS NULL';
    const whereParams = queueLifespanRemaining ? [timeoutUpperBound] : [];
    const order = 'ORDER BY priority DESC, created ASC, rowid ASC';

    const next = this.db.execute(
      `SELECT name FROM jobs WHERE ${where} ${order} LIMIT 1`,
      whereParams,
    );

    if (!next.rows.length) {
      return [];
    }

    const nextJobName = next.rows._array[0].name;
    const concurrency = this.worker.getConcurrency(nextJobName);

    // Atomically claim up to `concurrency` related jobs.
    const { rows } = this.db.execute(
      `UPDATE jobs SET active = 1 WHERE id IN (SELECT id FROM jobs WHERE name = ? AND ${where} ${order} LIMIT ?) RETURNING *, rowid AS _rowid`,
      [nextJobName, ...whereParams, concurrency],
    );

    // RETURNING does not guarantee order, so re-sort to priority DESC, created ASC, rowid ASC.
    return Array.from(rows._array)
      .sort((a, b) => b.priority - a.priority || a.created - b.created || a._rowid - b._rowid)
      .map(rowToJob);
  }

  /**
   *
   * Process a job.
   *
   * Job lifecycle callbacks are called as appropriate throughout the job processing lifecycle.
   *
   * Job is deleted upon successful completion.
   *
   * If job fails execution via timeout or other exception, error will be
   * logged to job.data.errors array and job will be reset to inactive status.
   * Job will be re-attempted up to the specified "attempts" setting (defaults to 1),
   * after which it will be marked as failed and not re-attempted further.
   *
   * @param job {object} - Job object
   */
  async processJob(job) {
    const jobName = job.name;
    const jobId = job.id;
    const jobPayload = JSON.parse(job.payload);

    // Fire onStart job lifecycle callback
    this.worker.executeJobLifecycleCallback('onStart', jobName, jobId, jobPayload);

    try {
      await this.worker.executeJob(job);

      // On successful job completion, remove job
      this.db.execute('DELETE FROM jobs WHERE id = ?', [jobId]);

      // Job has processed successfully, fire onSuccess and onComplete job lifecycle callbacks.
      this.worker.executeJobLifecycleCallback('onSuccess', jobName, jobId, jobPayload);
      this.worker.executeJobLifecycleCallback('onComplete', jobName, jobId, jobPayload);
    } catch (error) {
      // Handle job failure logic, including retries.
      // Read the current data from the database: the passed job object may be stale
      // (e.g. callers re-processing the same object), unlike the live Realm objects of old.
      const current = this.db.execute('SELECT data FROM jobs WHERE id = ?', [jobId]);
      let jobData = JSON.parse(current.rows.length ? current.rows._array[0].data : job.data);
      const errorMessage = error?.message || '';

      // Increment failed attempts number
      if (!jobData.failedAttempts) {
        jobData.failedAttempts = 1;
      } else {
        jobData.failedAttempts++;
      }

      // Log error
      if (!jobData.errors) {
        jobData.errors = [errorMessage];
      } else {
        jobData.errors.push(errorMessage);
      }

      // Reset active status, and mark job as failed if too many attempts.
      const failed = jobData.failedAttempts >= jobData.attempts ? new Date().getTime() : null;

      this.db.execute('UPDATE jobs SET data = ?, active = 0, failed = ? WHERE id = ?', [
        JSON.stringify(jobData),
        failed,
        jobId,
      ]);

      // Execute job onFailure lifecycle callback.
      this.worker.executeJobLifecycleCallback('onFailure', jobName, jobId, jobPayload);

      // If job has failed all attempts execute job onFailed and onComplete lifecycle callbacks.
      if (jobData.failedAttempts >= jobData.attempts) {
        this.worker.executeJobLifecycleCallback('onFailed', jobName, jobId, jobPayload);
        this.worker.executeJobLifecycleCallback('onComplete', jobName, jobId, jobPayload);
      }
    }
  }

  /**
   *
   * Delete jobs in the queue.
   *
   * If jobName is supplied, only jobs associated with that name
   * will be deleted. Otherwise all jobs in queue will be deleted.
   *
   * @param jobName {string|null} - Name associated with job (and related job worker).
   */
  flushQueue(jobName = null) {
    if (jobName) {
      this.db.execute('DELETE FROM jobs WHERE name = ?', [jobName]);
    } else {
      this.db.execute('DELETE FROM jobs');
    }
  }
}

/**
 *
 * Factory should be used to create a new queue instance.
 *
 * @return {Queue} - A queue instance.
 */
export default async function queueFactory() {
  const queue = new Queue();
  await queue.init();

  return queue;
}
