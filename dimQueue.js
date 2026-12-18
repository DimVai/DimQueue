/**
 * @file DimQueue provides background job queues for Node.js applications
 * using Sequelize 6 with PostgreSQL or SQLite. It supports multiple workers,
 * automatic lease renewal, retries and sequential processing across queues.
 *
 * @author Dimitris Vainanidis
 * @author Codex (OpenAI)
 * @copyright 2026 DimVai
 * @license MIT
 */

import { DataTypes, Op, Transaction } from 'sequelize';
import { createListener, notify } from './listener.js';
import { log, logError } from './log.js';
import { statistics } from './statistics.js';

// SQLite uses a single connection for :memory: and permits only one writer per file.
// Serialize local claims across Queue instances sharing the same Sequelize instance.
const sqliteClaims = new WeakMap();
const cancelledClaim = Symbol('cancelled claim');

// Trace only the transactions DimQueue already manages.
async function runTransaction(db, scope, operation, txOptions, work, options) {
  const result = await db.transaction(txOptions, async transaction => {
    log(options, 'debug', scope, `${operation} transaction started.`);
    try {
      return await work(transaction);
    } catch (error) {
      log(options, 'debug', scope, `${operation} transaction rollback requested.`);
      throw error;
    }
  });
  log(options, 'debug', scope, `${operation} transaction committed.`);
  return result;
}

async function sqliteClaim(db, claim) {
  const previous = sqliteClaims.get(db) ?? Promise.resolve();
  const current = previous.then(claim, claim);
  sqliteClaims.set(db, current);
  try {
    return await current;
  } finally {
    if (sqliteClaims.get(db) === current) sqliteClaims.delete(db);
  }
}

function defineJobModel(db, { tableName = 'jobs', schema } = {}) {
  if (db.getDialect() === 'sqlite') {
    // Sequelize 6 treats a SQLite schema as part of the table name.
    if (schema != null && schema !== 'main') {
      throw new Error('DimQueue supports only the main database in SQLite.');
    }
    schema = null;
  } else {
    schema ??= 'public';
  }

  return db.define('DimQueueJob', {
    id: { type: DataTypes.INTEGER, primaryKey: true, autoIncrement: true },
    queue_name: { type: DataTypes.TEXT, allowNull: false },
    payload: { type: DataTypes.JSON, allowNull: false },
    status: {
      type: DataTypes.STRING,
      allowNull: false,
      defaultValue: 'pending',
      validate: { isIn: [['pending', 'running', 'done', 'failed', 'expired']] }
    },
    attempts: { type: DataTypes.INTEGER, allowNull: false, defaultValue: 0 },
    available_at: { type: DataTypes.DATE, allowNull: false },
    claimed_at: { type: DataTypes.DATE, defaultValue: null },
    lease_until: { type: DataTypes.DATE, defaultValue: null },
    expires_at: { type: DataTypes.DATE, defaultValue: null },
    last_error: { type: DataTypes.TEXT, defaultValue: null },
    metadata: { type: DataTypes.JSON, allowNull: false, defaultValue: {} }
  }, {
    tableName,
    schema,
    timestamps: true,
    createdAt: 'created_at',
    updatedAt: 'updated_at',
    paranoid: false,
    hooks: {
      beforeValidate(job, { expiresInMs }) {
        if (!job.isNewRecord || !job.created_at) return;

        // Use the same timestamp Sequelize assigned to the new job.
        job.available_at ??= job.created_at;
        if (expiresInMs != null) {
          job.expires_at = new Date(job.created_at.getTime() + expiresInMs);
        }
      }
    }
  });
}

function checkDuration(value, name, minimum = 0) {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`${name} must be an integer of at least ${minimum} ms.`);
  }
}

async function listen(queues, options = {}) {
  const list = Array.isArray(queues) ? queues : [queues];
  if (!list.length || list.some(queue => !(queue instanceof Queue))) {
    throw new TypeError('Expected a queue or a non-empty array of queues.');
  }
  const db = list[0].Job.sequelize;
  if (list.some(queue => queue.Job.sequelize !== db)) {
    throw new Error('Queues must share the same Sequelize instance.');
  }
  return createListener(list, options);
}

// Skip delayed jobs unless they already need a terminal status.
function candidateFilter(queue, now) {
  return {
    queue_name: queue.name,
    [Op.or]: [
      {
        status: 'pending',
        [Op.or]: [
          { available_at: { [Op.lte]: now } },
          { expires_at: { [Op.lte]: now } },
          { attempts: { [Op.gte]: queue.maxAttempts } }
        ]
      },
      { status: 'running', lease_until: { [Op.lte]: now } }
    ]
  };
}

async function oldestJob(entries, scope, transaction, options) {
  const { Job } = entries[0].queue;
  const postgres = Job.sequelize.getDialect() === 'postgres';
  const lock = postgres ? 'FOR UPDATE SKIP LOCKED' : 'BEGIN IMMEDIATE';
  log(options, 'debug', scope, `Checking for available jobs (${lock}).`);
  const now = new Date();
  const job = await Job.findOne({
    transaction,
    lock: postgres,
    skipLocked: postgres,
    where: { [Op.or]: entries.map(({ queue }) => candidateFilter(queue, now)) },
    order: [['available_at', 'ASC'], ['id', 'ASC']]
  });
  if (!job) {
    log(options, 'debug', scope, 'No available job found.');
    return null;
  }
  const entry = entries.find(({ queue }) => queue.name === job.queue_name);
  return { ...entry, job };
}

class Queue {
  #leases = new Map();
  #consumer;

  constructor(Job, name, {
    maxAttempts = 3,
    leaseMs = 60_000,
    maxExecutionMs = 10 * leaseMs,
    retryDelayMs = 5_000,
    expiresInMs = null
  } = {}) {
    if (typeof name !== 'string' || !name.trim()) {
      throw new TypeError('Queue name must be a non-empty string.');
    }
    if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1) {
      throw new RangeError('maxAttempts must be a positive integer.');
    }
    checkDuration(leaseMs, 'leaseMs', 1);
    checkDuration(maxExecutionMs, 'maxExecutionMs', 1);
    checkDuration(retryDelayMs, 'retryDelayMs');
    if (expiresInMs !== null) checkDuration(expiresInMs, 'expiresInMs');

    this.Job = Job;
    this.name = name;
    this.maxAttempts = maxAttempts;
    this.leaseMs = leaseMs;
    this.maxExecutionMs = maxExecutionMs;
    this.retryDelayMs = retryDelayMs;
    this.expiresInMs = expiresInMs;
  }

  async push(payload, options = {}) {
    let { transaction, expiresInMs = this.expiresInMs } = options;
    if (Object.prototype.toString.call(payload) !== '[object Object]') {
      throw new TypeError('Job payload must be a JSON object.');
    }
    if (expiresInMs !== null) checkDuration(expiresInMs, 'expiresInMs');

    const db = this.Job.sequelize;
    const postgres = db.getDialect() === 'postgres';
    const create = async tx => {
      const job = await this.Job.create({ queue_name: this.name, payload }, { transaction: tx, expiresInMs });
      if (postgres) await notify(this, tx, options);
      return job;
    };
    if (transaction === undefined) transaction = db.constructor._cls?.get('transaction');
    try {
      const job = postgres && !transaction
        ? await runTransaction(db, this.name, 'Push', {}, create, options)
        : await create(transaction);
      if (options.logs) {
        const expiry = job.expires_at ? ` Expires at ${job.expires_at.toJSON()}.` : '';
        log(options, 'info', this.name, `Job #${job.id} queued.${expiry}`, transaction);
        log(options, 'debug', this.name, `INSERT job #${job.id}: pending, attempts=0, available_at=${job.available_at.toJSON()}.`, transaction);
      }
      return job;
    } catch (error) {
      logError(options, this.name, 'Push', error);
      throw error;
    }
  }

  async get(jobId) {
    if (!Number.isSafeInteger(jobId) || jobId < 1) {
      throw new RangeError('jobId must be a positive integer.');
    }
    return this.Job.findOne({ where: { id: jobId, queue_name: this.name } });
  }

  async statistics(options) {
    return statistics(this, options);
  }

  async consume(callback, options) {
    await Queue.process({ queue: this, callback }, options);
  }

  process(callback, options) {
    return this.consume(callback, options);
  }

  async stop() {
    await this.#consumer?.stop();
  }

  static async process(handlers, options = {}) {
    const { strategy = 'oldest' } = options;
    if (!['oldest', 'roundRobin', 'weightedRoundRobin', 'priority'].includes(strategy)) {
      throw new TypeError("strategy must be 'oldest', 'roundRobin', 'weightedRoundRobin' or 'priority'.");
    }
    if (!Array.isArray(handlers)) handlers = [handlers];
    if (!handlers.length) {
      throw new TypeError('Expected a { queue, callback } object or a non-empty array of such objects.');
    }

    // Snapshot the handlers before starting the listener.
    const entries = [];
    const seen = new Set();
    for (const handler of handlers) {
      const { queue, callback } = handler ?? {};
      if (!(queue instanceof Queue)) throw new TypeError('Expected a queue.');
      if (typeof callback !== 'function') throw new TypeError('Expected a job callback.');
      if (queue.#consumer) throw new Error('This queue is already consuming jobs.');
      const first = entries[0]?.queue.Job;
      if (first && queue.Job.sequelize !== first.sequelize) {
        throw new Error('Queues must share the same Sequelize instance.');
      }
      if (first && (queue.Job.options.schema !== first.options.schema || queue.Job.tableName !== first.tableName)) {
        throw new Error('Queues must share the same jobs table and schema.');
      }
      if (seen.has(queue.name)) throw new Error('Each queue can appear only once per consumer.');
      seen.add(queue.name);
      entries.push({ queue, callback });
    }

    const queues = entries.map(({ queue }) => queue);
    const scope = queues.map(queue => queue.name).join(', ');
    const state = { stopping: false, strategy };
    const starting = listen(queues, options);
    let task;
    let closing;
    const consumer = { stop: () => closing ??= stop() };

    function release() {
      for (const queue of queues) {
        if (queue.#consumer === consumer) queue.#consumer = null;
      }
    }

    async function stop() {
      state.stopping = true;
      log(options, 'system', scope, 'Consumer stop requested. Waiting for any active callback.');
      try {
        const listener = await starting;
        await listener.close(options);
      } finally {
        await task;
        release();
      }
      log(options, 'system', scope, 'Consumer stopped.');
    }

    for (const queue of queues) queue.#consumer = consumer;
    try {
      const listener = await starting;
      if (!state.stopping) {
        log(options, 'system', scope, `Consumer started. strategy=${strategy}.`);
        task = Queue.#runConsumer(state, listener, entries, options);
      }
      return consumer;
    } catch (error) {
      release();
      throw error;
    }
  }

  static async #runConsumer(consumer, listener, entries, options) {
    // Only oldest compares queues in one claim. The other strategies visit them in order.
    const groups = consumer.strategy === 'oldest' ? [entries] : entries.map(entry => [entry]);
    while (!consumer.stopping) {
      let found = false;
      for (const [index, group] of groups.entries()) {
        const limit = consumer.strategy === 'weightedRoundRobin' ? groups.length - index : 1;
        try {
          for (let count = 0; count < limit; count++) {
            if (consumer.stopping) return;
            const next = await Queue.#claim(group, options, consumer);
            if (!next) break;

            found = true;
            await next.queue.#execute(next.job, next.callback, options);
          }
        } catch {
          // A failed check does not establish that a higher-priority queue is empty.
          // claim/complete/fail already logged the database error.
          if (consumer.strategy === 'priority') break;
        }
        if (found && consumer.strategy === 'priority') break;
      }
      if (!found && !consumer.stopping) await listener.wait(options);
    }
  }

  async #execute(job, callback, options) {
    const active = () => job.status === 'running' && this.#leases.get(job.id)?.job === job;
    log(options, 'debug', this.name, `Job #${job.id} callback started.`);
    try {
      await callback(job);
    } catch (error) {
      if (active()) {
        log(options, 'debug', this.name, `Job #${job.id} callback threw an error${this.#duration(job)}.`);
        await this.fail(job, error instanceof Error ? error : String(error), options);
      } else {
        logError(options, this.name, `Job #${job.id} callback after attempt ended`, error);
      }
      return;
    }
    // The callback may have settled this attempt itself or outlived its lease.
    if (active()) {
      log(options, 'debug', this.name, `Job #${job.id} callback returned${this.#duration(job)}.`);
      await this.complete(job, options);
    } else {
      log(options, 'debug', this.name, `Job #${job.id} callback returned after attempt ended. Result ignored.`);
    }
  }

  async claim(options) {
    const next = await Queue.#claim([{ queue: this }], options);
    return next?.job ?? null;
  }

  static async #claim(entries, options, consumer) {
    const db = entries[0].queue.Job.sequelize;
    const scope = entries.map(({ queue }) => queue.name).join(', ');
    const sqlite = db.getDialect() === 'sqlite';
    const txOptions = sqlite ? { type: Transaction.TYPES.IMMEDIATE } : {};
    const claim = () => runTransaction(db, scope, 'Claim', txOptions, async transaction => {
      if (consumer?.stopping) return null;
      const next = await oldestJob(entries, scope, transaction, options);
      if (!next) return null;
      const lease = await next.queue.#reserve(next.job, transaction, options);
      // Roll back an in-flight reservation if stop() arrived before commit.
      // Once committed, finish that attempt just like a running callback.
      if (lease && consumer?.stopping) throw cancelledClaim;
      if (lease) return { ...next, lease };
    }, options);

    // Commit each cleanup separately so a backlog cannot hold locks indefinitely.
    let next;
    do {
      try {
        next = await (sqlite ? sqliteClaim(db, claim) : claim());
      } catch (error) {
        if (error === cancelledClaim) {
          log(options, 'debug', scope, 'Claim cancelled by stop().');
          return null;
        }
        // Sequelize already retries SQLITE_BUSY. Let the next poll try again.
        if (sqlite && error.original?.code === 'SQLITE_BUSY') {
          log(options, 'debug', scope, 'SQLITE_BUSY. Deferring claim until the next check.');
          return null;
        }
        logError(options, scope, 'Claim', error);
        throw error;
      }
    } while (next === undefined);

    if (!next) return null;
    const { queue, lease } = next;
    if (lease.job.lease_until.getTime() <= Date.now()) {
      log(options, 'warn', queue.name, `Job #${lease.job.id} lease expired before delivery.`);
      return null;
    }
    queue.#leases.set(lease.job.id, lease);
    log(options, 'info', queue.name, `Job #${lease.job.id} claimed. Attempt ${lease.attempts}/${queue.maxAttempts}.`);
    queue.#scheduleRenewal(lease, options);
    return next;
  }

  async #reserve(job, transaction, options) {
    log(options, 'debug', this.name, `Found job #${job.id} (${job.status}).`);

    const now = new Date();
    if (job.status === 'running') {
      await this.#expireLease(job, now, transaction, options);
      return;
    }
    if (job.expires_at && job.expires_at <= now) {
      await job.update({ status: 'expired' }, { transaction });
      log(options, 'warn', this.name, `Job #${job.id} expired before claim (expires_at reached).`, transaction);
      log(options, 'debug', this.name, `UPDATE job #${job.id}: pending -> expired.`, transaction);
      return;
    }
    if (job.attempts >= this.maxAttempts) {
      await job.update({ status: 'failed' }, { transaction });
      log(options, 'error', this.name, `Job #${job.id} failed. Attempt limit reached (${job.attempts}/${this.maxAttempts}).`, transaction);
      log(options, 'debug', this.name, `UPDATE job #${job.id}: pending -> failed.`, transaction);
      return;
    }

    const deadline = now.getTime() + this.maxExecutionMs;
    const leaseMs = this.leaseMs;
    await job.update({
      status: 'running',
      attempts: job.attempts + 1,
      claimed_at: now,
      lease_until: new Date(Math.min(now.getTime() + leaseMs, deadline))
    }, { transaction });

    log(options, 'debug', this.name, `UPDATE job #${job.id}: pending -> running, attempts=${job.attempts}, claimed_at=${job.claimed_at.toJSON()}, lease_until=${job.lease_until.toJSON()}.`, transaction);
    return { job, attempts: job.attempts, leaseMs, deadline };
  }

  async complete(job, options) {
    return this.#settle(job, { status: 'done', lease_until: null }, new Date(), options);
  }

  async fail(job, error, options) {
    const message = error instanceof Error ? error.message : error;
    if (typeof message !== 'string') {
      throw new TypeError('Expected an Error or a string.');
    }

    const now = new Date();
    return this.#settle(job, {
      ...this.#failureValues(job, now, now, options),
      last_error: message
    }, now, options);
  }

  async #settle(job, values, now, options) {
    try {
      return await this.#updateAttempt(job, values, { lease_until: { [Op.gt]: now } }, undefined, options);
    } catch (error) {
      const method = values.status === 'done' ? 'complete' : 'fail';
      logError(options, this.name, `Job #${job.id} ${method}()`, error);
      throw error;
    }
  }

  #scheduleRenewal(lease, options) {
    const { job, leaseMs, deadline } = lease;
    const until = job.lease_until.getTime();
    // Once the lease reaches the deadline, only the timeout remains.
    const next = until === deadline ? deadline : until - Math.floor(leaseMs / 2);
    const delay = Math.min(next - Date.now(), 2_147_483_647);
    lease.timer = setTimeout(async () => {
      if (this.#leases.get(job.id) !== lease) return;
      if (job.attempts !== lease.attempts || job.status !== 'running') {
        this.#stopRenewal(job.id, lease.attempts, options);
        return;
      }
      try {
        const now = new Date();
        if (now >= until) {
          await this.#expireLease(job, now, undefined, options);
        } else if (now < next) {
          this.#scheduleRenewal(lease, options);
        } else {
          await this.#extendLease(lease, now, options);
        }
      } catch (error) {
        // A subsequent claim can recover the last lease persisted in the database.
        this.#stopRenewal(job.id, lease.attempts, options);
        logError(options, this.name, `Job #${job.id} lease update`, error);
      }
    }, delay);
    lease.timer.unref();
    log(options, 'debug', this.name, `Job #${job.id} ${next === deadline ? 'timeout' : 'heartbeat'} scheduled for ${new Date(next).toJSON()}.`);
  }

  async #extendLease(lease, now, options) {
    const { job, leaseMs, deadline } = lease;
    const until = new Date(Math.min(now.getTime() + leaseMs, deadline));
    const updated = await this.#updateAttempt(job, { lease_until: until }, {
      lease_until: { [Op.gt]: now }
    }, undefined, options);
    if (this.#leases.get(job.id) !== lease) return;
    if (updated) this.#scheduleRenewal(lease, options);
    else this.#stopRenewal(job.id, lease.attempts, options);
  }

  #stopRenewal(id, attempts, options) {
    const lease = this.#leases.get(id);
    if (lease?.attempts !== attempts) return;
    clearTimeout(lease.timer);
    this.#leases.delete(id);
    log(options, 'debug', this.name, `Job #${id} heartbeat stopped for attempt ${attempts}.`);
  }

  async #expireLease(job, now, transaction, options) {
    const lease = this.#leases.get(job.id);
    // Count the retry delay from the actual expiry, even after a long outage.
    const values = this.#failureValues(job, job.lease_until, now, options);
    if (lease?.attempts === job.attempts && job.lease_until.getTime() === lease.deadline) {
      values.last_error = 'Maximum execution time exceeded';
    }
    await this.#updateAttempt(job, values, { lease_until: { [Op.lte]: now } }, transaction, options);
    this.#stopRenewal(job.id, job.attempts, options);
  }

  #failureValues(job, failedAt, now) {
    if (job.attempts >= this.maxAttempts) {
      return { status: 'failed', lease_until: null };
    }
    if (job.expires_at && job.expires_at <= now) {
      return { status: 'expired', lease_until: null };
    }

    return {
      status: 'pending',
      lease_until: null,
      available_at: new Date(failedAt.getTime() + this.retryDelayMs)
    };
  }

  // Check ownership in the UPDATE itself, including the attempt number.
  async #updateAttempt(job, values, conditions, transaction, options) {
    const label = `Job #${job.id} (attempt ${job.attempts})`;
    if (job.queue_name !== this.name || job.status !== 'running') {
      log(options, 'warn', this.name, `${label} update rejected. Wrong queue or attempt already closed.`);
      return false;
    }

    const db = this.Job.sequelize;
    const notifyRetry = values.status === 'pending' && db.getDialect() === 'postgres';
    const update = async tx => {
      const [count] = await this.Job.update(values, {
        transaction: tx,
        where: {
          id: job.id,
          queue_name: this.name,
          status: 'running',
          attempts: job.attempts,
          ...conditions
        }
      });
      if (count && notifyRetry) await notify(this, tx, options);
      return count;
    };

    // Publish the retry only on commit, reusing the claim transaction during recovery.
    transaction ??= db.constructor._cls?.get('transaction');
    const count = notifyRetry && !transaction
      ? await runTransaction(db, this.name, 'Retry', {}, update, options)
      : await update(transaction);
    if (!count || job.status !== 'running') {
      log(options, 'debug', this.name, `UPDATE ${label}: ${count} rows affected.`);
      log(options, 'warn', this.name, `${label} ${values.status ?? 'lease renewal'} rejected. Attempt no longer active.`);
      return false;
    }
    if (options?.logs || values.status === 'failed') this.#logUpdate(job, values, transaction, options);
    if (values.status) this.#stopRenewal(job.id, job.attempts, options);
    job.set(values, { raw: true });
    return true;
  }

  #duration(job) {
    const lease = this.#leases.get(job.id);
    if (lease?.attempts !== job.attempts) return '';
    const startedAt = lease.deadline - this.maxExecutionMs;
    return ` in ${Date.now() - startedAt} ms`;
  }

  #logUpdate(job, values, transaction, options) {
    const label = `Job #${job.id}`;
    if (!values.status) {
      log(options, 'debug', this.name, `UPDATE ${label} lease_until: ${job.lease_until.toJSON()} -> ${values.lease_until.toJSON()}.`, transaction);
      return;
    }

    const retry = values.available_at?.toJSON();
    const changes = `running -> ${values.status}, lease_until=null${retry ? ', available_at=' + retry : ''}`;
    log(options, 'debug', this.name, `UPDATE ${label}: ${changes}.`, transaction);
    if (values.status === 'done') {
      log(options, 'success', this.name, `${label} completed${this.#duration(job)}.`, transaction);
      return;
    }

    const reason = values.last_error === 'Maximum execution time exceeded'
      ? `${values.last_error} (${this.maxExecutionMs} ms)`
      : values.last_error ?? 'Lease expired';
    const attempt = `${label} attempt ${job.attempts}/${this.maxAttempts}`;
    if (values.status === 'pending') {
      log(options, 'warn', this.name, `${attempt} failed: ${reason}. Attempt ${job.attempts + 1} available at ${retry}.`, transaction);
    } else if (values.status === 'expired') {
      log(options, 'warn', this.name, `${attempt} failed: ${reason}. Job expired before retry.`, transaction);
    } else {
      log(options, 'error', this.name, `${attempt} failed permanently: ${reason}.`, transaction);
    }
  }
}

export default { defineJobModel, Queue, listen, process: Queue.process };
