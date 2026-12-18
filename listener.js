import { createHash } from 'node:crypto';
import { literal } from 'sequelize';
import { log, logError } from './log.js';

// Allow updates around a retry or lease deadline to settle and avoid
// repeated checks right at the boundary. Never delay a notification.
const POLL_MARGIN_MS = 150;

function groupByTable(queues) {
  const tables = new Map();
  for (const { Job, name } of queues) {
    const key = JSON.stringify([Job.options.schema, Job.tableName]);
    if (!tables.has(key)) tables.set(key, { Job, names: new Set() });
    tables.get(key).names.add(name);
  }
  return [...tables.values()];
}

async function nextDeadline({ Job, names }, options) {
  const scope = [...names].join(', ');
  log(options, 'debug', scope, `Checking next deadline in ${Job.tableName}.`);
  const row = await Job.findOne({
    attributes: [[literal("MIN(CASE WHEN status = 'pending' THEN available_at ELSE lease_until END)"), 'deadline']],
    where: { queue_name: [...names], status: ['pending', 'running'] },
    raw: true,
    useMaster: true
  });
  log(options, 'debug', scope, `Next deadline: ${row?.deadline ?? 'none'}.`);
  return row?.deadline == null ? Infinity : new Date(row.deadline).getTime();
}

// Keep ordinary names readable. PostgreSQL limits identifiers to 63 bytes
// and notification payloads to 7999 bytes, even for multibyte names.
function signalName(name, limit) {
  if (Buffer.byteLength(name) <= limit) return name;
  return 'dimqueue_' + createHash('sha256').update(name).digest('base64url');
}

function channel(Job) {
  const { schema, tableName } = Job.getTableName();
  return signalName(`dimqueue_${schema}_${tableName}`, 63);
}

export async function notify(queue, transaction, options) {
  const key = channel(queue.Job);
  await queue.Job.sequelize.query('SELECT pg_notify($1, $2)', {
    bind: [key, signalName(queue.name, 7999)],
    transaction
  });
  log(options, 'debug', queue.name, `NOTIFY sent on ${key}.`, transaction);
}

// A LISTEN registration belongs to a session. Use Sequelize 6's connection
// hooks and writer configuration without taking a slot from the query pool.
async function subscribe(queues, wake, options) {
  const scope = queues.map(queue => queue.name).join(', ');
  const manager = queues[0].Job.sequelize.connectionManager;
  const config = manager.config.replication?.write ?? manager.config;
  const subscriptions = new Map();
  for (const queue of queues) {
    const key = channel(queue.Job);
    if (!subscriptions.has(key)) subscriptions.set(key, new Set());
    subscriptions.get(key).add(signalName(queue.name, 7999));
  }

  let closed = false;
  let client;
  let reconnectTimer;
  let reconnecting;

  function reconnect() {
    if (closed || reconnectTimer) return;
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      log(options, 'debug', scope, 'Reconnecting LISTEN.');
      reconnecting = connect().then(() => {
        if (closed) return;
        log(options, 'success', scope, 'LISTEN reconnected.');
        wake('reconnection');
      }, error => {
        if (closed) return;
        logError(options, scope, 'LISTEN reconnect', error);
        reconnect();
      });
    }, 1_000);
  }

  async function connect() {
    const connection = await manager._connect({ ...config });
    if (closed) return manager._disconnect(connection);
    client = connection;
    connection.once('end', () => {
      if (client !== connection) return;
      client = null;
      if (!closed) log(options, 'warn', scope, 'LISTEN connection lost. Retrying in 1000 ms.');
      reconnect();
    });
    connection.on('notification', message => {
      const matches = subscriptions.get(message.channel)?.has(message.payload);
      log(options, 'debug', scope, matches
        ? `NOTIFY received on ${message.channel} for ${message.payload}.`
        : `NOTIFY ignored on ${message.channel} for another queue.`);
      if (matches) wake('NOTIFY');
    });
    try {
      for (const key of subscriptions.keys()) {
        await connection.query(`LISTEN "${key.replaceAll('"', '""')}"`);
        log(options, 'debug', scope, `LISTEN registered on ${key}.`);
      }
    } catch (error) {
      if (client === connection) {
        client = null;
        await manager._disconnect(connection);
      }
      throw error;
    }
  }

  async function close() {
    closed = true;
    clearTimeout(reconnectTimer);
    await reconnecting;
    if (client) await manager._disconnect(client);
  }

  try {
    await connect();
    return close;
  } catch (error) {
    logError(options, scope, 'LISTEN connection', error);
    await close();
    throw error;
  }
}

export async function createListener(queues, options) {
  const postgres = queues[0].Job.sequelize.getDialect() === 'postgres';
  const { pollMs = postgres ? 60_000 : 10_000 } = options;
  if (!Number.isSafeInteger(pollMs) || pollMs < 1) {
    throw new RangeError('pollMs must be an integer of at least 1 ms.');
  }
  if (pollMs > 2_147_483_647) throw new RangeError('pollMs exceeds the Node.js timer limit.');

  const tables = groupByTable(queues);
  const scope = queues.map(queue => queue.name).join(', ');
  let closed = false;
  let pending = false;
  let waiting;
  let finish;
  let closing;

  // A notification can arrive between the last empty claim and wait().
  // One pending signal is enough: the consumer drains all available jobs.
  function wake(reason) {
    if (closed) return;
    if (waiting) finish(reason);
    else pending = true;
  }

  const unsubscribe = postgres
    ? await subscribe(queues, wake, options)
    : null;

  log(options, 'system', scope, `Listener started. ${postgres ? 'PostgreSQL LISTEN connected' : 'SQLite polling'}, pollMs=${pollMs}.`);
  for (const queue of queues) {
    const { Job, name, maxAttempts, leaseMs, maxExecutionMs, retryDelayMs, expiresInMs } = queue;
    const table = postgres ? `${Job.options.schema}.${Job.tableName}` : Job.tableName;
    log(options, 'system', name, `Table=${table}, maxAttempts=${maxAttempts}, leaseMs=${leaseMs}, maxExecutionMs=${maxExecutionMs}, retryDelayMs=${retryDelayMs}, expiresInMs=${expiresInMs}.`);
  }

  return {
    async wait() {
      if (closed) throw new Error('The listener is closed.');
      if (pending) {
        pending = false;
        log(options, 'debug', scope, 'Skipping wait. Signal already pending.');
        return;
      }
      if (!waiting) {
        waiting = new Promise(resolve => {
          const startedAt = Date.now();
          const done = reason => {
            clearTimeout(timer);
            waiting = finish = null;
            log(options, 'debug', scope, `Wait ended: ${reason}.`);
            resolve();
          };
          finish = done;
          let timer = setTimeout(done, pollMs, 'poll');
          let wakeAt = startedAt + pollMs;
          log(options, 'debug', scope, `Waiting up to ${pollMs} ms until ${new Date(wakeAt).toJSON()}.`);

          // Keep the fallback timer active even if a query is slow or fails.
          for (const table of tables) {
            nextDeadline(table, options).then(deadline => {
              // A notification, close() or the timer may have ended this wait.
              if (finish !== done) return;
              // An overdue row may still be locked by another worker.
              const next = Math.max(startedAt, deadline) + POLL_MARGIN_MS;
              if (next >= wakeAt) return;
              wakeAt = next;
              clearTimeout(timer);
              const delay = Math.max(0, next - Date.now());
              timer = setTimeout(done, delay, 'deadline');
              log(options, 'debug', scope, `Wait shortened to ${delay} ms until ${new Date(next).toJSON()}.`);
            }).catch(error => {
              if (finish === done) logError(options, [...table.names].join(', '), 'Deadline query', error);
            });
          }
        });
      }
      return waiting;
    },

    async close() {
      if (closed) return closing;
      closed = true;
      finish?.('close');
      try {
        closing = unsubscribe?.();
        await closing;
        log(options, 'system', scope, 'Listener closed.');
      } catch (error) {
        logError(options, scope, 'Listener close', error);
        throw error;
      }
    }
  };
}
