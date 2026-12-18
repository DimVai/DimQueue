# DimQueue

Run background jobs in Node.js using your existing Sequelize 6 connection to PostgreSQL or SQLite. Named queues share one jobs table. You can run several workers on the same queue or have one worker check several queues in a chosen order.

[Εγχειρίδιο στα ελληνικά](./manual.md) · [Installation](#install) · [Worker example](#run-a-worker) · [Retries and timeouts](#retries-and-timeouts)

## Install

Choose the command for your database. Skip any dependencies your application already has.

**PostgreSQL**

```sh
npm install dimqueue sequelize@6 pg pg-hstore
```

**SQLite**

```sh
npm install dimqueue sequelize@6 sqlite3
```

## Run a worker

Set `DATABASE_URL` to your PostgreSQL connection URL. Save this example as `worker.mjs` and run `node worker.mjs`. It creates the jobs table if needed, queues one order and prints its ID. Press Ctrl+C to stop the worker.

```js
import { Sequelize } from 'sequelize';
import DimQueue from 'dimqueue';

const db = new Sequelize(process.env.DATABASE_URL, { logging: false });
const Job = DimQueue.defineJobModel(db); // Define the shared jobs table model.
await Job.sync();

const orders = new DimQueue.Queue(Job, 'orders'); // Create a queue named 'orders'.
await orders.push({ orderId: 123 }, { logs: true }); // Queue a job for order 123.

await orders.consume(async job => { // Process one job at a time.
  console.log('Processing order', job.payload.orderId);
}, { logs: true });

process.once('SIGINT', async () => {
  await orders.stop();
  await db.close();
});
```

For SQLite, replace the `db` declaration with `const db = new Sequelize({ dialect: 'sqlite', storage: 'jobs.sqlite', logging: false });`. You can skip `DATABASE_URL`.

If your application manages the table through migrations, you can omit `Job.sync()` once the table exists.

To run producers and workers in separate processes, use the same database, table and queue name in both. Call `push()` in the producer and `consume()` in the worker. Each worker processes one job at a time. The promise returned by `consume()` resolves as soon as the worker starts. Call `stop()` outside the handler to stop claiming jobs and wait for the current handler to finish.

## Logging

All `options` arguments are optional. Set `logs` on the producer and worker separately. DimQueue uses color in supported terminals and plain text when you redirect output to a file.

| `logs` | What you see |
| --- | --- |
| `false` (default) | Errors, including permanent job failures and database errors |
| `true` | Also shows startup settings, jobs queued, claimed and completed, retries, expirations and shutdown. Idle checks stay quiet. |
| `'debug'` | Also traces database operations, notifications, polling, handler execution and lease renewals |

DimQueue omits job payloads from its logs. Keep sensitive data out of error messages, which can appear in the logs. Sequelize's `logging` option controls SQL output separately.

## Process multiple queues

Use `DimQueue.process()` to run one worker across queues that share a Sequelize instance and the same jobs table (schema and table name). In this example, `processOrder` and `sendEmail` are your application's handlers.

```js
const emails = new DimQueue.Queue(Job, 'emails');
const consumer = await DimQueue.process([
  { queue: orders, callback: processOrder },
  { queue: emails, callback: sendEmail }
], { strategy: 'weightedRoundRobin', logs: true });
```

With both queues busy, this worker processes two orders, then one email, and repeats. It waits for each handler to finish before claiming the next job. Call `await consumer.stop()` to stop the whole worker.

| `strategy` | How the worker chooses the next job |
| --- | --- |
| `'oldest'` (default) | Takes the earliest available job across all listed queues, ordered by `available_at`, then `id`. For retries, the new availability time counts. |
| `'roundRobin'` | Takes up to one job per queue in the order listed each round. |
| `'weightedRoundRobin'` | For N queues, takes up to N consecutive jobs from the first, N−1 from the second, down to one from the last. Unused slots do not carry over. |
| `'priority'` | Starts with the first queue before every claim. A busy higher-priority queue can keep later queues waiting indefinitely. |

## Enqueue a job with an order

Pass a Sequelize transaction to `push()` to save the order and its job together. If the transaction rolls back, neither is saved. In this example, `Order` is your application's model and `items` is the order input.

```js
await db.transaction(async transaction => {
  const order = await Order.create({ items }, { transaction });
  await orders.push({ orderId: order.id }, { transaction, expiresInMs: 3_600_000 });
});
```

The one-hour deadline applies to starting an attempt. A job already in progress can finish after the deadline.

## Check job status

Keep the `id` of the job returned by `push()`. Call `get()` to read the job without claiming it or changing its status. It returns `null` if the ID does not exist or belongs to a different queue.

```js
const { id } = await orders.push({ orderId: 456 });

// Later, in the same queue
const job = await orders.get(id);
if (job) console.log(job.status, job.attempts, job.last_error);
```

## Retries and timeouts

Await the work in your handler. A thrown error or rejected promise marks the attempt as failed. Any normal return, including `false`, counts as success.

| Queue option | Default | Meaning |
| --- | --- | --- |
| `maxAttempts` | `3` | Total attempts, including the first one |
| `retryDelayMs` | `5_000` | Minimum delay before a retry |
| `leaseMs` | `60_000` | How long a claim lasts without renewal. DimQueue renews it halfway through. |
| `maxExecutionMs` | `10 × leaseMs` | Time limit for each attempt, measured from the claim |
| `expiresInMs` | `null` | Time from enqueueing until new attempts are disallowed |

Pass overrides as the third argument to `new DimQueue.Queue(Job, name, options)`.

**A timeout does not cancel your handler.** Another worker may retry a job while earlier application code is still running. Make side effects safe to repeat and cancel external operations in your application when necessary.

## Control when jobs are claimed

When no jobs are ready, DimQueue schedules the next check just after the earliest retry or lease expiry across the queues it watches. PostgreSQL also wakes waiting workers after a new job or retry commits. The optional `pollMs` setting caps the wait at 60 seconds on PostgreSQL and 10 seconds on SQLite by default.

For manual control, call `const listener = await DimQueue.listen([queueA, queueB])` with queues that share a Sequelize instance. Call `await queue.claim()` on each queue in turn. If all return `null`, call `await listener.wait()` before checking again. Settle each claimed job with `await queue.complete(job)` or `await queue.fail(job, error)`. Close the listener with `await listener.close()` when finished.

## Documentation

The [Greek manual](./manual.md) includes full examples and the jobs table schema. You can also read it at `node_modules/dimqueue/manual.md`.

## License

[MIT](./LICENSE) © 2026 DimVai
