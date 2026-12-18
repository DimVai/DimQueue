import { Op } from 'sequelize';
import { checkWorkers, createPredictor } from './queueingTheory.js';
import { statisticsHtml } from './statisticsHtml.js';

const dayMs = 86_400_000;

function periodFor({ days = 30, from, to = new Date() }) {
  if (!(to instanceof Date) || !Number.isFinite(to.getTime())) {
    throw new TypeError('to must be a valid Date.');
  }
  if (from === undefined) {
    if (!Number.isFinite(days) || days <= 0) {
      throw new RangeError('days must be a positive number.');
    }
    from = new Date(to.getTime() - days * dayMs);
  }
  if (!(from instanceof Date) || !Number.isFinite(from.getTime())) {
    throw new TypeError('from must be a valid Date.');
  }
  if (from >= to) throw new RangeError('from must be earlier than to.');
  return { from: new Date(from), to: new Date(to) };
}

// Raw SQLite dates are strings, while PostgreSQL returns Date objects.
function timestamp(value) {
  return value instanceof Date ? value.getTime() : Date.parse(value);
}

function countCurrent(current, job, maxAttempts, now) {
  if (job.status === 'running') {
    current.running++;
  } else if (job.status === 'pending') {
    current.pending++;
    if (job.attempts > 0) current.retrying++;
    if (job.attempts < maxAttempts &&
        timestamp(job.available_at) <= now &&
        (job.expires_at === null || timestamp(job.expires_at) > now)) {
      current.available++;
    }
  }
}

function average(sum, count) {
  return count > 0 ? sum / count : null;
}

export async function statistics(queue, options = {}) {
  const { workers } = options;
  if (workers !== undefined) checkWorkers(workers);
  const period = periodFor(options);
  const { from, to } = period;
  const jobs = await queue.Job.findAll({
    attributes: ['status', 'attempts', 'available_at', 'expires_at', 'created_at', 'claimed_at', 'updated_at'],
    where: {
      queue_name: queue.name,
      [Op.or]: [
        { created_at: { [Op.gte]: from, [Op.lt]: to } },
        { status: { [Op.in]: ['pending', 'running'] } }
      ]
    },
    raw: true
  });

  const now = Date.now();
  const start = from.getTime();
  const end = to.getTime();
  const duration = end - start;
  const current = { pending: 0, running: 0, retrying: 0, available: 0, total: 0 };
  const counts = { arrivals: 0, pending: 0, running: 0, completed: 0, failed: 0, expired: 0, unsuccessful: 0 };
  let firstArrival;
  let lastArrival;
  let attempts = 0;
  let retriedJobs = 0;
  let failedAttempts = 0;
  let serviceMs = 0;
  let beforeSuccessMs = 0;
  let timedClaims = 0;
  let timeInSystemMs = 0;
  let timedCompletions = 0;
  let occupiedMs = 0;
  let completedInPeriod = 0;

  for (const job of jobs) {
    countCurrent(current, job, queue.maxAttempts, now);
    const created = timestamp(job.created_at);
    if (created < start || created >= end) continue;

    counts.arrivals++;
    counts[job.status === 'done' ? 'completed' : job.status]++;
    if (firstArrival === undefined || created < firstArrival) firstArrival = created;
    if (lastArrival === undefined || created > lastArrival) lastArrival = created;

    attempts += job.attempts;
    if (job.attempts > 1) retriedJobs++;
    // Only the last attempt of a done or running job has not failed.
    if (job.attempts > 0) {
      failedAttempts += job.status === 'done' || job.status === 'running' ? job.attempts - 1 : job.attempts;
    }

    const active = job.status === 'pending' || job.status === 'running';
    const finished = active ? now : timestamp(job.updated_at);
    // Occupancy and throughput only count events inside the selected window.
    if (finished >= created && occupiedMs !== null) {
      occupiedMs += Math.min(finished, end) - created;
    } else {
      occupiedMs = null;
    }
    if (job.status !== 'done') continue;
    if (finished < end) completedInPeriod++;

    // Successful jobs can finish after the period. Keep their full durations.
    if (finished >= created) {
      timeInSystemMs += finished - created;
      timedCompletions++;
    }
    if (job.claimed_at == null) continue;
    const claimed = timestamp(job.claimed_at);
    if (claimed >= created && claimed <= finished) {
      beforeSuccessMs += claimed - created;
      serviceMs += finished - claimed;
      timedClaims++;
    }
  }

  current.total = current.pending + current.running;
  counts.unsuccessful = counts.failed + counts.expired;
  const spanMs = counts.arrivals >= 2 ? lastArrival - firstArrival : null;
  // Each rate can be measured independently. Use the original totals for λ/μ
  // so rounding the two rates separately cannot shift the stability boundary.
  const lambda = spanMs > 0 ? 1000 * (counts.arrivals - 1) / spanMs : null;
  const mu = timedClaims > 0 && serviceMs > 0 ? 1000 * timedClaims / serviceMs : null;
  const offeredLoad = lambda !== null && mu !== null
    ? (counts.arrivals - 1) * serviceMs / (spanMs * timedClaims) : null;

  const observed = {
    avgInterarrivalTime: spanMs > 0 ? spanMs / (1000 * (counts.arrivals - 1)) : null,
    avgTimeBeforeSuccess: average(beforeSuccessMs / 1000, timedClaims),
    avgServiceTime: average(serviceMs / 1000, timedClaims),
    avgTimeInSystem: average(timeInSystemMs / 1000, timedCompletions),
    avgAttempts: average(attempts, counts.arrivals),
    retriedJobs,
    failedAttempts,
    avgJobsInSystem: occupiedMs === null ? null : occupiedMs / duration,
    throughput: 1000 * completedInPeriod / duration,
    lambda,
    mu,
    offeredLoad
  };
  const predict = createPredictor(counts.arrivals, observed);
  const stats = { period, current, counts, observed, predict };
  if (workers !== undefined) stats.theoretical = predict({ workers });
  const name = queue.name;
  stats.toHtml = (dark = true) => statisticsHtml(name, stats, dark);
  return stats;
}
