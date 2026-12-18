// M/M/c assumes Poisson arrivals, independent exponential service times and
// c identical, dedicated workers. Rates are per second, durations are in seconds.

export function checkWorkers(workers) {
  if (!Number.isSafeInteger(workers) || workers < 1) {
    throw new RangeError('workers must be a positive integer.');
  }
}

function modelInputs(arrivals, { lambda, mu, offeredLoad, avgServiceTime }) {
  if (arrivals < 2) {
    return { ready: false, reason: 'INSUFFICIENT_ARRIVALS', message: 'At least two arrivals are required.' };
  }
  if (lambda === null) {
    return {
      ready: false, reason: 'NON_POSITIVE_ARRIVAL_SPAN',
      message: 'The last arrival must be later than the first arrival.'
    };
  }
  if (avgServiceTime === null) {
    return {
      ready: false, reason: 'NO_SERVICE_TIMES',
      message: 'At least one completed job with a measured service time is required.'
    };
  }
  if (mu === null) {
    return {
      ready: false, reason: 'NON_POSITIVE_SERVICE_TIME',
      message: 'The average duration of successful attempts must be positive.'
    };
  }

  return { ready: true, lambda, mu, offeredLoad, avgServiceTime };
}

function estimateQueue(rates, workers) {
  const model = `M/M/${workers}`;
  if (!rates.ready) return { model, workers, ...rates };

  const { lambda, mu, offeredLoad, avgServiceTime } = rates;
  const rho = offeredLoad / workers;
  const result = { ready: true, model, workers, lambda, mu, offeredLoad, rho, stable: rho < 1 };
  if (!result.stable) {
    // At or above capacity there is no stationary probability distribution.
    return {
      ...result,
      avgJobsInSystem: Infinity, avgJobsWaiting: Infinity,
      avgTimeInSystem: Infinity, avgWaitingTime: Infinity,
      probabilityOfWaiting: null, probabilityOfEmptySystem: null
    };
  }

  // Erlang C via Erlang B. Let S(k) = Σ[j=0..k] a^j/j!, with a = λ/μ.
  // Track B(k) = (a^k/k!) / S(k) and 1/S(k) without powers or factorials.
  // B(0) = 1. For c = 1 the loop is empty and C = ρ, P₀ = 1 - ρ.
  let blocking = 1;
  let inverseSum = 1;
  for (let k = 1; k < workers && blocking > 0; k++) {
    const next = offeredLoad * blocking;
    inverseSum *= k / (k + next);
    blocking = next / (k + next);
  }

  // From state c onward the weights form a geometric series with ratio ρ.
  // Its sum relative to S(c-1) is ρ B(c-1) / (1 - ρ).
  const tail = rho * blocking;
  const denominator = (1 - rho) + tail;
  const probabilityOfWaiting = tail / denominator;
  const probabilityOfEmptySystem = inverseSum * (1 - rho) / denominator;

  // Wq = C / (cμ - λ), W = Wq + 1/μ.
  // Little's law gives Lq = λ Wq and L = Lq + a.
  const avgWaitingTime = probabilityOfWaiting * avgServiceTime / (workers - offeredLoad);
  const avgJobsWaiting = lambda * avgWaitingTime;
  return {
    ...result,
    avgJobsInSystem: avgJobsWaiting + offeredLoad,
    avgJobsWaiting,
    avgTimeInSystem: avgWaitingTime + avgServiceTime,
    avgWaitingTime,
    probabilityOfWaiting,
    probabilityOfEmptySystem
  };
}

// Keep only the rate estimates in the closure, independent of the database
// and of any edits to the objects returned by statistics() or predict().
export function createPredictor(arrivals, observed) {
  const rates = modelInputs(arrivals, observed);
  return function predict({ workers } = {}) {
    checkWorkers(workers);
    return estimateQueue(rates, workers);
  };
}
