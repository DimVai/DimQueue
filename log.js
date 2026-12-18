import util from 'node:util';

const levels = {
  system:  { method: 'info',  style: ['magenta', 'bold'] },
  info:    { method: 'info',  style: 'blue' },
  success: { method: 'info',  style: 'green' },
  warn:    { method: 'warn',  style: 'yellow' },
  error:   { method: 'error', style: ['red', 'bold'] },
  debug:   { method: 'debug', style: 'cyan' }
};

// Only write the outcome of a transaction once it commits, including savepoints.
export function log(options, level, scope, message, transaction) {
  const logs = options?.logs;
  if (level !== 'error' && logs !== 'debug' && (logs !== true || level === 'debug')) return;

  if (transaction) {
    transaction.afterCommit(() => log(options, level, scope, message, transaction.parent));
    return;
  }

  const { method, style } = levels[level];
  const stream = method === 'warn' || method === 'error' ? process.stderr : process.stdout;
  const prefix = `${new Date().toISOString()} [DimQueue] [${process.pid}]`;
  const body = `${level.toUpperCase().padEnd(7)} [${scope}] ${message}`.replace(/[\r\n]+/g, ' ');

  if (stream.isTTY && util.styleText) {
    console[method](`${util.styleText('gray', prefix, { stream })} ${util.styleText(style, body, { stream })}`);
  } else {
    console[method](`${prefix} ${body}`);
  }
}

// Sequelize errors can also contain SQL, bind parameters and entire model instances.
export function logError(options, scope, operation, error) {
  const cause = error?.original ?? error;
  log(options, 'error', scope, `${operation} failed: ${cause?.message ?? cause}`);
}
