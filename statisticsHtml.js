const numbers = new Intl.NumberFormat('el-GR', { maximumFractionDigits: 2 });
const dates = new Intl.DateTimeFormat('el-GR', {
  dateStyle: 'medium', timeStyle: 'medium', timeZone: 'UTC'
});

const reasons = {
  INSUFFICIENT_ARRIVALS: 'Χρειάζονται τουλάχιστον δύο αφίξεις.',
  NON_POSITIVE_ARRIVAL_SPAN: 'Η πρώτη και η τελευταία άφιξη πρέπει να απέχουν χρονικά.',
  NO_SERVICE_TIMES: 'Δεν υπάρχει μετρημένη διάρκεια επιτυχημένης προσπάθειας.',
  NON_POSITIVE_SERVICE_TIME: 'Ο μέσος χρόνος εξυπηρέτησης πρέπει να είναι θετικός.'
};

function escapeHtml(text) {
  return String(text).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
}

function format(value, percent = false) {
  if (value == null) return '—';
  if (typeof value === 'boolean') return value ? 'Ναι' : 'Όχι';
  if (typeof value !== 'number') return escapeHtml(value);
  const n = percent ? value * 100 : value;
  const text = n > 0 && n < 0.005 ? '&lt;0,01' : numbers.format(n);
  return percent ? text + '%' : text;
}

function renderTable(title, headers, body) {
  return `<section class="mb-4">
<h2 class="h5 mb-2">${title}</h2>
<div class="table-responsive">
<table class="table table-sm table-striped align-middle text-end mb-0">
<thead><tr><th scope="col" class="text-start px-2">Μέγεθος</th>${headers}</tr></thead>
<tbody>
${body}
</tbody>
</table>
</div>
</section>`;
}

function table(title, rows) {
  const body = rows.filter(([, value]) => value != null)
    .map(([label, value]) => `<tr><th scope="row" class="text-start fw-normal px-2">${label}</th><td class="px-2">${format(value)}</td></tr>`)
    .join('\n');
  return renderTable(title, '<th scope="col" class="px-2">Τιμή</th>', body);
}

function workerLabel(count) {
  return `${numbers.format(count)} ${count === 1 ? 'worker' : 'workers'}`;
}

function predictions(predict, workers) {
  const first = Math.max(1, (workers ?? 1) - 1);
  const scenarios = [first, first + 1, first + 2].map(workers => predict({ workers }));
  const columnClass = count => count === workers ? 'px-2 table-active' : 'px-2';
  const headers = scenarios.map(({ workers: count }) =>
    `<th scope="col" class="text-nowrap ${columnClass(count)}">${workerLabel(count)}</th>`
  ).join('');

  function row(label, key, percent = false) {
    const cells = scenarios.map(scenario => {
      let classes = columnClass(scenario.workers);
      if (key === 'stable') classes += scenario.stable ? ' text-success-emphasis fw-semibold' : ' text-danger-emphasis fw-semibold';
      return `<td class="${classes}">${format(scenario[key], percent)}</td>`;
    }).join('');
    return `<tr><th scope="row" class="text-start fw-normal px-2">${label}</th>${cells}</tr>`;
  }

  const body = scenarios[0].ready ? [
    row('Ευστάθεια', 'stable'),
    row('Χρησιμοποίηση (ρ)', 'rho', true),
    row('Μέσο πλήθος εργασιών σε αναμονή (Lq)', 'avgJobsWaiting'),
    row('Μέσο πλήθος εργασιών στο σύστημα (L)', 'avgJobsInSystem'),
    row('Μέση αναμονή (Wq, δευτ.)', 'avgWaitingTime'),
    row('Μέση παραμονή (W, δευτ.)', 'avgTimeInSystem'),
    row('Πιθανότητα αναμονής', 'probabilityOfWaiting', true),
    row('Πιθανότητα άδειου συστήματος', 'probabilityOfEmptySystem', true)
  ].join('\n') : `<tr><th scope="row" class="text-start px-2">Αιτία</th><td colspan="3" class="px-2">${reasons[scenarios[0].reason]}</td></tr>`;

  return renderTable('Προβλέψεις', headers, body);
}

export function statisticsHtml(name, { period, current, counts, observed, theoretical, predict }, dark) {
  const theme = dark ? 'dark' : 'light';
  const model = theoretical
    ? `<p class="mt-1 mb-0 text-body-secondary">${workerLabel(theoretical.workers)} · Μοντέλο ${escapeHtml(theoretical.model)}</p>`
    : '';
  return `<!doctype html>
<html lang="el" data-bs-theme="${theme}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="${theme}">
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.9/dist/css/bootstrap.min.css" integrity="sha384-yEPZ7jP9S0QKiUQ0m3jjsO4ProIW7wvR9gXkI7JOGa2XVsw53Yke2bsdkBbjmmiX" crossorigin="anonymous">
<title>Στατιστικά ουράς ${escapeHtml(name)}</title>
</head>
<body>
<main class="container py-4">
<header class="mb-4">
<h1 class="h3 mb-0 text-break">Στατιστικά ουράς <span class="text-primary-emphasis">${escapeHtml(name)}</span></h1>
${model}
</header>
<div class="row gx-4 gx-lg-5">
<div class="col-md-6">
${table('Περίοδος (UTC)', [
    ['Από', dates.format(period.from)],
    ['Έως (δεν περιλαμβάνεται)', dates.format(period.to)]
  ])}
${table('Τρέχουσα κατάσταση', [
    ['Σε αναμονή', current.pending],
    ['Σε εκτέλεση', current.running],
    ['Σε αναμονή επανάληψης', current.retrying],
    ['Διαθέσιμες για ανάληψη', current.available],
    ['Σύνολο εκκρεμών εργασιών', current.total]
  ])}
</div>
<div class="col-md-6">
${table('Πλήθος εργασιών της περιόδου', [
    ['Αφίξεις', counts.arrivals],
    ['Σε αναμονή', counts.pending],
    ['Σε εκτέλεση', counts.running],
    ['Επιτυχείς ολοκληρώσεις', counts.completed],
    ['Οριστικές αποτυχίες', counts.failed],
    ['Ληγμένες εργασίες', counts.expired],
    ['Σύνολο αποτυχημένων και ληγμένων', counts.unsuccessful]
  ])}
</div>
</div>
${table('Πραγματικές μετρήσεις', [
    ['Μέσος χρόνος μεταξύ αφίξεων (δευτ.)', observed.avgInterarrivalTime],
    ['Μέσος χρόνος μέχρι την έναρξη της επιτυχημένης προσπάθειας (δευτ.)', observed.avgTimeBeforeSuccess],
    ['Μέσος χρόνος εξυπηρέτησης (δευτ.)', observed.avgServiceTime],
    ['Μέσος χρόνος παραμονής στο σύστημα (δευτ.)', observed.avgTimeInSystem],
    ['Μέσο πλήθος προσπαθειών', observed.avgAttempts],
    ['Εργασίες με επανάληψη', observed.retriedJobs],
    ['Αποτυχημένες προσπάθειες', observed.failedAttempts],
    ['Μέσο πλήθος εργασιών στο σύστημα', observed.avgJobsInSystem],
    ['Επιτυχείς ολοκληρώσεις ανά δευτερόλεπτο', observed.throughput],
    ['Ρυθμός αφίξεων (λ, εργασίες/δευτ.)', observed.lambda],
    ['Ρυθμός εξυπηρέτησης ανά worker (μ, εργασίες/δευτ.)', observed.mu],
    ['Προσφερόμενος φόρτος (Erlang)', observed.offeredLoad]
  ])}
${predictions(predict, theoretical?.workers)}
</main>
</body>
</html>`;
}
