/*
 * Global Retry Budget Benchmark
 * File: summary.js
 * Description: Writes one JSON summary line at the end of a k6 run.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

export function summaryLine(data, model) {
  const metricCount = (metricName) => (data.metrics[metricName] && data.metrics[metricName].values && data.metrics[metricName].values.count) || 0;
  return JSON.stringify({
    rb: 'k6summary',
    model,
    iterations: metricCount('iterations'),
    started: metricCount('rb_started'),
    finished: metricCount('rb_finished'),
    dropped: metricCount('dropped_iterations'),
    duration_ms: data.state.testRunDurationMs,
    http_reqs: metricCount('http_reqs'),
  }) + '\n';
}
