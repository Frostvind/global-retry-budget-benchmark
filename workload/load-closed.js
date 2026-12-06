/*
 * Global Retry Budget Benchmark
 * File: load-closed.js
 * Description: Is the k6 entry script of every measured run (closed load
 * model).
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

import { sleep } from 'k6';
import workflow from './workflow.js';
import { summaryLine } from './summary.js';

const THINK_MS = parseInt(__ENV.THINK_MS || '0', 10);

export const options = {
  scenarios: {
    workflows: {
      executor: 'shared-iterations',
      vus: parseInt(__ENV.VUS || '4', 10),
      iterations: parseInt(__ENV.ITERATIONS || '40', 10),
      maxDuration: `${parseInt(__ENV.TIME_LIMIT_S || '600', 10)}s`,
      gracefulStop: '0s',
    },
  },
};

export default function () {
  workflow();
  if (THINK_MS > 0) {
    sleep(THINK_MS / 1000);
  }
}

export function handleSummary(data) {
  return { stdout: summaryLine(data, 'closed') };
}
