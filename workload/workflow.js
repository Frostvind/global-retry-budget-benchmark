/*
 * Global Retry Budget Benchmark
 * File: workflow.js
 * Description: Is the measured workflow: review the cart, then place the order.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';
const started = new Counter('rb_started');
const finished = new Counter('rb_finished');

const FRONTEND_URL = __ENV.BASE || 'http://frontend';
const WORKFLOW_PREFIX = __ENV.WF_PREFIX || 'pilot';
const ORDER_FORM = {
  email: 'someoneelse@example.com',
  street_address: '1321 Washington Soares Avenue',
  zip_code: '98033',
  city: 'Fortaleza',
  state: 'CE',
  country: 'Brazil',
  credit_card_number: '5379759871429836',
  credit_card_expiration_month: '1',
  credit_card_expiration_year: '2034',
  credit_card_cvv: '665',
};
const ORDER_ID = /Confirmation #[\s\S]*?([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/;

export default function () {
  const workflowIndex = exec.scenario.iterationInTest;
  const workflowId = `${WORKFLOW_PREFIX}-${String(workflowIndex).padStart(4, '0')}`;
  http.cookieJar().set(FRONTEND_URL, 'shop_session-id', workflowId);

  const start = new Date();
  started.add(1);
  console.log(JSON.stringify({ rb: 'k6start', wf: workflowId, start: start.toISOString() }));
  const reviewResponse = http.get(`${FRONTEND_URL}/cart`, { headers: { 'x-rb-step': 'review' }, redirects: 0, tags: { step: 'review' } });
  const reviewEnd = new Date();

  const workflowRecord = {
    rb: 'k6',
    wf: workflowId,
    review_status: reviewResponse.status,
    review_ms: reviewResponse.timings.duration,
    order_status: null,
    order_id: '',
    order_ms: null,
    start: start.toISOString(),
    review_end: reviewEnd.toISOString(),
    order_start: null,
    order_end: null,
    end: reviewEnd.toISOString(),
  };

  if (reviewResponse.status === 200) {
    const orderStart = new Date();
    const orderResponse = http.post(`${FRONTEND_URL}/cart/checkout`, ORDER_FORM, { headers: { 'x-rb-step': 'order' }, redirects: 0, tags: { step: 'order' } });
    const orderEnd = new Date();
    const orderIdMatch = orderResponse.status === 200 && typeof orderResponse.body === 'string' ? orderResponse.body.match(ORDER_ID) : null;
    workflowRecord.order_status = orderResponse.status;
    workflowRecord.order_id = orderIdMatch ? orderIdMatch[1] : '';
    workflowRecord.order_ms = orderResponse.timings.duration;
    workflowRecord.order_start = orderStart.toISOString();
    workflowRecord.order_end = orderEnd.toISOString();
    workflowRecord.end = orderEnd.toISOString();
  }
  finished.add(1);
  console.log(JSON.stringify(workflowRecord));
}
