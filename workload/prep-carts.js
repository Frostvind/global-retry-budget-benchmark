/*
 * Global Retry Budget Benchmark
 * File: prep-carts.js
 * Description: Fills and verifies one cart per workflow before every measured
 * run.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

import grpc from 'k6/net/grpc';
import exec from 'k6/execution';
import { cart } from './cart.js';

const CART_SERVICE_ADDRESS = __ENV.CART_ADDR || 'cartservice:7070';
const WORKFLOW_PREFIX = __ENV.WF_PREFIX || 'pilot';
const ITEMS_PER_CART = parseInt(__ENV.ITEMS || '2', 10);
const CART_SEED = parseInt(__ENV.CART_SEED || '0', 10);

const client = new grpc.Client();
client.load(['/protos'], 'demo.proto');
let connected = false;

export const options = {
  scenarios: {
    prep: {
      executor: 'shared-iterations',
      vus: parseInt(__ENV.VUS || '4', 10),
      iterations: parseInt(__ENV.ITERATIONS || '40', 10),
      maxDuration: '30m',
    },
  },
};

export default function () {
  if (!connected) {
    client.connect(CART_SERVICE_ADDRESS, { plaintext: true, timeout: '10s' });
    connected = true;
  }
  const workflowIndex = exec.scenario.iterationInTest;
  const workflowId = `${WORKFLOW_PREFIX}-${String(workflowIndex).padStart(4, '0')}`;
  const expectedItems = cart(CART_SEED, workflowIndex, ITEMS_PER_CART);
  const errors = [];
  for (const { product, quantity } of expectedItems) {
    const addItemResponse = client.invoke('hipstershop.CartService/AddItem', { user_id: workflowId, item: { product_id: product, quantity } });
    if (addItemResponse.status !== grpc.StatusOK) {
      errors.push(`AddItem status ${addItemResponse.status}`);
    }
  }
  let items = [];
  const getCartResponse = client.invoke('hipstershop.CartService/GetCart', { user_id: workflowId });
  if (getCartResponse.status === grpc.StatusOK) {
    items = ((getCartResponse.message && getCartResponse.message.items) || []).map((cartItem) => ({
      product: cartItem.productId || cartItem.product_id,
      quantity: Number(cartItem.quantity),
    }));
  } else {
    errors.push(`GetCart status ${getCartResponse.status}`);
  }
  const match = items.length === expectedItems.length
    && expectedItems.every((expectedItem, itemIndex) => items[itemIndex].product === expectedItem.product && items[itemIndex].quantity === expectedItem.quantity);
  console.log(JSON.stringify({ rb: 'prep', wf: workflowId, cart_seed: CART_SEED, ok: errors.length === 0 && match, want: expectedItems, items, errors }));
}

export function handleSummary(data) {
  const summaryOutputs = {};
  if (__ENV.OUTPUT_PATH) {
    summaryOutputs[__ENV.OUTPUT_PATH] = JSON.stringify(data.metrics, null, 2);
  }
  return summaryOutputs;
}
