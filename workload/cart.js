/*
 * Global Retry Budget Benchmark
 * File: cart.js
 * Description: Computes the cart contents of every workflow from the block
 * seed.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

export const PRODUCTS = [
  '0PUK6V6EV0', '1YMWWN1N4O', '2ZYFJ3GM2N', '66VCHSJNUP', '6E92ZMYYFZ',
  '9SIQT8TOJO', 'L9ECAV7KIM', 'LS4PSXUNUM', 'OLJCESPC7Z',
];

function createSeededRandom(seed) {
  let randomState = seed >>> 0;
  return function () {
    randomState = (randomState + 0x6D2B79F5) | 0;
    let mixedBits = Math.imul(randomState ^ (randomState >>> 15), 1 | randomState);
    mixedBits = (mixedBits + Math.imul(mixedBits ^ (mixedBits >>> 7), 61 | mixedBits)) ^ mixedBits;
    return ((mixedBits ^ (mixedBits >>> 14)) >>> 0) / 4294967296;
  };
}

export function cart(seed, workflowIndex, items) {
  const cartItems = [];
  if (seed === 0) {
    for (let itemIndex = 0; itemIndex < items; itemIndex++) {
      cartItems.push({ product: PRODUCTS[(workflowIndex + itemIndex) % PRODUCTS.length], quantity: 1 + ((workflowIndex + itemIndex) % 3) });
    }
    return cartItems;
  }
  const nextRandom = createSeededRandom((seed * 1000003 + workflowIndex) % 4294967296);
  const pool = PRODUCTS.slice();
  for (let itemIndex = 0; itemIndex < items; itemIndex++) {
    const selectedIndex = itemIndex + Math.floor(nextRandom() * (pool.length - itemIndex));
    const selectedProduct = pool[itemIndex]; pool[itemIndex] = pool[selectedIndex]; pool[selectedIndex] = selectedProduct;
    cartItems.push({ product: pool[itemIndex], quantity: 1 + Math.floor(nextRandom() * 3) });
  }
  return cartItems;
}
