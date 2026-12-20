'use strict';

// A msg override must not be able to ask for more than the editor allows.
// Returns the integer value capped at max, or NaN when it is not a number
// (callers keep their own fallback for NaN).
function capInt(raw, max) {
  const n = parseInt(raw, 10);
  return Number.isNaN(n) ? NaN : Math.min(n, max);
}

module.exports = { capInt };
