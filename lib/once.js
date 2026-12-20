'use strict';

// Wrap an async opener: concurrent callers share one pending call, a success
// is cached, a failure is forgotten so the next call retries. reset() drops
// the cached value (close / error paths).
function once(open) {
  let pending = null;
  const get = () => {
    pending ??= (async () => {
      try {
        return await open();
      } catch (err) {
        pending = null;
        throw err;
      }
    })();
    return pending;
  };
  get.reset = () => {
    pending = null;
  };
  return get;
}

module.exports = { once };
