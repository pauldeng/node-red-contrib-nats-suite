'use strict';

const DEFAULT_PAINT = {
  connected: { fill: 'green', shape: 'dot', text: 'connected' },
  disconnected: { fill: 'red', shape: 'ring', text: 'disconnected' },
  connecting: { fill: 'yellow', shape: 'ring', text: 'connecting' },
};

// Wires node.status() to a server config node's connection-status listener
// (addStatusListener/removeStatusListener); the server emits
// {status, reconnectAttempts, ...}.
// `handlers` lets a caller override connected/disconnected/connecting with
// its own function(statusInfo) - for painting plus side effects like a
// timeout-warning timer or a domain-specific status label (e.g. a bucket or
// consumer name). States without a handler get the default paint above.
// Returns detach() for the node's close handler.
function attachStatus(node, cfg, handlers = {}) {
  const listener = statusInfo => {
    const status = statusInfo.status;
    const handler = handlers[status];
    if (handler) {
      handler(statusInfo);
      return;
    }
    const paint = DEFAULT_PAINT[status];
    if (paint) node.status(paint);
  };
  cfg.addStatusListener(listener);
  return () => cfg.removeStatusListener(listener);
}

// Shows `status` now and puts `restore` back after ms. restore is a status
// object, or a function returning one (return a falsy value to leave the
// status alone, e.g. when something more important was painted meanwhile).
// One timer per node: a new flash replaces the old one, and the timer is
// cleared when the node closes.
const timers = new WeakMap();
function flash(node, status, ms, restore) {
  if (timers.has(node)) clearTimeout(timers.get(node));
  else node.on('close', () => clearTimeout(timers.get(node)));
  node.status(status);
  timers.set(
    node,
    setTimeout(() => {
      const next = typeof restore === 'function' ? restore() : restore;
      if (next) node.status(next);
    }, ms)
  );
}

module.exports = { attachStatus, flash };
