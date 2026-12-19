'use strict';

// Resolves and validates the NATS server config node referenced by
// config.server. Paints the node's own red/ring error status and calls
// node.error() when either no server is selected or the referenced config
// node no longer exists (deleted). Returns the resolved server config node,
// or undefined on failure - callers must check the return value and stop
// node construction. On failure it also registers an input handler that
// reports NO_SERVER_CONFIG through done(err).
function resolveServer(RED, node, config) {
  const fail = (message, text) => {
    node.error(message);
    node.status({ fill: 'red', shape: 'ring', text });
    // R21: every input reports the same error to Catch, keeping the msg.
    node.on('input', (msg, send, done) =>
      done(Object.assign(new Error(message), { code: 'NO_SERVER_CONFIG' }))
    );
    return undefined;
  };
  if (!config.server) {
    return fail('NATS server configuration not selected', 'no server');
  }
  const serverConfig = RED.nodes.getNode(config.server);
  if (!serverConfig) {
    return fail('NATS server configuration not found', 'server not found');
  }
  return serverConfig;
}

// user:pass@host and token@host both put a secret in a URL, and a URL is
// exported with the flow and printed in logs. A NATS server URL is only
// scheme://host:port, so any '@' is treated as user info: this needs no URL
// parser and cannot drift from the forms nats.js accepts.
const hasUserInfo = entry => String(entry).includes('@');
// Keeps a normal scheme and drops everything up to the last '@'.
const stripUserInfo = entry =>
  String(entry)
    .trim()
    .replace(/^([a-z][a-z0-9+.-]*:\/\/)?.*@/is, '$1');

module.exports = { resolveServer, hasUserInfo, stripUserInfo };
