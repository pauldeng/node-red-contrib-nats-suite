'use strict';

const { setTimeout: sleep } = require('timers/promises');
const { Svcm } = require('@nats-io/services');
const { jetstreamManager } = require('@nats-io/jetstream');
const { resolveServer } = require('../lib/connect');
const { command } = require('../lib/operation');
const { attachStatus } = require('../lib/status');

const RTT_TIMEOUT_MS = 5000;

// Fields each discovery operation reports, and the nats.js client call behind it.
const DISCOVERY = {
  discover: {
    call: 'info',
    pick: i => ({
      name: i.name,
      id: i.id,
      version: i.version,
      type: i.type || 'service',
      description: i.description || '',
      metadata: i.metadata || {},
      endpoints: i.endpoints || [],
    }),
  },
  stats: {
    call: 'stats',
    pick: i => ({
      name: i.name,
      id: i.id,
      version: i.version,
      endpoints: i.endpoints || [],
      started: i.started,
      type: i.type || 'service',
    }),
  },
  ping: {
    call: 'ping',
    pick: i => ({
      name: i.name,
      id: i.id,
      version: i.version,
      type: i.type || 'service',
    }),
  },
};

// Rejects with TIMEOUT when the promise has not settled in ms.
const withTimeout = async (promise, ms) => {
  const abort = new AbortController();
  const timer = (async () => {
    await sleep(ms, undefined, { signal: abort.signal });
    throw Object.assign(new Error(`timed out after ${ms} ms`), {
      code: 'TIMEOUT',
    });
  })();
  try {
    return await Promise.race([promise, timer]);
  } finally {
    abort.abort();
  }
};

const jsonOrString = text => {
  try {
    return JSON.parse(text);
  } catch {
    return text;
  }
};

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  // eslint-disable-next-line max-lines-per-function -- node constructor (exempt from the length limit)
  function NatsServiceNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    this.serverConfig = resolveServer(RED, node, config);
    if (!this.serverConfig) return;

    const discoveryFilter = config.discoveryFilter || '*';

    let service = null;
    let closing = false;
    let healthWaitAbort = null;
    let isServiceRunning = false;
    let healthCheckInterval = null;

    const serviceName = config.serviceName || 'default-service';
    // 3.5.0: discovery subjects under this prefix instead of $SRV (empty = $SRV)
    const discoveryPrefix = (config.discoveryPrefix || '').trim() || undefined;
    const endpoint = config.endpoint || 'process';
    const subject =
      config.endpointSubject ||
      (config.groupSubject ? endpoint : `${serviceName}.${endpoint}`);
    const effectiveSubject = config.groupSubject
      ? `${config.groupSubject}.${subject}`
      : subject;
    // $SRV is reserved for discovery: a deploy-time config error. The node
    // shows it, never starts, and does not paint connection status over it.
    const reserved =
      config.mode === 'service' && /^\$SRV(\.|$)/.test(effectiveSubject);
    const reservedError = Object.assign(
      new Error(
        `endpoint subject '${effectiveSubject}' is invalid: $SRV is reserved for service discovery`
      ),
      { code: 'SERVICE_SUBJECT_RESERVED' }
    );
    if (reserved) {
      node.status({ fill: 'red', shape: 'ring', text: '$SRV is reserved' });
      node.error(reservedError.message);
    }

    this.serverConfig.registerConnectionUser(node.id);

    // Status painting only: the service is started once and its endpoint
    // subscriptions survive native reconnect on their own. 'connected' needs
    // a custom handler because discover/stats/ping/nats-stats modes must NOT
    // repaint on every reconnect - they show per-operation result text.
    const detachStatus = reserved
      ? () => {}
      : attachStatus(node, this.serverConfig, {
          connected: () => {
            if (config.mode === 'service') {
              node.status({
                fill: 'green',
                shape: 'dot',
                text: isServiceRunning ? 'running' : 'connected',
              });
            } else if (config.mode === 'health') {
              node.status({ fill: 'green', shape: 'dot', text: 'connected' });
            }
          },
        });

    // ==================== SERVICE ====================

    // One endpoint request: decode, hand to the flow with respond helpers.
    // The reply body of respondError is JSON {error, code} (1.0.1 contract).
    const handleRequest = (err, msg) => {
      if (err) {
        node.error(`[SERVICE] Error in endpoint: ${err.message}`);
        return;
      }
      try {
        node.send({
          payload: jsonOrString(msg.string()),
          subject: msg.subject,
          service: serviceName,
          endpoint,
          respond: response => {
            try {
              msg.respond(
                typeof response === 'string'
                  ? response
                  : JSON.stringify(response)
              );
            } catch (e) {
              node.error(`[SERVICE] Failed to respond: ${e.message}`);
            }
          },
          respondError: (error, code) => {
            try {
              msg.respond(
                JSON.stringify({ error, code: code || 'SERVICE_ERROR' })
              );
            } catch (e) {
              node.error(
                `[SERVICE] Failed to send error response: ${e.message}`
              );
            }
          },
        });
        node.status({ fill: 'green', shape: 'dot', text: 'running' });
      } catch (e) {
        node.error(`[SERVICE] Handler error: ${e.message}`);
        try {
          msg.respond(
            JSON.stringify({
              error: 'Internal service error',
              code: 'INTERNAL_ERROR',
            })
          );
        } catch (respondErr) {
          node.error(
            `[SERVICE] Failed to send error response: ${respondErr.message}`
          );
        }
      }
    };

    const doStartService = async () => {
      if (isServiceRunning) {
        node.warn('[SERVICE] Service already running');
        return;
      }
      try {
        const nc = await node.serverConfig.getConnection();
        if (closing) throw new Error('Service node is closing');

        const serviceConfig = {
          name: serviceName,
          version: config.serviceVersion || '1.0.0',
          description: config.serviceDescription || '',
          queue: config.queueGroup || serviceName,
          prefix: discoveryPrefix,
        };
        if (config.metadata) {
          try {
            serviceConfig.metadata = JSON.parse(config.metadata);
          } catch (err) {
            node.warn(`[SERVICE] Failed to parse metadata: ${err.message}`);
          }
        }

        service = await new Svcm(nc).add(serviceConfig);
        if (closing) throw new Error('Service node is closing');

        // A ServiceGroup prefixes whatever subject it is given with its own
        // subject, so the default subject is the bare endpoint name when
        // grouped. An explicit endpointSubject applies either way.
        const endpointTarget = config.groupSubject
          ? service.addGroup(
              config.groupSubject,
              config.groupQueue || undefined
            )
          : service;
        // addEndpoint() is synchronous: it returns a QueuedIterator.
        endpointTarget.addEndpoint(endpoint, {
          subject,
          handler: handleRequest,
        });
        isServiceRunning = true;
        node.status({ fill: 'green', shape: 'dot', text: 'running' });
      } catch (err) {
        if (service && !isServiceRunning) {
          try {
            await service.stop();
          } catch (stopErr) {
            node.warn(
              `[SERVICE] Failed to roll back startup: ${stopErr.message}`
            );
          }
          service = null;
        }
        node.status({ fill: 'red', shape: 'ring', text: 'start failed' });
        throw err;
      }
    };

    // Callers share one in-progress start.
    let starting;
    const startService = async () => {
      if (reserved) throw reservedError;
      starting ??= doStartService();
      try {
        await starting;
      } finally {
        starting = undefined;
      }
    };

    const stopService = async () => {
      if (!isServiceRunning || !service) return;
      try {
        await service.stop();
        isServiceRunning = false;
        service = null;
        node.status({ fill: 'grey', shape: 'ring', text: 'stopped' });
      } catch (err) {
        node.status({ fill: 'red', shape: 'ring', text: 'stop failed' });
        throw err;
      }
    };

    // ==================== DISCOVERY ====================

    // discover / stats / ping: ask the Service API client, collect the answers.
    // Failures go to the input handler's done(err).
    const collect = async (operation, name) => {
      const { call, pick } = DISCOVERY[operation];
      const nc = await node.serverConfig.getConnection();
      const client = new Svcm(nc).client(undefined, discoveryPrefix);
      const filter = !name || name === '*' ? undefined : name;
      const found = [];
      for await (const info of await client[call](filter)) {
        found.push(pick(info));
      }
      return found;
    };

    // ==================== NATS STATS ====================

    const statsOf = {
      server: async nc => {
        const stats = nc.stats();
        return {
          inMsgs: stats.inMsgs,
          outMsgs: stats.outMsgs,
          inBytes: stats.inBytes,
          outBytes: stats.outBytes,
          // Stats has no reconnect count; the config node tracks it.
          reconnects: node.serverConfig.connectionStats.reconnectAttempts,
        };
      },
      jetstream: async nc => {
        const account = await (await jetstreamManager(nc)).getAccountInfo();
        return {
          memory: account.memory,
          store: account.storage,
          api: account.api,
          limits: account.limits,
        };
      },
      connections: async nc => ({
        server_id: nc.info.server_id,
        version: nc.info.version,
        connections: nc.info.connections || 0,
      }),
    };

    const getNatsStats = async type => {
      const nc = await node.serverConfig.getConnection();
      if (type === 'all') {
        return {
          type,
          server: await statsOf.server(nc),
          jetstream: await statsOf.jetstream(nc),
          connections: await statsOf.connections(nc),
        };
      }
      if (!statsOf[type]) throw new Error(`Unknown stats type: ${type}`);
      return { type, ...(await statsOf[type](nc)) };
    };

    // ==================== HEALTH ====================

    // Matches common practice: is the connection open and does a ping
    // round trip finish in time. Not connected answers at once.
    const performHealthCheck = async () => {
      const send = (payload, status) => {
        node.send({ payload, topic: 'nats.health' });
        node.status(status);
      };
      if (this.serverConfig.connectionStatus !== 'connected') {
        send(
          { healthy: false, status: 'disconnected' },
          { fill: 'red', shape: 'ring', text: 'disconnected' }
        );
        return;
      }
      node.status({ fill: 'yellow', shape: 'ring', text: 'checking' });
      try {
        const nc = await this.serverConfig.getConnection();
        const rtt = await withTimeout(nc.rtt(), RTT_TIMEOUT_MS);
        const info = nc.info;
        send(
          {
            healthy: true,
            status: 'healthy',
            rtt,
            server: {
              name: info.server_name,
              version: info.version,
              id: info.server_id,
            },
            jetstream: !!info.jetstream,
          },
          { fill: 'green', shape: 'dot', text: `healthy (${rtt}ms)` }
        );
      } catch (err) {
        send(
          {
            healthy: false,
            status: 'unhealthy',
            error: { message: err.message, code: err.code },
          },
          { fill: 'red', shape: 'ring', text: 'unhealthy' }
        );
      }
    };

    // Bounded wait: the connect timeout is the deadline when the broker never
    // comes up; performHealthCheck then reports disconnected.
    const initialHealthCheck = async () => {
      const deadlineMs = this.serverConfig.connectTimeout || 10000;
      healthWaitAbort = new AbortController();
      try {
        await Promise.race([
          Promise.allSettled([this.serverConfig.getConnection()]),
          Promise.allSettled([
            sleep(deadlineMs, undefined, { signal: healthWaitAbort.signal }),
          ]),
        ]);
      } finally {
        healthWaitAbort.abort();
        healthWaitAbort = null;
      }
      if (!closing) await performHealthCheck();
    };

    // ==================== INITIALIZATION ====================

    if (config.mode === 'service' && config.autoStart && !reserved) {
      void (async () => {
        try {
          await startService();
        } catch (err) {
          if (!closing) {
            node.error(`[SERVICE] Failed to start service: ${err.message}`);
          }
        }
      })();
    } else if (config.mode === 'health') {
      if (config.checkOnStart) {
        void (async () => {
          try {
            await initialHealthCheck();
          } catch (err) {
            if (!closing) {
              node.warn(
                `[SERVICE] Initial health check failed: ${err.message}`
              );
            }
          }
        })();
      }
      if (config.periodicCheck && config.checkInterval > 0) {
        healthCheckInterval = setInterval(
          performHealthCheck,
          config.checkInterval * 1000
        );
      }
    } else if (!reserved) {
      node.status({ fill: 'grey', shape: 'ring', text: 'ready' });
    }

    // ==================== INPUT HANDLER ====================

    const blueStatus = text =>
      node.status({ fill: 'blue', shape: 'dot', text });

    // Each operation fills msg and sends it (health sends its own message).
    const operations = {
      start: async (msg, send) => {
        await startService();
        msg.payload = {
          operation: 'start',
          success: true,
          running: isServiceRunning,
        };
        send(msg);
      },
      stop: async (msg, send) => {
        await stopService();
        msg.payload = {
          operation: 'stop',
          success: true,
          running: isServiceRunning,
        };
        send(msg);
      },
      reset: async (msg, send) => {
        // Clears the library's own per-endpoint stats (what 'stats' queries).
        service.reset();
        msg.payload = { operation: 'reset', success: true };
        node.status({ fill: 'green', shape: 'dot', text: 'running' });
        send(msg);
      },
      health: () => performHealthCheck(),
      'nats-stats': async (msg, send) => {
        const statsType = msg.statsType || config.statsType || 'server';
        msg.payload = await getNatsStats(statsType);
        msg.operation = 'NATS-STATS';
        msg.statsType = statsType;
        blueStatus(`stats: ${statsType}`);
        send(msg);
      },
    };
    for (const operation of Object.keys(DISCOVERY)) {
      operations[operation] = async (msg, send) => {
        const name =
          operation === 'ping'
            ? msg.serviceName || discoveryFilter
            : discoveryFilter;
        msg.payload = await collect(operation, name);
        msg.operation = operation.toUpperCase();
        msg.count = msg.payload.length;
        blueStatus(`${msg.count} services`);
        send(msg);
      };
    }

    node.on('input', async function (msg, send, done) {
      try {
        // Service mode only runs start/stop/reset; requests reach the flow
        // through the endpoint handler, anything else here is ignored.
        const operation =
          config.mode === 'service'
            ? command(msg)
            : command(msg) || config.operation || config.mode || 'discover';
        if (
          config.mode === 'service' &&
          !['start', 'stop', 'reset'].includes(operation)
        ) {
          done();
          return;
        }
        if (operation === 'reset' && !service) {
          done(new Error('Cannot reset - service is not running'));
          return;
        }
        if (!Object.hasOwn(operations, operation)) {
          done(new Error(`Unknown operation: ${operation}`));
          return;
        }
        await operations[operation](msg, send);
        done();
      } catch (err) {
        msg.error = err.message;
        send(msg);
        if (!reserved) {
          node.status({ fill: 'red', shape: 'ring', text: 'error' });
        }
        done(err);
      }
    });

    // ==================== CLEANUP ====================

    node.on('close', async function (done) {
      closing = true;
      if (healthWaitAbort) healthWaitAbort.abort();
      if (healthCheckInterval) {
        clearInterval(healthCheckInterval);
        healthCheckInterval = null;
      }
      let closeError;
      try {
        await stopService();
      } catch (err) {
        closeError = err;
      } finally {
        detachStatus();
        this.serverConfig.unregisterConnectionUser(node.id);
        node.status({});
        done(closeError);
      }
    });
  }

  RED.nodes.registerType('nats-suite-service', NatsServiceNode);
};
