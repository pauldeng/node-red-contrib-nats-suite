const { connect } = require('@nats-io/transport-node');
const { jwtAuthenticator, nkeyAuthenticator } = require('@nats-io/nats-core');
const fs = require('fs');
const { hasUserInfo, stripUserInfo } = require('../lib/connect');
const { once } = require('events');
const { setTimeout: sleep } = require('timers/promises');

// Status line per connection state: [fill, shape].
const PAINT = {
  connected: ['green', 'dot'],
  connecting: ['yellow', 'ring'],
  disconnected: ['red', 'ring'],
};

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  // eslint-disable-next-line max-lines-per-function -- node constructor (exempt from the length limit)
  function NatsServerNode(n) {
    RED.nodes.createNode(this, n);
    this.server = n.server;

    // Get credentials from Node-RED credentials store (secure)
    this.authMethod = n.authMethod || 'userpass';
    this.user = this.credentials.user || '';
    this.pass = this.credentials.pass || '';
    this.token = this.credentials.token || '';
    this.jwt = this.credentials.jwt || '';
    this.nkeySeed = this.credentials.nkeySeed || '';

    // TLS Configuration
    this.enableTLS = !!n.enableTLS;
    this.tlsRejectUnauthorized = n.tlsRejectUnauthorized !== false; // Default true
    this.tlsCaFile = n.tlsCaFile || '';
    this.tlsCertFile = n.tlsCertFile || '';
    this.tlsKeyFile = n.tlsKeyFile || '';

    // Message tracing: one connection-level
    // switch, not a per-message option. The editor requires traceDestination
    // once enableTracing is checked, so "on but empty" can't be saved.
    this.enableTracing = !!n.enableTracing;
    this.traceDestination = (n.traceDestination || '').trim();

    // Read by the nodes that use this server (one switch for all of them).
    this.debug = !!n.debug;
    if (this.authMethod === 'nkey' && this.nkeySeed.length == 0) {
      this.error(
        `[NATS] Auth Method: ${this.authMethod} requires the nkeySeed to be set.`
      );
    }

    this.connection = null;
    this.connectionStatus = 'disconnected';
    this.listeners = new Set();

    // Connection Pool: the nodes (by id) that use this connection.
    this.connectionUsers = new Set();

    // Only reconnectAttempts is read by other nodes.
    this.connectionStats = { reconnectAttempts: 0 };

    const statusInfo = () => ({
      status: this.connectionStatus,
      reconnectAttempts: this.connectionStats.reconnectAttempts,
    });

    this.emitStatusChange = () => {
      const [fill, shape] = PAINT[this.connectionStatus] || PAINT.disconnected;
      const attempts = this.connectionStats.reconnectAttempts;
      this.status({
        fill,
        shape,
        text:
          this.connectionStatus === 'connected'
            ? 'connected'
            : `${this.connectionStatus} (${attempts})`,
      });
      this.listeners.forEach(listener => listener(statusInfo()));
    };

    const setStatus = status => {
      this.connectionStatus = status;
      this.emitStatusChange();
    };

    // A config problem no retry can fix: the node stays red and never dials.
    // The text is the short reason shown in the status.
    let fatal = null;

    // A URL is exported with the flow, so it must not hold a credential.
    // Use the credential fields instead. The message never repeats the URL.
    const servers = (this.server || '').split(',');
    if (servers.some(hasUserInfo)) {
      fatal = {
        error: new Error(
          'The server URL has user info (user:pass@ or token@). Move it to the credential fields and rotate it.'
        ),
        text: 'URL has credentials',
      };
      this.error(fatal.error.message);
    }

    this.connectTimeout = parseInt(n.timeout, 10);
    if (!Number.isFinite(this.connectTimeout) || this.connectTimeout < 1000) {
      this.connectTimeout = 10000;
    }

    // Build Connection Options
    const ConnectionOptions = {
      servers: servers,
      reconnect: true, // Use the NATS client's native reconnect: backoff, jitter and server-pool
      // rotation are all handled internally - do not reimplement any of it here.
      maxReconnectAttempts: -1, // Never give up once a connection has been established
      reconnectTimeWait: n.reconnectTimeWait || 1000,
      waitOnFirstConnect: false, // Fail fast on the *first* connect attempt so getConnection() can
      // retry on demand instead of blocking; native reconnect above only
      // governs recovery after that first connection succeeds.
      timeout: this.connectTimeout,
      pingInterval: n.pingInterval || 30000, // 30 second ping interval
      maxPingOut: n.maxPingOut || 3, // Max ping outs before disconnect
    };

    // Authentication Configuration
    try {
      if (this.authMethod === 'userpass' && this.user) {
        ConnectionOptions.user = this.user;
        ConnectionOptions.pass = this.pass || '';
      } else if (this.authMethod === 'token' && this.token) {
        ConnectionOptions.token = this.token;
      } else if (this.authMethod === 'jwt' && this.jwt) {
        if (this.nkeySeed) {
          // jwtAuthenticator (not credsAuthenticator, which takes a single
          // .creds blob) matches this two-field UI: JWT string + NKey seed.
          ConnectionOptions.authenticator = jwtAuthenticator(
            this.jwt,
            new TextEncoder().encode(this.nkeySeed)
          );
        } else {
          this.warn(
            '[NATS] JWT authentication requires both JWT token and NKey seed. Missing NKey seed.'
          );
        }
      } else if (this.authMethod === 'nkey' && this.nkeySeed) {
        ConnectionOptions.authenticator = nkeyAuthenticator(
          new TextEncoder().encode(this.nkeySeed)
        );
      }
    } catch (authErr) {
      this.error(
        `[NATS] Authentication configuration error: ${authErr.message}`
      );
    }

    // TLS Configuration. A configured file that cannot be read is an explicit
    // connect error: dialing without the certificate would only fail later
    // with a less clear reason. No CA file means the system trust store.
    if (this.enableTLS) {
      ConnectionOptions.tls = {
        rejectUnauthorized: this.tlsRejectUnauthorized,
      };
      try {
        const files = {
          ca: this.tlsCaFile,
          cert: this.tlsCertFile,
          key: this.tlsKeyFile,
        };
        for (const [name, file] of Object.entries(files)) {
          if (file) ConnectionOptions.tls[name] = fs.readFileSync(file);
        }
      } catch (tlsErr) {
        const error = new Error(
          `TLS file could not be read: ${tlsErr.message}`
        );
        fatal ??= { error, text: 'TLS file error' };
        this.error(`[NATS] ${error.message}`);
      }
    } else {
      ConnectionOptions.tls = null;
    }

    // Watch the connection's lifecycle events. Started exactly once per connection object, since
    // native reconnect keeps that object's identity stable across every disconnect/reconnect cycle.
    // The event types are `s.type` string literals ("disconnect", "reconnecting", "reconnect",
    // "error", "ldm", "staleConnection", ...); nats.js 3.4.0 dropped the Events enums.
    const watchConnectionStatus = async nc => {
      for await (const s of nc.status()) {
        switch (s.type) {
          case 'disconnect':
          case 'staleConnection': // precedes a disconnect: show it early
            setStatus('disconnected');
            break;

          case 'reconnecting':
            this.connectionStats.reconnectAttempts++;
            setStatus('connecting');
            break;

          case 'reconnect':
            this.connectionStats.reconnectAttempts = 0;
            setStatus('connected');
            break;

          case 'error':
            // Async error reported by the server (e.g. a permissions violation). Connection status
            // is unaffected; a disconnect/reconnecting event follows if the connection is impacted.
            this.error(`[NATS] Connection error: ${s.error}`);
            break;

          case 'ldm':
            this.warn(
              '[NATS] Server is entering Lame Duck Mode; it will disconnect clients soon.'
            );
            break;
        }
      }
    };

    let closing = false;
    let retryAbort = null;
    let cancelDial = null;
    const closeError = () => new Error('NATS server node is closing');
    const waitForRetry = async () => {
      if (closing) throw closeError();
      retryAbort = new AbortController();
      try {
        // Same jitter size as the native client's own default (non-TLS)
        // reconnect delay, so many config nodes retrying an unreachable
        // broker at Node-RED startup don't all hammer it in lockstep.
        const jitter = Math.floor(Math.random() * 100);
        await sleep(ConnectionOptions.reconnectTimeWait + jitter, undefined, {
          signal: retryAbort.signal,
        });
      } catch (err) {
        // close() aborts the wait; the loop then sees `closing`.
        if (err.name !== 'AbortError') throw err;
      } finally {
        retryAbort = null;
      }
    };

    // nats.connect() has no abort signal. Race it with close so the
    // Node-RED close callback never waits on a dead broker, and close
    // any late connection if the dial wins after shutdown.
    const dialNats = async () => {
      const dial = connect(ConnectionOptions);
      const cancel = new AbortController();
      cancelDial = () => cancel.abort();
      const cancelled = (async () => {
        await once(cancel.signal, 'abort');
        return null; // never rejects; handled after the race below
      })();
      void (async () => {
        try {
          const late = await dial;
          if (closing) await late.close();
        } catch {
          // Failure is handled by Promise.race([dial, cancelled]) below.
        }
      })();
      try {
        const connection = await Promise.race([dial, cancelled]);
        if (closing || !connection) {
          await connection?.close();
          throw closeError();
        }
        return connection;
      } finally {
        cancelDial = null;
      }
    };

    let lastFailure = '';
    const connectNats = async () => {
      if (fatal) throw fatal.error;
      while (!closing) {
        try {
          this.connectionStats.reconnectAttempts++;
          setStatus('connecting');
          if (this.debug) {
            this.log(
              `[NATS] Connecting to ${servers.map(stripUserInfo).join(', ')} (auth: ${this.authMethod}, TLS: ${this.enableTLS})`
            );
          }
          this.connection = await dialNats();
          scheduleDeferredClose();

          // Native reconnect keeps this connection object alive across drops.
          void (async () => {
            try {
              await watchConnectionStatus(this.connection);
            } catch {
              // The status iterator ended with the connection.
            }
          })();

          lastFailure = '';
          this.connectionStats.reconnectAttempts = 0; // Reset counter on successful connection
          setStatus('connected');
          return this.connection;
        } catch (err) {
          setStatus('disconnected');
          if (closing) throw err;
          // Say why, once per distinct reason: the loop retries every second.
          if (err.message !== lastFailure) {
            lastFailure = err.message;
            this.warn(`[NATS] Connection failed: ${err.message}`);
          }
          await waitForRetry();
        }
      }
      throw closeError();
    };

    // Set initial status
    this.emitStatusChange();
    if (fatal) this.status({ fill: 'red', shape: 'ring', text: fatal.text });

    const closeConnection = async connection => {
      // allSettled swallows a failing drain/close; the timeout bounds a hung one.
      const bounded = async (promise, timeout = 1000) => {
        const ac = new AbortController();
        try {
          await Promise.race([
            Promise.allSettled([promise]),
            Promise.allSettled([
              sleep(timeout, undefined, { signal: ac.signal }),
            ]),
          ]);
        } finally {
          ac.abort();
        }
      };
      if (!connection || connection.isClosed()) return;
      await bounded(connection.drain());
      if (!connection.isClosed()) await bounded(connection.close());
    };

    // Close the connection 250 ms after the last user leaves. A partial
    // redeploy of a modified node unregisters the old node before the new one
    // registers; the delay keeps that from closing and reopening the connection.
    // The close promise is kept so a new user waits for it before dialing.
    let deferredCloseTimer = null;
    let deferredClosePromise = null;
    const scheduleDeferredClose = () => {
      if (
        closing ||
        this.connectionUsers.size !== 0 ||
        !this.connection ||
        deferredCloseTimer ||
        deferredClosePromise
      )
        return;

      deferredCloseTimer = setTimeout(() => {
        deferredCloseTimer = null;
        if (this.connectionUsers.size !== 0 || !this.connection || closing)
          return;

        // Detach before awaiting close so a new user cannot acquire a
        // connection that is already draining.
        const connection = this.connection;
        this.connection = null;
        const closePromise = (async () => {
          try {
            await closeConnection(connection);
            if (this.connectionUsers.size === 0 && !this.connection)
              setStatus('disconnected');
          } catch (err) {
            this.error(
              `[NATS] Failed to close unused connection: ${err.message}`
            );
          } finally {
            if (deferredClosePromise === closePromise) {
              deferredClosePromise = null;
              scheduleDeferredClose();
            }
          }
        })();
        deferredClosePromise = closePromise;
      }, 250);
    };

    // Single-flight connect. Every consumer node calls getConnection() at startup,
    // and the config node kicks off its own initial attempt, so without this a
    // not-yet-connected config node fans out into one connect() per caller. Only
    // the last would be assigned to this.connection; the rest leaked forever as
    // orphaned sockets. The initial attempt below MUST go through here too.
    let pendingConnect = null;
    const connectOnce = async () => {
      if (this.connection) return this.connection;
      if (!pendingConnect) {
        pendingConnect = (async () => {
          try {
            if (deferredClosePromise) await deferredClosePromise;
            if (this.connection) return this.connection;
            if (closing) throw closeError();
            return await connectNats();
          } finally {
            pendingConnect = null;
          }
        })();
      }
      return pendingConnect;
    };

    this.getConnection = async () => {
      if (this.connection) return this.connection;
      await connectOnce();
      if (!this.connection) throw closeError();
      return this.connection;
    };

    // Start the initial acquisition. It retries until the broker is reachable or this node
    // closes; native reconnect then owns recovery for the lifetime of the connection.
    void (async () => {
      try {
        await connectOnce();
      } catch {
        // Failure is already reflected via emitStatusChange().
      }
    })();

    this.registerConnectionUser = nodeId => {
      this.connectionUsers.add(nodeId);
    };

    this.unregisterConnectionUser = nodeId => {
      this.connectionUsers.delete(nodeId);
      scheduleDeferredClose();
    };

    this.addStatusListener = listener => {
      this.listeners.add(listener);
      listener(statusInfo()); // current status to the new listener
    };

    this.removeStatusListener = listener => {
      this.listeners.delete(listener);
    };

    // Kept for the nodes that still call it; they can read connectionStats directly.
    this.getConnectionStats = () => this.connectionStats;

    // TraceOptions per @nats-io/nats-core: {traceDestination?, traceOnly?}.
    // traceOnly suppresses delivery entirely (trace-only dry run) - never set
    // it here, this switch means "also trace", not "don't actually publish".
    this.getTraceOptions = () => {
      if (!this.enableTracing || !this.traceDestination) return undefined;
      return { traceDestination: this.traceDestination };
    };

    // Pass-throughs to the real NatsConnection. Since nats.js 3.5.0,
    // setServers() moves the connection itself when the current server is
    // not in the new list.
    this.getServers = () => {
      if (!this.connection) return [];
      return this.connection.getServers();
    };

    this.setServers = servers => {
      if (!this.connection)
        throw new Error('Cannot set servers: not connected');
      this.connection.setServers(servers);
    };

    this.on('close', async done => {
      closing = true;
      if (cancelDial) cancelDial();
      if (retryAbort) retryAbort.abort();

      // Let the single-flight acquisition observe closing before completing
      // node shutdown. A late dial is separately closed by its handler above.
      if (pendingConnect) await Promise.allSettled([pendingConnect]);

      if (deferredCloseTimer) {
        clearTimeout(deferredCloseTimer);
        deferredCloseTimer = null;
      }
      if (deferredClosePromise) await deferredClosePromise;

      // Close NATS connection gracefully - drain flushes pending work before closing;
      // fall back to a hard close if drain itself fails.
      await closeConnection(this.connection);
      this.connection = null;
      this.connectionStatus = 'disconnected';

      // Clear status
      this.status({});
      done();
    });
  }
  RED.nodes.registerType('nats-suite-server', NatsServerNode, {
    credentials: {
      user: { type: 'text' },
      pass: { type: 'password' },
      token: { type: 'password' },
      jwt: { type: 'password' },
      nkeySeed: { type: 'password' },
    },
  });
};
