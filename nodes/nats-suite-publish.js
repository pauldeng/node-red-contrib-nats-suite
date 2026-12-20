'use strict';

const { TimeoutError } = require('@nats-io/nats-core');
const { resolveServer } = require('../lib/connect');
const { fromNats, toNats } = require('../lib/headers');
const { capInt } = require('../lib/limits');
const { attachStatus, flash } = require('../lib/status');
const { checkSubject } = require('../lib/subject');

const CONNECTED = { fill: 'green', shape: 'dot', text: 'connected' };

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  // eslint-disable-next-line max-lines-per-function -- node constructor (exempt from the length limit)
  function NatsPublishNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    const mode = config.mode || 'publish';
    const enableTopicOverride = !!config.enableTopicOverride;
    const requestTimeout = config.requestTimeout || 5000;
    const enableAutoReply = mode === 'reply' && !!config.enableAutoReply;

    node.status({ fill: 'red', shape: 'ring', text: 'disconnected' });

    this.config = resolveServer(RED, node, config);
    if (!this.config) return;

    const detachStatus = attachStatus(node, this.config, {});

    this.config.registerConnectionUser(node.id);

    // Resolve the subject to publish/reply on for the current mode
    function resolveSubject(msg) {
      if (mode === 'reply') {
        return msg._reply || msg._unsreply || null;
      }
      if (enableTopicOverride && msg.topic) {
        return msg.topic;
      }
      return config.datapointid || null;
    }

    // Encode msg.payload per the configured data format; undefined = unknown format
    function encodePayload(payload) {
      switch (config.dataformat) {
        case 'string':
          return String(payload);
        case 'buffer':
          if (Buffer.isBuffer(payload)) return payload;
          if (typeof payload === 'string') return Buffer.from(payload);
          return Buffer.from(JSON.stringify(payload));
        case 'json':
          return typeof payload === 'object'
            ? JSON.stringify(payload)
            : String(payload);
        default:
          return undefined;
      }
    }

    // Static config headers, parsed once at deploy.
    let staticHeaders = {};
    if (config.enableHeaders && config.headers?.trim()) {
      try {
        staticHeaders = JSON.parse(config.headers);
      } catch (err) {
        node.warn(
          `[NATS-SUITE PUBLISH] Failed to parse static headers: ${err.message}`
        );
      }
    }

    // Merge static config headers with dynamic msg.headers into a NATS MsgHdrs
    function buildHeaders(msg) {
      if (!config.enableHeaders) return undefined;
      const dynamic =
        msg.headers && typeof msg.headers === 'object' ? msg.headers : {};
      return toNats({ ...staticHeaders, ...dynamic });
    }

    // Show a transient status, then fall back to 'connected'
    const flashStatus = status =>
      flash(
        node,
        status,
        3000,
        () => node.config.connectionStatus === 'connected' && CONNECTED
      );

    const fail = (msg, send, error) => {
      msg.error = error;
      send(msg);
      return error;
    };

    // Shared preamble of both request modes: connected, valid subject, known
    // format. Returns {subject, payload}, or {error} (already sent) to report.
    function prepare(msg, send) {
      if (node.config.connectionStatus !== 'connected') {
        return {
          error: fail(msg, send, {
            message: 'Cannot send request - NATS server is not connected',
            code: 'NOT_CONNECTED',
          }),
        };
      }
      const subject = resolveSubject(msg);
      const invalid = checkSubject(subject);
      if (invalid) {
        return {
          error: fail(msg, send, {
            message: invalid.message,
            code: invalid.code,
          }),
        };
      }
      const payload = encodePayload(msg.payload);
      if (payload === undefined) {
        return {
          error: fail(msg, send, {
            message: `Unknown data format: ${config.dataformat}. Use 'json', 'string', or 'buffer'`,
            code: 'UNKNOWN_FORMAT',
          }),
        };
      }
      return { subject, payload };
    }

    const decode = m => {
      try {
        return m.json();
      } catch {
        return m.string();
      }
    };

    // Request-Reply mode (client side): send a request and wait for the reply.
    // Returns null on success, or the error object to report via done(err).
    async function handleRequest(msg, send) {
      const { subject, payload, error } = prepare(msg, send);
      if (error) return error;
      const natsnc = await node.config.getConnection();
      const startTime = Date.now();
      node.status({ fill: 'blue', shape: 'ring', text: 'requesting' });

      try {
        const response = await natsnc.request(subject, payload, {
          timeout: requestTimeout,
          ...node.config.getTraceOptions(),
        });
        const requestTime = Date.now() - startTime;
        msg.payload = decode(response);
        msg.requestTime = requestTime;
        msg.subject = response.subject;
        delete msg.error;
        flashStatus({
          fill: 'green',
          shape: 'dot',
          text: `reply: ${requestTime}ms`,
        });
        send(msg);
        return null;
      } catch (requestErr) {
        const isTimeout = requestErr instanceof TimeoutError;
        flashStatus({
          fill: isTimeout ? 'yellow' : 'red',
          shape: 'ring',
          text: isTimeout ? 'error: timeout' : 'error: request failed',
        });
        return fail(
          msg,
          send,
          isTimeout
            ? {
                message: `Request timeout after ${requestTimeout}ms`,
                code: 'TIMEOUT',
              }
            : {
                message: requestErr.message || 'Request failed',
                code: requestErr.isNoResponders?.()
                  ? 'NO_RESPONDERS'
                  : requestErr.code || 'REQUEST_FAILED',
              }
        );
      }
    }

    // Request Many options: a msg override is capped, the node's own setting
    // is not. Returns undefined unless the value is positive.
    const manyInt = (msgVal, cfgVal, cap) => {
      const v =
        msgVal !== undefined ? capInt(msgVal, cap) : parseInt(cfgVal, 10);
      return v > 0 ? v : undefined;
    };

    function requestManyOptions(msg, strategy, maxWait) {
      const opts = { strategy, maxWait, ...node.config.getTraceOptions() };
      // Verified against a real broker: maxMessages is only honored by the
      // 'count' strategy; the others ignore it, so only send it there.
      if (strategy === 'count') {
        opts.maxMessages = manyInt(
          msg.requestManyMaxMessages,
          config.requestManyMaxMessages,
          10000
        );
      }
      // 3.5.0: fail when no first reply arrives in time; stop when quiet for
      // the other strategies (stall has its own field).
      const firstTimeout = parseInt(config.requestManyFirstTimeout, 10);
      if (firstTimeout > 0) opts.timeout = firstTimeout;
      const quiet = parseInt(config.requestManyQuiet, 10);
      if (strategy !== 'stall' && quiet > 0) opts.stall = quiet;
      if (strategy === 'stall') {
        opts.stall = manyInt(
          msg.requestManyStall,
          config.requestManyStall,
          60000
        );
      }
      return opts;
    }

    // Scatter-gather (client side): send one request, collect every reply
    // that arrives within the configured window into a single batch. A
    // window that collects zero replies is a valid result, not a failure.
    async function handleRequestMany(msg, send) {
      const { subject, payload, error } = prepare(msg, send);
      if (error) return error;

      const strategy =
        msg.requestManyStrategy || config.requestManyStrategy || 'timer';
      const maxWait =
        capInt(msg.requestManyMaxWait, 60000) ||
        parseInt(config.requestManyMaxWait, 10) ||
        2000;
      if (!(maxWait > 0)) {
        return fail(msg, send, {
          message: `Invalid Request Many max wait: ${maxWait}`,
          code: 'INVALID_MAX_WAIT',
        });
      }

      const natsnc = await node.config.getConnection();
      const startTime = Date.now();
      node.status({ fill: 'blue', shape: 'ring', text: 'requesting' });

      try {
        const iter = await natsnc.requestMany(
          subject,
          payload,
          requestManyOptions(msg, strategy, maxWait)
        );
        const replies = [];
        for await (const m of iter) {
          replies.push({
            payload: decode(m),
            headers: m.headers ? fromNats(m.headers) : undefined,
            subject: m.subject,
          });
        }
        msg.payload = replies.map(r => r.payload);
        msg.replies = replies;
        msg.replyCount = replies.length;
        delete msg.error;
        flashStatus({
          fill: 'green',
          shape: 'dot',
          text: `${replies.length} replies (${Date.now() - startTime}ms)`,
        });
        send(msg);
        return null;
      } catch (err) {
        flashStatus({
          fill: 'red',
          shape: 'ring',
          text: 'error: request failed',
        });
        return fail(msg, send, {
          message: err.message || 'Request Many failed',
          code:
            err instanceof TimeoutError
              ? 'TIMEOUT'
              : err.code || 'REQUEST_MANY_FAILED',
        });
      }
    }

    node.on('input', async function (msg, send, done) {
      try {
        // Request-Reply mode: full round trip handled separately, then stop
        if (mode === 'request') {
          const err = await handleRequest(msg, send);
          done(err);
          return;
        }

        // Scatter-gather mode: collect every reply within the window, then stop
        if (mode === 'requestMany') {
          const err = await handleRequestMany(msg, send);
          done(err);
          return;
        }

        // Auto-Reply (service side): forward to output; the real publish happens
        // when the processed response loops back through this same input
        if (enableAutoReply && !msg._autoReplyProcessed) {
          msg._autoReplyProcessed = true;
          send(msg);
          done();
          return;
        }

        if (node.config.connectionStatus !== 'connected') {
          done({
            message: 'Cannot publish - NATS server is not connected',
            code: 'NOT_CONNECTED',
            status: node.config.connectionStatus,
            reconnectAttempts: node.config.connectionStats.reconnectAttempts,
          });
          return;
        }

        const subject = resolveSubject(msg);

        const invalid = checkSubject(subject);
        if (invalid) {
          done(invalid);
          return;
        }

        const encoded = encodePayload(msg.payload);
        if (encoded === undefined) {
          done(
            new Error(
              `Unknown data format: ${config.dataformat}. Use 'json', 'string', or 'buffer'`
            )
          );
          return;
        }

        const natsnc = await node.config.getConnection();
        const publishOptions = { ...node.config.getTraceOptions() };
        const hdrs = buildHeaders(msg);
        if (hdrs) publishOptions.headers = hdrs;

        natsnc.publish(subject, encoded, publishOptions);

        send(msg);
        done();
      } catch (err) {
        done(err);
      }
    });

    node.on('close', function (done) {
      detachStatus();
      node.config.unregisterConnectionUser(node.id);
      done();
    });
  }

  RED.nodes.registerType('nats-suite-publish', NatsPublishNode);
};
