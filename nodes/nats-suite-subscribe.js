'use strict';

const { resolveServer } = require('../lib/connect');
const { fromNats } = require('../lib/headers');
const { attachStatus } = require('../lib/status');
const { fromMsg } = require('../lib/payload');

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  // eslint-disable-next-line max-lines-per-function -- node constructor (exempt from the length limit)
  function NatsSubscribeNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    let closing = false;

    node.status({ fill: 'red', shape: 'ring', text: 'disconnected' });

    this.config = resolveServer(RED, node, config);
    if (!this.config) return;

    let subscription = null;
    let subscriptionIterator = null; // For Async Iterator cleanup
    const baseSubject = config.datapointid || ''; // Base subject from config (fallback)
    let currentSubject = baseSubject; // Current active subscription subject
    let queueGroup = config.queueGroup || null; // Queue group for load balancing
    const parseMode = config.dataformat || 'auto';
    const subscriptionMode = config.subscriptionMode || 'static';
    const isDebug = !!this.config.debug; // the server config's "Debug logging"

    const processMessage = msg => {
      if (closing) return;
      try {
        let payload;
        try {
          payload = fromMsg(msg, parseMode);
        } catch (parseError) {
          // Only forced 'json' mode can throw here (see lib/payload.js).
          node.error(
            {
              message: 'JSON parsing failed',
              code: 'JSON_PARSE_ERROR',
              originalError: parseError.message,
            },
            { topic: msg.subject, rawData: msg.string() }
          );
          return;
        }
        const out = { topic: msg.subject, payload };
        if (msg.reply) out._reply = msg.reply;
        if (msg.headers) out.headers = fromNats(msg.headers);
        node.send(out);
      } catch (err) {
        node.error(
          {
            message: err.message || 'Unknown error',
            code: err.code || 'UNKNOWN',
            name: err.name || 'Error',
          },
          {
            topic: currentSubject,
            rawData: msg?.data ? String(msg.data) : 'N/A',
            errorContext: 'processMessage',
          }
        );
      }
    };

    // Reads the subscription until it ends. Verified against the real server:
    // the for-await loop never throws on unsubscribe() or connection close -
    // it just returns. The only way to learn *why* it ended is
    // `subscription.closed`, which resolves (never rejects) to `undefined` on
    // a normal close or an Error on a server-side closure (e.g. a permissions
    // violation).
    const consume = async (sub, topic) => {
      for await (const msg of sub) processMessage(msg);
      if (closing) return;
      const closeErr = await sub.closed;
      if (closeErr && !closing) {
        node.error(
          {
            message: closeErr.message,
            code: closeErr.code,
            name: closeErr.name,
          },
          { topic }
        );
      }
    };

    // Subscribe to newSubject/newQueue (null = keep the current one). Does
    // nothing when neither changes and a subscription is active.
    const resubscribe = async (newSubject = null, newQueue = null) => {
      const natsnc = await this.config.getConnection();
      if (closing) return;

      const subject = newSubject || currentSubject || baseSubject;
      if (!subject || subject.trim() === '') {
        node.status({ fill: 'red', shape: 'ring', text: 'disconnected' });
        throw new Error(
          'No subject specified. Please configure a NATS subject or provide msg.topic/msg.subject.'
        );
      }
      const queue = newQueue !== null ? newQueue : queueGroup;
      if (subscription && subject === currentSubject && queue === queueGroup) {
        return;
      }

      if (subscription) {
        subscription.unsubscribe();
        await subscriptionIterator;
        if (closing) return;
      }
      currentSubject = subject;
      queueGroup = queue;
      subscription = queue
        ? natsnc.subscribe(subject, { queue })
        : natsnc.subscribe(subject);
      if (isDebug) {
        node.log(
          `[NATS-SUITE SUBSCRIBE] Subscribed to "${subject}"${queue ? ` queue "${queue}"` : ''}`
        );
      }
      subscriptionIterator = consume(subscription, subject);
    };

    // The subscription survives native reconnect (the client restores it), so
    // the status listener only paints.
    const detachStatus = attachStatus(node, this.config);

    this.config.registerConnectionUser(node.id);

    // Establish the subscription once at node start; getConnection() resolves
    // once connected.
    if (baseSubject) {
      (async () => {
        try {
          await resubscribe();
        } catch (err) {
          if (!closing) node.error(err, { topic: currentSubject });
        }
      })();
    }

    // Input handler for dynamic subscription changes (static mode ignores input)
    node.on('input', async (msg, send, done) => {
      if (subscriptionMode !== 'dynamic') {
        done();
        return;
      }
      if (isDebug) {
        node.log('[NATS-SUITE SUBSCRIBE] Input received in dynamic mode');
      }
      const subject = msg.topic || msg.subject || null;
      const queue = msg.queueGroup || msg.queue || null;
      try {
        if (subject || queue) {
          await resubscribe(subject, queue);
        } else if (currentSubject !== baseSubject) {
          // Nothing given: reset to the base subject
          await resubscribe(baseSubject, null);
        }
        done();
      } catch (err) {
        if (closing) {
          done();
          return;
        }
        node.status({ fill: 'red', shape: 'ring', text: 'disconnected' });
        // done(err), not node.error(): that would double-fire Catch nodes.
        done(err);
      }
    });

    node.on('close', async function (done) {
      let closeError;
      try {
        closing = true;
        detachStatus();
        if (subscription) {
          subscription.unsubscribe();
          await subscriptionIterator;
        }
      } catch (err) {
        closeError = err;
      } finally {
        this.config.unregisterConnectionUser(node.id);
        done(closeError);
      }
    });
  }

  RED.nodes.registerType('nats-suite-subscribe', NatsSubscribeNode);
};
