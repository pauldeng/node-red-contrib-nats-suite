'use strict';

const {
  JetStreamApiCodes,
  JetStreamApiError,
  jetstream,
  jetstreamManager,
} = require('@nats-io/jetstream');
const { resolveServer } = require('../lib/connect');
const { command, checkTarget } = require('../lib/operation');
const { fromNats } = require('../lib/headers');
const { capInt } = require('../lib/limits');
const { attachStatus, flash } = require('../lib/status');
const { fromMsg } = require('../lib/payload');
const { parseDuration } = require('../lib/duration');

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  // eslint-disable-next-line max-lines-per-function -- node constructor (exempt from the length limit)
  function NatsStreamConsumerNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    this.serverConfig = resolveServer(RED, node, config);
    if (!this.serverConfig) return;

    // Validate stream/consumer configuration
    if (!config.streamName) {
      node.error('Stream name is required');
      node.status({ fill: 'red', shape: 'ring', text: 'error: no stream' });
      return;
    }

    if (!config.consumerName) {
      node.error('Consumer name is required');
      node.status({ fill: 'red', shape: 'ring', text: 'error: no consumer' });
      return;
    }

    // The Pinned client policy is removed (a pull per message loses the pin).
    if (config.priorityPolicy === 'pinned_client') {
      const text = 'error: pinned not supported';
      node.error(text);
      node.status({ fill: 'red', shape: 'ring', text });
      node.on('input', (msg, send, done) =>
        done(Object.assign(new Error(text), { code: 'UNSUPPORTED_PRIORITY' }))
      );
      return;
    }

    let jsClient = null;
    let jsm = null;
    let consumer = null;
    let isConsuming = false;
    let isPaused = false;
    let fetchTask = null;
    let activeMessages = null;
    let closing = false;

    // True while the durable consumer is rejected (ack policy mismatch): the
    // red status stays until a retry passes the check.
    let rejected = false;

    const coded = (code, message) =>
      Object.assign(new Error(message), { code });

    const redStatus = text => node.status({ fill: 'red', shape: 'ring', text });

    const setGreenStatus = (text, shape = 'dot') => {
      if (rejected || node.serverConfig.connectionStatus !== 'connected') {
        return false;
      }
      node.status({ fill: 'green', shape, text });
      return true;
    };

    const isDebug = !!node.serverConfig.debug;
    const parseMode = config.dataformat || 'auto';
    const ackPolicy = config.ackPolicy || 'explicit';
    const debug = text => {
      if (isDebug) node.log(`[STREAM CONSUMER] ${text}`);
    };

    // priority_timeout is nanoseconds, like ack_wait elsewhere in this codebase.
    const buildPriorityFields = ({ groups, policy, timeout }) => {
      const fields = {};
      const list = String(groups || '')
        .split(',')
        .map(g => g.trim())
        .filter(Boolean);
      if (list.length) fields.priority_groups = list;
      if (policy && policy !== 'none') fields.priority_policy = policy;
      const nanos = timeout && parseDuration(timeout);
      if (nanos) fields.priority_timeout = nanos;
      return fields;
    };

    // One consumer config for the init path and the create operation. `src`
    // holds the editor field names; `d` the defaults of the caller.
    // idle_heartbeat and flow_control need a push consumer, this node is
    // pull-only, so neither is ever set.
    const buildConsumerConfig = (name, src, d) => {
      const ackWait = src.ackWait || d.ackWait;
      const built = {
        durable_name: name,
        ack_policy: src.ackPolicy || 'explicit',
        ack_wait: ackWait ? parseDuration(ackWait) : undefined,
        max_deliver: parseInt(src.maxDeliver, 10) || d.maxDeliver,
        max_ack_pending: parseInt(src.maxAckPending, 10) || d.maxAckPending,
        deliver_policy: src.deliverPolicy || d.deliverPolicy,
        filter_subject: src.filterSubject || undefined,
        ...buildPriorityFields({
          groups: src.priorityGroups,
          policy: src.priorityPolicy,
          timeout: src.priorityTimeout,
        }),
      };
      return Object.fromEntries(
        Object.entries(built).filter(([, v]) => v !== undefined)
      );
    };

    // The JetStream client and manager are stable across native reconnects.
    const ensureJetStream = async () => {
      if (jsClient && jsm) return;
      const nc = await node.serverConfig.getConnection();
      jsClient = jetstream(nc);
      jsm = await jetstreamManager(nc);
    };

    const isApiError = (err, code) =>
      err instanceof JetStreamApiError && err.code === code;

    const getConsumer = () =>
      jsClient.consumers.get(config.streamName, config.consumerName);

    const createConsumer = async () => {
      const consumerConfig = buildConsumerConfig(config.consumerName, config, {
        ackWait: '30s',
        maxDeliver: 5,
        maxAckPending: 1000,
        deliverPolicy: 'new',
      });
      if (config.deliverPolicy === 'by_start_sequence') {
        consumerConfig.opt_start_seq = parseInt(config.startSequence, 10) || 1;
      } else if (config.deliverPolicy === 'by_start_time') {
        consumerConfig.opt_start_time =
          config.startTime || new Date().toISOString();
      }
      debug(`Creating consumer: ${config.consumerName}`);
      // pedantic is the 3rd argument (ConsumerCreateOptions), not a config field.
      await jsm.consumers.add(config.streamName, consumerConfig, {
        pedantic: !!config.pedantic,
      });
      return getConsumer();
    };

    const openConsumer = async () => {
      try {
        return await getConsumer();
      } catch (err) {
        if (!isApiError(err, JetStreamApiCodes.ConsumerNotFound)) throw err;
        if (config.createOnInit === false) {
          throw new Error(
            `Consumer not found: ${config.consumerName}. Enable "Create Consumer on initialization" or create the consumer manually.`,
            { cause: err }
          );
        }
        return createConsumer();
      }
    };

    const ensureConsumer = async () => {
      try {
        await ensureJetStream();
        try {
          await jsm.streams.info(config.streamName);
        } catch (err) {
          if (!isApiError(err, JetStreamApiCodes.StreamNotFound)) throw err;
          throw new Error(`Stream not found: ${config.streamName}`, {
            cause: err,
          });
        }
        consumer = await openConsumer();

        // The actual policy of the durable consumer decides, not the
        // configured one (a manual ack on an AckAll consumer acks earlier
        // unfinished messages too).
        const actual = (await consumer.info(true)).config.ack_policy;
        rejected = actual !== ackPolicy;
        if (rejected) {
          consumer = null;
          throw coded(
            'ACK_POLICY_MISMATCH',
            `Consumer ${config.consumerName} has ack policy "${actual}", the node is configured for "${ackPolicy}"`
          );
        }
        setGreenStatus('connected');
        return true;
      } catch (err) {
        redStatus(
          err.code === 'ACK_POLICY_MISMATCH'
            ? 'error: ack mismatch'
            : 'error: consumer'
        );
        throw err;
      }
    };

    // 503 on a direct-get subject (stream without allow_direct) and a stalled
    // batch get a stable code.
    const directError = err => {
      if (err.isNoResponders?.() || err.name === 'NoResponders') {
        err.code = 'NO_RESPONDERS';
      } else if (err.name === 'TimeoutError') {
        err.code = 'TIMEOUT';
      }
      return err;
    };

    const parsePayload = jetMsg => {
      try {
        return fromMsg(jetMsg, parseMode);
      } catch (parseError) {
        // Only forced 'json' mode can throw here (see lib/payload.js).
        const err = new Error('JSON parsing failed', { cause: parseError });
        err.code = 'JSON_PARSE_ERROR';
        err.rawData = jetMsg.data;
        throw err;
      }
    };

    // A call after the node closed, or a second ack/nak/term, throws with
    // a stable code: the calling function node's catch reaches a Catch node.
    const attachAcks = (outMsg, jetMsg) => {
      let settled = false;
      const call =
        (name, terminal) =>
        (...args) => {
          if (closing) {
            throw coded('CONSUMER_CLOSED', `${name}() after the node closed`);
          }
          if (terminal) {
            if (settled) {
              throw coded(
                'ALREADY_SETTLED',
                `${name}() on a message that was already settled`
              );
            }
            settled = true;
          }
          jetMsg[name === 'inProgress' ? 'working' : name](...args);
        };
      outMsg.ack = call('ack', true);
      outMsg.nak = call('nak', true);
      outMsg.term = call('term', true);
      outMsg.inProgress = call('inProgress', false);
    };

    const processMessage = (send, jetMsg) => {
      try {
        const pending = jetMsg.info.pending || 0;
        const outMsg = {
          payload: parsePayload(jetMsg),
          stream: jetMsg.info.stream,
          consumer: jetMsg.info.consumer,
          subject: jetMsg.subject,
          sequence: jetMsg.seq,
          timestamp: Date.now(),
          redelivered: jetMsg.info.redelivered || false,
          // deliveryCount 1 is the first delivery
          redelivery_count: Math.max(0, jetMsg.info.deliveryCount - 1),
          pending,
        };
        if (jetMsg.headers) outMsg.headers = fromNats(jetMsg.headers);

        if (ackPolicy === 'explicit') attachAcks(outMsg, jetMsg);
        else if (ackPolicy === 'all') jetMsg.ack();
        // 'none' policy doesn't require acknowledgment
        send(outMsg);

        // Show the pending count; back to "running" 2 s after the last message
        // (never over the mismatch status).
        flash(
          node,
          { fill: 'blue', shape: 'dot', text: `${pending} pending` },
          2000,
          () => {
            if (!closing && !isConsuming && !isPaused)
              setGreenStatus('running');
          }
        );
      } catch (err) {
        redStatus('error: message');
        throw err;
      }
    };

    // Config fields are defaults, seeded BEFORE msg.options so an explicit
    // msg.options value still overrides them (msg wins over config).
    const pullOptions = msg => {
      const maxWait =
        (msg.options?.expires != null
          ? capInt(msg.options.expires, 60000)
          : parseInt(config.maxWait, 10)) || 1000;
      const override = msg.options?.max_messages ?? msg.batchSize;
      const batch =
        (override != null
          ? capInt(override, 10000)
          : parseInt(config.batchSize, 10)) || 1;
      const defaults = {};
      if (config.pullGroup) {
        defaults.group = config.pullGroup;
        if (config.pullMinPending) {
          defaults.min_pending = parseInt(config.pullMinPending, 10);
        }
        if (config.pullMinAckPending) {
          defaults.min_ack_pending = parseInt(config.pullMinAckPending, 10);
        }
        if (config.pullPriority !== undefined && config.pullPriority !== '') {
          defaults.priority = parseInt(config.pullPriority, 10);
        }
      }
      return {
        batch,
        maxWait,
        fetch: {
          ...defaults,
          ...msg.options,
          max_messages: batch,
          expires: maxWait,
        },
      };
    };

    // One bad message (e.g. a JSON parse failure) must not abort the rest of an
    // already-fetched batch; warn and move on.
    const drain = async (messages, send) => {
      let count = 0;
      for await (const jetMsg of messages) {
        if (isPaused || closing) break;
        try {
          processMessage(send, jetMsg);
        } catch (err) {
          node.warn(
            `[STREAM CONSUMER] Failed to process message seq ${jetMsg.seq}: ${err.message}`
          );
        }
        count++;
      }
      return count;
    };

    const consumeMessages = async (msg, send) => {
      if (!consumer || isPaused || closing) return;
      if (isConsuming) throw new Error('consume already in progress');

      try {
        isConsuming = true;
        const pull = pullOptions(msg);
        node.status({ fill: 'blue', shape: 'ring', text: 'waiting' });
        debug(`Fetching ${pull.batch} messages (max wait: ${pull.maxWait}ms)`);

        fetchTask = consumer.fetch(pull.fetch);
        const messages = await fetchTask;
        fetchTask = null;
        activeMessages = messages;
        if (closing) messages.stop();
        const count = await drain(messages, send);
        // No messages after the timeout: back to idle (green).
        if (count === 0 && !isPaused) setGreenStatus('running');
      } catch (err) {
        if (!closing && !err.message?.includes('timeout')) {
          redStatus('error: consume');
          throw err;
        }
      } finally {
        fetchTask = null;
        activeMessages?.stop();
        activeMessages = null;
        isConsuming = false;
      }
    };

    // Register with connection pool
    this.serverConfig.registerConnectionUser(node.id);

    (async () => {
      try {
        await ensureConsumer();
      } catch (err) {
        node.error(`Failed to ensure consumer: ${err.message}`);
      }
    })();

    // Status painting only; the consumer handle stays valid across native
    // reconnects. While the durable consumer is rejected, every connection
    // event keeps the red mismatch status instead of painting over it.
    const paint = fallback => () =>
      rejected ? redStatus('error: ack mismatch') : fallback();
    const detachStatus = attachStatus(node, this.serverConfig, {
      connected: paint(() => setGreenStatus('connected')),
      disconnected: paint(() => redStatus('disconnected')),
      connecting: paint(() =>
        node.status({ fill: 'yellow', shape: 'ring', text: 'connecting' })
      ),
    });

    // Operations. A handler fills msg and returns nothing, or returns the error
    // to report via done(err) (node.error() is the caller's job, so one failure
    // doesn't fire Catch nodes twice). A thrown error also goes out on msg.error.
    const getMessage = async (msg, { streamName }) => {
      const hasSeq = msg.seq != null;
      if (hasSeq === (msg.lastBySubject != null)) {
        return new Error(
          'get-message requires exactly one of msg.seq (number) or msg.lastBySubject (string)'
        );
      }
      const query = hasSeq
        ? { seq: parseInt(msg.seq, 10) }
        : { last_by_subj: msg.lastBySubject };
      // jsm.direct.getMessage() is faster but the server rejects it unless the
      // stream has allow_direct: true; jsm.streams.getMessage() always works.
      const direct = !!(msg.useDirectGet ?? config.useDirectGet);
      let stored;
      try {
        stored = direct
          ? await jsm.direct.getMessage(streamName, query)
          : await jsm.streams.getMessage(streamName, query);
      } catch (err) {
        throw directError(err);
      }
      if (!stored) return new Error('No message found for the given query');

      // The content goes at the top level of msg, like a live consume.
      Object.assign(msg, {
        operation: 'GET-MESSAGE',
        payload: fromMsg(stored, parseMode),
        stream: streamName,
        subject: stored.subject,
        sequence: stored.seq,
        timestamp: stored.timestamp,
      });
      if (stored.header) msg.headers = fromNats(stored.header);
      setGreenStatus(streamName);
    };

    // Options of the direct batch read, or the error to report.
    const batchOptions = (operation, msg) => {
      // The count and the per-reply timeout are always set.
      const max = capInt(msg.batchSize ?? config.batchSize, 10000);
      if (!(max >= 1)) {
        return coded(
          'MAX_COUNT_REQUIRED',
          'A max count of 1 or more is required'
        );
      }
      const timeout =
        capInt(msg.options?.expires ?? config.maxWait, 60000) || 1000;
      const opts = { batch: max, timeout };
      if (operation === 'get-batch') {
        const hasSeq = msg.seq != null;
        if (hasSeq === (msg.startTime != null)) {
          return coded(
            'BAD_SELECTOR',
            'get-batch requires exactly one of msg.seq (number) or msg.startTime (ISO date string)'
          );
        }
        if (hasSeq) opts.seq = parseInt(msg.seq, 10);
        else opts.start_time = msg.startTime;
        if (msg.filterSubject) opts.next_by_subj = msg.filterSubject;
        return opts;
      }
      const subjects = [].concat(msg.subjects ?? []);
      if (!subjects.length) {
        return coded(
          'BAD_SELECTOR',
          'last-for requires msg.subjects (string or array of subjects)'
        );
      }
      opts.multi_last = subjects;
      if (msg.upToSeq != null) opts.up_to_seq = parseInt(msg.upToSeq, 10);
      if (msg.upToTime != null) opts.up_to_time = msg.upToTime;
      return opts;
    };

    // Both read through the direct get API: the stream needs allow_direct.
    const getBatch = async (msg, { streamName, operation }) => {
      const opts = batchOptions(operation, msg);
      if (opts instanceof Error) return opts;
      const rows = [];
      try {
        const iter =
          operation === 'get-batch'
            ? await jsm.direct.getBatch(streamName, opts)
            : await jsm.direct.getLastMessagesFor(streamName, opts);
        for await (const m of iter) {
          rows.push({
            payload: fromMsg(m, parseMode),
            subject: m.subject,
            sequence: m.seq,
            timestamp: m.timestamp,
            headers: m.header ? fromNats(m.header) : undefined,
          });
        }
      } catch (err) {
        throw directError(err);
      }
      Object.assign(msg, {
        operation: operation.toUpperCase(),
        stream: streamName,
        payload: rows,
        count: rows.length,
      });
      setGreenStatus(`${rows.length} messages`);
    };

    const purge = async (msg, { streamName }) => {
      const mismatch = checkTarget(msg, { stream: config.streamName });
      if (mismatch) return mismatch;
      // Only JetStreamManager.streams has purge (not jsClient.streams.get()).
      await jsm.streams.purge(streamName, msg.options);
      msg.payload = { operation: 'purge', stream: streamName, success: true };
      setGreenStatus(`purged: ${streamName}`);
    };

    const CREATE_FIELDS = [
      'deliverPolicy',
      'ackPolicy',
      'maxDeliver',
      'filterSubject',
      'ackWait',
      'maxAckPending',
      'priorityGroups',
      'priorityPolicy',
      'priorityTimeout',
    ];

    const createConsumerOp = async (msg, { streamName, consumerName }) => {
      // msg.config is a raw passthrough; otherwise msg fields win over config.
      const src = Object.fromEntries(
        CREATE_FIELDS.map(k => [k, msg[k] || config[k]])
      );
      const consumerConfig =
        msg.config ||
        buildConsumerConfig(consumerName, src, {
          maxDeliver: -1,
          deliverPolicy: 'all',
        });
      // pedantic is a separate opts arg; msg.options (raw passthrough) wins.
      const pedantic = msg.options?.pedantic ?? msg.pedantic ?? config.pedantic;
      const created = await jsm.consumers.add(streamName, consumerConfig, {
        ...msg.options,
        pedantic: !!pedantic,
      });
      msg.payload = {
        operation: 'create',
        consumer: created.name,
        success: true,
      };
      setGreenStatus(`created: ${created.name}`);
    };

    const consumerInfo = async (msg, { streamName, consumerName }) => {
      const info = await jsm.consumers.info(streamName, consumerName);
      msg.payload = {
        operation: 'info',
        stream: streamName,
        consumer: consumerName,
        config: info.config,
        delivered: info.delivered,
        ack_pending: info.num_ack_pending,
      };
      setGreenStatus(consumerName);
    };

    const deleteConsumer = async (msg, { streamName, consumerName }) => {
      const mismatch = checkTarget(msg, {
        stream: config.streamName,
        consumer: config.consumerName,
      });
      if (mismatch) return mismatch;
      await jsm.consumers.delete(streamName, consumerName);
      msg.payload = {
        operation: 'delete',
        consumer: consumerName,
        success: true,
      };
      setGreenStatus(`deleted: ${consumerName}`);
    };

    const listConsumers = async (msg, { streamName }) => {
      const consumers = [];
      for await (const c of jsm.consumers.list(streamName)) {
        consumers.push({ name: c.name, stream: streamName, config: c.config });
      }
      Object.assign(msg, {
        payload: consumers,
        operation: 'LIST',
        count: consumers.length,
      });
      setGreenStatus(`${consumers.length} consumers`);
    };

    const pauseConsumer = async (msg, { streamName, consumerName }) => {
      const result = await jsm.consumers.pause(
        streamName,
        consumerName,
        new Date(msg.until || '9999-12-31T23:59:59.999Z')
      );
      isPaused = result.paused;
      msg.payload = {
        operation: 'pause',
        consumer: consumerName,
        success: true,
        ...result,
      };
      node.status({ fill: 'yellow', shape: 'ring', text: 'paused' });
    };

    const resumeConsumer = async (msg, { streamName, consumerName }) => {
      const result = await jsm.consumers.resume(streamName, consumerName);
      isPaused = result.paused;
      msg.payload = {
        operation: 'resume',
        consumer: consumerName,
        success: true,
        ...result,
      };
      setGreenStatus(`${consumerName} (resumed)`);
    };

    const resetConsumer = async (msg, { streamName, consumerName }) => {
      const seq = msg.seq == null ? undefined : parseInt(msg.seq, 10);
      if (Number.isNaN(seq)) {
        return coded('INVALID_SEQ', 'msg.seq must be a stream sequence');
      }
      const result = await jsm.consumers.reset(streamName, consumerName, seq);
      msg.payload = {
        operation: 'reset',
        consumer: consumerName,
        success: true,
        reset_seq: result.reset_seq,
      };
      setGreenStatus(`${consumerName} (reset)`);
    };

    const monitorConsumer = async (msg, { streamName, consumerName }) => {
      const info = await jsm.consumers.info(streamName, consumerName);
      const stats = {
        pending: info.num_pending || 0,
        delivered: info.delivered?.consumer_seq || 0,
        ack_pending: info.num_ack_pending || 0,
        redelivered: info.num_redelivered || 0,
        waiting: info.num_waiting || 0,
        paused: isPaused,
      };
      msg.payload = {
        operation: 'monitor',
        stream: streamName,
        consumer: consumerName,
        stats,
        config: info.config,
        timestamp: Date.now(),
      };
      node.status({
        fill: 'blue',
        shape: 'dot',
        text: `${stats.pending}p/${stats.ack_pending}ap`,
      });
    };

    const OPS = {
      purge,
      'get-message': getMessage,
      'get-batch': getBatch,
      'last-for': getBatch,
      create: createConsumerOp,
      add: createConsumerOp,
      info: consumerInfo,
      delete: deleteConsumer,
      list: listConsumers,
      pause: pauseConsumer,
      resume: resumeConsumer,
      reset: resetConsumer,
      monitor: monitorConsumer,
    };

    // Returns null on success, or the error to report via done(err).
    const runOperation = async (operation, msg, send) => {
      try {
        await ensureJetStream();
        const error = await OPS[operation](msg, {
          operation,
          streamName: msg.stream || config.streamName,
          consumerName: msg.consumer || config.consumerName,
        });
        if (error) return error;
        send(msg);
        return null;
      } catch (err) {
        msg.error = err.message;
        send(msg);
        redStatus('error: operation');
        return err;
      }
    };

    // Input handler - trigger consumption, stream or consumer management
    node.on('input', async (msg, send, done) => {
      try {
        const operation = command(msg) || config.operation || 'consume';
        if (Object.hasOwn(OPS, operation)) {
          done(await runOperation(operation, msg, send));
          return;
        }
        if (operation !== 'consume') {
          done(new Error(`Unknown operation: ${operation}`));
          return;
        }
        if (!consumer) await ensureConsumer();
        await consumeMessages(msg, send);
        done();
      } catch (err) {
        if (!rejected) redStatus('error: operation');
        done(err);
      }
    });

    node.on('close', async function (done) {
      let closeError;
      try {
        closing = true;
        const messages = activeMessages || (fetchTask && (await fetchTask));
        if (messages) {
          messages.stop();
          await messages.closed();
        }
      } catch (err) {
        closeError = err;
      } finally {
        detachStatus();
        this.serverConfig.unregisterConnectionUser(node.id);
        consumer = null;
        jsClient = null;
        jsm = null;
        node.status({});
        done(closeError);
      }
    });
  }

  RED.nodes.registerType('nats-suite-stream-consumer', NatsStreamConsumerNode);
};
