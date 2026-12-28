'use strict';

const { headers: natsHeaders, Match } = require('@nats-io/nats-core');
const {
  JetStreamApiCodes,
  JetStreamApiError,
  jetstream,
  jetstreamManager,
} = require('@nats-io/jetstream');
const { resolveServer } = require('../lib/connect');
const { command, checkTarget } = require('../lib/operation');
const { toNats, withTrace } = require('../lib/headers');
const { checkSubject } = require('../lib/subject');
const { attachStatus, flash } = require('../lib/status');
const { toPayload } = require('../lib/payload');
const { parseDuration } = require('../lib/duration');

const CONNECTION_PAINT = {
  connected: { fill: 'green', shape: 'dot', text: 'connected' },
  disconnected: { fill: 'red', shape: 'ring', text: 'disconnected' },
  connecting: { fill: 'yellow', shape: 'ring', text: 'connecting' },
};

// Stream defaults for create; auto-create overrides max_msgs/max_bytes.
const CREATE_DEFAULTS = {
  retention: 'limits',
  max_msgs: -1,
  max_bytes: -1,
  max_age: parseDuration('24h'),
  duplicate_window: parseDuration('2m'),
  num_replicas: 1,
  discard: 'old',
  max_consumers: -1,
  max_msgs_per_subject: -1,
  max_msg_size: -1,
  compression: 'none',
  sealed: false,
  deny_delete: false,
  deny_purge: false,
  allow_rollup_hdrs: false,
  allow_msg_ttl: false,
  allow_msg_schedules: false,
  allow_direct: false,
  allow_atomic: false,
  persist_mode: 'default',
};

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  // eslint-disable-next-line max-lines-per-function -- node constructor (exempt from the length limit)
  function NatsStreamPublisherNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    this.serverConfig = resolveServer(RED, node, config);
    if (!this.serverConfig) return;

    const isDebug = !!this.serverConfig.debug;

    // Validate stream configuration
    if (!config.streamName) {
      node.error('Stream name is required');
      node.status({ fill: 'red', shape: 'ring', text: 'no stream' });
      return;
    }

    let jsClient = null;
    let jsm = null;
    let streamReady = false;
    let ensureStreamPromise = null;
    let closing = false;

    // Shows a transient status for 2 s, then the connection status again.
    const flashStatus = status => {
      if (closing) return;
      flash(
        node,
        status,
        2000,
        () => !closing && CONNECTION_PAINT[node.serverConfig.connectionStatus]
      );
    };

    // Helper: Acquire the JetStream client + manager once and cache them. The
    // connection object is stable across native reconnects, so there is no
    // need to re-derive these on every reconnect.
    const ensureJetStream = async () => {
      if (closing) throw new Error('Node is closing');
      if (jsClient && jsm) return;
      const nc = await node.serverConfig.getConnection();
      if (closing) throw new Error('Node is closing');
      const client = jetstream(nc);
      const manager = await jetstreamManager(nc);
      if (closing) throw new Error('Node is closing');
      jsClient = client;
      jsm = manager;
    };

    // Helper: Convert a plain {key: value} object into a real NATS MsgHdrs
    // instance, or undefined if there's nothing to convert. Shared by the
    // regular publish path and batch-publish so a future header-handling
    // change (e.g. multi-value headers) only needs to land in one place.
    // Nats-Stream-Source is the server's own mark on a sourced message; a
    // publish that carries one is rejected (error 10227, nats-server 2.15), so
    // a message forwarded from a sourced stream must not send it back.
    const buildNatsHeaders = obj => {
      const h = toNats(obj);
      h?.delete('Nats-Stream-Source', Match.IgnoreCase);
      return h?.size() > 0 ? h : undefined;
    };

    // Helper: Build a ScheduleOptions fallback from the node's Schedule
    // config fields. Only used when nothing message-level already set a
    // schedule (see the input handler) - editor fields are a convenience on
    // top of the msg.schedule passthrough, not a replacement for it. Missing
    // scheduleTarget produces no schedule (the editor's own validate()
    // already requires it whenever scheduleType !== 'none'; a hand-edited or
    // imported flow that skipped that check gets a node.warn() at the call
    // site instead of silently publishing unscheduled).
    const buildConfigSchedule = () => {
      if (!config.scheduleTarget) return undefined;
      if (config.scheduleType === 'at') {
        return {
          specification: { at: config.scheduleAt },
          target: config.scheduleTarget,
        };
      }
      if (config.scheduleType === 'cron') {
        return {
          specification: { cron: config.scheduleCron },
          target: config.scheduleTarget,
          ...(config.scheduleTimezone
            ? { timezone: config.scheduleTimezone }
            : {}),
        };
      }
      return undefined;
    };

    // Helper: Parse subject patterns (comma-separated or array)
    const parseSubjects = subjects => {
      if (!subjects) return ['*'];
      if (Array.isArray(subjects)) return subjects;
      if (typeof subjects === 'string') {
        return subjects
          .split(',')
          .map(s => s.trim())
          .filter(s => s.length > 0);
      }
      return ['*'];
    };

    // Helper: the stream options added in nats-server 2.10-2.12, from the
    // editor fields. Only fields that are set are returned, so an update never
    // clears a setting the node does not manage. The JSON fields use the
    // server's own key names (see the help), so nothing is mapped.
    const JSON_FIELDS = [
      ['republish', 'republish', false],
      ['subjectTransform', 'subject_transform', false],
      ['streamMetadata', 'metadata', false],
      ['consumerLimits', 'consumer_limits', false],
      ['mirror', 'mirror', false],
      ['sources', 'sources', true],
    ];
    const advancedConfig = () => {
      const c = {};
      if (config.allowMsgCounter) c.allow_msg_counter = true;
      if (config.subjectDeleteMarkerTtl) {
        c.subject_delete_marker_ttl = parseDuration(
          config.subjectDeleteMarkerTtl
        );
        if (!c.subject_delete_marker_ttl) {
          throw Object.assign(
            new Error(
              `Invalid marker TTL "${config.subjectDeleteMarkerTtl}": use a number and s, m, h or d`
            ),
            { code: 'INVALID_STREAM_OPTION' }
          );
        }
      }
      for (const [prop, key, isArray] of JSON_FIELDS) {
        const text = String(config[prop] ?? '').trim();
        if (!text) continue;
        let value;
        try {
          value = JSON.parse(text);
        } catch {
          value = undefined;
        }
        const ok =
          value !== null &&
          typeof value === 'object' &&
          Array.isArray(value) === isArray;
        if (!ok) {
          throw Object.assign(
            new Error(
              `Invalid ${key}: expected a JSON ${isArray ? 'array' : 'object'}`
            ),
            { code: 'INVALID_STREAM_OPTION' }
          );
        }
        c[key] = value;
      }
      // A mirror takes its subjects from the origin; the server rejects its own.
      if (c.mirror) c.subjects = undefined;
      return c;
    };

    // One table for every stream-config builder (create, update, auto-create):
    // [editor/msg property, server key, kind]. A value comes from msg, then the
    // node config, then the caller's defaults.
    const FIELDS = [
      ['retention', 'retention', 'str'],
      ['maxMessages', 'max_msgs', 'int'],
      ['maxBytes', 'max_bytes', 'int'],
      ['maxAge', 'max_age', 'dur'],
      ['duplicateWindow', 'duplicate_window', 'dur'],
      ['replicas', 'num_replicas', 'int'],
      ['discard', 'discard', 'str'],
      ['maxConsumers', 'max_consumers', 'int'],
      ['maxMsgsPerSubject', 'max_msgs_per_subject', 'int'],
      ['maxMsgSize', 'max_msg_size', 'int'],
      ['compression', 'compression', 'str'],
      ['sealed', 'sealed', 'bool'],
      ['denyDelete', 'deny_delete', 'bool'],
      ['denyPurge', 'deny_purge', 'bool'],
      ['allowRollupHdrs', 'allow_rollup_hdrs', 'bool'],
      ['allowMsgTtl', 'allow_msg_ttl', 'bool'],
      ['allowMsgSchedules', 'allow_msg_schedules', 'bool'],
      ['allowDirect', 'allow_direct', 'bool'],
      ['allowAtomic', 'allow_atomic', 'bool'],
      ['persistMode', 'persist_mode', 'str'],
    ];
    const READ = {
      int: v => {
        const n = parseInt(v, 10);
        return Number.isNaN(n) ? undefined : n;
      },
      str: v => v || undefined,
      dur: v => (v ? parseDuration(v) : undefined),
      bool: v => v ?? undefined,
    };

    // The stream config for `msg` over `defaults` (server-key names).
    const streamConfig = (msg, defaults) => {
      const out = { ...defaults };
      for (const [prop, key, kind] of FIELDS) {
        const read = READ[kind];
        out[key] = read(msg[prop]) ?? read(config[prop]) ?? defaults[key];
      }
      const subjects = msg.subjects || config.subjectPattern;
      if (subjects) out.subjects = parseSubjects(subjects);
      return { ...out, ...advancedConfig() };
    };
    const storageType = () => (config.storage === 'memory' ? 'memory' : 'file');
    const isStreamConfig = p => !!p && typeof p === 'object' && !!p.name;

    // Auto-create at start: node config only, never sealed.
    const initialStreamConfig = () => ({
      ...streamConfig(
        {},
        {
          ...CREATE_DEFAULTS,
          name: config.streamName,
          subjects: ['*'],
          storage: storageType(),
          max_msgs: 10000,
          max_bytes: 10485760, // 10MB
        }
      ),
      sealed: false,
    });

    // persist_mode is fixed at stream creation: the server rejects any update
    // that changes it, so a mismatch can only be reported, never fixed. The
    // other flags are upgraded (they are latches or freely toggleable).
    const UPGRADES = [
      ['allowMsgTtl', 'allow_msg_ttl'],
      ['allowMsgSchedules', 'allow_msg_schedules'],
      ['allowDirect', 'allow_direct'],
      ['allowAtomic', 'allow_atomic'],
    ];
    const upgradeStream = async info => {
      if (
        config.persistMode === 'async' &&
        info.config.persist_mode !== 'async'
      ) {
        node.warn(
          `[STREAM PUB] Stream ${config.streamName} already exists with persist_mode ` +
            `"${info.config.persist_mode || 'default'}" - configured "async" cannot be applied ` +
            'to an existing stream (persist_mode is fixed at creation).'
        );
      }
      if (!UPGRADES.some(([prop, key]) => config[prop] && !info.config[key])) {
        return;
      }
      const upgraded = { ...info.config };
      for (const [prop, key] of UPGRADES) {
        upgraded[key] = info.config[key] || !!config[prop];
      }
      await jsm.streams.update(config.streamName, upgraded);
    };

    const findStream = async () => {
      try {
        return await jsm.streams.info(config.streamName);
      } catch (err) {
        if (
          err instanceof JetStreamApiError &&
          err.code === JetStreamApiCodes.StreamNotFound
        ) {
          return undefined;
        }
        throw err;
      }
    };

    // Get or create stream. Concurrent callers (e.g. the fire-and-forget init
    // call racing an early input message) share one in-flight call.
    const ensureStream = () => {
      if (closing) throw new Error('Node is closing');
      if (!ensureStreamPromise) {
        ensureStreamPromise = (async () => {
          try {
            return await ensureStreamImpl();
          } finally {
            if (!closing) ensureStreamPromise = null;
          }
        })();
      }
      return ensureStreamPromise;
    };

    const ensureStreamImpl = async () => {
      if (closing) throw new Error('Node is closing');
      try {
        await ensureJetStream();
        if (closing) throw new Error('Node is closing');
        const info = await findStream();
        if (closing) return;
        if (info) {
          await upgradeStream(info);
          if (isDebug)
            node.log(`[STREAM PUB] Stream exists: ${config.streamName}`);
        } else {
          if (isDebug) node.log(`[STREAM PUB] Creating ${config.streamName}`);
          await jsm.streams.add(initialStreamConfig());
          if (!closing) {
            flashStatus({
              fill: 'green',
              shape: 'dot',
              text: 'stream created',
            });
          }
        }
        if (closing) return;
        streamReady = true;
        return true;
      } catch (err) {
        if (closing) throw err;
        streamReady = false;
        flashStatus({ fill: 'red', shape: 'ring', text: 'error: stream' });
        throw err;
      }
    };

    // Register with connection pool
    this.serverConfig.registerConnectionUser(node.id);

    // Initialize stream only for publish operation when createOnInit is enabled
    const operation = config.operation || 'publish';
    if (
      (operation === 'publish' || operation === 'increment') &&
      config.createOnInit !== false
    ) {
      const initializeStream = async () => {
        try {
          await ensureStream();
        } catch (err) {
          if (!closing) node.error(`Failed to ensure stream: ${err.message}`);
        }
      };
      initializeStream();
    }

    // Status painting only; the JetStream client and stream handle stay valid
    // across native reconnects.
    const detachStatus = attachStatus(node, this.serverConfig);

    // ---- Stream management operations -------------------------------------
    // Each takes (msg, streamName), sets msg.payload, and returns undefined,
    // or an Error to report without sending msg. A thrown error is reported
    // with msg.error and sent.
    const streamResult = (operation, stream) => ({
      operation,
      success: true,
      stream: stream.config.name,
      config: stream.config,
      state: stream.state,
    });

    const createStream = async (msg, streamName) => {
      const cfg = isStreamConfig(msg.payload)
        ? { ...msg.payload } // native format
        : {
            ...streamConfig(msg, {
              ...CREATE_DEFAULTS,
              name: streamName,
              subjects: [`${streamName}.>`],
              storage: msg.storage || storageType(),
            }),
          };
      const created = await jsm.streams.add(cfg);
      msg.payload = {
        ...streamResult('create', created),
        created: created.created,
      };
      flashStatus({ fill: 'green', shape: 'dot', text: 'stream created' });
    };

    const updateStream = async (msg, streamName) => {
      const target = msg.payload?.name || msg.stream || streamName;
      const current = (await jsm.streams.info(target)).config;
      const next = isStreamConfig(msg.payload)
        ? { ...current, ...msg.payload }
        : streamConfig(msg, current);
      // One-way latches: once on, an update can not switch them off.
      for (const key of ['sealed', 'allow_msg_ttl', 'allow_msg_schedules']) {
        next[key] = current[key] || next[key];
      }
      msg.payload = streamResult(
        'update',
        await jsm.streams.update(target, next)
      );
      flashStatus({ fill: 'green', shape: 'dot', text: 'stream updated' });
    };

    const streamInfo = async (msg, streamName) => {
      const target = msg.payload?.name || msg.stream || streamName;
      const info = await jsm.streams.info(target, msg.options);
      msg.payload = {
        ...streamResult('info', info),
        stream: target,
        created: info.created,
        cluster: info.cluster,
        mirror: info.mirror,
        sources: info.sources,
      };
    };

    const deleteStream = async (msg, streamName) => {
      const mismatch = checkTarget(msg, { stream: config.streamName });
      if (mismatch) return mismatch;
      await jsm.streams.delete(streamName);
      msg.payload = { operation: 'delete', stream: streamName, success: true };
      flashStatus({ fill: 'green', shape: 'dot', text: 'stream deleted' });
    };

    const purgeStream = async (msg, streamName) => {
      const mismatch = checkTarget(msg, { stream: config.streamName });
      if (mismatch) return mismatch;
      await jsm.streams.purge(streamName, msg.options);
      msg.payload = { operation: 'purge', stream: streamName, success: true };
    };

    const listStreams = async msg => {
      const streams = [];
      for await (const stream of jsm.streams.list(msg.subject)) {
        streams.push({
          name: stream.config.name,
          subjects: stream.config.subjects,
          messages: stream.state.messages,
          bytes: stream.state.bytes,
        });
      }
      msg.payload = streams;
      msg.operation = 'LIST';
      msg.count = streams.length;
    };

    // Per-item publish options for a batch.
    const batchItemOptions = item => {
      const opts = {};
      const headers = withTrace(
        buildNatsHeaders(item.headers),
        node.serverConfig.getTraceOptions()?.traceDestination
      );
      if (headers) opts.headers = headers;
      if (item.expect) opts.expect = item.expect;
      return opts;
    };

    // startBatch() and commit() each publish a real message, so a batch has
    // 2..1000 items. Only the first item's `expect` is enforced by the server
    // (confirmed against a real broker); one on a later item would be silently
    // ignored, so it is rejected here.
    const checkBatch = items => {
      if (!Array.isArray(items) || items.length < 2) {
        return new Error(
          'batch-publish requires msg.batch to be an array of at least 2 items - ' +
            'startBatch() and commit() each publish a real message, so a 1-item batch ' +
            'is not representable through this API'
        );
      }
      if (items.length > 1000) {
        return new Error(
          `batch-publish: msg.batch has ${items.length} items, exceeding the server's ` +
            '1000-message-per-batch limit (including the start and commit messages)'
        );
      }
      for (const item of items) {
        const invalid = checkSubject(item?.subject);
        if (invalid) return invalid;
      }
      const late = items.findIndex((item, i) => i > 0 && item.expect);
      if (late > 0) {
        const where = late === items.length - 1 ? 'last' : 'a middle';
        return new Error(
          `batch-publish: ${where} item cannot use "expect" - only the first item's ` +
            'expect is actually enforced by the server; expect on any later item is ' +
            'silently ignored (confirmed against a real broker), so it is rejected ' +
            'here instead of accepted and quietly doing nothing'
        );
      }
    };

    // The whole batch travels in one message (msg.batch): startBatch(first),
    // add(middle...), commit(last). Nothing is durable until commit().
    const batchPublish = async msg => {
      const items = msg.batch;
      const invalid = checkBatch(items);
      if (invalid) return invalid;
      const first = items[0];
      const last = items[items.length - 1];
      const batch = await jsClient.startBatch(
        first.subject,
        toPayload(first.payload),
        batchItemOptions(first)
      );
      for (const item of items.slice(1, -1)) {
        const opts = batchItemOptions(item);
        await batch.add(
          item.subject,
          toPayload(item.payload),
          item.ack ? { ...opts, ack: true } : opts
        );
      }
      // commit() options carry no expect field.
      const { headers } = batchItemOptions(last);
      msg.operation = 'BATCH-PUBLISH';
      msg.payload = await batch.commit(
        last.subject,
        toPayload(last.payload),
        headers ? { headers } : undefined
      );
      if (isDebug) {
        node.log(
          `[STREAM PUB] Batch committed: ${msg.payload.batch} (${msg.payload.count} messages)`
        );
      }
    };

    const OPS = {
      create: createStream,
      update: updateStream,
      info: streamInfo,
      delete: deleteStream,
      purge: purgeStream,
      list: listStreams,
      'batch-publish': batchPublish,
    };

    // Returns null on success, or the error to report via done(err).
    const performStreamOperation = async (msg, send) => {
      try {
        await ensureJetStream();
        const operation = command(msg) || config.operation || 'publish';
        const streamName = msg.stream || config.streamName || '';
        if (!streamName && operation !== 'list') {
          return new Error('Stream name required for operation');
        }
        if (!Object.hasOwn(OPS, operation)) {
          return new Error(`Unknown operation: ${operation}`);
        }
        const invalid = await OPS[operation](msg, streamName);
        if (invalid) return invalid;
        if (!closing) send(msg);
        return null;
      } catch (err) {
        if (closing) return null;
        msg.error = err.message;
        flashStatus({ fill: 'red', shape: 'ring', text: 'error: operation' });
        send(msg);
        return err;
      }
    };

    // ---- Publish -------------------------------------------------------------
    // An increment (nats-server 2.12 counters) sends the amount as the
    // Nats-Incr header and an empty body. Returns the amount or an Error.
    const counterAmount = payload => {
      const amount =
        typeof payload === 'number' && Number.isSafeInteger(payload)
          ? String(payload)
          : payload;
      if (typeof amount !== 'string' || !/^-?\d+$/.test(amount.trim())) {
        return Object.assign(
          new Error(
            'increment: msg.payload must be a decimal integer string such as "5" or "-2"'
          ),
          { code: 'INVALID_INCREMENT' }
        );
      }
      return amount.trim();
    };

    // Expected last-msg-ID / last-sequence; the rest of StreamExpectations is
    // msg.options.expect only.
    const buildExpect = msg => {
      const expect = {};
      const lastMsgID = msg.expectLastMsgID ?? config.expectLastMsgID;
      if (lastMsgID) expect.lastMsgID = lastMsgID;
      const lastSequence = parseInt(
        msg.expectLastSequence ?? config.expectLastSequence,
        10
      );
      if (!Number.isNaN(lastSequence)) expect.lastSequence = lastSequence;
      return Object.keys(expect).length > 0 ? expect : undefined;
    };

    // Config schedule is the fallback; msg.schedule always wins.
    const resolveSchedule = (msg, opts, incr) => {
      if (msg.schedule !== undefined) return msg.schedule;
      if (opts.schedule !== undefined || incr) return opts.schedule;
      if (config.scheduleType !== 'none' && !config.scheduleTarget) {
        node.warn(
          'Schedule Type is set but Delivery Target Subject is empty - publishing immediately without a schedule'
        );
      }
      return buildConfigSchedule();
    };

    // msg.options (native JetStreamPublishOptions) is the base; the
    // convenience fields fill in only what it left unset.
    const buildPublishOptions = (msg, incr) => {
      const opts = { ...msg.options };
      const headers = buildNatsHeaders(msg.headers);
      if (headers) opts.headers = headers;
      if (msg._msgID !== undefined) opts.msgID = msg._msgID;
      if (incr) {
        opts.headers ??= natsHeaders();
        opts.headers.set('Nats-Incr', incr);
      }
      const schedule = resolveSchedule(msg, opts, incr);
      if (schedule !== undefined) opts.schedule = schedule;
      if (opts.expect === undefined) {
        const expect = buildExpect(msg);
        if (expect) opts.expect = expect;
      }
      // JetStream drops unknown option keys, so tracing travels as a header.
      const traced = withTrace(
        opts.headers,
        node.serverConfig.getTraceOptions()?.traceDestination
      );
      if (traced) opts.headers = traced;
      if (msg.cancelSchedule !== undefined) {
        opts.cancelSchedule = msg.cancelSchedule;
      }
      return opts;
    };

    // Returns an Error to report without sending msg; throws on a failed publish.
    const publishMessage = async (msg, operation, send) => {
      if (!streamReady) await ensureStream();
      if (closing) return;
      const subject = msg.subject || config.defaultSubject;
      const invalid = checkSubject(subject);
      if (invalid) return invalid;
      let incr;
      if (operation === 'increment') {
        incr = counterAmount(msg.payload);
        if (incr instanceof Error) return incr;
      }
      const payload = incr ? new Uint8Array(0) : toPayload(msg.payload);
      const pubAck = await jsClient.publish(
        subject,
        payload,
        buildPublishOptions(msg, incr)
      );
      if (closing) return;
      msg.stream = pubAck.stream;
      msg.sequence = pubAck.seq;
      msg.published = true;
      msg.subject = subject;
      msg._duplicate = pubAck.duplicate || false;
      // PubAck.val (counter streams) is a decimal string the 3.5.0 types do not declare.
      if (incr) msg.payload = pubAck.val;
      send(msg);
    };

    node.on('input', async function (msg, send, done) {
      try {
        const operation = command(msg) || config.operation || 'publish';
        if (operation !== 'publish' && operation !== 'increment') {
          done(await performStreamOperation(msg, send));
          return;
        }
        done(await publishMessage(msg, operation, send));
      } catch (err) {
        if (closing) {
          done();
          return;
        }
        msg.published = false;
        msg.error = err.message;
        send(msg);
        done(err);
      }
    });

    node.on('close', async function (done) {
      closing = true;
      detachStatus();
      this.serverConfig.unregisterConnectionUser(node.id);
      jsClient = null;
      jsm = null;
      ensureStreamPromise = null;
      streamReady = false;
      node.status({});
      done();
    });
  }

  RED.nodes.registerType(
    'nats-suite-stream-publisher',
    NatsStreamPublisherNode
  );
};
