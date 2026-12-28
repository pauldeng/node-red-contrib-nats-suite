'use strict';

const { Kvm } = require('@nats-io/kv');
const { resolveServer } = require('../lib/connect');
const { command } = require('../lib/operation');
const { attachStatus, flash } = require('../lib/status');
const { openBucket } = require('../lib/bucket');
const { createWatcher } = require('../lib/watch');
const { once } = require('../lib/once');
const { pick } = require('../lib/source');

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  // eslint-disable-next-line max-lines-per-function -- node constructor (exempt from the length limit)
  function NatsKvGetNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    this.serverConfig = resolveServer(RED, node, config);
    if (!this.serverConfig) return;

    this.bucket = config.bucket || '';

    let watchSetupTask = null;
    const CONNECTED = { fill: 'green', shape: 'dot', text: 'connected' };

    // An existing bucket only: a missing one is BUCKET_NOT_FOUND.
    const getKVBucket = once(async () =>
      openBucket(new Kvm(await node.serverConfig.getConnection()), node.bucket)
    );

    const parseValue = value => {
      if (!config.parseJSON || typeof value !== 'string') return value;
      try {
        return JSON.parse(value);
      } catch {
        return value;
      }
    };

    const iso = created => (created ? new Date(created).toISOString() : null);

    const watchOptions = () => {
      const opts = {};
      if (config.watchPattern) {
        // A comma-separated pattern is a multi-key watch (server 2.10+).
        const keys = config.watchPattern
          .split(',')
          .map(k => k.trim())
          .filter(Boolean);
        opts.key = keys.length > 1 ? keys : keys[0];
      }
      if (config.ignoreDeletes) opts.ignoreDeletes = true;
      if (config.watchHeadersOnly) opts.headers_only = true;
      if (config.watchInclude) opts.include = config.watchInclude;
      if (config.watchResumeFromRevision) {
        opts.resumeFromRevision = parseInt(config.watchResumeFromRevision, 10);
      }
      return opts;
    };

    // With headers_only entry.value is an empty buffer while entry.length
    // still reports the real size: check the buffer, not the metadata.
    const entryToMsg = entry => ({
      payload: entry.value?.length > 0 ? parseValue(entry.string()) : null,
      key: entry.key,
      operation: entry.operation,
      revision: entry.revision,
      length: entry.length,
      created: iso(entry.created),
      bucket: node.bucket,
      _watchEvent: true,
    });

    const watcher = createWatcher(node, {
      open: async () => (await getKVBucket()).watch(watchOptions()),
      toMsg: entryToMsg,
      label: entry => `${entry.operation}: ${entry.key}`,
    });

    const detachStatus = attachStatus(node, this.serverConfig, {
      connected: () => {
        if (watcher.isWatching()) {
          node.status({ fill: 'green', shape: 'dot', text: 'watching' });
        } else if (config.mode !== 'watch') {
          node.status(CONNECTED);
        }
      },
    });

    // nats.js 3.5 throws when a listing is incomplete; give it a stable code.
    const incomplete = (code, what, err) =>
      Object.assign(new Error(`KV ${what} incomplete: ${err.message}`), {
        code,
        cause: err,
      });

    // The last `limit` revisions of a key, oldest first. nats.js delivers the
    // oldest first; only the last `limit` are kept while iterating.
    const readHistory = async (kv, key) => {
      const limit = parseInt(config.historyLimit) || 1;
      const history = [];
      try {
        for await (const h of await kv.history({ key })) {
          history.push({
            revision: h.revision,
            value: parseValue(h.string()),
            created: iso(h.created),
            operation: h.operation,
          });
          // Trim in batches: linear time, at most 2 x limit entries held.
          if (history.length >= 2 * limit) history.splice(0, limit);
        }
      } catch (err) {
        throw incomplete('KV_HISTORY_INCOMPLETE', 'history', err);
      }
      return history.slice(-limit);
    };

    const getValue = async key => {
      const kv = await getKVBucket();
      const entry = await kv.get(key);
      if (!entry) return null;

      const result = {
        payload: parseValue(entry.string()),
        key,
        operation: 'GET',
        revision: entry.revision,
        created: iso(entry.created),
        bucket: node.bucket,
      };
      if (config.includeHistory) result._history = await readHistory(kv, key);
      return result;
    };

    const listKeys = async () => {
      const kv = await getKVBucket();
      const keys = [];
      try {
        for await (const key of await kv.keys()) keys.push(key);
      } catch (err) {
        throw incomplete('KV_KEYS_INCOMPLETE', 'keys', err);
      }
      return {
        payload: keys,
        operation: 'LIST',
        bucket: node.bucket,
        count: keys.length,
      };
    };

    const doGet = async (msg, send) => {
      const key = pick(config.keyFrom, msg, config, { config: 'key' });
      if (!key) throw new Error('No key specified');

      const result = await getValue(key);
      if (result === null) {
        Object.assign(msg, {
          payload: null,
          key,
          operation: 'GET',
          _notFound: true,
          bucket: node.bucket,
        });
        send(msg);
        flash(
          node,
          { fill: 'grey', shape: 'ring', text: 'not found' },
          1000,
          CONNECTED
        );
        return;
      }
      Object.assign(msg, result);
      send(msg);
      flash(
        node,
        { fill: 'green', shape: 'dot', text: 'retrieved' },
        1000,
        CONNECTED
      );
    };

    const doKeys = async (msg, send) => {
      node.debug(`list keys in ${node.bucket}`);
      const result = await listKeys();
      Object.assign(msg, result);
      send(msg);
      flash(
        node,
        { fill: 'green', shape: 'dot', text: `${result.count} keys` },
        1000,
        CONNECTED
      );
    };

    // Register with connection pool
    this.serverConfig.registerConnectionUser(node.id);

    if (config.mode === 'watch') {
      watchSetupTask = (async () => {
        try {
          await watcher.start();
        } catch (err) {
          node.error(`Failed to start watch: ${err.message}`);
          node.status({ fill: 'red', shape: 'ring', text: 'watch failed' });
        }
      })();
    }

    node.on('input', async function (msg, send, done) {
      try {
        // msg.operation takes precedence over the configured mode
        const mode = command(msg) || config.mode;
        if (mode === 'get') await doGet(msg, send);
        else if (mode === 'keys' || mode === 'list') await doKeys(msg, send);
        else if (mode === 'watch') await watcher.start();
        else throw new Error(`Unknown operation: ${mode}`);
        done();
      } catch (err) {
        node.status({ fill: 'red', shape: 'ring', text: 'error' });
        done(err);
      }
    });

    node.on('close', async function (done) {
      let closeError;
      try {
        detachStatus();
        await watchSetupTask;
        await watcher.close();
      } catch (err) {
        closeError = err;
      } finally {
        this.serverConfig.unregisterConnectionUser(node.id);
        getKVBucket.reset();
        node.status({});
        done(closeError);
      }
    });
  }

  RED.nodes.registerType('nats-suite-kv-get', NatsKvGetNode);
};
