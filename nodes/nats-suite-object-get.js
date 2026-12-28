'use strict';

const { Objm } = require('@nats-io/obj');
const { resolveServer } = require('../lib/connect');
const { command } = require('../lib/operation');
const { fromNats, objInfo } = require('../lib/headers');
const { attachStatus } = require('../lib/status');
const { openBucket } = require('../lib/bucket');
const { createWatcher } = require('../lib/watch');
const { once } = require('../lib/once');
const { pick } = require('../lib/source');

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  function NatsObjectGetNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    this.serverConfig = resolveServer(RED, node, config);
    if (!this.serverConfig) return;

    this.bucket = config.bucket || '';

    let watchSetupTask = null;

    // An existing bucket only: a missing one is BUCKET_NOT_FOUND.
    const getObjectStore = once(async () =>
      openBucket(new Objm(await node.serverConfig.getConnection()), node.bucket)
    );

    const watcher = createWatcher(node, {
      open: async () =>
        (await getObjectStore()).watch({
          ...(config.watchIgnoreDeletes && { ignoreDeletes: true }),
          ...(config.watchIncludeHistory && { includeHistory: true }),
        }),
      toMsg: info => ({
        operation: 'WATCH',
        objectName: info.name,
        bucket: node.bucket,
        info: objInfo(info),
        size: info.size,
        metadata: fromNats(info.headers),
        isUpdate: info.isUpdate,
        deleted: info.deleted,
        _watchEvent: true,
      }),
      label: info => `${info.deleted ? 'DEL' : 'PUT'}: ${info.name}`,
    });

    const detachStatus = attachStatus(node, this.serverConfig, {
      connected: () => {
        if (watcher.isWatching()) {
          node.status({ fill: 'green', shape: 'dot', text: 'watching' });
        } else if (config.operation !== 'watch') {
          node.status({ fill: 'green', shape: 'dot', text: 'connected' });
        }
      },
    });

    const decode = data => {
      if (config.outputFormat === 'string') return data.toString('utf8');
      if (config.outputFormat !== 'json') return data;
      try {
        return JSON.parse(data.toString('utf8'));
      } catch {
        return data.toString('utf8');
      }
    };

    const doList = async msg => {
      const os = await getObjectStore();
      // os.list() resolves to a plain array, not an async iterable.
      const objects = (await os.list()).map(obj => ({
        name: obj.name,
        size: obj.size,
        chunks: obj.chunks,
        mtime: obj.mtime,
        metadata: fromNats(obj.headers),
      }));
      Object.assign(msg, {
        payload: objects,
        operation: 'LIST',
        bucket: node.bucket,
        count: objects.length,
      });
      return `${objects.length} objects`;
    };

    const doGet = async (msg, send) => {
      const objectName = pick(config.nameFrom, msg, config, {
        config: 'objectName',
        msg: ['objectName', 'name'],
      });
      if (!objectName) {
        node.status({ fill: 'red', shape: 'ring', text: 'no name' });
        return new Error('No object name specified');
      }

      const os = await getObjectStore();
      const obj = await os.get(objectName);
      if (!obj) {
        msg.error = 'Object not found';
        send(msg);
        return new Error(`Object not found: ${objectName}`);
      }

      // One buffer of the final size: no chunk list and no concat copy.
      const data = Buffer.allocUnsafe(obj.info.size);
      let at = 0;
      for await (const chunk of obj.data) {
        data.set(chunk, at);
        at += chunk.length;
      }

      Object.assign(msg, {
        payload: decode(data.subarray(0, at)),
        info: objInfo(obj.info),
        operation: 'GET',
        objectName,
        bucket: node.bucket,
        size: obj.info.size,
        metadata: fromNats(obj.info.headers),
      });
      return `got: ${objectName}`;
    };

    this.serverConfig.registerConnectionUser(node.id);

    if (config.operation === 'watch') {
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
      // Declared outside the try so the catch can tag msg.operation with
      // what was attempted.
      let operation = 'get';
      try {
        operation = command(msg) || config.operation || 'get';
        if (operation === 'watch') {
          await watcher.start();
          done();
          return;
        }
        const text =
          operation === 'list' ? await doList(msg) : await doGet(msg, send);
        if (text instanceof Error) {
          done(text);
          return;
        }
        send(msg);
        node.status({ fill: 'green', shape: 'dot', text });
        done();
      } catch (err) {
        msg.error = err.message;
        msg.operation = String(operation).toUpperCase();
        send(msg);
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
        getObjectStore.reset();
        node.status({});
        done(closeError);
      }
    });
  }

  RED.nodes.registerType('nats-suite-object-get', NatsObjectGetNode);
};
