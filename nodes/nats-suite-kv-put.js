'use strict';

const { Kvm } = require('@nats-io/kv');
const { JetStreamApiCodes, JetStreamApiError } = require('@nats-io/jetstream');
const { resolveServer } = require('../lib/connect');
const { command, checkTarget } = require('../lib/operation');
const { attachStatus, flash } = require('../lib/status');
const { kvOptions, openBucket } = require('../lib/bucket');
const { once } = require('../lib/once');
const { pick } = require('../lib/source');

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  // eslint-disable-next-line max-lines-per-function -- node constructor (exempt from the length limit)
  function NatsKvPutNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    this.serverConfig = resolveServer(RED, node, config);
    if (!this.serverConfig) return;

    this.bucket = config.bucket || '';
    this.description = config.description || '';
    this.history = Number.parseInt(config.history, 10);
    if (!Number.isFinite(this.history)) this.history = 10;
    this.maxAge = Number.parseInt(config.maxAge, 10);
    if (!Number.isFinite(this.maxAge)) this.maxAge = 0;
    this.maxBytes = parseInt(config.maxBytes) || 0;
    this.maxValueSize = parseInt(config.maxValueSize) || 0;
    this.compression = !!config.compression;
    this.replicas = parseInt(config.replicas) || 1;
    this.storage = config.storage || 'file';
    this.bucketMarkerTTL = parseInt(config.bucketMarkerTTL) || 0;

    const CONNECTED = { fill: 'green', shape: 'dot', text: 'connected' };
    const ok = text => ({ fill: 'green', shape: 'dot', text });

    // Get or create the configured bucket (Kvm#create is create-or-open).
    const getKVBucket = once(async () =>
      new Kvm(await node.serverConfig.getConnection()).create(
        node.bucket,
        kvOptions(node)
      )
    );

    const prepareValue = value =>
      config.stringifyJSON && typeof value === 'object'
        ? JSON.stringify(value)
        : String(value);

    const resolveValue = msg => {
      const value = pick(config.valueFrom, msg, config, {
        config: 'value',
        msg: 'value',
      });
      if (value === undefined || value === null) {
        throw new Error('No value specified');
      }
      return prepareValue(value);
    };

    // Bucket operations. Each returns { payload, status } (or sets msg fields
    // itself for bucket-list). info/delete OPEN the bucket: a missing one is
    // BUCKET_NOT_FOUND, never created.
    const BUCKET_OPS = {
      'bucket-create': async (kvm, name, msg) => {
        await kvm.create(name, kvOptions(node, msg));
        return {
          payload: { operation: 'bucket-create', bucket: name, success: true },
          status: `created: ${name}`,
        };
      },
      'bucket-info': async (kvm, name) => {
        const status = await (await openBucket(kvm, name)).status();
        return {
          payload: {
            operation: 'bucket-info',
            bucket: name,
            values: status.values || 0,
            bytes: status.size || 0,
            markerTTL: status.markerTTL || 0,
          },
          status: name,
        };
      },
      'bucket-delete': async (kvm, name) => {
        await (await openBucket(kvm, name)).destroy();
        return {
          payload: { operation: 'bucket-delete', bucket: name, success: true },
          status: `deleted: ${name}`,
        };
      },
      'bucket-list': async (kvm, name, msg) => {
        const buckets = [];
        for await (const status of kvm.list()) {
          buckets.push({
            name: status.bucket,
            values: status.values || 0,
            bytes: status.size || 0,
          });
        }
        msg.operation = 'BUCKET-LIST';
        msg.count = buckets.length;
        return { payload: buckets, status: `${buckets.length} buckets` };
      },
    };

    // Returns null on success, or the error to report via done(err); the
    // caller sends msg in both cases.
    const performBucketOperation = async (operation, msg, send) => {
      try {
        const kvm = new Kvm(await node.serverConfig.getConnection());
        const bucketName = msg.bucket || node.bucket || '';
        if (!bucketName && operation !== 'bucket-list') {
          return new Error('Bucket name required for operation');
        }
        if (operation === 'bucket-delete') {
          const mismatch = checkTarget(msg, { bucket: node.bucket });
          if (mismatch) return mismatch;
        }
        const result = await BUCKET_OPS[operation](kvm, bucketName, msg);
        msg.payload = result.payload;
        node.status(ok(result.status));
        send(msg);
        return null;
      } catch (err) {
        msg.error = err.message;
        send(msg);
        node.status({ fill: 'red', shape: 'ring', text: 'error' });
        return err;
      }
    };

    // An error whose red status is already painted: the catch keeps it.
    const fail = (text, message) => {
      node.status({ fill: 'red', shape: 'ring', text });
      return Object.assign(new Error(message), { painted: true });
    };

    const isExistsError = err =>
      err instanceof JetStreamApiError &&
      [
        JetStreamApiCodes.StreamWrongLastSequence,
        JetStreamApiCodes.StreamWrongLastSequenceUnknown,
      ].includes(err.code);

    // Key operations: each returns the status text and fills msg.
    // TTL is bucket-level only; NATS KV has no per-key TTL.
    const KEY_OPS = {
      put: async (kv, key, msg) => {
        msg.revision = await kv.put(key, resolveValue(msg));
        msg.operation = 'PUT';
        return { status: ok(`put: ${key}`) };
      },
      // markerTTL here is a per-create Go duration string ("10s"), not the
      // bucket-level millisecond markerTTL (which must be non-zero first).
      create: async (kv, key, msg) => {
        const value = resolveValue(msg);
        const markerTTL = msg.markerTTL || config.createMarkerTTL || undefined;
        try {
          msg.revision = await kv.create(key, value, markerTTL);
        } catch (err) {
          if (!isExistsError(err)) throw err;
          throw fail('already exists', `Key already exists: ${key}`);
        }
        msg.operation = 'PUT';
        msg._created = true;
        return { status: ok(`created: ${key}`) };
      },
      update: async (kv, key, msg) => {
        const value = resolveValue(msg);
        const current = await kv.get(key);
        if (!current) {
          throw fail('not found', `Key does not exist: ${key}`);
        }
        msg.revision = await kv.update(key, value, current.revision);
        msg.operation = 'PUT';
        msg._updated = true;
        return { status: ok(`updated: ${key}`) };
      },
      // Soft delete (marker) / hard delete (all revisions).
      delete: async (kv, key, msg) => {
        await kv.delete(key);
        msg.operation = 'DEL';
        msg._deleted = true;
        return {
          status: { fill: 'blue', shape: 'dot', text: `deleted: ${key}` },
        };
      },
      purge: async (kv, key, msg) => {
        await kv.purge(key);
        msg.operation = 'PURGE';
        msg._purged = true;
        return {
          status: { fill: 'blue', shape: 'dot', text: `purged: ${key}` },
        };
      },
    };

    // Register with connection pool
    this.serverConfig.registerConnectionUser(node.id);

    const detachStatus = attachStatus(node, this.serverConfig, {
      connected: () => node.status(CONNECTED),
    });

    node.on('input', async function (msg, send, done) {
      try {
        const operation = command(msg) || config.operation || 'put';

        if (Object.hasOwn(BUCKET_OPS, operation)) {
          done(await performBucketOperation(operation, msg, send));
          return;
        }

        const key = pick(config.keyFrom, msg, config, {
          config: 'key',
          msg: 'key',
        });
        if (!key) {
          throw fail('no key', 'No key specified');
        }

        const keyOp = Object.hasOwn(KEY_OPS, operation) && KEY_OPS[operation];
        const kv = await getKVBucket();
        if (!keyOp) throw new Error(`Unknown operation: ${operation}`);

        node.debug(`${operation} ${key} in ${node.bucket}`);
        const { status } = await keyOp(kv, key, msg);
        msg.key = key;
        msg.bucket = node.bucket;
        send(msg);
        flash(node, status, 1000, CONNECTED);
        done();
      } catch (err) {
        if (!err.painted)
          node.status({ fill: 'red', shape: 'ring', text: 'error' });
        done(err);
      }
    });

    node.on('close', function (done) {
      detachStatus();
      this.serverConfig.unregisterConnectionUser(node.id);
      getKVBucket.reset();
      node.status({});
      done();
    });
  }

  RED.nodes.registerType('nats-suite-kv-put', NatsKvPutNode);
};
