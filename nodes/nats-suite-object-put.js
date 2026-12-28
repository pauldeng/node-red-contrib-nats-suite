'use strict';

const { readFile } = require('node:fs/promises');
const { Objm } = require('@nats-io/obj');
const { resolveServer } = require('../lib/connect');
const { command, checkTarget } = require('../lib/operation');
const { toNats, objInfo } = require('../lib/headers');
const { attachStatus } = require('../lib/status');
const { objectOptions, openBucket } = require('../lib/bucket');
const { once } = require('../lib/once');
const { pick } = require('../lib/source');

// eslint-disable-next-line max-lines-per-function -- module wrapper (exempt from the length limit)
module.exports = function (RED) {
  // eslint-disable-next-line max-lines-per-function -- node constructor (exempt from the length limit)
  function NatsObjectPutNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    this.serverConfig = resolveServer(RED, node, config);
    if (!this.serverConfig) return;

    this.bucket = config.bucket || '';
    this.description = config.description || '';
    this.maxAge = parseInt(config.maxAge) || 0;
    this.maxBytes = parseInt(config.maxBytes) || 0;
    this.storage = config.storage || 'file';
    this.replicas = parseInt(config.replicas) || 1;
    this.compression = !!config.compression;

    const CONNECTED = { fill: 'green', shape: 'dot', text: 'connected' };
    const ok = text => ({ fill: 'green', shape: 'dot', text });

    // Shared by put/delete/link.
    const resolveObjectName = msg =>
      pick(config.nameFrom, msg, config, {
        config: 'objectName',
        msg: ['objectName', 'name'],
      });

    // Get or create the configured bucket (Objm#create is create-or-open).
    const getObjectStore = once(async () =>
      new Objm(await node.serverConfig.getConnection()).create(
        node.bucket,
        objectOptions(node)
      )
    );

    // Bucket operations: each returns { payload, status }. info/delete/seal
    // OPEN the bucket: a missing one is BUCKET_NOT_FOUND, never created.
    const BUCKET_OPS = {
      'bucket-create': async (objm, name, msg) => {
        await objm.create(name, objectOptions(node, msg));
        return {
          payload: { operation: 'bucket-create', bucket: name, success: true },
          status: `created: ${name}`,
        };
      },
      'bucket-info': async (objm, name) => {
        const os = await openBucket(objm, name);
        const status = await os.status();
        const objects = await os.list();
        return {
          payload: {
            operation: 'bucket-info',
            bucket: name,
            size: status.size || 0,
            objects: objects.length,
            deleted: status.streamInfo.state.num_deleted || 0,
          },
          status: name,
        };
      },
      'bucket-delete': async (objm, name) => {
        await (await openBucket(objm, name)).destroy();
        return {
          payload: { operation: 'bucket-delete', bucket: name, success: true },
          status: `deleted: ${name}`,
        };
      },
      seal: async (objm, name) => {
        const status = await (await openBucket(objm, name)).seal();
        return {
          payload: {
            operation: 'seal',
            bucket: name,
            sealed: status.sealed,
            size: status.size,
          },
          status: `sealed: ${name}`,
        };
      },
      'bucket-list': async (objm, name, msg) => {
        const statuses = [];
        for await (const status of objm.list()) statuses.push(status);
        const buckets = [];
        for (const status of statuses) {
          const os = await objm.open(status.bucket);
          buckets.push({
            name: status.bucket,
            objects: (await os.list()).length,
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
        const objm = new Objm(await node.serverConfig.getConnection());
        const bucketName = msg.bucket || node.bucket || '';
        if (!bucketName && operation !== 'bucket-list') {
          return new Error('Bucket name required for operation');
        }
        if (operation === 'bucket-delete' || operation === 'seal') {
          const mismatch = checkTarget(msg, { bucket: node.bucket });
          if (mismatch) return mismatch;
        }
        const result = await BUCKET_OPS[operation](objm, bucketName, msg);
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

    const noName = () => {
      node.status({ fill: 'red', shape: 'ring', text: 'no name' });
      return new Error('No object name specified');
    };

    // Link: a new entry that references another object in this store, or
    // another store. Each returns an Error to report, or sets msg and
    // returns the status text.
    const doLink = async msg => {
      const objectName = resolveObjectName(msg);
      if (!objectName) return noName();

      const targetName = msg.targetName || config.targetName || '';
      const targetBucket = msg.targetBucket || config.targetBucket || '';
      if (!targetName === !targetBucket) {
        return new Error(
          'link requires exactly one of targetName (same-store link) or targetBucket (cross-store link)'
        );
      }

      const os = await getObjectStore();
      let info;
      if (targetName) {
        const targetInfo = await os.info(targetName);
        if (!targetInfo) {
          return new Error(`Link target not found: ${targetName}`);
        }
        info = await os.link(objectName, targetInfo);
      } else {
        const nc = await node.serverConfig.getConnection();
        const targetStore = await new Objm(nc).open(targetBucket);
        info = await os.linkStore(objectName, targetStore);
      }
      Object.assign(msg, {
        info: objInfo(info),
        operation: 'LINK',
        objectName,
        bucket: node.bucket,
      });
      return `linked: ${objectName}`;
    };

    const doDelete = async msg => {
      const objectName = resolveObjectName(msg);
      if (!objectName) return noName();

      await (await getObjectStore()).delete(objectName);
      Object.assign(msg, {
        operation: 'DELETE',
        objectName,
        bucket: node.bucket,
        success: true,
      });
      return `deleted: ${objectName}`;
    };

    // The bytes to store, or an Error to report.
    const resolveData = async msg => {
      let data;
      if (config.dataFrom === 'payload') {
        data = msg.payload;
      } else if (config.dataFrom === 'buffer') {
        data = Buffer.isBuffer(msg.payload)
          ? msg.payload
          : Buffer.from(String(msg.payload));
      } else if (config.dataFrom === 'file') {
        const filePath = msg.filePath || config.filePath;
        if (!filePath) return new Error('No file path specified');
        data = await readFile(filePath);
      }
      if (data === undefined || data === null) {
        return new Error('No data specified');
      }
      if (Buffer.isBuffer(data)) return data;
      return Buffer.from(
        typeof data === 'object' ? JSON.stringify(data) : String(data),
        'utf8'
      );
    };

    const doPut = async msg => {
      const objectName = resolveObjectName(msg);
      if (!objectName) return noName();

      const os = await getObjectStore();
      const data = await resolveData(msg);
      if (data instanceof Error) return data;

      const metadata =
        msg.metadata && typeof msg.metadata === 'object'
          ? { ...msg.metadata }
          : {};
      if (config.description) metadata.description = config.description;
      const contentType = msg.contentType || config.contentType;
      if (contentType) metadata['content-type'] = contentType;

      // putBlob() takes the fully-buffered bytes; headers must be a MsgHdrs
      // instance (toNats), and the description is not a header.
      const { description, ...headers } = metadata;
      const info = await os.putBlob(
        { name: objectName, description, headers: toNats(headers) },
        data
      );
      Object.assign(msg, {
        info: objInfo(info),
        operation: 'PUT',
        objectName,
        bucket: node.bucket,
        size: info.size,
        chunks: info.chunks,
      });
      return `put: ${objectName}`;
    };

    const OPS = { link: doLink, delete: doDelete };

    // Register with connection pool
    this.serverConfig.registerConnectionUser(node.id);

    const detachStatus = attachStatus(node, this.serverConfig, {
      connected: () => node.status(CONNECTED),
    });

    node.on('input', async function (msg, send, done) {
      // Declared outside the try so the catch can tag msg.operation with
      // what was attempted.
      let operation = 'put';
      try {
        operation = command(msg) || config.operation || 'put';

        if (Object.hasOwn(BUCKET_OPS, operation)) {
          done(await performBucketOperation(operation, msg, send));
          return;
        }

        const op = Object.hasOwn(OPS, operation) ? OPS[operation] : doPut;
        const text = await op(msg);
        if (text instanceof Error) {
          done(text);
          return;
        }
        send(msg);
        node.status(ok(text));
        done();
      } catch (err) {
        msg.error = err.message;
        // msg.operation is caller-controlled: guard non-strings.
        msg.operation = String(operation).toUpperCase();
        send(msg);
        node.status({ fill: 'red', shape: 'ring', text: 'error' });
        done(err);
      }
    });

    node.on('close', function (done) {
      detachStatus();
      this.serverConfig.unregisterConnectionUser(node.id);
      done();
    });
  }

  RED.nodes.registerType('nats-suite-object-put', NatsObjectPutNode);
};
