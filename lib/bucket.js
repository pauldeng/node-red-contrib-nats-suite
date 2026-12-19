'use strict';

const { nanos } = require('@nats-io/nats-core');

// msg value wins when it is not null/undefined, else the node value.
const get = (node, msg, name) => msg[name] ?? node[name];
// Integer, or undefined when missing/NaN. zeroUnset: 0 means "no limit",
// which the server wants as an absent field.
const int = (v, zeroUnset) => {
  const n = parseInt(v, 10);
  return Number.isNaN(n) || (zeroUnset && n === 0) ? undefined : n;
};
const clean = o =>
  Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined));

// Options for Kvm#create. node holds the configured values, msg may override.
// maxAge is seconds in the editor; KV ttl is milliseconds.
function kvOptions(node, msg = {}) {
  const maxAge = int(get(node, msg, 'maxAge'));
  const compression = get(node, msg, 'compression');
  return clean({
    history: int(get(node, msg, 'history')),
    ttl: maxAge === undefined ? undefined : maxAge * 1000,
    max_bytes: int(get(node, msg, 'maxBytes'), true),
    maxValueSize: int(get(node, msg, 'maxValueSize'), true),
    compression: compression === undefined ? undefined : !!compression,
    replicas: int(get(node, msg, 'replicas')),
    storage: get(node, msg, 'storage') === 'memory' ? 'memory' : 'file',
    markerTTL: int(get(node, msg, 'bucketMarkerTTL'), true),
  });
}

// Options for Objm#create. Object-store ttl is nanoseconds.
function objectOptions(node, msg = {}) {
  const maxAge = int(get(node, msg, 'maxAge'), true);
  const compression = get(node, msg, 'compression');
  return clean({
    description: get(node, msg, 'description') || undefined,
    max_bytes: int(get(node, msg, 'maxBytes'), true),
    ttl: maxAge === undefined ? undefined : nanos(maxAge * 1000),
    storage: get(node, msg, 'storage') === 'memory' ? 'memory' : 'file',
    replicas: int(get(node, msg, 'replicas')),
    compression: compression === undefined ? undefined : !!compression,
  });
}

// Opens an existing bucket; a missing one is an error with
// code BUCKET_NOT_FOUND (never created). kvm.open() on a missing KV bucket
// does not fail until first use, so status() forces the check.
async function openBucket(mgr, name) {
  try {
    const store = await mgr.open(name);
    await store.status();
    return store;
  } catch (err) {
    if (err.code === 10059 || /not found/i.test(err.message)) {
      throw Object.assign(new Error(`Bucket not found: ${name}`), {
        code: 'BUCKET_NOT_FOUND',
        cause: err,
      });
    }
    throw err;
  }
}

module.exports = { kvOptions, objectOptions, openBucket };
