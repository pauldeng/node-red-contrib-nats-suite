'use strict';

const { headers: natsHeaders } = require('@nats-io/nats-core');

// NATS headers -> plain object for msg.headers. One value stays a string,
// several become an array. Header names come from the network, so the object
// is built with Object.fromEntries: a "__proto__" or "constructor" name
// becomes an ordinary own key and never touches a prototype. Accepts MsgHdrs
// (iterable of [name, values[]]) or an already-plain object.
function fromNats(hdrs) {
  if (!hdrs) return {};
  const entries = Symbol.iterator in hdrs ? hdrs : Object.entries(hdrs);
  return Object.fromEntries(
    Array.from(entries, ([key, values]) => [
      key,
      Array.isArray(values) && values.length === 1 ? values[0] : values,
    ])
  );
}

// Plain object (msg.headers, static headers) -> MsgHdrs, or undefined when
// there is nothing to send. An array value becomes several header values.
// Only own keys are read.
function toNats(obj) {
  const entries = obj && typeof obj === 'object' ? Object.entries(obj) : [];
  if (entries.length === 0) return undefined;
  const hdrs = natsHeaders();
  for (const [key, value] of entries) {
    for (const v of Array.isArray(value) ? value : [value])
      hdrs.append(key, String(v));
  }
  return hdrs.size() > 0 ? hdrs : undefined;
}

// Adds the Nats-Trace-Dest header (creating the headers when there are none).
// No destination = headers unchanged (possibly undefined).
function withTrace(hdrs, dest) {
  if (!dest) return hdrs;
  const h = hdrs ?? natsHeaders();
  h.set('Nats-Trace-Dest', dest);
  return h;
}

// ObjectInfo -> plain object for msg.info (headers become a plain object).
const objInfo = info => ({ ...info, headers: fromNats(info.headers) });

module.exports = { fromNats, toNats, withTrace, objInfo };
