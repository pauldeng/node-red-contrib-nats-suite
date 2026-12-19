'use strict';

// Pure lib/ helpers: no NATS, no Docker, no Node-RED runtime. resolveServer and
// attachStatus run against minimal stand-ins for the node and the config node
// (what they call, not a NATS client). The deployed behavior of the same
// helpers is covered by each node's runtime test (missing server config: R21).
//
// Moved from test/lib.test.js (old file deleted):
//   resolveServer x3, attachStatus x4, toPayload x3, fromMsg x5, parseDuration x2,
//   parseSize x2          -> kept below, same names, with one change:
//   resolveServer failure paths now also pin the input handler (R21).
// New: checkSubject (D20), which had only deployed-flow coverage; T8: hasUserInfo, stripUserInfo, fromNats, toNats, capInt.
// Dropped: none.

const { test } = require('node:test');
const assert = require('node:assert/strict');
const {
  resolveServer,
  hasUserInfo,
  stripUserInfo,
} = require('../../lib/connect');
const { fromNats, toNats } = require('../../lib/headers');
const { capInt } = require('../../lib/limits');
const { headers: natsHeaders } = require('@nats-io/nats-core');
const { attachStatus } = require('../../lib/status');
const { toPayload, fromMsg } = require('../../lib/payload');
const { parseDuration, parseSize } = require('../../lib/duration');
const { checkSubject } = require('../../lib/subject');

function fakeNode() {
  return {
    errors: [],
    statuses: [],
    handlers: {},
    on(event, handler) {
      this.handlers[event] = handler;
    },
    error(msg) {
      this.errors.push(msg);
    },
    status(s) {
      this.statuses.push(s);
    },
  };
}

// --- lib/connect.js ------------------------------------------------------

// R21: with no usable server config, every input reaches Catch with this code.
function assertInputReportsNoServer(node) {
  let reported;
  node.handlers.input(
    { payload: 1 },
    () => {},
    err => (reported = err)
  );
  assert.equal(reported.code, 'NO_SERVER_CONFIG');
}

test('resolveServer: no config.server -> errors, paints no-server, returns undefined', () => {
  const node = fakeNode();
  const RED = { nodes: { getNode: () => null } };
  const result = resolveServer(RED, node, {});
  assert.equal(result, undefined);
  assert.equal(node.errors.length, 1);
  assert.deepEqual(node.statuses[0], {
    fill: 'red',
    shape: 'ring',
    text: 'no server',
  });
  assertInputReportsNoServer(node);
});

test('resolveServer: config.server set but RED.nodes.getNode() returns null -> errors, paints not-found', () => {
  const node = fakeNode();
  const RED = { nodes: { getNode: () => null } };
  const result = resolveServer(RED, node, { server: 'srv1' });
  assert.equal(result, undefined);
  assert.equal(node.errors.length, 1);
  assert.deepEqual(node.statuses[0], {
    fill: 'red',
    shape: 'ring',
    text: 'server not found',
  });
  assertInputReportsNoServer(node);
});

test('resolveServer: server resolves -> returns the config node, no error/status painted', () => {
  const node = fakeNode();
  const serverConfig = { id: 'srv1' };
  const RED = {
    nodes: { getNode: id => (id === 'srv1' ? serverConfig : null) },
  };
  const result = resolveServer(RED, node, { server: 'srv1' });
  assert.equal(result, serverConfig);
  assert.equal(node.errors.length, 0);
  assert.equal(node.statuses.length, 0);
});

// --- lib/status.js --------------------------------------------------------

function fakeServerConfig() {
  let listener;
  return {
    addStatusListener(l) {
      listener = l;
    },
    removeStatusListener(l) {
      assert.equal(
        l,
        listener,
        'detach must remove the same listener that was added'
      );
      listener = null;
    },
    emit(statusInfo) {
      listener(statusInfo);
    },
    get attached() {
      return listener != null;
    },
  };
}

test('attachStatus: default paint for connected/disconnected/connecting, both string and object status forms', () => {
  const node = fakeNode();
  const cfg = fakeServerConfig();
  attachStatus(node, cfg);

  cfg.emit('connected');
  assert.deepEqual(node.statuses.at(-1), {
    fill: 'green',
    shape: 'dot',
    text: 'connected',
  });

  cfg.emit({ status: 'disconnected', reconnectAttempts: 3 });
  assert.deepEqual(node.statuses.at(-1), {
    fill: 'red',
    shape: 'ring',
    text: 'disconnected',
  });

  cfg.emit('connecting');
  assert.deepEqual(node.statuses.at(-1), {
    fill: 'yellow',
    shape: 'ring',
    text: 'connecting',
  });
});

test('attachStatus: unrecognized status is silently ignored (no paint, no throw)', () => {
  const node = fakeNode();
  const cfg = fakeServerConfig();
  attachStatus(node, cfg);
  cfg.emit('slowConsumer');
  assert.equal(node.statuses.length, 0);
});

test('attachStatus: a per-state handler overrides the default paint entirely', () => {
  const node = fakeNode();
  const cfg = fakeServerConfig();
  const seen = [];
  attachStatus(node, cfg, {
    connected: statusInfo => seen.push(statusInfo),
  });

  cfg.emit({ status: 'connected', reconnectAttempts: 0 });
  assert.deepEqual(seen, [{ status: 'connected', reconnectAttempts: 0 }]);
  assert.equal(
    node.statuses.length,
    0,
    'default paint must not run when a handler is provided'
  );

  // States without a handler still fall back to the default paint.
  cfg.emit('disconnected');
  assert.deepEqual(node.statuses.at(-1), {
    fill: 'red',
    shape: 'ring',
    text: 'disconnected',
  });
});

test('attachStatus: detach() removes the listener from the config node', () => {
  const node = fakeNode();
  const cfg = fakeServerConfig();
  const detach = attachStatus(node, cfg);
  assert.equal(cfg.attached, true);
  detach();
  assert.equal(cfg.attached, false);
});

// --- lib/payload.js ---------------------------------------------------------

test('toPayload: Uint8Array passes through untouched', () => {
  const bytes = new Uint8Array([1, 2, 3]);
  assert.equal(toPayload(bytes), bytes);
});

test('toPayload: object is JSON-stringified', () => {
  assert.equal(toPayload({ a: 1 }), '{"a":1}');
});

test('toPayload: string and number are coerced with String()', () => {
  assert.equal(toPayload('hello'), 'hello');
  assert.equal(toPayload(42), '42');
});

function fakeMsg({ string, json, data }) {
  return {
    string: () => (string instanceof Error ? throwIt(string) : string),
    json: () => (json instanceof Error ? throwIt(json) : json),
    data,
  };
}
function throwIt(err) {
  throw err;
}

test('fromMsg: json mode calls msg.json() and propagates a parse failure', () => {
  assert.equal(fromMsg(fakeMsg({ json: { a: 1 } }), 'json').a, 1);
  assert.throws(
    () => fromMsg(fakeMsg({ json: new SyntaxError('bad json') }), 'json'),
    SyntaxError
  );
});

test('fromMsg: string mode calls msg.string()', () => {
  assert.equal(fromMsg(fakeMsg({ string: 'hello' }), 'string'), 'hello');
});

test('fromMsg: buffer mode returns msg.data untouched', () => {
  const data = new Uint8Array([9]);
  assert.equal(fromMsg(fakeMsg({ data }), 'buffer'), data);
});

test('fromMsg: auto mode parses JSON when possible, falls back to the raw string, never throws', () => {
  assert.deepEqual(fromMsg(fakeMsg({ string: '{"a":1}' }), 'auto'), { a: 1 });
  assert.equal(fromMsg(fakeMsg({ string: 'not json' }), 'auto'), 'not json');
  assert.equal(fromMsg(fakeMsg({ string: '' }), 'auto'), '');
});

test('fromMsg: an unrecognized format behaves like auto', () => {
  assert.deepEqual(fromMsg(fakeMsg({ string: '{"a":1}' }), 'nonsense'), {
    a: 1,
  });
});

// --- lib/duration.js ---------------------------------------------------------

test('parseDuration: converts s/m/h/d to nanoseconds', () => {
  assert.equal(parseDuration('30s'), 30 * 1e9);
  assert.equal(parseDuration('5m'), 5 * 60 * 1e9);
  assert.equal(parseDuration('2h'), 2 * 3600 * 1e9);
  assert.equal(parseDuration('1d'), 86400 * 1e9);
});

test('parseDuration: missing or malformed input returns 0', () => {
  assert.equal(parseDuration(''), 0);
  assert.equal(parseDuration(undefined), 0);
  assert.equal(parseDuration('not-a-duration'), 0);
  assert.equal(parseDuration('30x'), 0);
});

test('parseSize: converts KB/MB/GB/B (case-insensitive) to bytes, bare number defaults to bytes', () => {
  assert.equal(parseSize('100'), 100);
  assert.equal(parseSize('100B'), 100);
  assert.equal(parseSize('512KB'), 512 * 1024);
  assert.equal(parseSize('10MB'), 10 * 1024 * 1024);
  assert.equal(parseSize('1GB'), 1024 * 1024 * 1024);
  assert.equal(parseSize('1gb'), 1024 * 1024 * 1024);
});

test('parseSize: missing or malformed input returns undefined (caller skips the field)', () => {
  assert.equal(parseSize(''), undefined);
  assert.equal(parseSize(undefined), undefined);
  assert.equal(parseSize('1TB'), undefined);
  assert.equal(parseSize('big'), undefined);
});

// --- lib/subject.js ----------------------------------------------------------

test('checkSubject: accepts concrete subjects, rejects wildcards, empty tokens, whitespace, controls, non-strings', () => {
  for (const ok of ['a', 'a.b.c', 'a-b_c.1', 'a.$b'])
    assert.equal(checkSubject(ok), null, ok);
  for (const bad of [
    '',
    'a.*',
    'a.>',
    '*',
    '.a',
    'a.',
    'a..b',
    'a b',
    'a\tb',
    'a\u0000b',
  ]) {
    const err = checkSubject(bad);
    assert.equal(err?.code, 'INVALID_SUBJECT', JSON.stringify(bad));
    assert.match(err.message, /Invalid destination subject/);
  }
  for (const bad of [undefined, null, 5, {}]) {
    const err = checkSubject(bad);
    assert.equal(err?.code, 'INVALID_SUBJECT');
    assert.equal(err.message, 'Invalid destination subject');
  }
});

// --- T8: lib/connect.js user info, lib/headers.js, lib/limits.js ---------------

test('hasUserInfo / stripUserInfo: any @ in a server URL is user info; the stripped form keeps no secret', () => {
  const bad = [
    'nats://alice:s3cret@h:4222',
    'nats://tok@h:4222',
    'tls://a:b@h',
    'alice:s3cret@h:4222',
    'tok@h',
    ' nats://tok@h:4222 ',
    'nats://us@er:p@ss@h:4222',
    '//user:pass@h:4222',
    'nats:///user:pass@h:4222',
    'nats:///tok@h:4222',
    'foo:bar://user:pass@h:4222',
    'nats://us%40er:p%3Ass@h:4222',
    'nats://tok@[::1]:4222',
    'tok@[::1]:4222',
    // forms that WHATWG URL parsing in nats.js still accepts (review C6)
    'nats://\\/user:pass@h:4222',
    'nats://\t/user:pass@h:4222',
    '/://user:pass@h:4222',
    'nats://a/::ffff:user:pass@h:4222',
    // a NATS server URL has no path, so an @ there is rejected too
    'nats://h:4222/p@th',
    'nats://h/?q=a@b',
  ];
  const ok = ['nats://h:4222', 'tls://h', 'h:4222', 'h', 'nats://[::1]:4222'];
  assert.deepEqual(
    bad.map(hasUserInfo),
    bad.map(() => true)
  );
  assert.deepEqual(
    ok.map(hasUserInfo),
    ok.map(() => false)
  );
  for (const u of bad) {
    const out = stripUserInfo(u);
    assert.ok(
      !/@|s3cret|pass|tok|p%3Ass/.test(out),
      `${JSON.stringify(u)} -> ${out}`
    );
  }
  assert.equal(stripUserInfo('nats://alice:s3cret@h:4222'), 'nats://h:4222');
  assert.equal(stripUserInfo('tok@[::1]:4222'), '[::1]:4222');
  assert.deepEqual(ok.map(stripUserInfo), ok);
});

test('fromNats: dangerous names stay own keys, one value is a string, several an array, plain objects work', () => {
  const h = natsHeaders();
  h.append('__proto__', 'a');
  h.append('__proto__', 'b');
  h.append('constructor', 'c');
  h.append('one', '1');
  const out = fromNats(h);
  assert.equal(Object.getPrototypeOf(out), Object.prototype);
  assert.deepEqual(Object.entries(out).sort(), [
    ['__proto__', ['a', 'b']],
    ['constructor', 'c'],
    ['one', '1'],
  ]);
  assert.equal({}.a, undefined);
  // object-get watch events carry a plain object, not MsgHdrs
  assert.deepEqual(fromNats({ k: 'v', m: ['1', '2'] }), {
    k: 'v',
    m: ['1', '2'],
  });
  assert.deepEqual([fromNats(undefined), fromNats(null)], [{}, {}]);
});

test('toNats: arrays are several values, own dangerous keys are sent, nothing to send is undefined', () => {
  const parsed = JSON.parse('{"__proto__":"p","multi":["a","b"],"n":5}');
  const h = toNats(parsed);
  assert.deepEqual([...h].sort(), [
    ['__proto__', ['p']],
    ['multi', ['a', 'b']],
    ['n', ['5']],
  ]);
  // a prototype-borne key is not an own key and is not sent
  assert.equal(toNats(Object.create({ inherited: 'x' })), undefined);
  assert.deepEqual(
    [toNats({}), toNats(null), toNats('s')],
    [undefined, undefined, undefined]
  );
});

test('capInt: caps a number, keeps a smaller one, NaN stays NaN', () => {
  assert.deepEqual(
    [capInt('99999999', 60000), capInt(5, 60000), capInt('x', 60000)],
    [60000, 5, NaN]
  );
});
