'use strict';
// nats-suite-kv-get and nats-suite-kv-put through real nodes in a real
// Node-RED child against one real broker. Plain data only; every waiter is
// registered before its action.
//
// Old case -> kept test (requirement)
//   test/kv.test.js "put -> get round-trip, with history" and "history
//     accumulates revisions"            -> 'put, get, and history'
//   test/kv.test.js "create ... createMarkerTTL" -> 'per-create TTL header and
//     the disabled-TTL error' (CI) and 'per-create TTL expiry' (local tier)
//   test/kv.test.js "watch emits an event" -> 'watch: events and options'
//   test/kv.test.js "watch headersOnly"    -> 'watch: events and options'
//   test/kv.test.js "watch comma pattern"  -> 'watch: events and options'
//   test/kv.test.js "watch include history" -> 'watch: events and options'
//   test/contracts-kv-object-service.test.js "kv-get: Catch on no key,
//     Complete on not-found get"    -> 'key and value contracts' (Catch keeps
//                                      the msg) and 'put, get, and history'
//                                      (scoped Complete nodes, not-found get)
//   test/contracts-kv-object-service.test.js "kv-put: Catch ... Complete on a
//     real put"                     -> 'key and value contracts', 'put, get, and history'
//   test/contracts-kv-object-service.test.js "watch-mode close is awaited"
//                                   -> 'redeploy: a watch node restarts cleanly'
//   test/promotion.test.js "bucket creation preserves msg.storage file for KV"
//                                   -> 'bucket operations' (storage precedence)
//   test/runtime/upgrade.test.js KV history/limit/keys, "keys: stream deleted",
//     "history: consumer cannot be created" -> 'put, get, and history',
//     'incomplete history and keys'
//   test/runtime/contracts.test.js 03-kv-store.json (legacy example) -> 'legacy
//     example 03' (asserts the 1.0.1 payloads and the watch events, C12)
// Dropped (duplicate of): none; every old KV case has a kept test above.
// Gaps: C6 (an iteration interrupted mid-way) has no deterministic
//   real-server trigger: the stream can only be deleted before the iterator
//   starts, not between two of its batches. Recorded, not tested. A watcher
//   across a broker stop/start is local-tier work (docker stop) and is not
//   covered here.
const { describe, test, before, after, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const { once } = require('node:events');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { setTimeout: sleep } = require('node:timers/promises');
const { connect } = require('@nats-io/transport-node');
const { jetstreamManager } = require('@nats-io/jetstream');
const { Kvm } = require('@nats-io/kv');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const localTier = process.env.LOCAL_TIER === '1' ? false : 'local tier';
const uid = () => randomBytes(4).toString('hex');
const packageDir = path.resolve(__dirname, '../..');
// Retry `fn` until it returns a truthy value, bounded by a deadline.
const until = async (fn, ms = 15_000) => {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) throw new Error('timed out waiting for condition');
    await sleep(100); // allow-timer: poll pacing until the deadline, expiry has no broker event
  }
};
const bucketName = tag => `${tag}${uid()}`;

describe('kv-get and kv-put', () => {
  let nats, red, nc;

  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir });
    nc = await connect({ servers: nats.url });
  });
  after(async () => {
    try {
      await nc?.close();
    } finally {
      try {
        await red?.stop();
      } finally {
        await nats?.stop();
      }
    }
  });

  const server = url => ({
    id: 'srv',
    type: 'nats-suite-server',
    authMethod: 'none',
    enableTLS: false,
    tlsRejectUnauthorized: true,
    reconnectTimeWait: 1000,
    timeout: 10000,
    pingInterval: 30000,
    maxPingOut: 3,
    debug: false,
    server: url,
  });
  const baseFlow = url => [
    { id: 'tab', type: 'tab', label: 'kv' },
    server(url),
    {
      id: 'dbg',
      type: 'debug',
      z: 'tab',
      active: true,
      tosidebar: true,
      complete: 'true',
      wires: [],
    },
    {
      id: 'n-catch',
      type: 'catch',
      z: 'tab',
      scope: null,
      uncaught: false,
      wires: [['dbgc']],
    },
    {
      id: 'dbgc',
      type: 'debug',
      z: 'tab',
      active: true,
      tosidebar: true,
      complete: 'true',
      wires: [],
    },
  ];
  const wire = to => [to.map(t => (t === 'dbg' ? t : `n-${t}`))];
  const inject = (id, to, props) => ({
    id: `i-${id}`,
    type: 'inject',
    z: 'tab',
    props: props.map(([p, v, vt]) => ({ p, v, vt })),
    once: false,
    wires: wire([].concat(to)),
  });
  const node = (id, type, config, to = ['dbg']) => ({
    id: `n-${id}`,
    type,
    z: 'tab',
    server: 'srv',
    debug: false,
    ...config,
    wires: wire(to),
  });
  const put = (id, bucket, config = {}) =>
    node(id, 'nats-suite-kv-put', {
      bucket,
      operation: 'put',
      keyFrom: 'msg',
      valueFrom: 'payload',
      stringifyJSON: true,
      ...config,
    });
  const get = (id, bucket, config = {}) =>
    node(id, 'nats-suite-kv-get', {
      bucket,
      mode: 'get',
      keyFrom: 'msg',
      parseJSON: true,
      ...config,
    });
  const watch = (id, bucket, config = {}) =>
    get(id, bucket, { mode: 'watch', watchPattern: '', ...config });
  const kvOf = bucket => new Kvm(nc).open(bucket);
  const seed = async (bucket, opts, fn) => {
    const kv = await new Kvm(nc).create(bucket, {
      history: 10,
      ttl: 0,
      compression: false,
      replicas: 1,
      storage: 'file',
      ...opts,
    });
    await fn?.(kv);
    return kv;
  };

  const watching = id =>
    red.waitForStatus(`n-${id}`, s => s.text === 'watching');
  const deploy = (flow, waits = [], type = 'full', url = nats.url) =>
    Promise.all([...waits, red.deploy([...baseFlow(url), ...flow], type)]);
  // Inject and return the first msg on a debug node ('dbg' output, 'dbgc' Catch).
  const fireOn = async (dbg, id, pred) =>
    (
      await Promise.all([
        red.waitForDebug(d => d.id === dbg && pred(d.msg)),
        red.inject(`i-${id}`),
      ])
    )[0].msg;
  const fire = (id, pred) => fireOn('dbg', id, pred);
  const caught = (id, source) =>
    fireOn('dbgc', id, m => m.error?.source?.id === `n-${source}`);
  // Records every matching debug message in arrival order until `end` matches.
  const record = (match, end, dbg = 'dbg') => {
    const log = [];
    const done = red.waitForDebug(d => {
      if (d.id !== dbg || !match(d.msg)) return false;
      log.push(d.msg);
      return end(d.msg);
    });
    return { log, done };
  };
  const status = async bucket => {
    const s = await (await kvOf(bucket)).status();
    return {
      history: s.history,
      ttl: s.ttl,
      storage: s.storage,
      compression: s.compression,
      markerTTL: s.markerTTL,
      maxBytes: s.max_bytes,
      maxValueSize: s.maxValueSize,
    };
  };
  const s = (k, v) => [k, v, 'str'];
  const j = (k, v) => [k, v, 'json'];
  const b = Object.fromEntries(
    [
      'rt',
      'ops',
      'fal',
      'ttl',
      'nottl',
      'lazy',
      'burst',
      'mgmt',
      'mgmt2',
      'inc',
      'inch',
      'w',
      'wm',
      'wh',
      'wd',
      'wr',
      'nope',
    ].map(k => [k, bucketName(k)])
  );
  // Inject nodes are declared here; the tests fire them by id.
  const injects = [];
  const I = (to, ...props) => {
    const id = `${injects.length}`;
    injects.push(inject(id, to, props));
    return id;
  };

  const step = {
    rtMiss: I('get', s('key', 'nope')),
    rt1: I('put', s('key', 'k1'), j('payload', '{"n":1}')),
    rt2: I('put', s('key', 'k1'), j('payload', '{"n":2}')),
    rt3: I('put', s('key', 'k1'), j('payload', '{"n":3}')),
    rtK2: I('put', s('key', 'k2'), s('payload', 'x')),
    rtGet: I('get', s('key', 'k1')),
    rtGet2: I('get2', s('key', 'k1')),
    rtPlain: I('getplain', s('key', 'k1')),
    rtKeys: I('keys'),
    create: I(
      'ops',
      s('operation', 'create'),
      s('key', 'a'),
      s('payload', 'v1')
    ),
    createAgain: I(
      'ops',
      s('operation', 'create'),
      s('key', 'a'),
      s('payload', 'v')
    ),
    update: I(
      'ops',
      s('operation', 'update'),
      s('key', 'a'),
      s('payload', 'v2')
    ),
    updateMissing: I(
      'ops',
      s('operation', 'update'),
      s('key', 'zz'),
      s('payload', 'v')
    ),
    opsPut: I('ops', s('operation', 'put'), s('key', 'b'), s('payload', 'pb')),
    opsPutC: I('ops', s('operation', 'put'), s('key', 'c'), s('payload', 'pc')),
    opsConfigOp: I('ops', s('key', 'b')),
    purge: I('ops', s('operation', 'purge'), s('key', 'a')),
    unknownPut: I(
      'ops',
      s('operation', 'bogus'),
      s('key', 'a'),
      s('payload', 'v')
    ),
    getDeleted: I('opsget', s('key', 'b')),
    getPurged: I('opsget', s('key', 'a')),
    opsKeys: I('opskeys'),
    getKeysByMsg: I('opsget', s('operation', 'keys')),
    getUnknown: I('opsget', s('operation', 'bogus'), s('key', 'a')),
    cfg: I('cfg'),
    getCfg: I('getcfg'),
    topic: I('topic', s('topic', 'tk'), s('value', 'tv')),
    getPayload: I('getpayload', s('payload', 'tk')),
    noKeyPut: I(
      'ops',
      s('operation', 'put'),
      s('key', ''),
      s('payload', 'keep-me'),
      s('tag', 'kept')
    ),
    noKeyPut0: I(
      'ops',
      s('operation', 'put'),
      j('key', '0'),
      s('payload', 'keep-me'),
      s('tag', 'kept')
    ),
    noKeyGet: I('getpayload', j('payload', '0'), s('tag', 'kept')),
    noKeyGetMsg: I('get', s('payload', 'keep-me'), s('tag', 'kept')),
    ttlOver: I(
      'ttl',
      s('key', 'over'),
      s('payload', 'v'),
      s('markerTTL', '2h')
    ),
    ttlCfg: I('ttl', s('key', 'cfg'), s('payload', 'v')),
    ttlK: I('ttl6', s('key', 'k'), s('payload', 'v'), s('markerTTL', '1s')),
    ttlKeep: I('ttl6', s('key', 'keep'), s('payload', 'v')),
    noTtl: I('nottl', s('key', 'k'), s('payload', 'v')),
    lazy: I('lazy', s('key', 'k'), s('payload', 'x')),
    burst: I('burst', s('key', 'k'), s('payload', 'x')),
    lazyBig: I('lazy', s('key', 'big'), s('payload', '123456789')),
    mCreate: I(
      'mgmt',
      s('operation', 'bucket-create'),
      j('history', '4'),
      j('maxAge', '30'),
      s('storage', 'file'),
      j('bucketMarkerTTL', '2000')
    ),
    mCreateB2: I('mgmt', s('operation', 'bucket-create'), s('bucket', b.mgmt2)),
    mCreateAgain: I('mgmt', s('operation', 'bucket-create'), j('history', '5')),
    mCreateBad: I(
      'mgmt',
      s('operation', 'bucket-create'),
      s('bucket', b.mgmt2 + 'x'),
      j('replicas', '3')
    ),
    mInfo: I('mgmt'),
    mList: I('mgmt', s('operation', 'bucket-list')),
    mDelete: I('mgmt', s('operation', 'bucket-delete')),
    mNoName: I('mgmtnb', s('operation', 'bucket-create')),
    incKeys: I('inckeys'),
    incHist: I('inchist'),
    mInfoMissing: I('mgmt', s('operation', 'bucket-info'), s('bucket', b.nope)),
    mDeleteMissing: I(
      'mgmtnb',
      s('operation', 'bucket-delete'),
      s('bucket', b.nope)
    ),
    getMissing: I('getmissing', s('key', 'k')),
    noServerPut: I('noserver-put'),
    noServerGet: I('noserver-get'),
  };
  // Falsy and structured values, by what kv-put stores: [label, props, node, stored]
  const values = [
    ['zero', [j('payload', '0')], 'fal', '0'],
    ['false', [j('payload', 'false')], 'fal', 'false'],
    ['empty', [s('payload', '')], 'fal', ''],
    ['string', [s('payload', 'plain')], 'fal', 'plain'],
    ['object', [j('payload', '{"a":1}')], 'fal', '{"a":1}'],
    // BUG(T5): an object is stored as "[object Object]" without stringifyJSON.
    ['objectPlain', [j('payload', '{"a":1}')], 'falplain', '[object Object]'],
    ['bufferPlain', [['payload', '[104,105]', 'bin']], 'falplain', 'hi'],
    // BUG(T5): a Buffer is stored as its JSON form with stringifyJSON.
    [
      'buffer',
      [['payload', '[104,105]', 'bin']],
      'fal',
      '{"type":"Buffer","data":[104,105]}',
    ],
    // BUG(T5): a Uint8Array is stored as an index map with stringifyJSON ...
    ['u8', [], 'u8', '{"0":104,"1":105}'],
    // BUG(T5): ... and as comma-separated numbers without it.
    ['u8plain', [], 'u8plain', '104,105'],
  ];
  for (const [label, props, to] of values)
    step[`val-${label}`] = I(to, s('key', label), ...props);
  step.valNull = I('fal', s('key', 'null'), j('payload', 'null'));
  step.valMissing = I('fal', s('key', 'missing'));

  let startErrors;
  let initial; // events delivered when the seeded watchers start
  before(async () => {
    // The getters only open buckets, so every bucket they read exists first.
    await seed(b.rt);
    await seed(b.ops);
    await seed('settings'); // legacy example 03
    await seed(b.wm);
    await seed(b.wh);
    await seed(b.wd);
    await seed(b.wr, { history: 5 }, async kv => {
      for (const v of ['r1', 'r2', 'r3']) await kv.put('k', v);
    });
    await seed(b.w, { history: 5 }, async kv => {
      await kv.put('h', 'revision-1');
      await kv.put('h', 'revision-2');
    });
    await seed(b.inc, { history: 1 }, kv => kv.put('k1', 'a'));
    await seed(b.inch, { history: 1 }, kv => kv.put('k1', 'a'));
    // kv.get needs no consumer, but history does: only the durable below fits.
    const jsm = await jetstreamManager(nc);
    await jsm.consumers.add(`KV_${b.inch}`, { durable_name: 'hold' });
    const info = await jsm.streams.info(`KV_${b.inch}`);
    await jsm.streams.update(`KV_${b.inch}`, {
      ...info.config,
      max_consumers: 1,
    });
    const legacy = JSON.parse(
      fs.readFileSync(
        path.join(packageDir, 'test/fixtures/legacy/03-kv-store.json'),
        'utf8'
      )
    ).map(n => {
      if (n.type === 'nats-suite-server') return { ...n, server: nats.url };
      // The full msg on the debug nodes, so the test sees the baseline msg.
      if (n.type === 'debug') return { ...n, complete: 'true' };
      return n;
    });
    const flow = [
      ...['put', 'get'].flatMap(id => [
        {
          id: `n-c${id}`,
          type: 'complete',
          z: 'tab',
          scope: [`n-${id}`],
          uncaught: false,
          wires: [[`dbgc${id}`]],
        },
        {
          id: `dbgc${id}`,
          type: 'debug',
          z: 'tab',
          active: true,
          tosidebar: true,
          complete: 'true',
          wires: [],
        },
      ]),
      put('put', b.rt),
      get('get', b.rt, { includeHistory: true, historyLimit: 5 }),
      get('get2', b.rt, { includeHistory: true, historyLimit: 2 }),
      get('getplain', b.rt),
      get('keys', b.rt, { mode: 'keys' }),
      put('ops', b.ops, { operation: 'delete' }),
      get('opsget', b.ops, { includeHistory: true, historyLimit: 20 }),
      get('opskeys', b.ops, { mode: 'keys' }),
      put('cfg', b.ops, {
        keyFrom: 'config',
        key: 'ck',
        valueFrom: 'config',
        value: 'cv',
      }),
      put('topic', b.ops, { keyFrom: 'topic', valueFrom: 'msg' }),
      get('getpayload', b.ops, { keyFrom: 'payload' }),
      get('getcfg', b.ops, { keyFrom: 'config', key: 'ck' }),
      put('fal', b.fal),
      ...['u8', 'u8plain'].map(id => ({
        id: `n-${id}`,
        type: 'function',
        z: 'tab',
        func: 'msg.payload = new Uint8Array([104, 105]); return msg;',
        outputs: 1,
        wires: wire([id === 'u8' ? 'fal' : 'falplain']),
      })),
      put('falplain', b.fal, { stringifyJSON: false }),
      put('ttl', b.ttl, {
        operation: 'create',
        bucketMarkerTTL: 4000,
        createMarkerTTL: '1h',
      }),
      put('ttl6', b.ttl, {
        operation: 'create',
        bucketMarkerTTL: 4000,
        createMarkerTTL: '6s',
      }),
      put('nottl', b.nottl, { operation: 'create', createMarkerTTL: '1s' }),
      put('burst', b.burst),
      put('lazy', b.lazy, {
        history: 3,
        maxAge: 60,
        maxBytes: 100000,
        maxValueSize: 8,
        compression: true,
        storage: 'memory',
        bucketMarkerTTL: 5000,
      }),
      put('mgmt', b.mgmt, { operation: 'bucket-info', storage: 'memory' }),
      put('mgmtnb', '', {}),
      get('getmissing', b.nope),
      get('inckeys', b.inc, { mode: 'keys' }),
      get('inchist', b.inch, {
        keyFrom: 'config',
        key: 'k1',
        includeHistory: true,
        historyLimit: 5,
      }),
      watch('w', b.w, { watchPattern: 'h', watchInclude: 'history' }),
      watch('wpat', b.wm, { watchPattern: 'a.*, b.* ' }),
      watch('whdr', b.wh, { watchPattern: 'x', watchHeadersOnly: true }),
      watch('wdel', b.wd, { watchPattern: 'x', ignoreDeletes: true }),
      watch('wres', b.wr, { watchPattern: 'k', watchResumeFromRevision: 2 }),
      { ...put('noserver-put', b.rt), server: '' },
      { ...get('noserver-get', b.rt), server: '' },
      ...injects,
      ...legacy,
    ];
    // Waiters before the deploy: the seeded watchers deliver while it starts.
    initial = {
      w: record(
        m => m.bucket === b.w,
        m => m.revision === 2
      ),
      wr: record(
        m => m.bucket === b.wr,
        m => m.revision === 3
      ),
    };
    const legacyStart = red.lines.length;
    await deploy(flow, [
      initial.w.done,
      initial.wr.done,
      red.waitForStatus('kv-watch', st => st.text === 'watching'),
      watching('w'),
      watching('wpat'),
      watching('whdr'),
      watching('wdel'),
      watching('wres'),
      red.waitForStatus('n-noserver-put', s => s.text === 'no server'),
    ]);
    // The only startup errors are the two deliberate "no server" nodes.
    startErrors = red.lines
      .slice(legacyStart)
      .filter(
        l =>
          /\[error\]/.test(l) &&
          !/\[nats-suite-kv-(put|get):n-noserver-(put|get)\] NATS server configuration not selected/.test(
            l
          )
      );
  });

  const out = (m, ...keys) => keys.map(k => m[k]);
  const err = c => [c.error.message, c.error.code];

  test('put, get, and history', async () => {
    // Complete fires for the not-found get (a real result, not an error).
    const [, miss] = await Promise.all([
      red.waitForDebug(d => d.id === 'dbgcget' && d.msg.key === 'nope'),
      fire(step.rtMiss, m => m._notFound === true),
    ]);
    assert.deepEqual(out(miss, 'payload', 'key', 'operation', 'bucket'), [
      null,
      'nope',
      'GET',
      b.rt,
    ]);
    for (const [id, n] of [
      [step.rt1, 1],
      [step.rt2, 2],
      [step.rt3, 3],
    ]) {
      // Complete fires on the node that finished the put.
      const [, p] = await Promise.all([
        red.waitForDebug(d => d.id === 'dbgcput' && d.msg.revision === n),
        fire(id, m => m.operation === 'PUT'),
      ]);
      assert.deepEqual(out(p, 'key', 'revision', 'bucket', 'payload'), [
        'k1',
        n,
        b.rt,
        { n },
      ]);
    }
    await fire(step.rtK2, m => m.operation === 'PUT');
    const got = await fire(step.rtGet, m => m.operation === 'GET');
    assert.deepEqual(out(got, 'payload', 'key', 'revision', 'bucket'), [
      { n: 3 },
      'k1',
      3,
      b.rt,
    ]);
    assert.match(got.created, /^\d{4}-\d\d-\d\dT/);
    // History is oldest-first and complete.
    const hist = m => m._history.map(h => [h.revision, h.value, h.operation]);
    assert.deepEqual(hist(got), [
      [1, { n: 1 }, 'PUT'],
      [2, { n: 2 }, 'PUT'],
      [3, { n: 3 }, 'PUT'],
    ]);
    // historyLimit keeps the most recent revisions, oldest first.
    const lim = await fire(step.rtGet2, m => m.operation === 'GET');
    assert.deepEqual(hist(lim), [
      [2, { n: 2 }, 'PUT'],
      [3, { n: 3 }, 'PUT'],
    ]);
    const plain = await fire(step.rtPlain, m => m.operation === 'GET');
    assert.equal(plain._history, undefined);
    const keys = await fire(step.rtKeys, m => m.operation === 'LIST');
    assert.deepEqual([[...keys.payload].sort(), keys.count], [['k1', 'k2'], 2]);
  });

  test('operations: create, update, delete, purge, and msg.operation precedence', async () => {
    const created = await fire(step.create, m => m._created === true);
    assert.deepEqual(out(created, 'operation', 'key', 'revision', 'bucket'), [
      'PUT',
      'a',
      1,
      b.ops,
    ]);
    assert.deepEqual(err(await caught(step.createAgain, 'ops')), [
      'Error: Key already exists: a',
      undefined,
    ]);
    const updated = await fire(step.update, m => m._updated === true);
    assert.deepEqual(out(updated, 'revision', 'key'), [2, 'a']);
    assert.deepEqual(err(await caught(step.updateMissing, 'ops')), [
      'Error: Key does not exist: zz',
      undefined,
    ]);
    // The configured operation is "delete"; msg.operation "put" wins.
    const putB = await fire(step.opsPut, m => m.key === 'b');
    assert.deepEqual(out(putB, 'operation', 'revision'), ['PUT', 3]);
    await fire(step.opsPutC, m => m.key === 'c');
    // Without msg.operation the configured "delete" applies.
    const del = await fire(step.opsConfigOp, m => m._deleted === true);
    assert.deepEqual(out(del, 'operation', 'key', 'revision'), [
      'DEL',
      'b',
      undefined,
    ]);
    const purged = await fire(step.purge, m => m._purged === true);
    assert.deepEqual(out(purged, 'operation', 'key'), ['PURGE', 'a']);
    assert.deepEqual(err(await caught(step.unknownPut, 'ops')), [
      'Error: Unknown operation: bogus',
      undefined,
    ]);
    // BUG(T5): a deleted or purged key is not "not found": kv-get returns the
    // marker entry as a GET with an empty payload (the revision is the marker's).
    const gd = await fire(step.getDeleted, m => m.key === 'b');
    assert.deepEqual(out(gd, 'payload', 'operation', 'revision', '_notFound'), [
      '',
      'GET',
      5,
      undefined,
    ]);
    assert.deepEqual(
      gd._history.map(h => [h.operation, h.value]),
      [
        ['PUT', 'pb'],
        ['DEL', ''],
      ]
    );
    const gp = await fire(step.getPurged, m => m.key === 'a');
    assert.deepEqual(out(gp, 'payload', 'operation', '_notFound'), [
      '',
      'GET',
      undefined,
    ]);
    // Deleted and purged keys are not listed.
    const keys = await fire(step.opsKeys, m => m.operation === 'LIST');
    assert.deepEqual([keys.payload, keys.count], [['c'], 1]);
    // msg.operation also wins on kv-get.
    const byMsg = await fire(step.getKeysByMsg, m => m.operation === 'LIST');
    assert.equal(byMsg.count, 1);
    assert.deepEqual(err(await caught(step.getUnknown, 'opsget')), [
      'Error: Unknown operation: bogus',
      undefined,
    ]);
  });

  test('key and value sources, and the missing-key contract', async () => {
    const c = await fire(step.cfg, m => m.key === 'ck');
    assert.equal(c.operation, 'PUT');
    const gc = await fire(step.getCfg, m => m.key === 'ck');
    assert.equal(gc.payload, 'cv');
    const t = await fire(step.topic, m => m.key === 'tk');
    assert.equal(t.operation, 'PUT');
    const gp = await fire(step.getPayload, m => m.key === 'tk');
    assert.equal(gp.payload, 'tv');
    // A falsy key (empty, or a number 0) is "No key specified".
    // Catch gets the original msg.
    for (const [id, src] of [
      [step.noKeyPut, 'ops'],
      [step.noKeyPut0, 'ops'],
      [step.noKeyGet, 'getpayload'],
      [step.noKeyGetMsg, 'get'],
    ]) {
      const c = await caught(id, src);
      assert.deepEqual(
        [...err(c), c.tag, c.payload],
        [
          'Error: No key specified',
          undefined,
          'kept',
          id === step.noKeyGet ? 0 : 'keep-me',
        ],
        id
      );
    }
  });

  test('falsy and structured values (D23)', async () => {
    const kv = await kvOf(b.fal);
    for (const [label, , , stored] of values) {
      const p = await fire(step[`val-${label}`], m => m.key === label);
      assert.equal(p.operation, 'PUT', label);
      assert.equal((await kv.get(label)).string(), stored, label);
    }
    // null and a missing payload are rejected, not stored.
    for (const id of [step.valNull, step.valMissing])
      assert.deepEqual(err(await caught(id, 'fal')), [
        'Error: No value specified',
        undefined,
      ]);
    assert.equal(await kv.get('null'), null);
    assert.equal(await kv.get('missing'), null);
  });

  test('per-create TTL header and the disabled-TTL error', async () => {
    // The per-create TTL is the TTL of the VALUE (the Nats-TTL header), and
    // msg.markerTTL wins over the configured one. The bucket marker TTL is how
    // long the delete marker stays. The help text that calls the create TTL a
    // "marker TTL" is wrong (PLAN 9d); the property names stay.
    await fire(step.ttlOver, m => m._created === true);
    await fire(step.ttlCfg, m => m._created === true);
    const kv = await kvOf(b.ttl);
    const ttlOf = async key => (await kv.get(key)).sm.header.get('Nats-TTL');
    assert.deepEqual([await ttlOf('over'), await ttlOf('cfg')], ['2h', '1h']);
    assert.equal((await status(b.ttl)).markerTTL, 4000);
    // Without a bucket marker TTL the server rejects a per-create TTL.
    const c = await caught(step.noTtl, 'nottl');
    // BUG(T5): the server's api code (10166) is not carried to msg.error.code.
    assert.deepEqual(err(c), [
      'JetStreamApiError: per-message TTL is disabled',
      undefined,
    ]);
  });

  // The server removes an expired value some seconds after its TTL.
  test('per-create TTL expiry', { skip: localTier }, async () => {
    await fire(step.ttlK, m => m._created === true);
    const kv = await kvOf(b.ttl);
    // Observed at once, inside the 1 s expiry window.
    assert.equal((await kv.get('k')).operation, 'PUT');
    await fire(step.ttlKeep, m => m._created === true);
    await until(async () => (await kv.get('k'))?.operation === 'PURGE');
    // The config "6s" applies to the key without msg.markerTTL: still live
    // when "k" is gone, and gone later.
    assert.equal((await kv.get('keep')).operation, 'PUT');
    await until(async () => (await kv.get('keep'))?.operation === 'PURGE');
    // The marker goes after the bucket marker TTL.
    await until(async () => (await kv.get('k')) === null);
  });

  test('bucket creation options of kv-put', async () => {
    await fire(step.lazy, m => m.key === 'k');
    assert.deepEqual(await status(b.lazy), {
      history: 3,
      ttl: 60000,
      storage: 'memory',
      compression: true,
      markerTTL: 5000,
      maxBytes: 100000,
      maxValueSize: 8,
    });
    const big = await caught(step.lazyBig, 'lazy');
    assert.deepEqual(err(big), [
      'JetStreamApiError: message size exceeds maximum allowed',
      undefined,
    ]);
  });

  test('a burst of first messages creates the bucket once', async () => {
    const creates = [];
    const sub = nc.subscribe('$JS.API.STREAM.CREATE.>', {
      callback: (_, m) => creates.push(m.subject),
    });
    const n = 200;
    let seen = 0;
    const all = red.waitForDebug(d => d.id === 'dbg' && ++seen === n);
    await Promise.all(
      Array.from({ length: n }, () => red.inject(`i-${step.burst}`))
    );
    await all;
    sub.unsubscribe();
    assert.equal(creates.length, 1);
  });

  test('bucket operations', async () => {
    const created = await fire(step.mCreate, m => m.payload?.success === true);
    assert.deepEqual(created.payload, {
      operation: 'bucket-create',
      bucket: b.mgmt,
      success: true,
    });
    // msg options win over the node options (memory, history 10, no TTL).
    assert.deepEqual(await status(b.mgmt), {
      history: 4,
      ttl: 30000,
      storage: 'file',
      compression: false,
      markerTTL: 2000,
      maxBytes: -1,
      maxValueSize: -1,
    });
    // msg.bucket wins over the node bucket; without msg.storage the node's
    // "memory" applies.
    await fire(step.mCreateB2, m => m.payload?.bucket === b.mgmt2);
    assert.equal((await status(b.mgmt2)).storage, 'memory');
    // BUG(T5): bucket-create on an existing bucket succeeds and silently keeps
    // the old options (Kvm#create is create-or-open); history 5 is ignored.
    await fire(step.mCreateAgain, m => m.payload?.success === true);
    assert.equal((await status(b.mgmt)).history, 4);
    // A failing create goes out with msg.error and reaches Catch.
    const [failed, c] = await Promise.all([
      red.waitForDebug(d => d.id === 'dbg' && typeof d.msg.error === 'string'),
      red.waitForDebug(
        d => d.id === 'dbgc' && d.msg.error?.source?.id === 'n-mgmt'
      ),
      red.inject(`i-${step.mCreateBad}`),
    ]);
    assert.deepEqual(
      [failed.msg.error, c.msg.error.message],
      [
        'replicas > 1 not supported in non-clustered mode',
        'JetStreamApiError: replicas > 1 not supported in non-clustered mode',
      ]
    );
    // Info and list use the configured operation, or msg.operation.
    const info = await fire(
      step.mInfo,
      m => m.payload?.operation === 'bucket-info'
    );
    assert.deepEqual(info.payload, {
      operation: 'bucket-info',
      bucket: b.mgmt,
      values: 0,
      bytes: 0,
      markerTTL: 2000,
    });
    const list = await fire(step.mList, m => m.operation === 'BUCKET-LIST');
    assert.equal(list.count, list.payload.length);
    assert.ok(list.payload.some(x => x.name === b.mgmt));
    const del = await fire(step.mDelete, m => m.payload?.success === true);
    assert.deepEqual(del.payload, {
      operation: 'bucket-delete',
      bucket: b.mgmt,
      success: true,
    });
    await assert.rejects(async () => (await kvOf(b.mgmt)).status());
    assert.deepEqual(err(await caught(step.mNoName, 'mgmtnb')), [
      'Error: Bucket name required for operation',
      undefined,
    ]);
  });

  test('a missing bucket is BUCKET_NOT_FOUND and is never created', async () => {
    for (const [id, src] of [
      [step.getMissing, 'getmissing'],
      [step.mInfoMissing, 'mgmt'],
      [step.mDeleteMissing, 'mgmtnb'],
    ])
      assert.deepEqual(err(await caught(id, src)), [
        `Error: Bucket not found: ${b.nope}`,
        'BUCKET_NOT_FOUND',
      ]);
    await assert.rejects(async () => (await kvOf(b.nope)).status());
  });

  test('incomplete history and keys', async () => {
    await fire(step.incKeys, m => m.operation === 'LIST'); // the node caches the bucket
    await (await jetstreamManager(nc)).streams.delete(`KV_${b.inc}`);
    const k = await caught(step.incKeys, 'inckeys');
    // The consumer cannot be created: this pins the setup failure. An
    // iteration interrupted mid-way is not pinned (C6, no deterministic trigger).
    assert.deepEqual(
      [k.error.message, k.error.code],
      ['Error: KV keys incomplete: stream not found', 'KV_KEYS_INCOMPLETE']
    );
    const h = await caught(step.incHist, 'inchist');
    assert.deepEqual(
      [h.error.message, h.error.code],
      [
        'Error: KV history incomplete: maximum consumers limit reached',
        'KV_HISTORY_INCOMPLETE',
      ]
    );
  });

  test('missing server config reaches Catch with NO_SERVER_CONFIG', async () => {
    for (const [id, src] of [
      [step.noServerPut, 'noserver-put'],
      [step.noServerGet, 'noserver-get'],
    ])
      assert.equal((await caught(id, src)).error.code, 'NO_SERVER_CONFIG');
  });

  test('watch: events and options', async () => {
    // include "history" delivers the revisions that exist before the watch.
    assert.deepEqual(
      initial.w.log.map(m => [m.key, m.revision, m.payload, m.operation]),
      [
        ['h', 1, 'revision-1', 'PUT'],
        ['h', 2, 'revision-2', 'PUT'],
      ]
    );
    // resumeFromRevision 2 skips revision 1.
    assert.deepEqual(
      initial.wr.log.map(m => [m.revision, m.payload]),
      [
        [2, 'r2'],
        [3, 'r3'],
      ]
    );
    // A comma-separated pattern watches several keys; others are not delivered.
    const multi = record(
      m => m.bucket === b.wm,
      m => m.key === 'a.2'
    );
    const kvm = await kvOf(b.wm);
    await Promise.all([
      multi.done,
      (async () => {
        await kvm.put('a.1', '{"n":1}');
        await kvm.put('b.1', 'vb');
        await kvm.put('c.1', 'vc');
        await kvm.put('a.2', 'va');
      })(),
    ]);
    assert.deepEqual(
      multi.log.map(m => [m.key, m.payload, m.revision, m.operation]),
      [
        ['a.1', { n: 1 }, 1, 'PUT'],
        ['b.1', 'vb', 2, 'PUT'],
        ['a.2', 'va', 4, 'PUT'],
      ]
    );
    const first = multi.log[0];
    assert.deepEqual(
      [first.length, first._watchEvent, first.bucket, typeof first.created],
      [7, true, b.wm, 'string']
    );
    // headersOnly: no payload, but the real length.
    const value = 'this-value-has-a-known-length';
    const hdr = record(
      m => m.bucket === b.wh,
      () => true
    );
    await Promise.all([hdr.done, (await kvOf(b.wh)).put('x', value)]);
    assert.deepEqual(out(hdr.log[0], 'key', 'payload', 'length', 'operation'), [
      'x',
      null,
      value.length,
      'PUT',
    ]);
    // ignoreDeletes drops the DEL event.
    const del = record(
      m => m.bucket === b.wd,
      m => m.payload === 'v2'
    );
    const kvd = await kvOf(b.wd);
    await Promise.all([
      del.done,
      (async () => {
        await kvd.put('x', 'v1');
        await kvd.delete('x');
        await kvd.put('x', 'v2');
      })(),
    ]);
    assert.deepEqual(
      del.log.map(m => [m.operation, m.payload]),
      [
        ['PUT', 'v1'],
        ['PUT', 'v2'],
      ]
    );
  });

  test('legacy example 03 (1.0.1 payloads and watch events)', async () => {
    assert.deepEqual(startErrors, []);
    const watchEvents = record(
      m => m.bucket === 'settings' && m._watchEvent === true,
      m => m.operation === 'DEL',
      'debug-watch'
    );
    const fireLegacy = async (inj, dbg) =>
      (
        await Promise.all([
          red.waitForDebug(d => d.id === dbg),
          red.inject(inj),
        ])
      )[0];
    let put1, del;
    await Promise.all([
      watchEvents.done,
      (async () => {
        put1 = await fireLegacy('inject-kv-put', 'debug-put');
        del = await fireLegacy('inject-kv-delete', 'debug-delete');
      })(),
    ]);
    assert.deepEqual(
      out(put1.msg, 'payload', 'key', 'operation', 'bucket', 'revision'),
      [{ value: 5000, unit: 'ms' }, 'config.timeout', 'PUT', 'settings', 1]
    );
    assert.deepEqual(
      out(del.msg, 'key', 'operation', 'bucket', '_deleted', 'payload'),
      ['config.timeout', 'DEL', 'settings', true, undefined]
    );
    assert.deepEqual(
      watchEvents.log.map(m => [m.key, m.operation, m.revision, m.payload]),
      [
        ['config.timeout', 'PUT', 1, { value: 5000, unit: 'ms' }],
        ['config.timeout', 'DEL', 2, null],
      ]
    );
    // BUG(T5): the deleted key reads back as an empty GET, not "not found".
    const gotMsg = await fireLegacy('inject-kv-get', 'debug-get');
    assert.deepEqual(
      out(gotMsg.msg, 'payload', 'operation', 'revision', '_notFound'),
      ['', 'GET', 2, undefined]
    );
    const keys = await fireLegacy('inject-kv-keys', 'debug-keys');
    assert.deepEqual(out(keys.msg, 'payload', 'count', 'operation'), [
      [],
      0,
      'LIST',
    ]);
  });
});

describe('kv lifecycle', () => {
  let nats, red, nc;
  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir });
    nc = await connect({ servers: nats.url });
  });
  after(async () => {
    try {
      await nc?.close();
    } finally {
      try {
        await red?.stop();
      } finally {
        await nats?.stop();
      }
    }
  });
  afterEach(() => red.deploy([]));

  const flowOf = (url, nodes, extra = {}) => [
    { id: 'tab', type: 'tab', label: 'kv-lifecycle' },
    {
      id: 'srv',
      type: 'nats-suite-server',
      authMethod: 'none',
      enableTLS: false,
      reconnectTimeWait: 1000,
      timeout: 10000,
      pingInterval: 30000,
      maxPingOut: 3,
      server: url,
      ...extra,
    },
    {
      id: 'dbg',
      type: 'debug',
      z: 'tab',
      active: true,
      tosidebar: true,
      complete: 'true',
      wires: [],
    },
    {
      id: 'n-catch',
      type: 'catch',
      z: 'tab',
      scope: null,
      uncaught: false,
      wires: [['dbgc']],
    },
    {
      id: 'dbgc',
      type: 'debug',
      z: 'tab',
      active: true,
      tosidebar: true,
      complete: 'true',
      wires: [],
    },
    ...nodes,
  ];
  const watcher = (id, bucket, pattern) => ({
    id,
    type: 'nats-suite-kv-get',
    z: 'tab',
    server: 'srv',
    bucket,
    mode: 'watch',
    watchPattern: pattern,
    parseJSON: false,
    wires: [['dbg']],
  });
  const watching = id => red.waitForStatus(id, s => s.text === 'watching');

  test('redeploy: a watch node restarts cleanly', async () => {
    const bucket = bucketName('redeploy');
    const kv = await new Kvm(nc).create(bucket);
    const flow = () => flowOf(nats.url, [watcher('w1', bucket, '')]);
    await Promise.all([watching('w1'), red.deploy(flow())]);
    // The close handler waits for the watcher, so an immediate redeploy works.
    await red.deploy([]);
    await Promise.all([watching('w1'), red.deploy(flow())]);
    const [seen] = await Promise.all([
      red.waitForDebug(d => d.msg.key === 'probe'),
      kv.put('probe', 'value'),
    ]);
    assert.deepEqual(
      [seen.msg.key, seen.msg.operation, seen.msg.payload],
      ['probe', 'PUT', 'value']
    );
  });

  test('watch on a missing bucket waits, then starts when it exists', async () => {
    const bucket = bucketName('late');
    await Promise.all([
      red.waitForStatus('w1', s => s.text === 'waiting for bucket'),
      red.deploy(flowOf(nats.url, [watcher('w1', bucket, '')])),
    ]);
    // The retry runs every 5 s: no error was logged, it just keeps waiting.
    const [seen] = await Promise.all([
      red.waitForDebug(d => d.msg.key === 'late'),
      watching('w1'),
      (async () => (await new Kvm(nc).create(bucket)).put('late', 'value'))(),
    ]);
    assert.equal(seen.msg.payload, 'value');
  });

  test('partial redeploy: only the changed watcher restarts', async () => {
    const bucket = bucketName('partial');
    const kv = await new Kvm(nc).create(bucket);
    const flow = patternA =>
      flowOf(nats.url, [
        watcher('wa', bucket, patternA),
        watcher('wb', bucket, 'pb.*'),
      ]);
    await Promise.all([
      watching('wa'),
      watching('wb'),
      red.deploy(flow('pa.*')),
    ]);
    // Broker consumers by filter subject: the watchers' identities.
    const jsm = await jetstreamManager(nc);
    const consumers = async () => {
      const found = {};
      for await (const ci of jsm.consumers.list(`KV_${bucket}`)) {
        const filter = ci.config.filter_subject ?? ci.config.filter_subjects[0];
        (found[filter] ??= []).push(ci.name);
      }
      return found;
    };
    const f = pat => `$KV.${bucket}.${pat}`;
    const before = await consumers();
    assert.deepEqual(Object.keys(before).sort(), [f('pa.*'), f('pb.*')]);
    await Promise.all([watching('wa'), red.deploy(flow('pc.*'), 'nodes')]);
    // The unchanged watcher keeps its consumer (a restart would add a second
    // one); the changed watcher has one on the new subject.
    // BUG(T5): the stopped watcher's ephemeral consumer is not deleted on
    // close; the server removes it after its inactivity threshold.
    const after = await consumers();
    assert.deepEqual(after[f('pb.*')], before[f('pb.*')]);
    assert.equal(after[f('pc.*')].length, 1);
    // Both watchers deliver after the partial deploy.
    const [first, second] = await Promise.all([
      red.waitForDebug(d => d.msg.key === 'pc.x'),
      red.waitForDebug(d => d.msg.key === 'pb.x'),
      (async () => {
        await kv.put('pc.x', '2');
        await kv.put('pb.x', '3');
      })(),
    ]);
    assert.deepEqual([first.msg.key, second.msg.key], ['pc.x', 'pb.x']);
  });

  // A listener that accepts and never answers: no INFO, so the client hangs.
  const blackhole = async () => {
    const sockets = new Set();
    const srv = net.createServer(sock => {
      sockets.add(sock);
      sock.on('error', () => {});
    });
    await once(srv.listen(0, '127.0.0.1'), 'listening');
    return {
      accepted: () =>
        once(srv, 'connection', { signal: AbortSignal.timeout(10_000) }),
      url: `nats://127.0.0.1:${srv.address().port}`,
      close: async () => {
        for (const sock of sockets) sock.destroy();
        await once(srv.close(), 'close');
      },
    };
  };
  const deadPort = async () => {
    const srv = net.createServer();
    await once(srv.listen(0, '127.0.0.1'), 'listening');
    const { port } = srv.address();
    await once(srv.close(), 'close');
    return { url: `nats://127.0.0.1:${port}` };
  };
  // The close (an empty deploy) must finish inside its own deadline.
  const closeWithin = async ms => {
    const ac = new AbortController();
    try {
      await Promise.race([
        red.deploy([]),
        (async () => {
          await sleep(ms, undefined, { signal: ac.signal });
          throw new Error(`close took longer than ${ms} ms`);
        })(),
      ]);
    } finally {
      ac.abort();
    }
  };

  // The server node retries until the broker is reachable, so a watch start
  // and a put input stay pending; the close must not wait for them.
  for (const [label, listener] of [
    ['dead port', deadPort],
    ['blackhole socket', blackhole],
  ])
    test(`${label}: close is not held by a pending connect`, async () => {
      const target = await listener();
      const url = target.url ?? target;
      try {
        const nodes = [
          watcher('w1', bucketName('dead'), ''),
          {
            id: 'p1',
            type: 'nats-suite-kv-put',
            z: 'tab',
            server: 'srv',
            bucket: bucketName('dead'),
            operation: 'put',
            keyFrom: 'config',
            key: 'k',
            valueFrom: 'config',
            value: 'v',
            wires: [['dbg']],
          },
          {
            id: 'i1',
            type: 'inject',
            z: 'tab',
            props: [],
            once: false,
            wires: [['p1']],
          },
        ];
        // The connect timeout (30 s) is far above the close limit. Barriers: a
        // connect attempt is under way (the server status) and, for the
        // blackhole, the socket was accepted.
        await Promise.all([
          red.waitForStatus('srv', st =>
            /^(connecting|disconnected) \(/.test(st.text)
          ),
          target.accepted?.(),
          red.deploy(flowOf(url, nodes, { timeout: 30000 })),
        ]);
        await red.inject('i1');
        await closeWithin(5000);
      } finally {
        await target.close?.();
      }
    });
});
