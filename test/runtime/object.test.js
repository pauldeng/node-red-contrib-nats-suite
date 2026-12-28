'use strict';
// Runtime tests of nats-suite-object-get and nats-suite-object-put: a real
// Node-RED child, a real pinned NATS, ONE deploy for all non-lifecycle cases
// (a unique bucket per case), separate deploys for lifecycle cases.
//
// Old test -> requirement -> kept test (all in this file)
//   test/object-store.test.js (direct @nats-io/obj calls, no node):
//     create-or-open + putBlob headers + get + list -> 'put then get ...' (through the nodes)
//     bucket-info/list counts, num_deleted         -> 'bucket operations ...'
//     link / linkStore / link of a link rejected    -> 'link ...'
//     seal rejects a later put                      -> 'bucket operations ...'
//   test/runtime/upgrade.test.js 'Object Store: missing object and info fields'
//                                                  -> 'put then get ...' (info fields) and 'errors ...' (Object not found)
//   test/contracts-kv-object-service.test.js (object-get Catch on no name + Complete on list;
//     object-put Catch on no name + Complete on put) -> 'errors ...' and 'list, delete ... Complete'
//   test/contracts.test.js example 04 row          -> 'legacy example 04'
//   test/promotion.test.js bucket-create via msg    -> 'bucket operations ...' (msg.bucket wins)
// New: falsy matrix, msg precedence, watch events, a multi-chunk object (3 MiB with LOCAL_TIER=1), partial
// redeploy of a watcher, close against a dead port and a blackhole socket.
// Dropped (duplicate of a kept test): every direct-library case above; the
// editor-source checks are in editor-source.test.js.
// Elsewhere: connection-user ownership is in server.test.js, the shipped-example redeploy
//   in upgrade.test.js, the 1.0.1 example 05 row in contracts.test.js.
//
// msg.error.code: these nodes raise plain Errors (no code), so Catch is
// asserted by message and source id.
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { once } = require('node:events');
const { setTimeout: sleep } = require('node:timers/promises');
const fs = require('node:fs');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { connect } = require('@nats-io/transport-node');
const { Objm } = require('@nats-io/obj');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const packageDir = path.resolve(__dirname, '../..');
const uid = () => randomBytes(4).toString('hex');
const text = async obj => {
  const chunks = [];
  for await (const c of obj.data) chunks.push(c);
  return Buffer.concat(chunks);
};
// A listener that accepts TCP and never answers: a blackhole broker.
const blackhole = async () => {
  const sockets = new Set();
  const server = net.createServer(s => sockets.add(s));
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return {
    port: server.address().port,
    close: async () => {
      for (const s of sockets) s.destroy();
      server.close();
      await once(server, 'close');
    },
  };
};
// A port nobody listens on.
const deadPort = async () => {
  const server = net.createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  server.close();
  await once(server, 'close');
  return port;
};

describe('object-get and object-put', () => {
  let nats, red, nc, objm;

  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir });
    nc = await connect({ servers: nats.url });
    objm = new Objm(nc);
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
    server: url,
    authMethod: 'none',
    enableTLS: false,
    reconnectTimeWait: 1000,
    timeout: 10000,
    debug: false,
  });
  const base = (url = nats.url) => [
    { id: 'tab', type: 'tab', label: 'object' },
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
      wires: [['dbg']],
    },
  ];
  // Ids are prefixed: a property value equal to a node id breaks the flow.
  const node = (id, type, config, to = ['dbg']) => ({
    id: `n-${id}`,
    type,
    z: 'tab',
    server: 'srv',
    debug: false,
    storage: 'memory',
    ...config,
    wires: [
      to.map(t =>
        t === 'dbg' ? t : t.startsWith('x-') ? `dw-${t.slice(2)}` : `n-${t}`
      ),
    ],
  });
  const put = (id, bucket, config = {}, to) =>
    node(
      id,
      'nats-suite-object-put',
      {
        bucket,
        operation: 'put',
        nameFrom: 'msg',
        dataFrom: 'payload',
        ...config,
      },
      to
    );
  const get = (id, bucket, config = {}, to) =>
    node(
      id,
      'nats-suite-object-get',
      { bucket, operation: 'get', nameFrom: 'msg', ...config },
      to
    );
  // props: [name, value, valueType]
  const inject = (id, to, props) => ({
    id: `i-${id}`,
    type: 'inject',
    z: 'tab',
    props: props.map(([p, v, vt]) => ({ p, v, vt })),
    once: false,
    wires: [[`n-${to}`]],
  });
  const fn = (id, func, to = ['dbg']) => ({
    id: `n-${id}`,
    type: 'function',
    z: 'tab',
    func,
    outputs: 1,
    wires: [to.map(t => (t === 'dbg' ? t : `n-${t}`))],
  });
  const fire = async (id, pred) =>
    (
      await Promise.all([
        red.waitForDebug(d => d.id === 'dbg' && pred(d.msg)),
        red.inject(`i-${id}`),
      ])
    )[0].msg;
  // A success wait: a Catch message (msg.error) never matches.
  const pass = (id, pred) => fire(id, m => !m.error && pred(m));
  const err = (id, message) => m =>
    m.error?.source?.id === `n-${id}` &&
    m.error.message === `Error: ${message}`;
  // ---- the one deploy of the non-lifecycle cases ----
  const B = `b${uid()}`; // put/get/formats/precedence
  const L = `l${uid()}`; // list/delete
  const A = `a${uid()}`; // default bucket of the admin node
  const K = `k${uid()}`; // links
  const M = `m${uid()}`; // falsy matrix
  const G = `g${uid()}`; // large objects
  const W = `w${uid()}`; // watch
  const SZ_CI = 300 * 1024; // 3 chunks of 128 KiB
  const SZ_LOCAL = 3 * 1024 * 1024; // LOCAL_TIER=1 only
  const LOCAL = process.env.LOCAL_TIER === '1';
  const sizes = LOCAL ? [SZ_CI, SZ_LOCAL] : [SZ_CI];
  const T = `t${uid()}`; // target of the store link
  const kinds = [
    'null',
    'undef',
    'zero',
    'false',
    'empty',
    'buffer',
    'u8',
    'obj',
  ];
  // Every debug message from before the deploy on, for negative checks that end at a sentinel.
  const seen = [];
  before(async () => {
    void (async () => {
      try {
        await red.waitForDebug(d => {
          seen.push(d);
          return false;
        }, 600_000);
      } catch {
        // Node-RED stopped: the collector ends with the file.
      }
    })();
    // History for the includeHistory watcher: put before the watchers exist.
    await objm.create(T, { storage: 'memory' });
    const wstore = await objm.create(W, { storage: 'memory' });
    await wstore.putBlob({ name: 'old' }, Buffer.from('old'));
    const flow = [
      ...base(),
      put('put', B, { contentType: 'text/plain', description: 'd' }),
      get('get-str', B, { outputFormat: 'string' }),
      get('get-json', B, { outputFormat: 'json' }),
      get('get-buf', B, { outputFormat: 'buffer' }),
      get('get-cfg', B, {
        nameFrom: 'config',
        objectName: 'text',
        outputFormat: 'string',
      }),
      get('get-topic', B, { nameFrom: 'topic', outputFormat: 'string' }),
      inject('put-doc', 'put', [
        ['payload', '{"k":"v"}', 'json'],
        ['objectName', 'doc', 'str'],
        ['contentType', 'application/json', 'str'],
        ['metadata', '{"owner":"me"}', 'json'],
      ]),
      inject('put-text', 'put', [
        ['payload', 'plain', 'str'],
        ['objectName', 'text', 'str'],
        ['name', 'ignored', 'str'],
      ]),
      inject('get-doc-str', 'get-str', [['objectName', 'doc', 'str']]),
      inject('get-doc-json', 'get-json', [['objectName', 'doc', 'str']]),
      inject('get-doc-buf', 'get-buf', [['objectName', 'doc', 'str']]),
      inject('get-text-json', 'get-json', [['name', 'text', 'str']]),
      inject('get-text-cfg', 'get-cfg', [['objectName', 'ignored', 'str']]),
      inject('get-text-topic', 'get-topic', [['topic', 'text', 'str']]),
      // errors
      inject('put-noname', 'put', [
        ['payload', 'pl-put-noname', 'str'],
        ['topic', 'probe-put-noname', 'str'],
      ]),
      inject('put-nodata', 'put', [
        ['objectName', 'nodata', 'str'],
        ['topic', 'probe-put-nodata', 'str'],
      ]),
      inject('get-noname', 'get-str', [
        ['payload', 'pl-get-noname', 'str'],
        ['topic', 'probe-get-noname', 'str'],
      ]),
      inject('get-missing', 'get-str', [
        ['objectName', 'nope', 'str'],
        ['topic', 'probe-get-missing', 'str'],
      ]),
      inject('del-noname', 'put', [
        ['operation', 'delete', 'str'],
        ['payload', 'pl-del-noname', 'str'],
        ['topic', 'probe-del-noname', 'str'],
      ]),
      // falsy matrix: a function node builds the payload from msg.kind
      fn(
        'mk',
        `const v = { null: null, undef: undefined, zero: 0, false: false, empty: '', buffer: Buffer.from('bb'), u8: new Uint8Array([1, 2, 3]), obj: { a: 1 } };
         msg.payload = v[msg.kind]; msg.objectName = 'fm-' + msg.kind; return msg;`,
        ['fmput']
      ),
      put('fmput', M),
      ...kinds.map(k => inject(`fm-${k}`, 'mk', [['kind', k, 'str']])),
      // list, delete, Complete
      put('lput', L),
      node('list', 'nats-suite-object-get', { bucket: L, operation: 'list' }),
      {
        id: 'dbgc',
        type: 'debug',
        z: 'tab',
        active: true,
        tosidebar: true,
        complete: 'true',
        wires: [],
      },
      {
        id: 'n-comp',
        type: 'complete',
        z: 'tab',
        scope: ['n-list'],
        uncaught: false,
        wires: [['dbgc']],
      },
      {
        id: 'n-compput',
        type: 'complete',
        z: 'tab',
        scope: ['n-lput'],
        uncaught: false,
        wires: [['dbgc']],
      },
      inject('l-put-a', 'lput', [
        ['payload', 'aa', 'str'],
        ['objectName', 'a', 'str'],
      ]),
      inject('l-put-b', 'lput', [
        ['payload', 'b', 'str'],
        ['objectName', 'b', 'str'],
      ]),
      inject('l-del-a', 'lput', [
        ['operation', 'delete', 'str'],
        ['objectName', 'a', 'str'],
      ]),
      inject('l-list', 'list', [['payload', '', 'str']]),
      get('lget', L, { outputFormat: 'string' }),
      inject('l-get-a', 'lget', [['objectName', 'a', 'str']]),
      // bucket admin: the node's own bucket is A; msg.bucket wins
      put('admin', A),
      // seal and delete of a msg.bucket need a node with no configured bucket
      put('adminnb', ''),
      ...[
        ['create', { operation: 'bucket-create' }],
        ['info', { operation: 'bucket-info' }],
        ['list', { operation: 'bucket-list' }],
        ['seal', { operation: 'seal' }],
        ['delete', { operation: 'bucket-delete' }],
      ].map(([n, p]) =>
        inject(`ad-${n}`, /seal|delete/.test(n) ? 'adminnb' : 'admin', [
          ['operation', p.operation, 'str'],
          ['bucket', `x${A}`, 'str'],
          ...(n === 'create' ? [['storage', 'file', 'str']] : []),
        ])
      ),
      // a missing bucket: the getter and info/delete/seal open, never create
      get('getmiss', `n${A}`),
      inject('miss-get', 'getmiss', [['objectName', 'o', 'str']]),
      ...['bucket-info', 'bucket-delete', 'seal'].map(op =>
        inject(`miss-${op}`, op === 'bucket-info' ? 'admin' : 'adminnb', [
          ['operation', op, 'str'],
          ['bucket', `n${A}`, 'str'],
        ])
      ),
      inject('ad-put', 'admin', [
        ['payload', 'p', 'str'],
        ['objectName', 'o', 'str'],
        ['bucket', `x${A}`, 'str'],
      ]),
      // links
      put('kput', K),
      put('klink', K, { operation: 'link' }),
      inject('k-put', 'kput', [
        ['payload', 'link target', 'str'],
        ['objectName', 'target', 'str'],
      ]),
      inject('k-link', 'klink', [
        ['objectName', 'alias', 'str'],
        ['targetName', 'target', 'str'],
      ]),
      inject('k-link2', 'klink', [
        ['objectName', 'alias2', 'str'],
        ['targetName', 'alias', 'str'],
      ]),
      inject('k-both', 'klink', [
        ['objectName', 'x', 'str'],
        ['targetName', 'target', 'str'],
        ['targetBucket', K, 'str'],
      ]),
      inject('k-none', 'klink', [['objectName', 'x', 'str']]),
      inject('k-missing', 'klink', [
        ['objectName', 'x', 'str'],
        ['targetName', 'ghost', 'str'],
      ]),
      inject('k-store', 'klink', [
        ['objectName', 'whole', 'str'],
        ['targetBucket', T, 'str'],
      ]),
      get('kget', K, { outputFormat: 'string' }),
      inject('k-get', 'kget', [['objectName', 'alias', 'str']]),
      // 3 MiB: generated and verified inside Node-RED so the debug sidebar never sees the bytes
      fn(
        'bigmk',
        `const n = msg.n; const b = Buffer.alloc(n); for (let i = 0; i < n; i++) b[i] = i % 251; msg.payload = b; msg.objectName = 'big' + n; return msg;`,
        ['bigput']
      ),
      put('bigput', G),
      ...sizes.map(n =>
        inject(`big-put-${n}`, 'bigmk', [['n', String(n), 'num']])
      ),
      get('bigget', G, { outputFormat: 'buffer' }, ['bigchk']),
      fn(
        'bigchk',
        `const n = msg.n; let ok = msg.payload.length === n; for (let i = 0; ok && i < n; i++) ok = msg.payload[i] === i % 251;
         msg.payload = { ok, length: msg.payload.length, size: msg.size, chunks: msg.info.info.chunks }; return msg;`
      ),
      ...sizes.map(n =>
        inject(`big-get-${n}`, 'bigget', [
          ['objectName', `big${n}`, 'str'],
          ['n', String(n), 'num'],
        ])
      ),
      // watchers
      ...['all', 'nodel', 'hist'].map(w => ({
        id: `dw-${w}`,
        type: 'debug',
        z: 'tab',
        active: true,
        tosidebar: true,
        complete: 'true',
        wires: [],
      })),
      get('w-all', W, { operation: 'watch' }, ['x-all']),
      get('w-nodel', W, { operation: 'watch', watchIgnoreDeletes: true }, [
        'x-nodel',
      ]),
      get('w-hist', W, { operation: 'watch', watchIncludeHistory: true }, [
        'x-hist',
      ]),
      inject('w-put2', 'wput', [
        ['payload', 's', 'str'],
        ['objectName', 'sentinel', 'str'],
      ]),
      put('wput', W),
      inject('w-put', 'wput', [
        ['payload', 'new', 'str'],
        ['objectName', 'fresh', 'str'],
      ]),
      inject('w-meta', 'wput', [
        ['payload', 'h', 'str'],
        ['objectName', 'withheaders', 'str'],
        ['metadata', '{"m":"1","multi":["a","b"]}', 'json'],
      ]),
      inject('w-del', 'wput', [
        ['operation', 'delete', 'str'],
        ['objectName', 'fresh', 'str'],
      ]),
    ];
    await Promise.all([
      ...['w-all', 'w-nodel', 'w-hist'].map(id =>
        red.waitForStatus(`n-${id}`, s => s.text === 'watching')
      ),
      red.deploy(flow),
    ]);
  });

  test('put then get: formats, metadata, headers, info, name precedence', async () => {
    const stored = await pass(
      'put-doc',
      m => m.operation === 'PUT' && m.objectName === 'doc'
    );
    // msg.contentType wins over config; msg.metadata becomes headers; description stays config.
    assert.deepEqual(
      [
        stored.bucket,
        stored.size,
        stored.chunks,
        stored.info.headers,
        stored.info.info.description,
      ],
      [B, 9, 1, { 'content-type': 'application/json', owner: 'me' }, 'd']
    );
    const str = await pass(
      'get-doc-str',
      m =>
        m.operation === 'GET' &&
        m.objectName === 'doc' &&
        typeof m.payload === 'string'
    );
    assert.deepEqual(
      [
        str.payload,
        str.size,
        str.metadata,
        str.bucket,
        str.objectName,
        str.info.info.size,
        str.info.info.chunks,
        str.info.info.description,
        str.info.info.deleted,
      ],
      [
        '{"k":"v"}',
        9,
        { 'content-type': 'application/json', owner: 'me' },
        B,
        'doc',
        9,
        1,
        'd',
        false,
      ]
    );
    const direct0 = await (await objm.open(B)).info('doc');
    assert.deepEqual(
      ['name', 'bucket', 'revision', 'mtime', 'nuid', 'digest'].map(
        k => str.info.info[k]
      ),
      ['name', 'bucket', 'revision', 'mtime', 'nuid', 'digest'].map(
        k => direct0[k]
      )
    );
    assert.deepEqual(Object.keys(str.info.info).sort(), [
      'bucket',
      'chunks',
      'deleted',
      'description',
      'digest',
      'headers',
      'mtime',
      'name',
      'nuid',
      'options',
      'revision',
      'size',
    ]);
    const json = await pass(
      'get-doc-json',
      m =>
        m.operation === 'GET' &&
        m.objectName === 'doc' &&
        typeof m.payload === 'object'
    );
    assert.deepEqual(json.payload, { k: 'v' });
    const buf = await pass(
      'get-doc-buf',
      m => m.operation === 'GET' && m.payload?.type === 'Buffer'
    );
    assert.equal(Buffer.from(buf.payload.data).toString(), '{"k":"v"}');
    // The stored bytes and headers, read by an independent client.
    const os = await objm.open(B);
    const direct = await os.get('doc');
    assert.equal((await text(direct)).toString(), '{"k":"v"}');
    assert.equal(direct.info.headers.get('content-type'), 'application/json');

    // msg.objectName wins over msg.name; no msg.contentType means the config value.
    const plain = await pass(
      'put-text',
      m => m.operation === 'PUT' && m.objectName === 'text'
    );
    assert.deepEqual(plain.info.headers, { 'content-type': 'text/plain' });
    // json output falls back to the string when the data is not JSON; msg.name is the fallback name.
    const fallback = await pass(
      'get-text-json',
      m => m.operation === 'GET' && m.objectName === 'text'
    );
    assert.equal(fallback.payload, 'plain');
    // nameFrom config ignores msg.objectName; nameFrom topic reads msg.topic.
    const cfg = await pass(
      'get-text-cfg',
      m => m.operation === 'GET' && m.objectName === 'text'
    );
    const topic = await pass(
      'get-text-topic',
      m =>
        m.operation === 'GET' &&
        m.objectName === 'text' &&
        m.payload === 'plain' &&
        m.topic === 'text'
    );
    assert.deepEqual([cfg.payload, topic.payload], ['plain', 'plain']);
  });

  test('errors: Catch gets the msg; a missing object also reaches the output', async () => {
    const cases = [
      ['put-noname', 'put', 'No object name specified'],
      ['put-nodata', 'put', 'No data specified'],
      ['get-noname', 'get-str', 'No object name specified'],
      ['del-noname', 'put', 'No object name specified'],
    ];
    for (const [inj, id, message] of cases) {
      const caught = await fire(inj, err(id, message));
      // the original msg survives into Catch
      assert.deepEqual(
        [caught.topic, caught.payload],
        [`probe-${inj}`, inj === 'put-nodata' ? undefined : `pl-${inj}`]
      );
    }
    // 1.0.1 shape: msg.error (string) on the output and an Error on Catch.
    const [out, caught] = await Promise.all([
      red.waitForDebug(
        d => d.id === 'dbg' && d.msg.error === 'Object not found'
      ),
      red.waitForDebug(
        d => d.id === 'dbg' && err('get-str', 'Object not found: nope')(d.msg)
      ),
      red.inject('i-get-missing'),
    ]);
    assert.equal(out.msg.error, 'Object not found');
    assert.equal(caught.msg.error.message, 'Error: Object not found: nope');
    assert.deepEqual(
      [out.msg.topic, caught.msg.topic],
      ['probe-get-missing', 'probe-get-missing']
    );
  });

  test('falsy payload matrix of put (D23)', async () => {
    // Result of each payload kind: the stored bytes, or the error.
    // BUG(T5): a Uint8Array is JSON-stringified into {"0":1,...}, so its bytes are lost (D23 data corruption).
    const expected = {
      null: 'error: Error: No data specified',
      undef: 'error: Error: No data specified',
      zero: '0',
      false: 'false',
      empty: '',
      buffer: 'bb',
      u8: '{"0":1,"1":2,"2":3}',
      obj: '{"a":1}',
    };
    const results = {};
    for (const k of kinds) {
      const m = await fire(
        `fm-${k}`,
        m =>
          m.objectName === `fm-${k}` &&
          (m.operation === 'PUT' || m.error?.source?.id === 'n-fmput')
      );
      results[k] = m.operation === 'PUT' ? 'ok' : `error: ${m.error.message}`;
    }
    const os = await objm.open(M);
    const out = {};
    for (const k of kinds) {
      out[k] =
        results[k] === 'ok'
          ? (await text(await os.get(`fm-${k}`))).toString()
          : results[k];
    }
    assert.deepEqual(out, expected);
  });

  test('list, delete (msg.operation wins over config), and Complete', async () => {
    const puts = ['l-put-a', 'l-put-b'];
    for (const [i, id] of puts.entries()) {
      // done() was called: Complete fires for the put node with the same msg.
      const complete = red.waitForDebug(
        d =>
          d.id === 'dbgc' &&
          d.msg.complete?.source?.id === 'n-lput' &&
          d.msg.objectName === ['a', 'b'][i] &&
          d.msg.payload === ['aa', 'b'][i]
      );
      await Promise.all([
        complete,
        pass(id, m => m.operation === 'PUT' && m.objectName === ['a', 'b'][i]),
      ]);
    }
    // A headerless object: empty metadata, and the nested info equals the broker's.
    const headerless = await fire(
      'l-get-a',
      m => m.operation === 'GET' && !m.error
    );
    const direct = await (await objm.open(L)).info('a');
    assert.deepEqual(
      [
        headerless.metadata,
        headerless.info.headers,
        ...['name', 'bucket', 'revision', 'mtime'].map(
          k => headerless.info.info[k]
        ),
      ],
      [{}, {}, ...['name', 'bucket', 'revision', 'mtime'].map(k => direct[k])]
    );
    const done = red.waitForDebug(
      d => d.id === 'dbgc' && d.msg.complete?.source?.id === 'n-list'
    );
    // done() was called: Complete fired for the list node
    const [, listed] = await Promise.all([
      done,
      pass('l-list', m => m.operation === 'LIST'),
    ]);
    assert.deepEqual(
      [
        listed.count,
        listed.bucket,
        listed.payload.map(o => [o.name, o.size, o.chunks, o.metadata]),
      ],
      [
        2,
        L,
        [
          ['a', 2, 1, {}],
          ['b', 1, 1, {}],
        ],
      ]
    );
    const del = await pass('l-del-a', m => m.operation === 'DELETE');
    assert.deepEqual([del.objectName, del.success, del.bucket], ['a', true, L]);
    const after = await pass('l-list', m => m.operation === 'LIST');
    assert.deepEqual(
      after.payload.map(o => o.name),
      ['b']
    );
    const gone = await fire('l-get-a', m => m.error === 'Object not found');
    assert.equal(gone.objectName, 'a');
  });

  test('bucket operations: create, info, list, seal, delete; msg.bucket wins', async () => {
    const X = `x${A}`;
    const created = await pass(
      'ad-create',
      m => m.payload?.operation === 'bucket-create'
    );
    assert.deepEqual(created.payload, {
      operation: 'bucket-create',
      bucket: X,
      success: true,
    });
    // msg.storage wins over the configured memory storage.
    const os = await objm.open(X);
    assert.equal((await os.status()).storage, 'file');
    // msg.bucket does not apply to put: use a direct put into X
    await os.putBlob({ name: 'a' }, Buffer.from('a'));
    await os.putBlob({ name: 'b' }, Buffer.from('b'));
    await os.delete('a');
    const info = await pass(
      'ad-info',
      m => m.payload?.operation === 'bucket-info'
    );
    const state = (await os.status()).streamInfo.state;
    // objects counts objects (not stream messages); deleted reads num_deleted with a 0 default.
    assert.deepEqual(
      [
        info.payload.bucket,
        info.payload.objects,
        typeof info.payload.size,
        info.payload.deleted,
      ],
      [X, 1, 'number', state.num_deleted || 0]
    );
    const list = await pass('ad-list', m => m.operation === 'BUCKET-LIST');
    assert.deepEqual(list.payload.find(b => b.name === X)?.objects, 1);
    const sealed = await pass('ad-seal', m => m.payload?.operation === 'seal');
    assert.deepEqual([sealed.payload.sealed, sealed.payload.bucket], [true, X]);
    await assert.rejects(
      os.putBlob({ name: 'late' }, Buffer.from('x')),
      /seal/i
    );
    const removed = await pass(
      'ad-delete',
      m => m.payload?.operation === 'bucket-delete'
    );
    assert.equal(removed.payload.success, true);
    const after = await pass('ad-list', m => m.operation === 'BUCKET-LIST');
    assert.equal(
      after.payload.some(b => b.name === X),
      false
    );
  });

  test('a missing bucket is BUCKET_NOT_FOUND and is never created', async () => {
    for (const [inj, id] of [
      ['miss-get', 'getmiss'],
      ['miss-bucket-info', 'admin'],
      ['miss-bucket-delete', 'adminnb'],
      ['miss-seal', 'adminnb'],
    ]) {
      const caught = await fire(inj, err(id, `Bucket not found: n${A}`));
      assert.equal(caught.error.code, 'BUCKET_NOT_FOUND');
    }
    await assert.rejects(objm.open(`n${A}`));
  });

  test('link: same-store reads through, a link of a link and bad targets are errors, store link', async () => {
    await pass(
      'k-put',
      m => m.operation === 'PUT' && m.objectName === 'target'
    );
    const linked = await pass('k-link', m => m.operation === 'LINK');
    assert.deepEqual(
      [linked.objectName, linked.bucket, linked.info.info.name],
      ['alias', K, 'alias']
    );
    const through = await pass(
      'k-get',
      m => m.operation === 'GET' && m.objectName === 'alias'
    );
    assert.equal(through.payload, 'link target');
    await fire(
      'k-link2',
      m =>
        m.error?.source?.id === 'n-klink' && /is a link/i.test(m.error.message)
    );
    const both =
      'link requires exactly one of targetName (same-store link) or targetBucket (cross-store link)';
    await fire('k-both', err('klink', both));
    await fire('k-none', err('klink', both));
    await fire('k-missing', err('klink', 'Link target not found: ghost'));
    const store = await pass('k-store', m => m.operation === 'LINK');
    assert.deepEqual(
      [store.info.info.options.link.bucket, store.info.info.options.link.name],
      [T, undefined]
    );
  });

  for (const [label, n, skip] of [
    ['300 KiB', SZ_CI, false],
    ['3 MiB', SZ_LOCAL, LOCAL ? false : 'local tier'],
  ]) {
    test(`a ${label} object round-trips in chunks`, { skip }, async () => {
      const stored = await pass(
        `big-put-${n}`,
        m => m.operation === 'PUT' && m.objectName === `big${n}`
      );
      assert.equal(stored.size, n);
      assert.ok(stored.chunks > 1, `chunked, got ${stored.chunks}`);
      const checked = await pass(`big-get-${n}`, m => m.payload?.length === n);
      assert.deepEqual(checked.payload, {
        ok: true,
        length: n,
        size: n,
        chunks: stored.chunks,
      });
    });
  }

  test('watch: puts and deletes reach the watchers; ignoreDeletes and includeHistory differ', async () => {
    const on = (w, name, deleted) =>
      red.waitForDebug(
        d =>
          d.id === `dw-${w}` &&
          d.msg._watchEvent &&
          d.msg.objectName === name &&
          d.msg.deleted === deleted
      );
    const puts = (
      await Promise.all([
        on('all', 'fresh', false),
        on('nodel', 'fresh', false),
        on('hist', 'fresh', false),
        red.inject('i-w-put'),
      ])
    ).slice(0, 3);
    assert.deepEqual(
      [
        puts[0].msg.operation,
        puts[0].msg.size,
        puts[0].msg.metadata,
        puts[0].msg.info.name,
        puts[0].msg.bucket,
        puts[0].msg.isUpdate,
      ],
      ['WATCH', 3, {}, 'fresh', W, true]
    );
    const [del] = await Promise.all([
      on('all', 'fresh', true),
      on('hist', 'fresh', true),
      red.inject('i-w-del'),
    ]);
    assert.equal(del.msg.operation, 'WATCH');
    // The sentinel ends the negative check.
    // Watchers are independent consumers: wait for the sentinel on every one of them.
    await Promise.all([
      on('nodel', 'sentinel', false),
      on('all', 'sentinel', false),
      on('hist', 'sentinel', false),
      red.inject('i-w-put2'),
    ]);
    const events = w =>
      seen
        .filter(d => d.id === `dw-${w}` && d.msg._watchEvent)
        .map(d => `${d.msg.objectName}:${d.msg.deleted}`);
    assert.deepEqual(events('hist'), [
      'old:false',
      'fresh:false',
      'fresh:true',
      'sentinel:false',
    ]);
    assert.deepEqual(events('all'), [
      'fresh:false',
      'fresh:true',
      'sentinel:false',
    ]);
    assert.deepEqual(events('nodel'), ['fresh:false', 'sentinel:false']);
  });

  test('watch: an object with headers is a normal WATCH event and the watcher keeps running (T8 fix of BUG(T5))', async () => {
    // A watch event carries headers as a plain object; lib/headers.js reads both shapes.
    const [event] = await Promise.all([
      red.waitForDebug(
        d => d.msg?._watchEvent && d.msg.objectName === 'withheaders'
      ),
      red.inject('i-w-meta'),
    ]);
    assert.deepEqual(event.msg.metadata, { m: '1', multi: ['a', 'b'] });
    const dead = red.waitForStatus('n-w-all', s => s.fill === 'red', 1000); // allow-timer: bounded negative window
    await assert.rejects(dead, /timed out waiting for status/);
  });

  // ---- lifecycle: each case deploys its own flow ----
  describe('lifecycle', () => {
    test('partial redeploy moves a watcher to the new bucket and leaves the other node running', async () => {
      const [W1, W2] = [`p${uid()}`, `q${uid()}`];
      const flow = bucket => [
        ...base(),
        get('pw', bucket, { operation: 'watch' }),
        put('pput', W1),
        inject('p-put', 'pput', [
          ['payload', 'x', 'str'],
          ['objectName', 'o', 'str'],
        ]),
      ];
      const watching = () =>
        red.waitForStatus('n-pw', s => s.text === 'watching');
      // The getter only opens buckets: the watched ones exist first.
      await objm.create(W1);
      await objm.create(W2);
      await Promise.all([watching(), red.deploy(flow(W1))]);
      // Only n-pw changes: type "nodes" restarts just that node.
      await Promise.all([watching(), red.deploy(flow(W2), 'nodes')]);
      const events = [];
      // The collector outlives the whole test body (30 s deadline); a premature end is detected below.
      let collectorEnded;
      const collecting = (async () => {
        try {
          await red.waitForDebug(d => {
            if (d.msg._watchEvent)
              events.push(`${d.msg.bucket}/${d.msg.objectName}`);
            return false;
          }, 30_000);
        } catch (e) {
          collectorEnded = e.message;
        }
      })();
      const done = red.waitForDebug(
        d => d.id === 'dbg' && d.msg.objectName === 'end'
      );
      // The old bucket must not reach the new node; the sentinel ends the check.
      await (await objm.open(W1)).putBlob({ name: 'late' }, Buffer.from('x'));
      await (await objm.open(W2)).putBlob({ name: 'end' }, Buffer.from('x'));
      await done;
      // A stale W1 watcher is an independent consumer: keep observing after W2 delivered.
      await sleep(500); // allow-timer: bounded negative window, no event marks "no more events"
      assert.equal(collectorEnded, undefined, 'the collector stayed active');
      assert.deepEqual(events, [`${W2}/end`]);
      void collecting;
      // The untouched put node still has its connection.
      const out = await pass('p-put', m => m.operation === 'PUT');
      assert.equal(out.bucket, W1);
    });

    test('close finishes within the budget against a dead port and a blackhole socket', async () => {
      const hole = await blackhole();
      try {
        for (const url of [
          `nats://127.0.0.1:${await deadPort()}`,
          `nats://127.0.0.1:${hole.port}`,
        ]) {
          const flow = [
            ...base(url),
            get('cw', `c${uid()}`, { operation: 'watch' }),
            get('cg', `c${uid()}`),
            put('cp', `c${uid()}`),
            inject('c-put', 'cp', [
              ['payload', 'x', 'str'],
              ['objectName', 'o', 'str'],
            ]),
          ];
          await red.deploy(flow);
          // A pending put and a pending watch hold the connection attempt open.
          await red.inject('i-c-put');
          const started = performance.now();
          await red.deploy([]);
          const took = performance.now() - started;
          assert.ok(took < 3000, `${url}: close took ${Math.round(took)} ms`);
        }
      } finally {
        await hole.close();
      }
    });

    test('legacy example 04 (1.0.1): payloads and the Object not found error', async () => {
      const flow = JSON.parse(
        fs.readFileSync(
          path.join(packageDir, 'test/fixtures/legacy/04-object-store.json'),
          'utf8'
        )
      ).map(n =>
        n.type === 'nats-suite-server' ? { ...n, server: nats.url } : n
      );
      const deployed = red.lines.length;
      await red.deploy(flow);
      // No error log after the deploy (1.0.1 baseline).
      assert.deepEqual(
        red.lines.slice(deployed).filter(l => /\[error\]/.test(l)),
        []
      );
      const run = async (injectId, debugId, check) => {
        const [out] = await Promise.all([
          red.waitForDebug(d => d.id === debugId),
          red.inject(injectId),
        ]);
        check(out.msg);
      };
      await run('inject-put-object', 'debug-put', p =>
        assert.deepEqual(p, {
          app: 'MyApp',
          version: '1.0.0',
          settings: { theme: 'dark' },
        })
      );
      await run('inject-get-object', 'debug-get', p =>
        assert.deepEqual(p, {
          app: 'MyApp',
          version: '1.0.0',
          settings: { theme: 'dark' },
        })
      );
      await run('inject-delete-object', 'debug-delete', p =>
        assert.equal(p, '(undefined)')
      );
      // After the delete the get reports "Object not found": the msg carries msg.error and no payload, and the node logs the error.
      const [miss] = await Promise.all([
        red.waitForDebug(d => d.id === 'debug-get'),
        red.waitForLog(/Object not found: config\.json/, {
          after: red.lines.length,
        }),
        red.inject('inject-get-object'),
      ]);
      assert.equal(miss.msg, '(undefined)'); // no payload: the debug node shows the 1.0.1 placeholder
      await run('inject-list-objects', 'debug-list', p =>
        assert.deepEqual(p, [])
      );
    });
  });
});
