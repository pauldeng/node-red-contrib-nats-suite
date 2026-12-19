'use strict';
const { setTimeout: sleep } = require('node:timers/promises');
// Characterization of nats.js 3.4.0 behavior through the real nodes, so the
// 3.4.0 -> 3.5.0 upgrade shows exactly what changed. Expected values describe
// what 3.4.0 does today, not what is right. Plain data only.
const { describe, test, before, after, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { connect } = require('@nats-io/transport-node');
const { NoRespondersError } = require('@nats-io/nats-core');
const { Kvm } = require('@nats-io/kv');
const { Objm } = require('@nats-io/obj');
const { jetstream, jetstreamManager } = require('@nats-io/jetstream');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const uid = () => randomBytes(4).toString('hex');

describe('nats.js 3.4.0 characterization', () => {
  let nats, red, nc;

  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir: path.resolve(__dirname, '../..') });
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

  // Ids are prefixed: Node-RED treats a property value equal to a node id
  // (e.g. mode 'stats' and id 'stats') as a config-node dependency.
  // Remove the flow after each test: a deploy that reuses ids with new wires can crash Node-RED's rewire.
  afterEach(() => red.deploy([]));

  const baseFlow = () => [
    { id: 'tab', type: 'tab', label: 'upgrade' },
    {
      id: 'srv',
      type: 'nats-suite-server',
      server: nats.url,
      authMethod: 'none',
      enableTLS: false,
      tlsRejectUnauthorized: true,
      reconnectTimeWait: 1000,
      timeout: 10000,
      pingInterval: 30000,
      maxPingOut: 3,
      debug: false,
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
      wires: [['dbg']],
    },
  ];
  const wire = to => [to.map(t => (t === 'dbg' ? t : `n-${t}`))];
  // props: [name, value, valueType]; `to` lists node ids (without the prefix)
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
  // Register every waiter before the action (comms has no replay).
  const deploy = (flow, waits = []) =>
    Promise.all([...waits, red.deploy([...baseFlow(), ...flow])]);
  const green = id => red.waitForStatus(`n-${id}`, s => s.fill === 'green');
  // Inject and return the first debug msg matching each predicate.
  const fire = async (id, ...preds) =>
    (
      await Promise.all([
        ...preds.map(p => red.waitForDebug(d => p(d.msg))),
        red.inject(`i-${id}`),
      ])
    )
      .slice(0, preds.length)
      .map(d => d.msg);

  // Retry `fn` until it stops throwing, bounded by a deadline.
  const until = async (fn, ms = 10_000) => {
    const end = Date.now() + ms;
    for (;;) {
      try {
        return await fn();
      } catch (err) {
        if (Date.now() > end) throw err;
        await sleep(100); // allow-timer: retry pacing until the deadline, no event exists
      }
    }
  };
  // Broker-side readiness of a subscribe node: publish distinct `probe`
  // payloads from the test client until the node's output shows one of this
  // generation. Probes never match a later waiter (those match their payload).
  const probe = async (subj, gen) => {
    const seen = red.waitForDebug(
      d => d.msg?.payload === 'probe' && d.msg.gen === gen
    );
    const timer = setInterval(() => nc.publish(subj, 'probe'), 100); // allow-timer: re-publish until the subscription exists, no broker event
    try {
      await seen;
    } finally {
      clearInterval(timer);
    }
  };

  test('KV: history and keys', async () => {
    const bucket = `kv${uid()}`;
    const kvOpts = {
      history: 10,
      ttl: 0,
      compression: false,
      replicas: 1,
      storage: 'file',
    };
    const kv = await new Kvm(nc).create(bucket, kvOpts);
    for (const v of ['a', 'b', 'c']) await kv.put('k1', v);
    await kv.put('k2', 'x');
    const get = (id, historyLimit) =>
      node(id, 'nats-suite-kv-get', {
        bucket,
        mode: 'get',
        keyFrom: 'config',
        key: 'k1',
        includeHistory: true,
        historyLimit,
      });
    await deploy([
      inject('1', 'full', [['topic', 't', 'str']]),
      get('full', 5),
      inject('2', 'lim', [['topic', 't', 'str']]),
      get('lim', 2),
      inject('3', 'keys', [['topic', 't', 'str']]),
      node('keys', 'nats-suite-kv-get', { bucket, mode: 'keys' }),
    ]);
    const [full] = await fire('1', m => m.operation === 'GET');
    assert.deepEqual(
      [full.payload, full.key, full.operation, full.revision, full.bucket],
      ['c', 'k1', 'GET', 3, bucket]
    );
    // History is oldest-first and complete.
    const hist = m => m._history.map(h => [h.revision, h.value, h.operation]);
    assert.deepEqual(hist(full), [
      [1, 'a', 'PUT'],
      [2, 'b', 'PUT'],
      [3, 'c', 'PUT'],
    ]);
    const [lim] = await fire('2', m => m.operation === 'GET');
    // Stopping at historyLimit is a success, not an error.
    assert.deepEqual(hist(lim), [
      [1, 'a', 'PUT'],
      [2, 'b', 'PUT'],
    ]);
    const [keys] = await fire('3', m => m.operation === 'LIST');
    assert.deepEqual([[...keys.payload].sort(), keys.count], [['k1', 'k2'], 2]);
  });

  test('KV keys: stream deleted after the bucket was opened', async () => {
    const bucket = `kv${uid()}`;
    const kv = await new Kvm(nc).create(bucket, {
      history: 1,
      ttl: 0,
      compression: false,
      replicas: 1,
      storage: 'file',
    });
    await kv.put('k1', 'a');
    await deploy([
      inject('1', 'keys', [['topic', 't', 'str']]),
      node('keys', 'nats-suite-kv-get', { bucket, mode: 'keys' }),
    ]);
    await fire('1', m => m.operation === 'LIST'); // the node now caches the bucket
    await (await jetstreamManager(nc)).streams.delete(`KV_${bucket}`);
    const [caught] = await fire('1', m => typeof m.error === 'object');
    // Consumer creation fails (the stream is gone before the iterator starts), so
    // this pins the setup failure, not an error in the middle of the iteration:
    // an interrupted iteration is not pinned (no deterministic trigger; T3 gap).
    // Asserted: the error reaches Catch with the stable code.
    assert.deepEqual(
      [caught.error.message, caught.error.code, caught.error.source.id],
      [
        'Error: KV keys incomplete: stream not found',
        'KV_KEYS_INCOMPLETE',
        'n-keys',
      ]
    );
  });

  test('KV history: consumer cannot be created fails instead of warning', async () => {
    const bucket = `kv${uid()}`;
    const kv = await new Kvm(nc).create(bucket, {
      history: 1,
      ttl: 0,
      compression: false,
      replicas: 1,
      storage: 'file',
    });
    await kv.put('k1', 'a');
    // kv.get succeeds (no consumer), but history needs a consumer and the
    // stream allows only the durable one created here (error 10026).
    const jsm = await jetstreamManager(nc);
    await jsm.consumers.add(`KV_${bucket}`, { durable_name: 'hold' });
    const info = await jsm.streams.info(`KV_${bucket}`);
    await jsm.streams.update(`KV_${bucket}`, {
      ...info.config,
      max_consumers: 1,
    });
    await deploy([
      inject('1', 'hist', [['topic', 't', 'str']]),
      node('hist', 'nats-suite-kv-get', {
        bucket,
        mode: 'get',
        keyFrom: 'config',
        key: 'k1',
        includeHistory: true,
        historyLimit: 5,
      }),
    ]);
    const [caught] = await fire('1', m => typeof m.error === 'object');
    assert.deepEqual(
      [caught.error.code, caught.error.source.id, caught.error.message],
      [
        'KV_HISTORY_INCOMPLETE',
        'n-hist',
        'Error: KV history incomplete: maximum consumers limit reached',
      ]
    );
  });

  test('Object Store: missing object and info fields', async () => {
    const bucket = `os${uid()}`;
    const os = await new Objm(nc).create(bucket, {
      storage: 'file',
      replicas: 1,
      compression: false,
    });
    await os.putBlob(
      { name: 'o1', description: 'd', headers: undefined },
      new TextEncoder().encode('hello')
    );
    const get = (id, objectName) =>
      node(id, 'nats-suite-object-get', {
        bucket,
        operation: 'get',
        nameFrom: 'config',
        objectName,
        outputFormat: 'string',
      });
    await deploy([
      inject('1', 'ok', [['topic', 't', 'str']]),
      get('ok', 'o1'),
      inject('2', 'miss', [['topic', 't', 'str']]),
      get('miss', 'nope'),
    ]);
    const [ok] = await fire('1', m => m.operation === 'GET');
    const { info } = ok.info; // msg.info wraps ObjectInfo: { info, hdrs, headers }
    assert.deepEqual(Object.keys(info).sort(), [
      'bucket',
      'chunks',
      'deleted',
      'description',
      'digest',
      'mtime',
      'name',
      'nuid',
      'options',
      'revision',
      'size',
    ]);
    assert.deepEqual(
      [
        ok.payload,
        ok.size,
        ok.metadata,
        ok.info.headers,
        info.name,
        info.bucket,
        info.size,
        info.chunks,
        info.description,
        info.deleted,
        info.revision,
      ],
      ['hello', 5, {}, {}, 'o1', bucket, 5, 1, 'd', false, 2]
    );
    assert.equal(info.mtime, (await os.info('o1')).mtime);
    const [out, caught] = await fire(
      '2',
      m => typeof m.error === 'string',
      m => typeof m.error === 'object'
    );
    // The failure goes to the output (msg.error string) and to Catch (error object).
    assert.equal(out.error, 'Object not found');
    assert.deepEqual(
      [caught.error.message, caught.error.source.id],
      ['Error: Object not found: nope', 'n-miss']
    );
  });

  test('publish requestMany: timer with two replies, and no responders', async () => {
    const subj = `rm.${uid()}`;
    const noSubj = `rm.${uid()}`;
    const sub = nc.subscribe(subj, {
      callback: (_e, m) => {
        m.respond('r1');
        setTimeout(() => m.respond('r2'), 300); // later than requestManyStall
      },
    });
    await nc.flush();
    const rm = (id, datapointid, requestManyMaxWait) =>
      node(id, 'nats-suite-publish', {
        mode: 'requestMany',
        dataformat: 'string',
        datapointid,
        requestManyStrategy: 'timer',
        requestManyStall: 200,
        requestManyMaxWait,
      });
    try {
      await deploy(
        [
          inject('1', 'two', [['payload', 'q', 'str']]),
          rm('two', subj, 1000),
          inject('2', 'none', [['payload', 'q', 'str']]),
          rm('none', noSubj, 10_000),
        ],
        [green('two'), green('none')]
      );
      const [[two], status] = await Promise.all([
        fire('1', m => m.replyCount !== undefined),
        red.waitForStatus('n-two', s => /replies/.test(s.text)),
      ]);
      // The timer strategy waits the full maxWait (hard limit) and keeps
      // replies that arrive after the stall time; the node-reported elapsed
      // time excludes the 2000 ms default.
      const ms = Number(status.text.match(/\((\d+)ms\)/)[1]);
      assert.deepEqual(
        [
          two.payload,
          two.replyCount,
          two.replies.map(r => r.payload),
          two.error,
        ],
        [['r1', 'r2'], 2, ['r1', 'r2'], undefined]
      );
      assert.ok(ms >= 900 && ms < 1800, `elapsed ${ms}`);
      const t = Date.now();
      const [none] = await fire(
        '2',
        m => m.replyCount !== undefined || m.error
      );
      // Nobody responds: fails fast with the server's no-responders status,
      // far below the configured 10 s maximum.
      const noneMs = Date.now() - t;
      assert.deepEqual(none.error, {
        message: `no responders: '${noSubj}'`,
        code: 'REQUEST_MANY_FAILED',
      });
      assert.equal(none.replyCount, undefined);
      assert.ok(noneMs < 5000, `elapsed ${noneMs}`);
    } finally {
      sub.unsubscribe();
    }
  });

  test('stream direct get: missing sequence and no responder', async () => {
    const stream = `S${uid()}`;
    const plain = `P${uid()}`; // no allow_direct: the direct-get request has no responder
    const jsm = await jetstreamManager(nc);
    await jsm.streams.add({
      name: stream,
      subjects: [`${stream}.>`],
      allow_direct: true,
    });
    await jsm.streams.add({ name: plain, subjects: [`${plain}.>`] });
    const js = jetstream(nc);
    await js.publish(`${stream}.a`, 'one');
    await js.publish(`${plain}.a`, 'one');
    const dg = (id, streamName, seq) => [
      inject(id, id, [['seq', String(seq), 'num']]),
      node(id, 'nats-suite-stream-consumer', {
        streamName,
        consumerName: `c${id}`,
        operation: 'get-message',
        useDirectGet: true,
        dataformat: 'auto',
      }),
    ];
    await deploy([
      ...dg('hit', stream, 1),
      ...dg('miss', stream, 999),
      ...dg('nores', plain, 1),
    ]);
    const [hit] = await fire('hit', m => m.operation === 'get-message');
    assert.deepEqual(
      [hit.payload, hit.sequence, hit.stream, hit.subject],
      ['one', 1, stream, `${stream}.a`]
    );
    // 3.4.0 returns null for a missing sequence; the node turns that into an
    // Error that reaches Catch (a normal output is not asserted absent).
    const [missCaught] = await fire('miss', m => typeof m.error === 'object');
    assert.deepEqual(
      [missCaught.seq, missCaught.error.message, missCaught.error.source.id],
      [999, 'Error: No message found for the given query', 'n-miss']
    );
    // No responder (503): the exception path sends msg.error (string) to the
    // output and the Error to Catch.
    const [out, caught] = await fire(
      'nores',
      m => typeof m.error === 'string',
      m => typeof m.error === 'object'
    );
    assert.deepEqual(
      [
        out.error,
        caught.error.message,
        caught.error.source.id,
        caught.error.code,
      ],
      [
        `no responders: '$JS.API.DIRECT.GET.${plain}'`,
        `RequestError: no responders: '$JS.API.DIRECT.GET.${plain}'`,
        'n-nores',
        'NO_RESPONDERS',
      ]
    );
  });

  test('subscribe: an error in the message callback reaches Catch', async () => {
    const subj = `cb.${uid()}`;
    await deploy([
      node('sub', 'nats-suite-subscribe', {
        dataformat: 'json',
        datapointid: subj,
        subscriptionMode: 'static',
        queueGroup: '',
      }),
    ]);
    // Re-publish invalid JSON until the subscription exists and the callback fails.
    const caught = red.waitForDebug(d => typeof d.msg?.error === 'object');
    const timer = setInterval(() => nc.publish(subj, 'not json'), 100); // allow-timer: re-publish until the subscription exists, no broker event
    let msg;
    try {
      ({ msg } = await caught);
    } finally {
      clearInterval(timer);
    }
    // (msg.error.message is '[object Object]' today: the node passes a plain object to node.error.)
    assert.deepEqual(
      [msg.error.code, msg.error.source.id, msg.topic],
      ['JSON_PARSE_ERROR', 'n-sub', subj]
    );
  });

  // True when the waiter ran into its own deadline; any other failure rethrows.
  const timedOut = async promise => {
    try {
      await promise;
      return false;
    } catch (err) {
      assert.match(err.message, /^timed out waiting for/);
      return true;
    }
  };
  const svc = (id, name, cfg) =>
    node(id, 'nats-suite-service', {
      mode: 'service',
      serviceName: name,
      serviceVersion: '1.0.0',
      endpoint: 'process',
      autoStart: true,
      ...cfg,
    });

  test('service: an endpoint under $SRV is a deploy-time error; manual start reaches Catch', async () => {
    const name = `svc${uid()}`;
    const okName = `${name}ok`;
    const reservedText = s => s.text === '$SRV is reserved';
    // Deploy: red status and a log line; no auto-start, no Catch.
    const [s1, s2] = await deploy(
      [
        svc('srv1', name, { endpointSubject: '$SRV.PING' }),
        svc('srv2', name, { groupSubject: '$SRV', endpointSubject: 'x' }),
        // Positive case: the effective subject 'orders.$SRV.PING' is valid.
        svc('srv3', okName, {
          groupSubject: 'orders',
          endpointSubject: '$SRV.PING',
        }),
        inject('1', 'srv1', [['operation', 'start', 'str']]),
      ],
      [
        red.waitForStatus('n-srv1', reservedText),
        red.waitForStatus('n-srv2', reservedText),
        red.waitForLog(/endpoint subject '\$SRV\.PING' is invalid/),
        red.waitForLog(/endpoint subject '\$SRV\.x' is invalid/),
        red.waitForStatus('n-srv3', s => s.text === `${okName} (running)`),
      ]
    );
    assert.deepEqual([s1.fill, s2.fill], ['red', 'red']);
    // Manual start: Catch gets the code; the status does not change.
    const repainted = red.waitForStatus(
      'n-srv1',
      s => !reservedText(s),
      1000 // allow-timer: bounded negative assertion
    );
    const [manual] = await Promise.all([
      red.waitForDebug(
        d =>
          d.msg.error?.code === 'SERVICE_SUBJECT_RESERVED' &&
          d.msg.error.source.id === 'n-srv1'
      ),
      red.inject('i-1'),
    ]);
    assert.equal(manual.msg.operation, 'start');
    assert.ok(await timedOut(repainted));
    // The reserved service did not register: INFO has no responders.
    await assert.rejects(
      nc.request(`$SRV.INFO.${name}`, '', { timeout: 1000 }),
      err => err.cause instanceof NoRespondersError
    );
    const info = await nc.request(`$SRV.INFO.${okName}`, '', { timeout: 1000 });
    assert.deepEqual(
      info.json().endpoints.map(e => e.subject),
      ['orders.$SRV.PING']
    );
  });

  test('service: auto-start and an immediate manual start create one service', async () => {
    const name = `svc${uid()}`;
    await deploy([
      svc('srv', name, {}),
      inject('1', 'srv', [['operation', 'start', 'str']]),
    ]);
    // Fire before the connection is ready, so both starts overlap.
    await Promise.all([
      red.waitForStatus('n-srv', s => s.text === `${name} (running)`),
      red.inject('i-1'),
    ]);
    const info = await nc.request(`$SRV.INFO.${name}`, '', { timeout: 1000 });
    assert.equal(info.json().name, name);
    // Redeploy stops the node: an orphaned second instance would still answer.
    await red.deploy([]);
    await assert.rejects(
      nc.request(`$SRV.INFO.${name}`, '', { timeout: 1000 }),
      err => err.cause instanceof NoRespondersError
    );
  });

  test('service: error reply seen by a real requester, and stats', async () => {
    const name = `svc${uid()}`;
    await deploy([
      node(
        'svc',
        'nats-suite-service',
        {
          mode: 'service',
          serviceName: name,
          serviceVersion: '1.0.0',
          endpoint: 'process',
          autoStart: true,
        },
        ['fn']
      ),
      {
        id: 'n-fn',
        type: 'function',
        z: 'tab',
        func: "if (msg.payload === 'fail') msg.respondError('boom', 'E42'); else msg.respond('fine'); return null;",
        outputs: 1,
        wires: [[]],
      },
      inject('1', 'stats', [['payload', '', 'str']]),
      node('stats', 'nats-suite-service', {
        mode: 'stats',
        discoveryFilter: name,
      }),
    ]);
    // Readiness through discovery ($SRV.INFO), which leaves the endpoint counters unchanged.
    await until(async () => {
      const info = (
        await nc.request(`$SRV.INFO.${name}`, '', { timeout: 1000 })
      ).json();
      assert.equal(info.endpoints[0].name, 'process');
    });
    const bad = await nc.request(`${name}.process`, 'fail', { timeout: 5000 });
    const ok = await nc.request(`${name}.process`, 'go', { timeout: 5000 });
    const hdr = m =>
      m.headers ? [...m.headers].map(([k, v]) => [k, v]) : null;
    // The node replies with its own JSON body: no Nats-Service-Error headers.
    assert.deepEqual(
      [bad.string(), hdr(bad)],
      ['{"error":"boom","code":"E42"}', null]
    );
    assert.deepEqual([ok.string(), hdr(ok)], ['fine', null]);
    const [st] = await fire('1', m => m.operation === 'stats');
    // Library stats count both requests but not the node's own error reply.
    const ep = st.payload[0].endpoints[0];
    assert.deepEqual(
      [st.count, st.payload[0].name, ep.name, ep.num_requests, ep.num_errors],
      [1, name, 'process', 2, 0]
    );
  });

  test('redeploy: the new generation receives the message', async () => {
    // Asserted: up to a sentinel, the new generation delivers the message once.
    // Not asserted: that the old subscription was removed (needs broker-side
    // subscription counts; T5-subscribe). Native reconnect moves to T5-server:
    // `docker restart` reassigns the OS-assigned host port.
    const subj = `rd.${uid()}`;
    const flow = gen => [
      node(
        'sub',
        'nats-suite-subscribe',
        {
          dataformat: 'auto',
          datapointid: subj,
          subscriptionMode: 'static',
          queueGroup: '',
        },
        ['gen']
      ),
      {
        id: 'n-gen',
        type: 'change',
        z: 'tab',
        rules: [{ t: 'set', p: 'gen', pt: 'msg', to: gen, tot: 'str' }],
        wires: [['dbg']],
      },
    ];
    // Publish `payload`, then a sentinel; return everything seen up to it.
    const send = async payload => {
      const seen = [];
      const end = red.waitForDebug(d => {
        seen.push(d.msg);
        return d.msg?.payload === 'end';
      });
      nc.publish(subj, payload);
      nc.publish(subj, 'end');
      await end;
      return seen.filter(m => m.payload === payload).map(m => m.gen);
    };
    await deploy(flow('1'));
    await probe(subj, '1');
    assert.deepEqual(await send('one'), ['1']);
    await deploy(flow('2'));
    await probe(subj, '2');
    assert.deepEqual(await send('two'), ['2']);
  });

  // msg.payload values built in a function node (inject cannot make most of them).
  const values = {
    zero: '0',
    false: 'false',
    empty: "''",
    null: 'null',
    undef: 'undefined',
    emptyBuffer: 'Buffer.alloc(0)',
    buffer: "Buffer.from('ab')",
    u8: 'new Uint8Array([1, 2])',
    object: '({ a: 1 })',
    string: "'s'",
  };

  test('payload matrix: publish and stream-publisher (D23)', async () => {
    const id = uid();
    const stream = `S${id}`;
    await (
      await jetstreamManager(nc)
    ).streams.add({ name: stream, subjects: [`fy.${id}.>`] });
    const pubs = ['string', 'json', 'buffer', 'stream'];
    const flow = [
      {
        id: 'n-fn',
        type: 'function',
        z: 'tab',
        func: `msg.payload = ({ ${Object.entries(values).map(([k, v]) => `${k}: () => ${v}`)} })[msg.topic](); return msg;`,
        outputs: 1,
        wires: [pubs.map(p => `n-pub-${p}`)],
      },
    ];
    for (const p of pubs) {
      const cfg =
        p === 'stream'
          ? {
              streamName: stream,
              defaultSubject: `fy.${id}.stream`,
              subjects: `fy.${id}.>`,
            }
          : { mode: 'publish', dataformat: p, datapointid: `fy.${id}.${p}` };
      flow.push(
        node(
          `pub-${p}`,
          p === 'stream' ? 'nats-suite-stream-publisher' : 'nats-suite-publish',
          cfg,
          [`via-${p}`]
        ),
        {
          id: `n-via-${p}`,
          type: 'change',
          z: 'tab',
          rules: [{ t: 'set', p: 'via', pt: 'msg', to: p, tot: 'str' }],
          wires: [['dbg']],
        }
      );
    }
    for (const k of Object.keys(values))
      flow.push(inject(k, 'fn', [['topic', k, 'str']]));
    await deploy(
      flow,
      pubs.map(p => green(`pub-${p}`))
    );
    const out = {};
    for (const k of Object.keys(values)) {
      const subs = pubs.map(p =>
        nc.subscribe(`fy.${id}.${p}`, { max: 1, timeout: 10_000 })
      );
      await nc.flush();
      // Each publisher ends in its output (via) or in Catch (error.source).
      const outcomes = await Promise.all([
        ...pubs.map(p =>
          red.waitForDebug(
            d =>
              d.msg?.topic === k &&
              ((d.msg.via === p && d.msg.error === undefined) ||
                d.msg.error?.source?.id === `n-pub-${p}`)
          )
        ),
        red.inject(`i-${k}`),
      ]);
      out[k] = {};
      for (const [i, p] of pubs.entries()) {
        const err = outcomes[i].msg.error;
        if (err) {
          subs[i].unsubscribe();
          out[k][p] = { error: err.message };
        } else {
          for await (const m of subs[i]) out[k][p] = m.string();
        }
      }
    }
    // Raw bytes as utf8, per publisher. Pinned as 3.4.0 does today: several
    // cells are lossy (e.g. string mode on an object, Uint8Array as JSON).
    const same = v => ({ string: v, json: v, buffer: v, stream: v });
    const bufErr = {
      error:
        'TypeError [ERR_INVALID_ARG_TYPE]: The first argument must be of type string or an instance of Buffer, ArrayBuffer, or Array or an Array-like Object. Received undefined',
    };
    assert.deepEqual(out, {
      zero: same('0'),
      false: same('false'),
      empty: same(''),
      null: same('null'),
      undef: { ...same('undefined'), buffer: bufErr },
      emptyBuffer: { ...same(''), json: '{"type":"Buffer","data":[]}' },
      buffer: { ...same('ab'), json: '{"type":"Buffer","data":[97,98]}' },
      u8: { ...same('{"0":1,"1":2}'), string: '1,2' },
      object: { ...same('{"a":1}'), string: '[object Object]' },
      string: same('s'),
    });
  });

  test('subject precedence: config subject vs msg.topic / msg.subject', async () => {
    const id = uid();
    const stream = `S${id}`;
    await (
      await jetstreamManager(nc)
    ).streams.add({ name: stream, subjects: [`sp.${id}.>`] });
    const cfg = `sp.${id}.cfg`;
    const top = `sp.${id}.top`;
    const pub = (name, enableTopicOverride) =>
      node(
        name,
        'nats-suite-publish',
        {
          mode: 'publish',
          dataformat: 'string',
          datapointid: cfg,
          enableTopicOverride,
        },
        []
      );
    // One distinct payload per case, so the subject observed for each payload shows what happened.
    const cases = [
      ['off', 'p-off', top],
      ['on', 'p-on', top],
      ['empty', 'p-empty', ''],
    ];
    await deploy(
      [
        pub('off', false),
        pub('on', true),
        pub('empty', true),
        ...cases.map(([n, payload, topic]) =>
          inject(n, n, [
            ['payload', payload, 'str'],
            ['topic', topic, 'str'],
          ])
        ),
        node('stream', 'nats-suite-stream-publisher', {
          streamName: stream,
          defaultSubject: cfg,
          subjects: `sp.${id}.>`,
        }),
        {
          id: 'n-fnsubj',
          type: 'function',
          z: 'tab',
          func: `msg.subject = '${top}'; return msg;`,
          outputs: 1,
          wires: [['n-stream2']],
        },
        node('stream2', 'nats-suite-stream-publisher', {
          streamName: stream,
          defaultSubject: cfg,
          subjects: `sp.${id}.>`,
        }),
        inject('s1', 'stream', [['payload', 'p-sdefault', 'str']]),
        inject('s2', 'fnsubj', [['payload', 'p-smsg', 'str']]),
      ],
      [green('off'), green('on'), green('empty')]
    );
    const sub = nc.subscribe(`sp.${id}.>`, { max: 5, timeout: 10_000 });
    await nc.flush();
    const seen = {};
    const reader = (async () => {
      for await (const m of sub) seen[m.string()] = m.subject;
    })();
    for (const n of ['off', 'on', 'empty', 's1', 's2'])
      await red.inject(`i-${n}`);
    // The subscription timeout is cancelled by the first message, so bound the whole read.
    const ac = new AbortController();
    try {
      await Promise.race([
        reader,
        (async () => {
          await sleep(10_000, undefined, { signal: ac.signal });
          throw new Error(`timed out; seen ${JSON.stringify(seen)}`);
        })(),
      ]);
    } finally {
      ac.abort();
      sub.unsubscribe();
    }
    // Override off: config subject. On: non-empty msg.topic wins; '' falls back to config.
    // Stream publisher: msg.subject wins over defaultSubject.
    assert.deepEqual(seen, {
      'p-off': cfg,
      'p-on': top,
      'p-empty': cfg,
      'p-sdefault': cfg,
      'p-smsg': top,
    });
  });
});
