'use strict';
// T8: header names come from the network and from msg.headers. A "__proto__"
// or "constructor" name must stay an ordinary key on every path, values with
// more than one entry must survive, and a header forwarded from a sourced
// stream must not make the JetStream publish fail (Nats-Stream-Source, 9b).
// Pure conversion: lib.test.js. This file runs the real nodes.
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { connect, headers } = require('@nats-io/transport-node');
const { jetstream, jetstreamManager } = require('@nats-io/jetstream');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const id = randomBytes(4).toString('hex');
const subj = s => `hd.${id}.${s}`;
const stream = s => `HD${id}${s}`;
const packageDir = path.resolve(__dirname, '../..');

// header names a network peer or a flow can choose
const dangerous = () => {
  const h = headers();
  h.append('__proto__', 'p1');
  h.append('__proto__', 'p2');
  h.append('constructor', 'c');
  h.append('multi', '1');
  h.append('multi', '2');
  return h;
};
const asObject = h => Object.fromEntries([...h]); // names stay own keys

describe('headers', () => {
  let nats, red, nc, jsm;
  const dbgIds = ['dbg', 'dbgc'];

  const fn = (fid, func, to) => ({
    id: fid,
    type: 'function',
    z: 'tab',
    func,
    outputs: 1,
    wires: [to],
  });
  const inject = (iid, to) => ({
    id: iid,
    type: 'inject',
    z: 'tab',
    props: [{ p: 'payload', v: 'x', vt: 'str' }],
    wires: [[to]],
  });
  const pub = (nid, cfg) => ({
    id: nid,
    type: 'nats-suite-stream-publisher',
    z: 'tab',
    server: 'srv',
    storage: 'memory',
    operation: 'publish',
    scheduleType: 'none',
    wires: [['dbg']],
    ...cfg,
  });
  // The headers a flow function builds: JSON.parse makes "__proto__" an own key.
  const flowHeaders = `JSON.parse('{"__proto__":["fp","fq"],"constructor":"fc","multi":["a","b"]}')`;

  before(async () => {
    nats = await startNats();
    nc = await connect({ servers: nats.url });
    jsm = await jetstreamManager(nc);
    await jsm.streams.add({ name: stream('SRC'), subjects: [subj('src.>')] });
    await jsm.streams.add({
      name: stream('MIR'), // sources SRC: every stored message carries Nats-Stream-Source
      sources: [{ name: stream('SRC') }],
    });
    red = await startNodeRed({ packageDir });
    const flow = [
      { id: 'tab', type: 'tab', label: 'headers' },
      {
        id: 'srv',
        type: 'nats-suite-server',
        server: nats.url,
        authMethod: 'none',
      },
      ...dbgIds.map(d => ({
        id: d,
        type: 'debug',
        z: 'tab',
        active: true,
        complete: 'true',
        wires: [],
      })),
      {
        id: 'n-catch',
        type: 'catch',
        z: 'tab',
        scope: null,
        wires: [['dbgc']],
      },
      // inbound, core: subscribe -> probe
      {
        id: 'sub',
        type: 'nats-suite-subscribe',
        z: 'tab',
        server: 'srv',
        dataformat: 'string',
        datapointid: subj('in'),
        subscriptionMode: 'static',
        wires: [['probe']],
      },
      fn(
        'probe',
        `const h = msg.headers;
msg.probe = {
  keys: Object.keys(h).sort(),
  // the function sandbox is another realm: a plain object's prototype has no prototype
  plainProto: Object.getPrototypeOf(Object.getPrototypeOf(h)) === null,
  multi: h.multi,
};
return msg;`,
        ['dbg']
      ),
      // outbound, core: publish node, static + msg headers
      inject('i-out', 'f-out'),
      fn(
        'f-out',
        `msg.headers = ${flowHeaders}; msg.topic = '${subj('out')}'; return msg;`,
        ['n-out']
      ),
      {
        id: 'n-out',
        type: 'nats-suite-publish',
        z: 'tab',
        server: 'srv',
        mode: 'publish',
        dataformat: 'string',
        datapointid: subj('out'),
        enableHeaders: true,
        headers: '{"multi":"static","stat":"1"}',
        wires: [['dbg']],
      },
      // JetStream: single and batch publish with the dangerous headers
      pub('n-js', {
        streamName: stream('JS'),
        subjectPattern: subj('js.>'),
        defaultSubject: subj('js.one'),
        allowAtomic: true,
      }),
      inject('i-js', 'f-js'),
      fn('f-js', `msg.headers = ${flowHeaders}; return msg;`, ['n-js']),
      inject('i-batch', 'f-batch'),
      fn(
        'f-batch',
        `msg.operation = 'batch-publish';
msg.batch = [1, 2, 3].map(n => ({ subject: '${subj('js.batch')}', payload: 'b' + n, headers: ${flowHeaders} }));
return msg;`,
        ['n-js']
      ),
      // forwarding: consumer of the sourcing stream -> publisher into another stream
      {
        id: 'n-cons',
        type: 'nats-suite-stream-consumer',
        z: 'tab',
        server: 'srv',
        streamName: stream('MIR'),
        consumerName: `fwd${id}`,
        createOnInit: true,
        ackPolicy: 'explicit',
        deliverPolicy: 'all',
        ackWait: '30s',
        maxDeliver: 5,
        batchSize: 1,
        maxWait: 1000,
        dataformat: 'auto',
        operation: 'consume',
        wires: [['f-fwd']],
      },
      // the consumer output carries the source subject: send it to the other stream
      fn('f-fwd', `msg.subject = '${subj('fwd.one')}'; return msg;`, ['n-fwd']),
      pub('n-fwd', {
        streamName: stream('FWD'),
        subjectPattern: subj('fwd.>'),
        defaultSubject: subj('fwd.one'),
      }),
      inject('i-fwd', 'n-cons'),
    ];
    await Promise.all([
      red.waitForStatus('n-js', s => s.fill === 'green'),
      red.waitForStatus('n-fwd', s => s.fill === 'green'),
      red.waitForStatus('sub', s => s.fill === 'green'),
      red.deploy(flow),
    ]);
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

  const storedHeaders = async (name, seq) =>
    asObject((await jsm.streams.getMessage(name, { seq })).header);

  test('inbound: __proto__ / constructor / multi-value names from the network stay plain keys (subscribe)', async () => {
    const [out] = await Promise.all([
      red.waitForDebug(d => d.id === 'dbg' && d.msg?.probe),
      nc.publish(subj('in'), 'x', { headers: dangerous() }),
    ]);
    assert.deepEqual(out.msg.probe, {
      keys: ['__proto__', 'constructor', 'multi'],
      plainProto: true,
      multi: ['1', '2'],
    });
    assert.deepEqual(out.msg.headers.__proto__, ['p1', 'p2']);
  });

  test('outbound: msg.headers and static headers with dangerous names are sent, msg wins, arrays are multi-value (publish)', async () => {
    const sub = nc.subscribe(subj('out'), { max: 1 });
    await Promise.all([
      red.waitForDebug(d => d.id === 'dbg'),
      red.inject('i-out'),
    ]);
    for await (const m of sub) {
      const h = m.headers;
      assert.deepEqual(Object.entries(asObject(h)).sort(), [
        ['__proto__', ['fp', 'fq']],
        ['constructor', ['fc']],
        ['multi', ['a', 'b']],
        ['stat', ['1']],
      ]);
    }
  });

  test('stored: single and batch JetStream publishes keep dangerous and multi-value headers (stream-publisher)', async () => {
    await Promise.all([
      red.waitForDebug(d => d.id === 'dbg' && d.msg?.published !== undefined),
      red.inject('i-js'),
    ]);
    const one = await storedHeaders(stream('JS'), 1);
    assert.deepEqual(one.__proto__, ['fp', 'fq']);
    assert.deepEqual(one.multi, ['a', 'b']);
    await Promise.all([
      red.waitForDebug(
        d => d.id === 'dbg' && d.msg?.operation === 'batch-publish'
      ),
      red.inject('i-batch'),
    ]);
    for (const seq of [2, 3, 4]) {
      const h = await storedHeaders(stream('JS'), seq);
      assert.deepEqual(
        [h.__proto__, h.multi],
        [
          ['fp', 'fq'],
          ['a', 'b'],
        ],
        `seq ${seq}`
      );
    }
  });

  test('forwarding: a message from a sourced stream is republished; Nats-Stream-Source is dropped, other headers stay', async () => {
    const h = headers();
    h.append('x-keep', 'k');
    h.append('__proto__', 'fp');
    await jetstream(nc).publish(subj('src.a'), 'fwd', { headers: h });
    const [out] = await Promise.all([
      red.waitForDebug(
        d =>
          d.id === 'dbg' &&
          d.msg?.published !== undefined &&
          d.msg.payload === 'fwd'
      ),
      red.inject('i-fwd'),
    ]);
    assert.equal(out.msg.published, true);
    assert.ok(
      out.msg.headers['Nats-Stream-Source'],
      'the consumer output carries it'
    );
    const kept = await storedHeaders(stream('FWD'), 1);
    assert.deepEqual(
      [kept['x-keep'], kept.__proto__, kept['Nats-Stream-Source']],
      [['k'], ['fp'], undefined]
    );
  });
});
