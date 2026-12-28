'use strict';
// nats-suite-stream-consumer in a real Node-RED child against a real nats-server.
//
// Requirement -> kept test (old cases and where they came from):
//  fetch/consume output fields, headers, parse modes  -> "consume: ..." (jetstream.test.js ack test, contracts.test.js Complete)
//  per-message parse error does not abort the batch   -> "consume: a forced json parse error ..."
//  batch size precedence + falsy matrix               -> "batch size precedence ..."
//  expires >= 1000 ms (nats.js), msg.error.code       -> "expires below 1000 ms ..."
//  settlement (D19): out-of-order, double settle      -> "settlement: out-of-order ..."   (moved from contracts.test.js)
//  nak() redelivers at once                          -> "settlement: nak() ..." (from jetstream.test.js ack/nak/term)
//  redelivery after AckWait, redelivery_count         -> "settlement: redelivery ..."     (moved)
//  redelivery stops at maxDeliver                     -> "settlement: redelivery stops ..." (moved)
//  auto ack mode (ackPolicy all)                      -> "settlement: auto mode ..."      (moved)
//  unset ack policy means explicit                    -> "settlement: an unset ..."       (moved)
//  CONSUMER_CLOSED after redeploy; partial redeploy   -> "redeploy: ..."                  (moved + new)
//  ack policy mismatch rejected, kept over reconnect  -> "reconnect: ..." (moved + C10; consumer keeps working, jetstream.test.js)
//  get-or-create keeps an existing durable (R03)      -> "an existing durable consumer is kept ..."
//  consumer created from the node config              -> "a created consumer carries the node config" (priority_*, jetstream.test.js)
//  missing stream / consumer (createOnInit false)     -> "a missing stream or consumer ..."
//  pull overflow (group/min_pending)                  -> "pull overflow ..." (jetstream.test.js; C13 negative pull)
//  get-message stream/direct, NO_RESPONDERS, not found-> "get-message: ..."  (jetstream.test.js, upgrade.test.js)
//  consumer management ops, pedantic, purge           -> "management: ..." (jetstream.test.js pause/resume/info, pedantic; contracts.test.js Catch)
//  close against dead port, blackhole, active pull    -> "close: ..."
// Dropped (duplicate of a kept test):
//  jetstream.test.js "explicit ack()/nak()/term()" -> settlement: out-of-order (ack/nak/term reach the broker) + redelivery
//  jetstream.test.js "pause/resume and info"        -> management
//  jetstream.test.js "get-message"                  -> get-message
//  jetstream.test.js "priority_*" / "pedantic" / "overflow" -> created consumer / management / pull overflow
//  contracts.test.js "Catch fires ..., Complete fires" -> management (info on a missing consumer -> Catch), consume (Complete)
//  upgrade.test.js "stream direct get"              -> get-message
//  The 1.0.1 legacy example 02 is covered by the examples round-trip, not here.
//
// Plain data only; every waiter is registered before its action. Negative
// checks wait for the pull's own Complete (matched by payload), then for a
// barrier message that travels the same debug path, and read the events seen
// until then: no timer is needed.
const { setTimeout: sleep } = require('node:timers/promises');
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { once } = require('node:events');
const path = require('node:path');
const { execFile } = require('node:child_process');
const { promisify } = require('node:util');
const { randomBytes } = require('node:crypto');
const { connect, headers } = require('@nats-io/transport-node');
const { jetstream, jetstreamManager } = require('@nats-io/jetstream');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const docker = promisify(execFile);
const u = randomBytes(3).toString('hex');
const packageDir = path.resolve(__dirname, '../..');
const freePort = async () => {
  const s = net.createServer().listen(0, '127.0.0.1');
  await once(s, 'listening');
  const { port } = s.address();
  s.close();
  await once(s, 'close');
  return port;
};

// A recorder never matches; its rejection at Node-RED stop is expected.
const recorder = async waiter => {
  try {
    await waiter;
  } catch {
    /* stopped */
  }
};

describe('stream-consumer', () => {
  let nats, red, nc, jsm, js, blackhole;
  const sockets = new Set();
  const events = []; // every debug message, in arrival order
  const nm = c => ({
    stream: `S${u}${c}`,
    consumer: `c${u}${c}`,
    subject: `sc.${u}.${c}`,
  });

  before(async () => {
    nats = await startNats({ fixedPort: true });
    red = await startNodeRed({ packageDir });
    nc = await connect({ servers: nats.url });
    jsm = await jetstreamManager(nc);
    js = jetstream(nc);
    // The recorder never matches; it ends when Node-RED stops.
    void recorder(
      red.waitForDebug(d => {
        events.push(d);
        return false;
      }, 600_000) // allow-timer: recorder deadline, rejected by red.stop() first
    );
    blackhole = net.createServer(s => {
      sockets.add(s);
      s.on('error', () => {}).on('close', () => sockets.delete(s));
    });
    blackhole.listen(0, '127.0.0.1');
    await once(blackhole, 'listening');
  });
  after(async () => {
    try {
      for (const s of sockets) s.destroy();
      blackhole?.close();
      await nc?.close();
    } finally {
      try {
        await red?.stop();
      } finally {
        await nats?.stop();
      }
    }
  });

  // ---- flow building blocks ----
  const server = (id, url) => ({
    id,
    type: 'nats-suite-server',
    server: url,
    authMethod: 'none',
    enableTLS: false,
    tlsRejectUnauthorized: true,
    reconnectTimeWait: 1000,
    timeout: 10000,
    pingInterval: 30000,
    maxPingOut: 3,
    debug: false,
  });
  const dbgNode = (id, wires = []) => ({
    id,
    type: 'debug',
    z: 'tab',
    active: true,
    tosidebar: true,
    complete: 'true',
    wires,
  });
  // consIds: the consumer nodes whose Complete event is wanted.
  const baseFlow = (consIds, url = nats.url) => [
    { id: 'tab', type: 'tab', label: 'stream-consumer' },
    server('srv', url),
    dbgNode('dbg'),
    dbgNode('dbgc'),
    dbgNode('dbgd'),
    {
      id: 'n-catch',
      type: 'catch',
      z: 'tab',
      scope: null,
      uncaught: false,
      wires: [['dbgc']],
    },
    {
      id: 'n-complete',
      type: 'complete',
      z: 'tab',
      scope: consIds.map(c => `n-${c}`),
      uncaught: false,
      wires: [['dbgd']],
    },
    // the barrier travels the same path as the node outputs
    inject('barrier', 'dbg', [['payload', 'barrier', 'str']]),
  ];
  const wire = to => [to.map(t => (t === 'dbg' ? t : `n-${t}`))];
  function inject(id, to, props) {
    return {
      id: `i-${id}`,
      type: 'inject',
      z: 'tab',
      props: props.map(([p, v, vt]) => ({ p, v, vt })),
      once: false,
      wires: wire([].concat(to)),
    };
  }
  const consumer = (c, stream, cfg = {}, to = ['dbg']) => ({
    id: `n-${c}`,
    type: 'nats-suite-stream-consumer',
    z: 'tab',
    server: 'srv',
    debug: false,
    streamName: stream.stream,
    consumerName: stream.consumer,
    createOnInit: true,
    ackPolicy: 'explicit',
    deliverPolicy: 'all',
    ackWait: '30s',
    maxDeliver: 5,
    batchSize: 1,
    maxWait: 1000,
    dataformat: 'auto',
    operation: 'consume',
    ...cfg,
    wires: wire(to),
  });
  const fn = (id, func, to = ['dbg']) => ({
    id: `n-${id}`,
    type: 'function',
    z: 'tab',
    func,
    outputs: 1,
    wires: wire(to),
  });
  // Shared hold/settle functions: messages are held in global context under the
  // consumer name; settle calls ack/nak/term/inProgress on a held message.
  const holdFns = [
    fn(
      'hold',
      `const k = 'held:' + msg.consumer;
const h = global.get(k) || [];
h.push(msg);
global.set(k, h);
return { payload: msg.payload, consumer: msg.consumer, held: h.length - 1, redelivered: msg.redelivered, rc: msg.redelivery_count };`
    ),
    fn(
      'settle',
      `const m = global.get('held:' + msg.consumer)[msg.idx];
m[msg.call](msg.arg);
return { payload: 'settled', call: msg.call, idx: msg.idx, consumer: msg.consumer };`
    ),
  ];
  const settleInjects = (name, calls) =>
    calls.map(([call, idx]) =>
      inject(`${name}-${call}-${idx}`, 'settle', [
        ['call', call, 'str'],
        ['idx', String(idx), 'num'],
        ['consumer', name, 'str'],
      ])
    );

  // ---- waiting helpers ----
  const green = id => red.waitForStatus(`n-${id}`, s => s.fill === 'green');
  const isOut = (d, pred) => d.id === 'dbg' && pred(d.msg);
  const fireOn = async (dbg, id, pred) =>
    (
      await Promise.all([
        red.waitForDebug(d => d.id === dbg && pred(d.msg)),
        red.inject(`i-${id}`),
      ])
    )[0].msg;
  const barrier = async () => {
    await Promise.all([
      red.waitForDebug(d => isOut(d, m => m?.payload === 'barrier')),
      red.inject('i-barrier'),
    ]);
  };
  // One pull: wait for ITS Complete (by payload), then the barrier, and return
  // what the node emitted meanwhile.
  const pull = async (inj, marker, cons) => {
    const start = events.length;
    await Promise.all([
      red.waitForDebug(
        d =>
          d.id === 'dbgd' &&
          d.msg?.payload === marker &&
          d.msg.complete?.source?.id === `n-${cons}`
      ),
      red.inject(`i-${inj}`),
    ]);
    await barrier();
    const seen = events.slice(start);
    return {
      out: seen.filter(d => d.id === 'dbg' && d.msg?.payload !== 'barrier'),
      errors: seen.filter(d => d.id === 'dbgc'),
    };
  };
  const until = async (fn2, ms = 15_000) => {
    const end = Date.now() + ms;
    for (;;) {
      try {
        return await fn2();
      } catch (err) {
        if (Date.now() > end) throw err;
        await sleep(100); // allow-timer: retry pacing until the deadline, no broker event for an ack floor
      }
    }
  };
  const ackState = async (stream, name) => {
    const { ack_floor, num_ack_pending } = await jsm.consumers.info(
      stream,
      name
    );
    return { floor: ack_floor.consumer_seq, pending: num_ack_pending };
  };
  const delivered = async c =>
    (await jsm.consumers.info(c.stream, c.consumer)).delivered.consumer_seq;
  const held = (name, payload, pred = () => true) =>
    red.waitForDebug(d =>
      isOut(
        d,
        m =>
          m?.consumer === name &&
          m.payload === payload &&
          m.held !== undefined &&
          pred(m)
      )
    );
  const settle = async (name, call, idx, failing = false) => {
    const id = `${name}-${call}-${idx}`;
    return fireOn(
      failing ? 'dbgc' : 'dbg',
      id,
      m => m?.call === call && m.idx === idx && m.consumer === name
    );
  };
  const addStream = async (c, extra = {}) => {
    await jsm.streams.add({
      name: c.stream,
      subjects: [c.subject],
      ...extra,
    });
  };
  const publish = async (c, ...payloads) => {
    for (const p of payloads) await js.publish(c.subject, p);
  };

  // ---- the one deploy for all non-lifecycle cases ----
  const C = Object.fromEntries(
    [
      'basic',
      'badjson',
      'prec',
      'ooo',
      'redel',
      'maxdel',
      'auto',
      'unset',
      'nak',
      'keep',
      'cfg',
      'ovf',
      'gm',
      'mgmt',
      'nocreate',
      'nostream',
      'rst',
      'pin',
      'rsm',
      'bat',
    ].map(c => [c, nm(c)])
  );
  const gmPlain = nm('gmplain');
  const purgeS = nm('purge');
  const ids = Object.keys(C);
  const steps = {}; // management/get-message steps: name -> inject props
  const step = (name, props) => {
    steps[name] = props;
  };

  before(async () => {
    // streams and data
    for (const c of ids.filter(c => !['nostream', 'nocreate'].includes(c)))
      await addStream(
        C[c],
        c === 'gm'
          ? { allow_direct: true }
          : c === 'bat'
            ? { allow_direct: true, subjects: [`${C.bat.subject}.>`] }
            : {}
      );
    await jsm.streams.add({
      name: C.nocreate.stream,
      subjects: [C.nocreate.subject],
    });
    await addStream(gmPlain);
    await addStream(purgeS);

    const hdr = headers();
    hdr.set('x-one', 'a');
    await js.publish(C.basic.subject, 'text', { headers: hdr });
    await publish(C.basic, '{"a":1}', 'third');
    await publish(C.badjson, 'not-json', '{"ok":true}');
    await publish(C.prec, ...Array.from({ length: 14 }, (_, i) => `p${i}`));
    await publish(C.ooo, 'm0', 'm1', 'm2');
    await publish(C.redel, 'r0');
    await publish(C.maxdel, 'x0');
    await publish(C.auto, 'a0', 'a1');
    await publish(C.unset, 'u0');
    await publish(C.nak, 'n0');
    await publish(C.ovf, 'o1', 'o2');
    const gmHdr = headers();
    gmHdr.set('x-test', 'hello');
    await js.publish(C.gm.subject, '{"hello":"gm"}', { headers: gmHdr });
    await js.publish(gmPlain.subject, 'plain-one');
    await publish(purgeS, 'g1', 'g2');
    await publish(C.rst, 'r1', 'r2', 'r3');
    await publish(C.rsm, 'rsm0');
    for (const [sfx, p] of [
      ['a', 'b1'],
      ['b', 'b2'],
      ['a', 'b3'],
      ['c', 'b4'],
    ])
      await js.publish(`${C.bat.subject}.${sfx}`, p);
    // R03: a durable that exists with a config unlike the node's, and pending messages
    await jsm.consumers.add(C.keep.stream, {
      durable_name: C.keep.consumer,
      ack_policy: 'explicit',
      ack_wait: 7_000_000_000,
      max_deliver: 3,
      deliver_policy: 'all',
    });
    await publish(C.keep, 'k0', 'k1');
  });

  const mainNodes = () => {
    const nodes = [
      consumer('basic', C.basic, {
        batchSize: 3,
        filterSubject: C.basic.subject,
      }),
      consumer('badjson', C.badjson, {
        ackPolicy: 'none',
        batchSize: 2,
        dataformat: 'json',
      }),
      consumer('prec', C.prec, { ackPolicy: 'none', batchSize: 3 }),
      consumer('ooo', C.ooo, { batchSize: 3 }, ['hold']),
      consumer('redel', C.redel, { ackWait: '1s', maxDeliver: 2 }, ['hold']),
      consumer('maxdel', C.maxdel, { ackWait: '1s', maxDeliver: 2 }, ['hold']),
      consumer(
        'auto',
        C.auto,
        { ackPolicy: 'all', ackWait: '1s', batchSize: 2 },
        ['hold']
      ),
      // a 1.0.1 flow without Ack Policy
      consumer('unset', C.unset, { ackPolicy: undefined }, ['hold']),
      consumer('nak', C.nak, {}, ['hold']),
      consumer('keep', C.keep, { batchSize: 5 }),
      consumer('cfg', C.cfg, {
        filterSubject: C.cfg.subject,
        deliverPolicy: 'by_start_sequence',
        startSequence: 1,
        maxDeliver: 7,
        maxAckPending: 50,
        ackWait: '10s',
        priorityGroups: 'grp-a, grp-b',
        priorityPolicy: 'overflow',
        priorityTimeout: '30s',
      }),
      consumer('ovf', C.ovf, {
        ackPolicy: 'none',
        batchSize: 10,
        priorityGroups: 'g1',
        priorityPolicy: 'overflow',
        pullGroup: 'g1',
        pullMinPending: 5,
      }),
      consumer('gm', C.gm, { operation: 'get-message', useDirectGet: true }),
      consumer('mgmt', C.mgmt, { ackWait: '' }),
      consumer('pur', purgeS),
      // the default consumer name in the dialog: msg.consumer names the target
      consumer(
        'del',
        { ...C.mgmt, consumer: 'default-consumer' },
        { operation: 'delete' }
      ),
      consumer('rst', C.rst, { ackPolicy: 'none', batchSize: 10 }),
      consumer('pin', C.pin, { priorityPolicy: 'pinned_client' }),
      consumer('rsm', C.rsm, { ackPolicy: 'none' }),
      consumer('bat', C.bat, {
        operation: 'get-batch',
        batchSize: 2,
        maxWait: 2000,
      }),
      consumer('nocreate', C.nocreate, { createOnInit: false }),
      consumer('nostream', C.nostream),
      ...holdFns,
    ];
    const go = (c, marker = `go-${c}`, extra = []) =>
      inject(`go-${c}`, c, [['payload', marker, 'str'], ...extra]);
    for (const c of [
      'basic',
      'badjson',
      'ooo',
      'redel',
      'maxdel',
      'auto',
      'unset',
      'nak',
      'keep',
      'ovf',
      'nocreate',
      'nostream',
      'rst',
      'rsm',
    ])
      nodes.push(go(c));
    nodes.push(
      inject('go2-redel', 'redel', [
        ['payload', 'go2-redel', 'str'],
        ['options', '{"expires":5000}', 'json'],
      ]),
      inject('go2-maxdel', 'maxdel', [
        ['payload', 'go2-maxdel', 'str'],
        ['options', '{"expires":5000}', 'json'],
      ]),
      inject('go3-maxdel', 'maxdel', [
        ['payload', 'go3-maxdel', 'str'],
        ['options', '{"expires":2500}', 'json'],
      ]),
      inject('go2-nak', 'nak', [
        ['payload', 'go2-nak', 'str'],
        ['options', '{"expires":5000}', 'json'],
      ]),
      inject('go3-auto', 'auto', [
        ['payload', 'go3-auto', 'str'],
        ['options', '{"expires":2500}', 'json'],
      ]),
      inject('go-rsm-long', 'rsm', [
        ['payload', 'go-rsm-long', 'str'],
        ['options', '{"expires":8000}', 'json'],
      ]),
      inject('go2-ovf', 'ovf', [
        ['payload', 'go2-ovf', 'str'],
        ['options', '{"expires":1000}', 'json'],
      ])
    );
    // settlement injects
    nodes.push(
      ...settleInjects(C.ooo.consumer, [
        ['inProgress', 1],
        ['ack', 2],
        ['ack', 0],
        ['term', 1],
        ['nak', 0],
      ]),
      ...settleInjects(C.redel.consumer, [['ack', 0]]),
      ...settleInjects(C.unset.consumer, [['ack', 0]]),
      ...settleInjects(C.nak.consumer, [
        ['nak', 0],
        ['ack', 1],
      ])
    );
    // batch-size precedence steps against `prec`
    const prec = [
      ['config', []],
      ['b2', [['batchSize', '2', 'num']]],
      ['b0', [['batchSize', '0', 'num']]],
      ['bempty', [['batchSize', '', 'str']]],
      ['bnull', [['batchSize', 'null', 'json']]],
      [
        'opt',
        [
          ['batchSize', '2', 'num'],
          ['options', '{"max_messages":1}', 'json'],
        ],
      ],
      ['opempty', [['operation', '', 'str']]],
      ['exp500', [['options', '{"expires":500}', 'json']]],
    ];
    for (const [name, props] of prec)
      nodes.push(
        inject(`prec-${name}`, 'prec', [
          ['payload', `prec-${name}`, 'str'],
          ...props,
        ])
      );
    // management / get-message steps (topic = the step name)
    for (const [name, props] of Object.entries(steps))
      nodes.push(
        inject(`m-${name}`, props.to ?? 'mgmt', [
          ['topic', name, 'str'],
          ...props.props,
        ])
      );
    return nodes;
  };

  // management and get-message step table (one inject each)
  const mg = C.mgmt;
  const m2 = `m2${u}`;
  const m3 = `m3${u}`;
  const m4 = `m4${u}`;
  const str = (p, v) => [p, v, 'str'];
  const json = (p, v) => [p, JSON.stringify(v), 'json'];
  const mstep = (name, props, to = 'mgmt') => step(name, { to, props });
  mstep('create-fields', [
    str('operation', 'create'),
    str('consumer', m2),
    str('filterSubject', mg.subject),
    ['maxDeliver', '9', 'num'],
    str('ackWait', '20s'),
  ]);
  const mismatch = {
    ack_policy: 'explicit',
    ack_wait: 5_000_000_000,
    max_deliver: 5,
    backoff: [10_000_000_000, 20_000_000_000],
  };
  mstep('create-lax', [
    str('operation', 'create'),
    json('config', { ...mismatch, durable_name: m3 }),
    ['pedantic', 'false', 'bool'],
  ]);
  mstep('create-pedantic', [
    str('operation', 'create'),
    json('config', { ...mismatch, durable_name: m4 }),
    ['pedantic', 'true', 'bool'],
  ]);
  mstep('info', [str('operation', 'info'), str('consumer', m2)]);
  mstep('info-missing', [
    str('operation', 'info'),
    str('consumer', `nope${u}`),
  ]);
  mstep('list', [str('operation', 'list')]);
  mstep('pause', [str('operation', 'pause'), str('consumer', m2)]);
  mstep('resume', [str('operation', 'resume'), str('consumer', m2)]);
  mstep('monitor', [str('operation', 'monitor'), str('consumer', m2)]);
  mstep('delete', [str('operation', 'delete'), str('consumer', m2)], 'del');
  mstep('bogus', [str('operation', 'bogus')]);
  mstep('purge', [str('operation', 'purge')], 'pur');
  // get-message (node `gm` has useDirectGet true in its config)
  const gmStep = (name, props, to = 'gm') => mstep(name, props, to);
  gmStep('gm-seq-direct', [
    str('operation', 'get-message'),
    ['seq', '1', 'num'],
  ]);
  gmStep('gm-last-manager', [
    str('operation', 'get-message'),
    str('lastBySubject', C.gm.subject),
    ['useDirectGet', 'false', 'bool'],
  ]);
  gmStep('gm-plain-manager', [
    str('operation', 'get-message'),
    str('stream', gmPlain.stream),
    ['seq', '1', 'num'],
    ['useDirectGet', 'false', 'bool'],
  ]);
  gmStep('gm-plain-direct', [
    str('operation', 'get-message'),
    str('stream', gmPlain.stream),
    ['seq', '1', 'num'],
  ]);
  gmStep('gm-missing', [
    str('operation', 'get-message'),
    ['seq', '999', 'num'],
  ]);
  gmStep('gm-both', [
    str('operation', 'get-message'),
    ['seq', '1', 'num'],
    str('lastBySubject', C.gm.subject),
  ]);
  gmStep('gm-neither', [str('operation', 'get-message')]);

  // reset, pinned, resume, direct batch
  mstep('rst-reset', [str('operation', 'reset'), ['seq', '2', 'num']], 'rst');
  mstep('rst-badseq', [str('operation', 'reset'), str('seq', 'x')], 'rst');
  mstep('bat-seq', [['seq', '2', 'num']], 'bat');
  mstep(
    'bat-cap',
    [
      ['seq', '1', 'num'],
      ['batchSize', '3', 'num'],
    ],
    'bat'
  );
  mstep(
    'bat-nocount',
    [
      ['seq', '1', 'num'],
      ['batchSize', '0', 'num'],
    ],
    'bat'
  );
  mstep('bat-noselector', [], 'bat');
  mstep('pin-go', [], 'pin');
  mstep(
    'bat-noresp',
    [['seq', '1', 'num'], str('stream', gmPlain.stream)],
    'bat'
  );
  mstep(
    'bat-last',
    [
      str('operation', 'last-for'),
      json('subjects', [`${C.bat.subject}.*`]),
      ['batchSize', '10', 'num'],
    ],
    'bat'
  );
  mstep('bat-last-none', [str('operation', 'last-for')], 'bat');

  const out = name => fireOn('dbg', `m-${name}`, m => m?.topic === name);
  // Failures reach the normal output (string msg.error) and Catch (Error).
  const both = async name => {
    const match = (d, id) => d.id === id && d.msg?.topic === name;
    const [o, c] = await Promise.all([
      red.waitForDebug(d => match(d, 'dbg')),
      red.waitForDebug(d => match(d, 'dbgc')),
      red.inject(`i-m-${name}`),
    ]);
    return [o.msg, c.msg];
  };
  const err = name => fireOn('dbgc', `m-${name}`, m => m?.topic === name);

  before(async () => {
    const flow = [...baseFlow(ids), ...mainNodes()];
    const ready = [
      'basic',
      'badjson',
      'prec',
      'ooo',
      'redel',
      'maxdel',
      'auto',
      'unset',
      'keep',
      'cfg',
      'ovf',
      'gm',
      'mgmt',
      'nak',
      'rst',
      'rsm',
      'bat',
    ].map(green);
    const redStatus = ['nocreate', 'nostream'].map(c =>
      red.waitForStatus(`n-${c}`, s => s.fill === 'red')
    );
    redStatus.push(
      red.waitForStatus(
        'n-pin',
        s => s.fill === 'red' && s.text === 'error: pinned not supported'
      )
    );
    await Promise.all([...ready, ...redStatus, red.deploy(flow)]);
  });

  // ---- consume ----
  test('consume: fields, headers and parse modes of a fetched batch', async () => {
    const { out: got, errors } = await pull('go-basic', 'go-basic', 'basic');
    assert.deepEqual(errors, []);
    const msgs = got.map(d => d.msg);
    assert.deepEqual(
      msgs.map(m => [m.payload, m.sequence, m.stream, m.consumer, m.subject]),
      [
        ['text', 1, C.basic.stream, C.basic.consumer, C.basic.subject],
        [{ a: 1 }, 2, C.basic.stream, C.basic.consumer, C.basic.subject],
        ['third', 3, C.basic.stream, C.basic.consumer, C.basic.subject],
      ]
    );
    assert.deepEqual(msgs[0].headers, { 'x-one': 'a' });
    assert.deepEqual(
      msgs.map(m => [m.redelivered, m.redelivery_count, m.pending]),
      [
        [false, 0, 2],
        [false, 0, 1],
        [false, 0, 0],
      ]
    );
  });

  test('consume: a forced json parse error does not abort the batch', async () => {
    const { out: got, errors } = await pull(
      'go-badjson',
      'go-badjson',
      'badjson'
    );
    assert.deepEqual(errors, []);
    assert.deepEqual(
      got.map(d => d.msg.payload),
      [{ ok: true }]
    );
  });

  test('batch size precedence: msg.options.max_messages > msg.batchSize > config; 0 is not unset', async () => {
    // config batchSize 3; each step pulls this many (checked at the consumer)
    const expected = [
      ['config', 3],
      ['b2', 2],
      ['b0', 1], // BUG? 0 does not fall back to the config: parseInt(0) || 1
      ['bempty', 1],
      ['bnull', 3],
      ['opt', 1],
      ['opempty', 3], // '' operation means consume
    ];
    let before_ = await delivered(C.prec);
    for (const [name, n] of expected) {
      const { errors } = await pull(`prec-${name}`, `prec-${name}`, 'prec');
      assert.deepEqual(errors, [], name);
      const now = await delivered(C.prec);
      assert.equal(now - before_, n, name);
      before_ = now;
    }
  });

  test('expires below 1000 ms is rejected and reaches Catch', async () => {
    const caught = await fireOn(
      'dbgc',
      'prec-exp500',
      m => m?.payload === 'prec-exp500'
    );
    assert.match(caught.error.message, /1000/);
    assert.equal(caught.error.source.id, 'n-prec');
  });

  // ---- settlement (D19), moved from contracts.test.js ----
  test('settlement: out-of-order across branches; a double settlement reaches Catch', async () => {
    const name = C.ooo.consumer;
    const holds = ['m0', 'm1', 'm2'].map(p => held(name, p));
    await Promise.all([red.inject('i-go-ooo'), ...holds]);
    assert.deepEqual(
      (await Promise.all(holds)).map(d => d.msg.held),
      [0, 1, 2]
    );
    assert.equal((await settle(name, 'inProgress', 1)).payload, 'settled');
    assert.equal((await settle(name, 'inProgress', 1)).payload, 'settled');
    assert.equal((await settle(name, 'ack', 2)).payload, 'settled');
    assert.equal((await settle(name, 'ack', 0)).payload, 'settled');
    assert.equal((await settle(name, 'term', 1)).payload, 'settled');
    await until(async () =>
      assert.deepEqual(await ackState(C.ooo.stream, name), {
        floor: 3,
        pending: 0,
      })
    );
    const failed = await settle(name, 'nak', 0, true);
    assert.deepEqual(
      [failed.error.code, failed.call, failed.idx],
      ['ALREADY_SETTLED', 'nak', 0]
    );
  });

  test('settlement: redelivery after AckWait on a later fetch; redelivery_count counts deliveries', async () => {
    const name = C.redel.consumer;
    const first = held(name, 'r0', m => m.held === 0);
    await Promise.all([red.inject('i-go-redel'), first]);
    assert.deepEqual(
      [(await first).msg.redelivered, (await first).msg.rc],
      [false, 0]
    );
    const second = held(name, 'r0', m => m.held === 1);
    await Promise.all([red.inject('i-go2-redel'), second]);
    assert.deepEqual(
      [(await second).msg.redelivered, (await second).msg.rc],
      [true, 1]
    );
    // An ack from the first delivery after the redelivery: the server counts it.
    assert.equal((await settle(name, 'ack', 0)).payload, 'settled');
    await until(async () =>
      assert.deepEqual(await ackState(C.redel.stream, name), {
        floor: 2,
        pending: 0,
      })
    );
  });

  test('settlement: redelivery stops at maxDeliver', async () => {
    const name = C.maxdel.consumer;
    await Promise.all([
      red.inject('i-go-maxdel'),
      held(name, 'x0', m => m.held === 0),
    ]);
    await Promise.all([
      red.inject('i-go2-maxdel'),
      held(name, 'x0', m => m.held === 1),
    ]);
    const { out: got, errors } = await pull(
      'go3-maxdel',
      'go3-maxdel',
      'maxdel'
    );
    assert.deepEqual([got, errors], [[], []]);
    assert.equal(await delivered(C.maxdel), 2);
  });

  test('settlement: auto mode leaves no redelivery after the server confirmed the ack', async () => {
    const name = C.auto.consumer;
    const holds = ['a0', 'a1'].map(p => held(name, p));
    await Promise.all([red.inject('i-go-auto'), ...holds]);
    await until(async () =>
      assert.deepEqual(await ackState(C.auto.stream, name), {
        floor: 2,
        pending: 0,
      })
    );
    // The pull outlasts the 1 s AckWait, so a missing ack would show here.
    const { out: got, errors } = await pull('go3-auto', 'go3-auto', 'auto');
    assert.deepEqual([got, errors], [[], []]);
    assert.equal(await delivered(C.auto), 2);
  });

  test('settlement: nak() redelivers at once; the redelivered message acks to zero pending', async () => {
    const name = C.nak.consumer;
    await Promise.all([
      red.inject('i-go-nak'),
      held(name, 'n0', m => m.held === 0),
    ]);
    assert.equal((await settle(name, 'nak', 0)).payload, 'settled');
    // AckWait is 30 s: only the nak can bring it back within this fetch
    const second = held(name, 'n0', m => m.held === 1);
    await Promise.all([red.inject('i-go2-nak'), second]);
    assert.deepEqual(
      [(await second).msg.redelivered, (await second).msg.rc],
      [true, 1]
    );
    assert.equal((await settle(name, 'ack', 1)).payload, 'settled');
    await until(async () =>
      assert.deepEqual((await ackState(C.nak.stream, name)).pending, 0)
    );
  });

  test('settlement: an unset Ack Policy means explicit and settles at the broker', async () => {
    const name = C.unset.consumer;
    await Promise.all([red.inject('i-go-unset'), held(name, 'u0')]);
    assert.equal((await settle(name, 'ack', 0)).payload, 'settled');
    await until(async () =>
      assert.deepEqual(await ackState(C.unset.stream, name), {
        floor: 1,
        pending: 0,
      })
    );
    assert.equal(
      (await jsm.consumers.info(C.unset.stream, name)).config.ack_policy,
      'explicit'
    );
  });

  // ---- creation ----
  test('an existing durable consumer is kept: config and pending messages (R03)', async () => {
    const info = await jsm.consumers.info(C.keep.stream, C.keep.consumer);
    assert.deepEqual(
      [info.config.ack_wait, info.config.max_deliver, info.num_pending],
      [7_000_000_000, 3, 2]
    );
    const { out: got } = await pull('go-keep', 'go-keep', 'keep');
    assert.deepEqual(
      got.map(d => d.msg.payload),
      ['k0', 'k1']
    );
  });

  test('a created consumer carries the node config', async () => {
    const { config } = await jsm.consumers.info(C.cfg.stream, C.cfg.consumer);
    assert.deepEqual(
      [
        config.priority_groups,
        config.priority_policy,
        config.priority_timeout,
        config.max_deliver,
        config.max_ack_pending,
        config.ack_wait,
        config.filter_subject,
        config.opt_start_seq,
      ],
      [
        ['grp-a', 'grp-b'],
        'overflow',
        30_000_000_000,
        7,
        50,
        10_000_000_000,
        C.cfg.subject,
        1,
      ]
    );
  });

  test('a missing stream or consumer (createOnInit false) is an error, not a silent idle', async () => {
    const [none, nostream] = await Promise.all([
      fireOn('dbgc', 'go-nocreate', m => m?.payload === 'go-nocreate'),
      fireOn('dbgc', 'go-nostream', m => m?.payload === 'go-nostream'),
    ]);
    assert.match(none.error.message, /Consumer not found/);
    assert.match(nostream.error.message, /Stream not found/);
  });

  test('pull overflow withholds below min_pending and releases at it', async () => {
    const first = await pull('go2-ovf', 'go2-ovf', 'ovf');
    assert.deepEqual([first.out, first.errors], [[], []]);
    await publish(C.ovf, 'o3', 'o4', 'o5');
    const second = await pull('go2-ovf', 'go2-ovf', 'ovf');
    // the server stops delivering once pending falls below min_pending
    assert.ok(second.out.length >= 1);
    assert.deepEqual(second.errors, []);
  });

  // ---- get-message ----
  test('get-message: direct and manager paths return payload, headers and position', async () => {
    const direct = await out('gm-seq-direct');
    const manager = await out('gm-last-manager');
    for (const m of [direct, manager]) {
      assert.deepEqual(
        [
          m.operation,
          m.payload,
          m.stream,
          m.subject,
          m.sequence,
          m.headers['x-test'],
        ],
        ['GET-MESSAGE', { hello: 'gm' }, C.gm.stream, C.gm.subject, 1, 'hello']
      );
    }
    // msg.useDirectGet=false overrides the node's useDirectGet=true on a stream without allow_direct
    const plain = await out('gm-plain-manager');
    assert.deepEqual(
      [plain.payload, plain.stream],
      ['plain-one', gmPlain.stream]
    );
  });

  test('get-message: no responder, missing sequence and bad selectors reach Catch with a code', async () => {
    const [nout, nores] = await both('gm-plain-direct');
    assert.deepEqual(
      [
        nout.error,
        nores.error.message,
        nores.error.source.id,
        nores.error.code,
      ],
      [
        `no responders: '$JS.API.DIRECT.GET.${gmPlain.stream}'`,
        `RequestError: no responders: '$JS.API.DIRECT.GET.${gmPlain.stream}'`,
        'n-gm',
        'NO_RESPONDERS',
      ]
    );
    // a null lookup is thrown by the node itself: Catch only
    const missing = await err('gm-missing');
    assert.deepEqual(
      [missing.seq, missing.error.message, missing.error.source.id],
      [999, 'Error: No message found for the given query', 'n-gm']
    );
    for (const name of ['gm-both', 'gm-neither'])
      assert.match((await err(name)).error.message, /exactly one of/, name);
  });

  // ---- management ----
  test('management: create, info, list, pause, resume, monitor, delete', async () => {
    const created = await out('create-fields');
    assert.deepEqual(created.payload, {
      operation: 'create',
      consumer: m2,
      success: true,
    });
    const real = (await jsm.consumers.info(mg.stream, m2)).config;
    assert.deepEqual(
      [real.max_deliver, real.ack_wait, real.filter_subject],
      [9, 20_000_000_000, mg.subject]
    );
    const info = (await out('info')).payload;
    assert.deepEqual(
      [info.consumer, info.config.ack_policy, typeof info.ack_pending],
      [m2, 'explicit', 'number']
    );
    const list = await out('list');
    assert.deepEqual(
      [
        list.operation,
        list.payload.map(c => c.name).includes(m2),
        list.count >= 2,
      ],
      ['LIST', true, true]
    );
    assert.equal((await out('pause')).payload.paused, true);
    assert.equal((await jsm.consumers.info(mg.stream, m2)).paused, true);
    assert.equal((await out('resume')).payload.paused, false);
    assert.equal(
      Boolean((await jsm.consumers.info(mg.stream, m2)).paused),
      false
    );
    const mon = (await out('monitor')).payload;
    assert.deepEqual(Object.keys(mon.stats).sort(), [
      'ack_pending',
      'delivered',
      'paused',
      'pending',
      'redelivered',
      'waiting',
    ]);
    assert.equal((await out('delete')).payload.success, true);
    await assert.rejects(
      jsm.consumers.info(mg.stream, m2),
      /consumer not found/i
    );
  });

  test('reset: the consumer redelivers from the given stream sequence (server 2.14)', async () => {
    const first = await pull('go-rst', 'go-rst', 'rst');
    assert.deepEqual(
      first.out.map(d => d.msg.payload),
      ['r1', 'r2', 'r3']
    );
    const res = (await out('rst-reset')).payload;
    assert.deepEqual(
      [res.operation, res.success, res.reset_seq],
      ['reset', true, 2]
    );
    const again = await pull('go-rst', 'go-rst', 'rst');
    assert.deepEqual(
      again.out.map(d => d.msg.sequence),
      [2, 3]
    );
    assert.equal((await err('rst-badseq')).error.code, 'INVALID_SEQ');
  });

  test('pinned client: the node fails with UNSUPPORTED_PRIORITY', async () => {
    assert.equal((await err('pin-go')).error.code, 'UNSUPPORTED_PRIORITY');
  });

  test('resume: a pull waiting on a paused consumer delivers at once after the resume (2.15)', async () => {
    const { stream, consumer: name } = C.rsm;
    await jsm.consumers.pause(stream, name, new Date(Date.now() + 3_600_000));
    const gotMsg = red.waitForDebug(d => isOut(d, m => m?.payload === 'rsm0'));
    await red.inject('i-go-rsm-long');
    await until(async () => {
      const i = await jsm.consumers.info(stream, name);
      if (i.num_waiting < 1) throw new Error('the pull is not waiting yet');
    });
    await jsm.consumers.resume(stream, name);
    await gotMsg;
  });

  test('get-batch and last-for: one message with an array payload, a count cap, codes on failure', async () => {
    const seq = await out('bat-seq');
    assert.deepEqual(
      [seq.operation, seq.count, seq.payload.map(r => [r.sequence, r.payload])],
      [
        'GET-BATCH',
        2,
        [
          [2, 'b2'],
          [3, 'b3'],
        ],
      ]
    );
    assert.equal((await out('bat-cap')).payload.length, 3);
    const last = await out('bat-last');
    assert.deepEqual(last.payload.map(r => r.sequence).sort(), [2, 3, 4]);
    for (const [name, code] of [
      ['bat-nocount', 'MAX_COUNT_REQUIRED'],
      ['bat-noselector', 'BAD_SELECTOR'],
      ['bat-last-none', 'BAD_SELECTOR'],
      ['bat-noresp', 'NO_RESPONDERS'],
    ])
      assert.equal((await err(name)).error.code, code, name);
  });

  test('management: pedantic is passed on; a failure reaches Catch with the error on the output too', async () => {
    assert.equal((await out('create-lax')).payload.success, true);
    const [failedOut, failed] = await both('create-pedantic');
    assert.match(failed.error.message, /pedantic/i);
    assert.equal(typeof failedOut.error, 'string');
    assert.match(failedOut.error, /pedantic/i);
    const missing = await err('info-missing');
    assert.match(missing.error.message, /consumer not found/i);
    assert.equal(missing.error.source.id, 'n-mgmt');
  });

  test('management: purge empties the stream; an unknown operation reaches Catch', async () => {
    assert.equal((await out('purge')).payload.success, true);
    assert.equal((await jsm.streams.info(purgeS.stream)).state.messages, 0);
    assert.match(
      (await err('bogus')).error.message,
      /Unknown operation: bogus/
    );
  });

  // ---- lifecycle: own deploys ----
  const mini = (name, cfg = {}) => {
    const c = nm(name);
    return {
      c,
      nodes: [
        ...baseFlow([name]),
        consumer(name, c, { batchSize: 1, ...cfg }, ['hold']),
        ...holdFns,
        inject(`go-${name}`, name, [['payload', `go-${name}`, 'str']]),
        ...settleInjects(c.consumer, [
          ['ack', 0],
          ['ack', 1],
        ]),
      ],
    };
  };

  test('redeploy: a modified-node deploy keeps held messages valid; a full deploy closes them (CONSUMER_CLOSED)', async () => {
    const { c, nodes } = mini('life');
    await addStream(c);
    await publish(c, 'l0');
    await Promise.all([green('life'), red.deploy(nodes)]);
    await Promise.all([red.inject('i-go-life'), held(c.consumer, 'l0')]);
    // unrelated node added; the consumer is untouched
    await red.deploy([...nodes, fn('extra', 'return msg;')], 'nodes');
    assert.equal((await settle(c.consumer, 'ack', 0)).payload, 'settled');
    await until(async () =>
      assert.deepEqual(await ackState(c.stream, c.consumer), {
        floor: 1,
        pending: 0,
      })
    );
    // a second message, held by the surviving node, then a full deploy
    await publish(c, 'l1');
    await Promise.all([
      red.inject('i-go-life'),
      held(c.consumer, 'l1', m => m.held === 1),
    ]);
    await Promise.all([green('life'), red.deploy(nodes)]);
    const failed = await settle(c.consumer, 'ack', 1, true);
    assert.deepEqual(
      [failed.error.code, failed.call, failed.idx],
      ['CONSUMER_CLOSED', 'ack', 1]
    );
  });

  test('close: a dead port, a blackhole socket and an active pull end the deploy within the limit', async () => {
    const dead = await freePort();
    const live = nm('closelive');
    await addStream(live);
    const nodes = [
      ...baseFlow(['closelive', 'closedead', 'closehole']),
      consumer('closelive', live, { maxWait: 30_000 }),
      inject('go-closelive', 'closelive', [['payload', 'go', 'str']]),
      server('srv-dead', `nats://127.0.0.1:${dead}`),
      server('srv-hole', `nats://127.0.0.1:${blackhole.address().port}`),
      { ...consumer('closedead', nm('closedead')), server: 'srv-dead' },
      { ...consumer('closehole', nm('closehole')), server: 'srv-hole' },
    ];
    const attempting = ['closedead', 'closehole'].map(c =>
      red.waitForStatus(`n-${c}`, s => s.fill === 'yellow')
    );
    await Promise.all([green('closelive'), ...attempting, red.deploy(nodes)]);
    const waiting = red.waitForStatus('n-closelive', s =>
      /waiting/.test(s.text)
    );
    await Promise.all([waiting, red.inject('i-go-closelive')]);
    // preconditions: the blackhole holds a socket and the broker holds the pull
    await until(async () => {
      assert.ok(sockets.size >= 1, 'no blackhole socket yet');
      const { num_waiting } = await jsm.consumers.info(
        live.stream,
        live.consumer
      );
      assert.ok(num_waiting >= 1, 'no pull waiting at the broker');
    });
    const after = red.lines.length;
    const t0 = Date.now();
    await red.deploy([]);
    const ms = Date.now() - t0;
    assert.ok(ms < 5000, `close took ${ms} ms`);
    assert.deepEqual(
      red.lines.slice(after).filter(l => /Error stopping|timed out/i.test(l)),
      []
    );
  });

  test('reconnect: the ack policy mismatch status survives a broker restart; a healthy consumer keeps working', async () => {
    const bad = nm('rcbad');
    const ok = nm('rcok');
    await addStream(bad);
    await addStream(ok);
    await jsm.consumers.add(bad.stream, {
      durable_name: bad.consumer,
      ack_policy: 'all',
    });
    const nodes = [
      ...baseFlow(['rcbad', 'rcok']),
      consumer('rcbad', bad),
      consumer('rcok', ok, {}, ['hold']),
      ...holdFns,
      inject('go-rcbad', 'rcbad', [['payload', 'go-rcbad', 'str']]),
      inject('go-rcok', 'rcok', [['payload', 'go-rcok', 'str']]),
    ];
    const mismatch = s => s.fill === 'red' && s.text === 'error: ack mismatch';
    await Promise.all([
      red.waitForStatus('n-rcbad', mismatch),
      green('rcok'),
      red.deploy(nodes),
    ]);
    // every status of the rejected node from here on must be the mismatch
    const seen = [];
    void recorder(
      red.waitForStatus('n-rcbad', s => (seen.push(s), false), 120_000) // allow-timer: recorder deadline, ends with red.stop()
    );
    const first = await fireOn(
      'dbgc',
      'go-rcbad',
      m => m?.payload === 'go-rcbad'
    );
    assert.equal(first.error.code, 'ACK_POLICY_MISMATCH');
    const left = red.waitForStatus('n-rcok', s => s.fill !== 'green');
    await Promise.all([
      left,
      docker('docker', ['stop', '-t', '1', nats.name], { timeout: 30_000 }),
    ]);
    const back = green('rcok');
    await Promise.all([
      back,
      docker('docker', ['start', nats.name], { timeout: 30_000 }),
    ]);
    // the healthy consumer still pulls after the reconnect
    await until(() => js.publish(ok.subject, 'after', { msgID: 'after' }));
    const [got] = await Promise.all([
      held(ok.consumer, 'after'),
      red.inject('i-go-rcok'),
    ]);
    assert.ok(got);
    // a retry after the reconnect is still rejected with the same code
    const retry = await fireOn(
      'dbgc',
      'go-rcbad',
      m => m?.payload === 'go-rcbad'
    );
    assert.equal(retry.error.code, 'ACK_POLICY_MISMATCH');
    // C10: no connection event replaced the red mismatch status
    assert.ok(seen.length > 0 && seen.every(mismatch), JSON.stringify(seen));
  });
});
