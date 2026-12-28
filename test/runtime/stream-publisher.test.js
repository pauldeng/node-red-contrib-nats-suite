'use strict';
// nats-suite-stream-publisher through the real node in a real Node-RED child.
// One deploy holds every non-lifecycle case (unique stream/subject per case);
// close and partial redeploy get their own deploys. Plain data only; every
// waiter is registered before its action.
//
// Requirement -> kept test (old test it replaces)
//   auto-create at start, stored config, max_consumers -1 vs explicit limit (probe 2)
//     -> 'auto-create at start ...'  (jetstream.test.js allowDirect-on-create, persistMode async)
//   existing stream: allow_* upgrade at start, persist_mode mismatch warns
//     -> 'existing stream: ...'      (jetstream.test.js persistMode-existing warning)
//   publish output fields, Complete, dedup id, headers, subject precedence, msg.operation
//     -> 'publish: ...'              (contracts.test.js Catch/Complete; upgrade.test.js subject precedence)
//   Nats-Stream-Source header dropped on publish (T8; the server rejects it with 10227)
//     -> 'headers: ...'
//   expectLastMsgID / expectLastSequence -> 'expect: ...' (jetstream.test.js expect)
//   falsy payload matrix (D23)       -> 'payload matrix ...' (upgrade.test.js payload matrix, stream column)
//   destination subject validation (D20), single and batch
//     -> 'invalid destination subjects ...' (contracts.test.js stream-publisher validation)
//   repeating cron cadence (R23, LOCAL_TIER) -> 'schedule: a repeating cron ...'
//   native schedule delivery, config schedule fields, msg.schedule precedence
//     -> 'schedule: ...'             (jetstream.test.js schedule once / config fields / override)
//   tracing header on and off        -> 'tracing: ...' (jetstream.test.js tracing on / off)
//   batch-publish, atomic abort, client-side rejections -> 'batch-publish ...'
//   create/update (payload and properties)/info/list/purge/delete, Catch code/source, unknown op
//     -> 'stream management ...'    (jetstream.test.js purge, allowDirect update; contracts.test.js Catch)
//   close while init is pending against a dead port and a blackhole socket
//     -> 'close ...'                (stream-publisher-close.test.js)
//   partial redeploy of the modified node -> 'partial redeploy ...' (new; an unchanged sibling is not restarted)
//
// Dropped: editor-source.test.js (HTML parsers; moved to test/runtime/editor-source.test.js).
// Not moved, assigned to the integration owner (T5d): the legacy example 02 case in
//   contracts.test.js spans stream-publisher AND stream-consumer; keep the original
//   until it is moved. C11 (section 28): wait for the stream-publisher status
//   "stream EVENTS created" before the consumer step.
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { setTimeout: sleep } = require('node:timers/promises');
const { once } = require('node:events');
const { promisify } = require('node:util');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { connect } = require('@nats-io/transport-node');
const { jetstream, jetstreamManager } = require('@nats-io/jetstream');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const localTier = process.env.LOCAL_TIER === '1' ? false : 'local tier';

const uid = () => randomBytes(4).toString('hex');
const packageDir = path.resolve(__dirname, '../..');
const td = new TextDecoder();

describe('stream-publisher', () => {
  let nats, red, nc, jsm, js;
  const id = uid();
  const S = s => `SP${id}${s}`; // stream names
  const subj = s => `sp.${id}.${s}`; // subjects

  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir });
    nc = await connect({ servers: nats.url });
    jsm = await jetstreamManager(nc);
    js = jetstream(nc);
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

  const server = (sid, url, extra = {}) => ({
    id: sid,
    type: 'nats-suite-server',
    server: url,
    authMethod: 'none',
    reconnectTimeWait: 1000,
    timeout: 10000,
    pingInterval: 30000,
    maxPingOut: 3,
    debug: false,
    ...extra,
  });
  const baseFlow = url => [
    { id: 'tab', type: 'tab', label: 'sp' },
    server('srv', url),
    // 'dbg' = node output, 'dbgc' = Catch, 'dbgd' = Complete
    ...['dbg', 'dbgc', 'dbgd'].map(d => ({
      id: d,
      type: 'debug',
      z: 'tab',
      active: true,
      tosidebar: true,
      complete: 'true',
      wires: [],
    })),
    { id: 'n-catch', type: 'catch', z: 'tab', scope: null, wires: [['dbgc']] },
    {
      id: 'n-complete',
      type: 'complete',
      z: 'tab',
      scope: ['n-pub'],
      wires: [['dbgd']],
    },
  ];
  const inject = (iid, to, props) => ({
    id: `i-${iid}`,
    type: 'inject',
    z: 'tab',
    props: props.map(([p, v, vt]) => ({ p, v, vt })),
    once: false,
    wires: [[`n-${to}`]],
  });
  const pubNode = (nid, cfg) => ({
    id: `n-${nid}`,
    type: 'nats-suite-stream-publisher',
    z: 'tab',
    server: 'srv',
    storage: 'memory',
    operation: 'publish',
    scheduleType: 'none',
    debug: false,
    ...cfg,
    wires: [['dbg']],
  });
  const fn = (fid, func, to) => ({
    id: `n-${fid}`,
    type: 'function',
    z: 'tab',
    func,
    outputs: 1,
    wires: [[`n-${to}`]],
  });
  const green = nid => red.waitForStatus(`n-${nid}`, s => s.fill === 'green');
  const created = nid =>
    red.waitForStatus(
      `n-${nid}`,
      s => s.fill === 'green' && s.text === 'stream created'
    );

  // Inject and return the first msg on a debug node matching the predicate.
  const fireOn = async (dbg, iid, pred) =>
    (
      await Promise.all([
        red.waitForDebug(d => d.id === dbg && pred(d.msg)),
        red.inject(`i-${iid}`),
      ])
    )[0].msg;
  const fire = (iid, pred = () => true) => fireOn('dbg', iid, pred);
  const caught = (iid, pred = () => true) => fireOn('dbgc', iid, pred);
  const stored = async (stream, seq) => {
    const m = await jsm.streams.getMessage(stream, { seq });
    return { subject: m.subject, data: td.decode(m.data), header: m.header };
  };
  // Messages on one subject of a stream (0 when none).
  const count = async (stream, subject) =>
    (await jsm.streams.info(stream, { subjects_filter: subject })).state
      .subjects?.[subject] ?? 0;

  const traceSubject = subj('trace.dest');
  const preStream = S('PRE');
  const atTime = '2099-01-01T00:00:00Z';
  const forms = [
    '',
    ' ',
    'a b',
    'a\tb',
    'a\nb',
    'a.*',
    'a.>',
    '.a',
    'a.',
    'a..b',
  ];

  before(async () => {
    // A stream that exists before the node starts, without allow_direct.
    await jsm.streams.add({
      name: preStream,
      subjects: [subj('pre.>')],
      storage: 'file',
    });
    const flow = [
      ...baseFlow(nats.url),
      server('srv2', nats.url, {
        enableTracing: true,
        traceDestination: traceSubject,
      }),
      // The main node: every publish-path case runs through it.
      pubNode('pub', {
        streamName: S('PUB'),
        subjectPattern: subj('pub.>'),
        defaultSubject: subj('pub.def'),
        allowDirect: true,
        allowAtomic: true,
        allowMsgSchedules: true,
        maxConsumers: 2,
      }),
      // Same stream, shared; no auto-create, so no creation race.
      pubNode('nodef', {
        streamName: S('PUB'),
        subjectPattern: subj('pub.>'),
        defaultSubject: '',
        createOnInit: false,
      }),
      pubNode('baddef', {
        streamName: S('PUB'),
        subjectPattern: subj('pub.>'),
        defaultSubject: 'sv..x',
        createOnInit: false,
      }),
      pubNode('cfgsched', {
        streamName: S('CS'),
        subjectPattern: subj('cs.>'),
        defaultSubject: subj('cs.sched'),
        allowMsgSchedules: true,
        scheduleType: 'cron',
        scheduleCron: '0 0 0 1 1 *',
        scheduleTarget: subj('cs.target'),
      }),
      pubNode('cfgat', {
        streamName: S('CS'),
        subjectPattern: subj('cs.>'),
        defaultSubject: subj('cs.sched3'),
        createOnInit: false,
        scheduleType: 'at',
        scheduleAt: atTime,
        scheduleTarget: subj('cs.target'),
      }),
      {
        ...pubNode('trace', {
          streamName: S('TR'),
          subjectPattern: subj('tr.>'),
          defaultSubject: subj('tr.a'),
        }),
        server: 'srv2',
      },
      // Legacy 1.0.1 config shape: no createOnInit key, persist mode async.
      pubNode('asyncp', {
        streamName: S('ASYNC'),
        subjectPattern: subj('async.>'),
        defaultSubject: subj('async.a'),
        storage: 'file',
        persistMode: 'async',
      }),
      pubNode('pre', {
        streamName: preStream,
        subjectPattern: subj('pre.>'),
        defaultSubject: subj('pre.a'),
        storage: 'file',
        persistMode: 'async',
        allowDirect: true,
      }),
      pubNode('exp', {
        streamName: S('EXP'),
        subjectPattern: subj('exp.>'),
        defaultSubject: subj('exp.a'),
      }),
      // Management node: the stream is created by the 'create' operation.
      pubNode('ops', {
        streamName: S('OPS'),
        subjectPattern: subj('ops.>'),
        defaultSubject: subj('ops.a.1'),
        createOnInit: false,
      }),
      // injects: publish path
      inject('p1', 'pub', [
        ['payload', 'hello', 'str'],
        ['headers', '{"x-a":"1","x-b":2}', 'json'],
        ['_msgID', 'dedup-1', 'str'],
      ]),
      inject('p1b', 'pub', [
        ['payload', 'hello', 'str'],
        ['_msgID', 'dedup-1', 'str'],
      ]),
      inject('src', 'pub', [
        ['payload', 'x', 'str'],
        ['subject', subj('pub.src'), 'str'],
        ['headers', '{"Nats-Stream-Source":"other","x-keep":"k"}', 'json'],
      ]),
      inject('subj-msg', 'pub', [
        ['payload', 'by-msg', 'str'],
        ['subject', subj('pub.msg'), 'str'],
        ['topic', subj('pub.topic'), 'str'],
      ]),
      inject('subj-empty', 'pub', [
        ['payload', 'by-empty', 'str'],
        ['subject', '', 'str'],
      ]),
      inject('subj-default', 'pub', [['payload', 'by-default', 'str']]),
      // expect
      inject('e-base', 'exp', [
        ['payload', 'base', 'str'],
        ['subject', subj('exp.a'), 'str'],
        ['_msgID', 'base-id', 'str'],
      ]),
      inject('e-bad-id', 'exp', [
        ['payload', 'bad-id', 'str'],
        ['subject', subj('exp.a'), 'str'],
        ['expectLastMsgID', 'wrong-id', 'str'],
      ]),
      inject('e-ok-id', 'exp', [
        ['payload', 'ok-id', 'str'],
        ['subject', subj('exp.a'), 'str'],
        ['expectLastMsgID', 'base-id', 'str'],
        ['_msgID', 'second-id', 'str'],
      ]),
      inject('e-bad-seq', 'exp', [
        ['payload', 'bad-seq', 'str'],
        ['subject', subj('exp.a'), 'str'],
        ['expectLastSequence', '999999', 'num'],
      ]),
      inject('e-ok-seq', 'exp', [
        ['payload', 'ok-seq', 'str'],
        ['subject', subj('exp.a'), 'str'],
        ['expectLastSequence', '2', 'num'],
      ]),
      // schedule
      fn(
        'sched',
        `msg.subject = '${subj('pub.sched')}';
msg.schedule = { specification: { at: new Date(Date.now() + 1000).toISOString() }, target: '${subj('pub.target')}' };
return msg;`,
        'pub'
      ),
      inject('sched', 'sched', [['payload', 'scheduled', 'str']]),
      inject('cs-cfg', 'cfgsched', [['payload', 'cfg', 'str']]),
      inject('cs-at', 'cfgat', [['payload', 'at', 'str']]),
      fn(
        'cs-over',
        `msg.subject = '${subj('cs.sched2')}';
msg.schedule = { specification: { cron: '0 0 0 2 2 *' }, target: '${subj('cs.other')}' };
return msg;`,
        'cfgsched'
      ),
      inject('cs-over', 'cs-over', [['payload', 'over', 'str']]),
      fn(
        'cs-cron',
        `msg.subject = '${subj('cs.cron')}';
msg.schedule = { specification: { cron: '*/2 * * * * *' }, target: '${subj('cs.tick')}' };
return msg;`,
        'cfgsched'
      ),
      inject('cs-cron', 'cs-cron', [['payload', 'tick', 'str']]),
      // tracing: on through srv2, off with a msg.options attempt through pub
      inject('tr-on', 'trace', [['payload', 'traced', 'str']]),
      inject('tr-off', 'pub', [
        ['payload', 'untraced', 'str'],
        ['subject', subj('pub.untraced'), 'str'],
        ['options', `{"traceDestination":"${traceSubject}"}`, 'json'],
      ]),
      // falsy payload matrix
      fn(
        'matrix',
        `const v = {
  zero: () => 0, false: () => false, empty: () => '', null: () => null,
  undef: () => undefined, emptyBuffer: () => Buffer.alloc(0),
  buffer: () => Buffer.from('ab'), u8: () => new Uint8Array([1, 2]),
  object: () => ({ a: 1 }), string: () => 's',
};
msg.payload = v[msg.topic]();
msg.subject = '${subj('pub.fy.')}' + msg.topic;
return msg;`,
        'pub'
      ),
      ...[
        'zero',
        'false',
        'empty',
        'null',
        'undef',
        'emptyBuffer',
        'buffer',
        'u8',
        'object',
        'string',
      ].map(k => inject(`fy-${k}`, 'matrix', [['topic', k, 'str']])),
      // invalid destination subjects
      inject('v-baddef', 'baddef', [['payload', 'baddef', 'str']]),
      inject('v-nodef', 'nodef', [['payload', 'nodef', 'str']]),
      ...forms.flatMap((f, i) => [
        // a msg.subject of '' falls back to the valid default: not a failure
        ...(f === ''
          ? []
          : [
              inject(`v-s${i}`, 'pub', [
                ['payload', `s${i}`, 'str'],
                ['subject', f, 'str'],
              ]),
            ]),
        fn(
          `v-b${i}`,
          `msg.operation = 'batch-publish';
msg.batch = [{ subject: '${subj('pub.bv')}' }, { subject: ${JSON.stringify(f)} }, { subject: '${subj('pub.bv')}' }];
return msg;`,
          'pub'
        ),
        inject(`v-b${i}`, `v-b${i}`, [['payload', `b${i}`, 'str']]),
      ]),
      fn(
        'v-bmissing',
        `msg.operation = 'batch-publish';
msg.batch = [{ subject: '${subj('pub.bv')}' }, {}, { subject: '${subj('pub.bv')}' }];
return msg;`,
        'pub'
      ),
      inject('v-bmissing', 'v-bmissing', [['payload', 'bmissing', 'str']]),
      // batch-publish
      ...[
        [
          'b-ok',
          [
            ['a', 'one'],
            ['b', 'two'],
            ['c', 'three'],
            ['d', 'four'],
          ],
        ],
        ['b-one', [['a', 'one']]],
        ['b-empty', []],
      ].flatMap(([name, items]) => [
        fn(
          name,
          `msg.operation = 'batch-publish';
msg.batch = ${JSON.stringify(items.map(([s, p]) => ({ subject: subj(`pub.${name === 'b-ok' ? 'batch' : name}.${s}`), payload: p })))};
return msg;`,
          'pub'
        ),
        inject(name, name, [['payload', name, 'str']]),
      ]),
      ...[
        // first-item expect mismatch aborts the whole batch
        ['b-abort', { first: { expect: { lastSequence: 999999 } } }],
        // expect on a later item is rejected client-side
        ['b-mid', { mid: { expect: { lastSequence: 1 } } }],
      ].flatMap(([name, spec]) => [
        fn(
          name,
          `msg.operation = 'batch-publish';
msg.batch = [
  Object.assign({ subject: '${subj(`pub.${name}`)}', payload: 'first' }, ${JSON.stringify(spec.first ?? {})}),
  Object.assign({ subject: '${subj(`pub.${name}`)}', payload: 'mid' }, ${JSON.stringify(spec.mid ?? {})}),
  { subject: '${subj(`pub.${name}`)}', payload: 'last' },
];
return msg;`,
          'pub'
        ),
        inject(name, name, [['payload', name, 'str']]),
      ]),
      // stream management through 'ops'
      ...[
        [
          'create',
          {
            name: S('OPS'),
            subjects: [subj('ops.>')],
            storage: 'memory',
            max_msgs: 100,
            allow_direct: true,
          },
        ],
        ['update', { name: S('OPS'), max_msgs: 50 }],
        [
          'create-diff',
          {
            name: S('OPS'),
            subjects: [subj('ops.>')],
            storage: 'memory',
            max_msgs: 7,
          },
        ],
      ].map(([op, payload]) =>
        inject(`op-${op}`, 'ops', [
          ['operation', op.replace('-diff', ''), 'str'],
          ['payload', JSON.stringify(payload), 'json'],
        ])
      ),
      // update from msg properties (no payload): merged over the stream's config
      inject('op-update-subjects', 'ops', [
        ['operation', 'update', 'str'],
        ['subjects', `${subj('ops.a.>')}, ${subj('ops.b.>')}`, 'str'],
        ['maxMessages', '40', 'str'],
        ['allowAtomic', 'true', 'bool'],
      ]),
      // create from msg properties (no payload)
      inject('op-create-props', 'ops', [
        ['operation', 'create', 'str'],
        ['stream', S('PROPS'), 'str'],
        ['subjects', subj('props.>'), 'str'],
        ['maxMessages', '9', 'str'],
        ['maxAge', '1h', 'str'],
        ['denyDelete', 'true', 'bool'],
      ]),
      inject('op-update-subjects-old', 'ops', [
        ['operation', 'update-subjects', 'str'],
      ]),
      inject('op-publish', 'ops', [
        ['operation', 'publish', 'str'],
        ['payload', 'm', 'str'],
      ]),
      inject('op-info', 'ops', [['operation', 'info', 'str']]),
      inject('op-list', 'ops', [
        ['operation', 'list', 'str'],
        ['subject', subj('ops.a.1'), 'str'],
      ]),
      inject('op-purge', 'ops', [['operation', 'purge', 'str']]),
      inject('op-delete', 'ops', [['operation', 'delete', 'str']]),
      inject('op-frob', 'ops', [['operation', 'frob', 'str']]),
    ];
    const after = red.lines.length;
    await Promise.all([
      ...['pub', 'nodef', 'baddef', 'trace', 'ops', 'exp'].map(green),
      created('pub'),
      created('cfgsched'),
      green('cfgat'),
      created('trace'),
      created('asyncp'),
      green('pre'),
      red.deploy(flow),
    ]);
    // The mismatch warning is logged once while the 'pre' node starts.
    await red.waitForLog(/persist_mode.*cannot be applied/, { after });
  });

  test('auto-create at start: stored config, max_consumers -1 vs an explicit limit', async () => {
    const info = await jsm.streams.info(S('PUB'));
    assert.deepEqual(
      [
        info.config.subjects,
        info.config.storage,
        info.config.allow_direct,
        info.config.allow_atomic,
        info.config.allow_msg_schedules,
        info.config.max_consumers,
      ],
      [[subj('pub.>')], 'memory', true, true, true, 2]
    );
    // Not set in the node: the node sends -1 (server default applies).
    assert.equal((await jsm.streams.info(S('CS'))).config.max_consumers, -1);
    // The explicit limit of 2 is enforced by the server: the third consumer is
    // rejected with 10026 (maximum consumers limit reached).
    for (const n of ['c1', 'c2'])
      await jsm.consumers.add(S('PUB'), { durable_name: n });
    await assert.rejects(
      jsm.consumers.add(S('PUB'), { durable_name: 'c3' }),
      err => err.code === 10026 || err.message.includes('maximum consumers')
    );
    assert.equal(
      (await jsm.streams.info(S('ASYNC'))).config.persist_mode,
      'async'
    );
    for (const n of ['c1', 'c2']) await jsm.consumers.delete(S('PUB'), n);
  });

  test('existing stream: allow_* flags are upgraded, a persist_mode mismatch only warns', async () => {
    // The upgrade runs after the connection turns green: poll until applied.
    const end = Date.now() + 10_000;
    let config = (await jsm.streams.info(preStream)).config;
    while (!config.allow_direct && Date.now() < end) {
      await sleep(100); // allow-timer: no broker event for a config update
      config = (await jsm.streams.info(preStream)).config;
    }
    assert.deepEqual(
      [config.allow_direct, config.persist_mode],
      [true, undefined] // the server omits the default persist_mode
    );
  });

  test('publish: output fields, Complete, dedup id, headers, subject precedence', async () => {
    const [out, done] = await Promise.all([
      red.waitForDebug(d => d.id === 'dbg' && d.msg.payload === 'hello'),
      red.waitForDebug(d => d.id === 'dbgd' && d.msg.payload === 'hello'),
      red.inject('i-p1'),
    ]);
    assert.deepEqual(
      [
        out.msg.published,
        out.msg.stream,
        out.msg.subject,
        out.msg._duplicate,
        done.msg.complete.source.id,
        done.msg.published,
      ],
      [true, S('PUB'), subj('pub.def'), false, 'n-pub', true]
    );
    const m = await stored(S('PUB'), out.msg.sequence);
    assert.deepEqual(
      [m.data, m.header.get('x-a'), m.header.get('x-b')],
      ['hello', '1', '2']
    );
    // Same dedup id again: the server reports a duplicate, nothing is stored.
    const dup = await fire('p1b', x => x.payload === 'hello');
    assert.deepEqual([dup._duplicate, dup.sequence], [true, out.msg.sequence]);
    assert.equal(await count(S('PUB'), subj('pub.def')), 1);
    // msg.subject wins; msg.topic is ignored; '' and a missing subject use the default.
    const bySubject = await fire('subj-msg', x => x.payload === 'by-msg');
    const byEmpty = await fire('subj-empty', x => x.payload === 'by-empty');
    const byDefault = await fire(
      'subj-default',
      x => x.payload === 'by-default'
    );
    // The broker's own record of where each message went.
    const where = [];
    for (const o of [bySubject, byEmpty, byDefault])
      where.push((await stored(S('PUB'), o.sequence)).subject);
    assert.deepEqual(where, [
      subj('pub.msg'),
      subj('pub.def'),
      subj('pub.def'),
    ]);
    assert.equal(await count(S('PUB'), subj('pub.topic')), 0);
  });

  test('headers: Nats-Stream-Source is dropped, the other headers are published (error 10227 avoided)', async () => {
    // The server rejects the header on nats-server 2.15 and later (T8, section 9b).
    const caughtError = (async () => {
      try {
        await red.waitForDebug(
          d => d.id === 'dbgc' && d.msg?.payload === 'x',
          1000 // allow-timer: bounded negative window, nothing marks "no error"
        );
        return true;
      } catch {
        return false;
      }
    })();
    const [out] = await Promise.all([
      red.waitForDebug(d => d.id === 'dbg' && d.msg.payload === 'x'),
      red.inject('i-src'),
    ]);
    assert.equal(await caughtError, false, 'nothing reaches Catch');
    assert.equal(out.msg.published, true);
    const seq = (
      await jsm.streams.getMessage(S('PUB'), { last_by_subj: subj('pub.src') })
    ).seq;
    const { header } = await stored(S('PUB'), seq);
    assert.deepEqual(
      [header.get('Nats-Stream-Source'), header.get('x-keep')],
      ['', 'k']
    );
  });

  test('expect: lastMsgID and lastSequence are enforced by the server', async () => {
    const base = await fire('e-base', m => m.payload === 'base');
    const badId = await fire('e-bad-id', m => m.payload === 'bad-id');
    assert.deepEqual(
      [badId.published, /wrong last msg/i.test(badId.error)],
      [false, true]
    );
    const okId = await fire('e-ok-id', m => m.payload === 'ok-id');
    assert.deepEqual(
      [okId.published, okId.sequence],
      [true, base.sequence + 1]
    );
    const badSeq = await fire('e-bad-seq', m => m.payload === 'bad-seq');
    assert.deepEqual(
      [badSeq.published, /wrong last sequence/i.test(badSeq.error)],
      [false, true]
    );
    const okSeq = await fire('e-ok-seq', m => m.payload === 'ok-seq');
    assert.deepEqual(
      [base.sequence, okSeq.published, okSeq.sequence],
      [1, true, 3]
    );
  });

  test('payload matrix (D23): what each falsy and binary value stores', async () => {
    const keys = [
      'zero',
      'false',
      'empty',
      'null',
      'undef',
      'emptyBuffer',
      'buffer',
      'u8',
      'object',
      'string',
    ];
    const got = {};
    for (const k of keys) {
      const out = await fire(`fy-${k}`, m => m.topic === k);
      assert.equal(out.published, true, k);
      got[k] = (await stored(S('PUB'), out.sequence)).data;
    }
    // Pinned as 1.0.1 does today (several cells are lossy, see D23).
    assert.deepEqual(got, {
      zero: '0',
      false: 'false',
      empty: '',
      null: 'null',
      undef: 'undefined',
      emptyBuffer: '',
      buffer: 'ab',
      u8: '{"0":1,"1":2}',
      object: '{"a":1}',
      string: 's',
    });
  });

  test('invalid destination subjects (D20): single and batch, nothing is sent', async () => {
    const tags = [
      'baddef',
      'nodef',
      ...forms.flatMap((f, i) => (f === '' ? [`b${i}`] : [`s${i}`, `b${i}`])),
      'bmissing',
    ];
    const before = (await jsm.streams.info(S('PUB'))).state.messages;
    for (const tag of tags) {
      const c = await caught(`v-${tag}`, m => m.payload === tag);
      assert.equal(c.error.code, 'INVALID_SUBJECT', tag);
    }
    assert.equal(await count(S('PUB'), subj('pub.bv')), 0);
    assert.equal((await jsm.streams.info(S('PUB'))).state.messages, before);
    // A valid subject still publishes.
    const ok = await fire('subj-default', m => m.payload === 'by-default');
    assert.equal(ok.published, true);
    assert.equal((await jsm.streams.info(S('PUB'))).state.messages, before + 1);
  });

  test('schedule: native at delivers, config fields apply, msg.schedule wins', async () => {
    await jsm.consumers.add(S('PUB'), {
      durable_name: 'sched',
      filter_subject: subj('pub.target'),
      ack_policy: 'explicit',
    });
    const consumer = await js.consumers.get(S('PUB'), 'sched');
    const out = await fire('sched', m => m.payload === 'scheduled');
    assert.equal(out.published, true);
    const delivered = await consumer.next({ expires: 15_000 });
    assert.deepEqual(
      [delivered?.string(), delivered?.subject],
      ['scheduled', subj('pub.target')]
    );
    delivered.ack();
    // Configured cron, configured at, and msg.schedule over the config: the stored
    // schedule message carries the specification and the target.
    const cfg = await fire('cs-cfg', m => m.payload === 'cfg');
    const at = await fire('cs-at', m => m.payload === 'at');
    const over = await fire('cs-over', m => m.payload === 'over');
    const got = [];
    for (const o of [cfg, at, over]) {
      const { header } = await stored(S('CS'), o.sequence);
      got.push([
        header.get('Nats-Schedule'),
        header.get('Nats-Schedule-Target'),
      ]);
    }
    assert.deepEqual(got, [
      ['0 0 0 1 1 *', subj('cs.target')],
      [`@at ${atTime}`, subj('cs.target')],
      ['0 0 0 2 2 *', subj('cs.other')],
    ]);
  });

  test(
    'schedule: a repeating cron delivers on its cadence (R23)',
    { skip: localTier },
    async () => {
      await jsm.consumers.add(S('CS'), {
        durable_name: 'cron',
        filter_subject: subj('cs.tick'),
        ack_policy: 'explicit',
      });
      const consumer = await js.consumers.get(S('CS'), 'cron');
      await fire('cs-cron', m => m.payload === 'tick');
      const times = [];
      for (let i = 0; i < 2; i++) {
        const m = await consumer.next({ expires: 10_000 });
        assert.equal(m?.string(), 'tick');
        times.push(Date.now());
        m.ack();
      }
      const gap = times[1] - times[0];
      assert.ok(
        gap > 500 && gap < 6000,
        `gap ${gap}ms is about the 2 s cadence`
      );
    }
  );

  test('tracing: the header follows the server node switch only', async () => {
    const events = nc.subscribe(traceSubject, { max: 1, timeout: 10_000 });
    await nc.flush();
    const on = await fire('tr-on', m => m.payload === 'traced');
    for await (const ev of events)
      assert.deepEqual(
        JSON.parse(td.decode(ev.data)).request.header['Nats-Trace-Dest'],
        [traceSubject]
      );
    assert.equal(on.published, true);
    // Off: msg.options.traceDestination emits no trace event.
    const quiet = nc.subscribe(traceSubject);
    await nc.flush();
    const seen = [];
    const reader = (async () => {
      for await (const m of quiet) seen.push(m);
    })();
    const off = await fire('tr-off', m => m.payload === 'untraced');
    assert.equal(off.published, true);
    await sleep(1500); // allow-timer: bounded negative window, a trace event would arrive within ms
    quiet.unsubscribe();
    await reader;
    assert.equal(seen.length, 0);
  });

  test('batch-publish: atomic commit, atomic abort, client-side rejections', async () => {
    const total = async () => (await jsm.streams.info(S('PUB'))).state.messages;
    const before = await total();
    const ok = await fire('b-ok', m => m.operation === 'BATCH-PUBLISH');
    assert.equal(ok.error, undefined);
    assert.equal(ok.payload.count, 4);
    assert.equal(await total(), before + 4);
    const pairs = [];
    for (let q = ok.payload.seq - 3; q <= ok.payload.seq; q++) {
      const m = await stored(S('PUB'), q);
      pairs.push([m.subject, m.data]);
    }
    assert.deepEqual(
      pairs,
      [
        ['a', 'one'],
        ['b', 'two'],
        ['c', 'three'],
        ['d', 'four'],
      ].map(([x, p]) => [subj(`pub.batch.${x}`), p])
    );
    // Fewer than 2 items is not a batch (start and commit each publish a message).
    for (const name of ['b-one', 'b-empty']) {
      const c = await caught(name, m => m.payload === name);
      assert.match(c.error.message, /at least 2 items/, name);
    }
    const mid = await caught('b-mid', m => m.payload === 'b-mid');
    assert.match(mid.error.message, /cannot use "expect"/);
    // A server-side expect failure on the first item: zero messages land.
    const abort = await caught('b-abort', m => m.payload === 'b-abort');
    assert.ok(abort.error.message);
    assert.equal(await total(), before + 4);
    for (const subject of [
      subj('pub.b-one.a'),
      subj('pub.b-abort'),
      subj('pub.b-mid'),
    ])
      assert.equal(await count(S('PUB'), subject), 0, subject);
  });

  test('stream management: create, update, info, list, purge, delete, errors', async () => {
    const op = (name, pred) =>
      fire(`op-${name}`, m => m.operation === name || pred?.(m));
    const created_ = await op('create');
    assert.deepEqual(
      [
        created_.payload.success,
        created_.payload.stream,
        created_.payload.config.max_msgs,
      ],
      [true, S('OPS'), 100]
    );
    // The stream already exists: the legacy example 02 failure, server error 10058.
    const again = await caught('op-create-diff', m => m.operation === 'create');
    // BUG(T5): no msg.error.code for JetStream API errors (10058 is only in the text).
    assert.match(again.error.message, /stream name already in use/);
    const upd = await op('update');
    assert.deepEqual(
      [
        upd.payload.operation,
        upd.payload.success,
        upd.payload.config.max_msgs,
        upd.payload.config.allow_direct,
      ],
      ['update', true, 50, true] // allow_direct is preserved by a partial update
    );
    const subs = await op('update-subjects', m => m.operation === 'update');
    assert.deepEqual(
      [
        subs.payload.config.subjects,
        subs.payload.config.max_msgs,
        subs.payload.config.allow_atomic,
        subs.payload.config.allow_direct,
      ],
      [[subj('ops.a.>'), subj('ops.b.>')], 40, true, true]
    );
    // create from msg properties: ints, durations and flags are mapped
    const props = await fire(
      'op-create-props',
      m => m.operation === 'create' && m.payload?.stream === S('PROPS')
    );
    assert.deepEqual(
      [
        props.payload.config.max_msgs,
        props.payload.config.max_age,
        props.payload.config.deny_delete,
        props.payload.config.storage,
      ],
      [9, 3600e9, true, 'memory']
    );
    await jsm.streams.delete(S('PROPS'));
    // 1.0.1 operation dropped in 2.0.0
    const old = await caught(
      'op-update-subjects-old',
      m => m.operation === 'update-subjects'
    );
    assert.match(old.error.message, /Unknown operation: update-subjects/);
    for (let i = 0; i < 2; i++)
      await fire('op-publish', m => m.published === true);
    const info = await op('info');
    assert.deepEqual(
      [info.payload.stream, info.payload.state.messages],
      [S('OPS'), 2]
    );
    const list = await op('list', m => m.operation === 'LIST');
    assert.deepEqual(
      [list.count, list.payload[0].name, list.payload[0].messages],
      [1, S('OPS'), 2]
    );
    const purged = await op('purge');
    assert.deepEqual(
      [purged.payload.operation, purged.payload.success],
      ['purge', true]
    );
    assert.equal((await jsm.streams.info(S('OPS'))).state.messages, 0);
    const deleted = await op('delete');
    assert.deepEqual(
      [deleted.payload.operation, deleted.payload.success],
      ['delete', true]
    );
    await assert.rejects(jsm.streams.info(S('OPS')), /not found/);
    // Catch: a real failure carries the server code and the node as source.
    const missing = await caught('op-info', m => m.operation === 'info');
    assert.deepEqual(
      [/stream not found/.test(missing.error.message), missing.error.source.id],
      [true, 'n-ops']
    );
    const frob = await caught('op-frob', m => m.operation === 'frob');
    assert.match(frob.error.message, /Unknown operation: frob/);
  });
});

describe('stream-publisher lifecycle', () => {
  let nats, red, nc, jsm;
  const id = uid();
  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir });
    nc = await connect({ servers: nats.url });
    jsm = await jetstreamManager(nc);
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

  const flow = (url, extra = {}) => [
    { id: 'tab', type: 'tab', label: 'sp-life' },
    {
      id: 'srv',
      type: 'nats-suite-server',
      server: url,
      authMethod: 'none',
      timeout: 10000,
    },
    {
      id: 'dbg',
      type: 'debug',
      z: 'tab',
      active: true,
      complete: 'true',
      wires: [],
    },
    {
      id: 'n-pub',
      type: 'nats-suite-stream-publisher',
      z: 'tab',
      server: 'srv',
      streamName: `SL${id}`,
      subjectPattern: `sl.${id}.>`,
      defaultSubject: `sl.${id}.a`,
      storage: 'memory',
      operation: 'publish',
      scheduleType: 'none',
      ...extra,
      wires: [['dbg']],
    },
    {
      id: 'i-pub',
      type: 'inject',
      z: 'tab',
      props: [{ p: 'payload', v: 'x', vt: 'str' }],
      once: false,
      wires: [['n-pub']],
    },
  ];

  // Bound a promise by its own deadline, independent of the harness timeouts.
  const within = async (promise, ms, what) => {
    const ac = new AbortController();
    try {
      return await Promise.race([
        promise,
        (async () => {
          await sleep(ms, undefined, { signal: ac.signal });
          throw new Error(`${what} took longer than ${ms} ms`);
        })(),
      ]);
    } finally {
      ac.abort();
    }
  };
  // Removing the flow must finish quickly while the node's init is still pending.
  const closeWithin = async (url, accepted) => {
    await red.deploy(flow(url));
    await accepted; // the node really reached the socket
    await within(red.deploy([]), 5000, 'removing the flow');
  };

  test('close completes while init is pending: dead port', () =>
    closeWithin('nats://127.0.0.1:1'));

  test('close completes while init is pending: blackhole socket', async () => {
    // Accepts the TCP connection and never sends the NATS INFO.
    const sockets = new Set();
    const hole = net.createServer(s => {
      sockets.add(s);
      s.on('error', () => {});
    });
    await once(hole.listen(0, '127.0.0.1'), 'listening');
    try {
      const accepted = once(hole, 'connection', {
        signal: AbortSignal.timeout(10_000),
      });
      await closeWithin(`nats://127.0.0.1:${hole.address().port}`, accepted);
    } finally {
      for (const s of sockets) s.destroy();
      await promisify(hole.close.bind(hole))();
    }
  });

  test('partial redeploy: the modified node publishes to its new subject, an unchanged sibling is not restarted', async () => {
    const A = `sl.${id}.a`;
    const B = `sl.${id}.b`;
    const sibling = {
      id: 'n-sib',
      type: 'nats-suite-stream-publisher',
      z: 'tab',
      server: 'srv',
      streamName: `SLS${id}`,
      subjectPattern: `sls.${id}.>`,
      defaultSubject: `sls.${id}.a`,
      storage: 'memory',
      operation: 'publish',
      scheduleType: 'none',
      wires: [['dbg']],
    };
    // the debug logs come from the server config now
    const both = extra => [
      ...flow(nats.url, extra).map(n =>
        n.id === 'srv' ? { ...n, debug: true } : n
      ),
      sibling,
    ];
    await Promise.all([
      red.waitForStatus('n-pub', s => s.fill === 'green'),
      red.waitForStatus('n-sib', s => s.fill === 'green'),
      red.deploy(both()),
    ]);
    const first = await Promise.all([
      red.waitForDebug(d => d.id === 'dbg' && d.msg.published === true),
      red.inject('i-pub'),
    ]);
    assert.equal(first[0].msg.subject, A);
    const mark = red.lines.length;
    await Promise.all([
      red.waitForStatus('n-pub', s => s.fill === 'green'),
      red.deploy(both({ defaultSubject: B }), 'nodes'),
    ]);
    await red.waitForLog(/n-pub\] \[STREAM PUB\] Stream exists/, {
      after: mark,
    });
    // The sibling logs "Stream exists" on every start: no such line for it.
    assert.deepEqual(
      red.lines.slice(mark).filter(l => /n-sib/.test(l)),
      []
    );
    const [second] = await Promise.all([
      red.waitForDebug(d => d.id === 'dbg' && d.msg.published === true),
      red.inject('i-pub'),
    ]);
    assert.equal(second.msg.subject, B);
    const info = await jsm.streams.info(`SL${id}`, {
      subjects_filter: `sl.${id}.>`,
    });
    assert.deepEqual(info.state.subjects, { [A]: 1, [B]: 1 });
  });
});

describe('stream-publisher counters and advanced options', () => {
  let nats, red, nc, jsm, js;
  const id = uid();
  const S = s => `SX${id}${s}`;
  const subj = s => `sx.${id}.${s}`;
  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir });
    nc = await connect({ servers: nats.url });
    jsm = await jetstreamManager(nc);
    js = jetstream(nc);
    // The mirror and source origin.
    await jsm.streams.add({
      name: S('ORIGIN'),
      subjects: [subj('origin.>')],
      storage: 'memory',
    });
    const node = (nid, cfg) => ({
      id: `n-${nid}`,
      type: 'nats-suite-stream-publisher',
      z: 'tab',
      server: 'srv',
      storage: 'memory',
      scheduleType: 'none',
      ...cfg,
      wires: [['dbg']],
    });
    const inj = (iid, to, props) => ({
      id: `i-${iid}`,
      type: 'inject',
      z: 'tab',
      props: props.map(([p, v, vt]) => ({ p, v, vt })),
      once: false,
      wires: [[`n-${to}`]],
    });
    const created = { operation: 'create' };
    await red.deploy([
      { id: 'tab', type: 'tab', label: 'sx' },
      {
        id: 'srv',
        type: 'nats-suite-server',
        server: nats.url,
        authMethod: 'none',
        timeout: 10000,
      },
      ...['dbg', 'dbgc'].map(d => ({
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
      node('cnt', {
        operation: 'increment',
        streamName: S('CNT'),
        subjectPattern: subj('cnt.>'),
        defaultSubject: subj('cnt.a'),
        allowMsgCounter: true,
      }),
      ...['5', '-2', '9007199254740993', 'abc', '1.5'].map((v, i) =>
        inj(`inc${i}`, 'cnt', [['payload', v, 'str']])
      ),
      inj('incnum', 'cnt', [['payload', '7', 'num']]),
      node('badcnt', {
        ...created,
        streamName: S('BADCNT'),
        subjectPattern: subj('badcnt.>'),
        retention: 'workqueue',
        allowMsgCounter: true,
      }),
      inj('badcnt', 'badcnt', []),
      node('opts', {
        ...created,
        streamName: S('OPTS'),
        subjectPattern: subj('opts.>'),
        allowMsgTtl: true,
        subjectDeleteMarkerTtl: '1m',
        republish: JSON.stringify({
          src: subj('opts.>'),
          dest: subj('rp.>'),
          headers_only: true,
        }),
        subjectTransform: JSON.stringify({
          src: subj('opts.in.>'),
          dest: subj('opts.out.>'),
        }),
        streamMetadata: '{"team":"ops"}',
        consumerLimits:
          '{"inactive_threshold":60000000000,"max_ack_pending":7}',
      }),
      inj('opts', 'opts', []),
      node('badjson', {
        ...created,
        streamName: S('BADJSON'),
        subjectPattern: subj('badjson.>'),
        sources: '{"name":"x"}',
      }),
      inj('badjson', 'badjson', []),
      node('badttl', {
        ...created,
        streamName: S('BADTTL'),
        subjectPattern: subj('badttl.>'),
        allowMsgTtl: true,
        subjectDeleteMarkerTtl: 'soon',
      }),
      inj('badttl', 'badttl', []),
      node('mirror', {
        ...created,
        streamName: S('MIRROR'),
        mirror: JSON.stringify({ name: S('ORIGIN') }),
      }),
      inj('mirror', 'mirror', []),
      node('src', {
        ...created,
        streamName: S('SRC'),
        subjectPattern: subj('src.>'),
        sources: JSON.stringify([{ name: S('ORIGIN') }]),
      }),
      inj('src', 'src', []),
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

  const out = async (iid, dbg) =>
    (
      await Promise.all([
        red.waitForDebug(d => d.id === dbg),
        red.inject(`i-${iid}`),
      ])
    )[0].msg;

  test('counter: increments are decimal strings beyond 2^53, the body is empty, bad amounts are rejected', async () => {
    const vals = [];
    for (const i of ['inc0', 'inc1', 'inc2'])
      vals.push((await out(i, 'dbg')).payload);
    assert.deepEqual(vals, ['5', '3', '9007199254740996']);
    assert.equal(
      (await jsm.streams.info(S('CNT'))).config.allow_msg_counter,
      true
    );
    assert.equal((await out('incnum', 'dbg')).payload, '9007199254741003');
    const m = await jsm.streams.getMessage(S('CNT'), {
      last_by_subj: subj('cnt.a'),
    });
    assert.equal(m.data.length > 0, true); // the server stores the running total
    assert.equal(JSON.parse(td.decode(m.data)).val, '9007199254741003');
    for (const i of ['inc3', 'inc4'])
      assert.equal((await out(i, 'dbgc')).error.code, 'INVALID_INCREMENT', i);
  });

  test('counter: a stream option the server rejects reports its error', async () => {
    const c = await out('badcnt', 'dbgc');
    assert.match(
      c.error.message,
      /counter stream can only use limits retention/
    );
  });

  test('advanced options: marker TTL, republish, subject transform, metadata, consumer limits', async () => {
    const r = await out('opts', 'dbg');
    assert.equal(r.payload.success, true);
    const cfg = (await jsm.streams.info(S('OPTS'))).config;
    assert.equal(cfg.subject_delete_marker_ttl, 60e9);
    assert.deepEqual(cfg.republish, {
      src: subj('opts.>'),
      dest: subj('rp.>'),
      headers_only: true,
    });
    assert.deepEqual(cfg.subject_transform, {
      src: subj('opts.in.>'),
      dest: subj('opts.out.>'),
    });
    assert.deepEqual(cfg.metadata.team, 'ops');
    assert.equal(cfg.consumer_limits.max_ack_pending, 7);
    // The republish setting works: a published message appears on dest.
    const sub = nc.subscribe(subj('rp.x'));
    await js.publish(subj('opts.x'), 'hi');
    const [rep] = await Promise.all([sub[Symbol.asyncIterator]().next()]);
    assert.equal(rep.value.subject, subj('rp.x'));
    sub.unsubscribe();
  });

  test('advanced options: invalid JSON and marker TTL are rejected with INVALID_STREAM_OPTION', async () => {
    const a = await out('badjson', 'dbgc');
    assert.equal(a.error.code, 'INVALID_STREAM_OPTION');
    assert.match(a.error.message, /sources: expected a JSON array/);
    const b = await out('badttl', 'dbgc');
    assert.equal(b.error.code, 'INVALID_STREAM_OPTION');
    await assert.rejects(jsm.streams.info(S('BADJSON')), /not found/);
  });

  test('mirror and sources: messages from the origin arrive', async () => {
    await out('mirror', 'dbg');
    await out('src', 'dbg');
    assert.equal(
      (await jsm.streams.info(S('MIRROR'))).config.mirror.name,
      S('ORIGIN')
    );
    await js.publish(subj('origin.a'), 'from-origin');
    for (const name of ['MIRROR', 'SRC']) {
      const c = await js.consumers.get(S(name));
      const m = await c.next({ expires: 5000 });
      assert.equal(td.decode(m.data), 'from-origin', name);
    }
  });
});
