#!/usr/bin/env node
'use strict';
// Baseline performance profile. LOCAL ONLY, not CI: `node scripts/profile.js [--out file.json]`.
// One pinned NATS container + one Node-RED child (the test helpers) run a fixed workload that
// exists in 1.0.1. JSON goes to stdout (and --out); a short table goes to stderr.
// Fixed workload (change a number only with a new baseline):
//   redeploys: 20 full deploys of one flow (publish, subscribe, stream-publisher); time to
//              deployed + subscribe green (median, p95); child RSS before and after.
//   messages:  10000 x publish -> subscribe; wall time until the counting node saw all; msgs/s.
//   objects:   object-put then object-get of a 5 MiB object, 5 times; median ms each; child RSS
//              peak, sampled every 200 ms during the phase.
//   listings:  kv-get "keys" over a 1000-key bucket, stream-publisher "list" and "info";
//              1 warm-up + 9 timed runs each; median ms.
// Times include the HTTP inject round trip. Waiters are registered before each action.
const fs = require('node:fs');
const path = require('node:path');
const { startNodeRed } = require('../test/helpers/node-red');
const { startNats, IMAGE } = require('../test/helpers/nats');

const DEPLOYS = 20;
const MSGS = 10_000;
const OBJ_BYTES = 5 * 1024 * 1024;
const OBJ_RUNS = 5;
const KV_KEYS = 1000;
const LIST_RUNS = 9;
const SAMPLE_MS = 200;
const PHASE_MS = 120_000;

const median = a => {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};
const p95 = a => [...a].sort((x, y) => x - y)[Math.ceil(a.length * 0.95) - 1];
const round = n => Math.round(n * 10) / 10;
const rssMiB = pid =>
  Number(
    fs.readFileSync(`/proc/${pid}/status`, 'utf8').match(/VmRSS:\s+(\d+) kB/)[1]
  ) / 1024;
const version = name => {
  let dir = path.dirname(require.resolve(name));
  while (!fs.existsSync(path.join(dir, 'package.json')))
    dir = path.dirname(dir);
  return JSON.parse(fs.readFileSync(path.join(dir, 'package.json'))).version;
};

// New in 2.0.0 (not in 1.0.1); only with --new-ops, so the common flow stays the same.
//   newOps: stream-consumer get-batch / last-for over 1000 stored messages, stream-publisher
//           increment; 1 warm-up + 9 timed runs each; median ms.
const newOpsNodes = (srv, inject, done, counter) => {
  const stream = (id, name, pat, operation, wire, extra) => ({
    id,
    type: 'nats-suite-stream-publisher',
    z: 'tab',
    ...srv,
    streamName: name,
    subjectPattern: pat,
    operation,
    createOnInit: true,
    allowDirect: true,
    ...extra,
    wires: [[wire]],
  });
  const reader = (id, operation, label) => ({
    id,
    type: 'nats-suite-stream-consumer',
    z: 'tab',
    ...srv,
    streamName: 'PROF_B',
    consumerName: 'profb',
    operation,
    batchSize: KV_KEYS,
    createOnInit: false,
    wires: [[label]],
  });
  const stage = (id, _label, code, wire) => ({
    id,
    type: 'function',
    z: 'tab',
    outputs: 1,
    x: 0,
    y: 0,
    wires: [[wire]],
    func: code,
  });
  return [
    stream('spB', 'PROF_B', 'prof.b.>', 'publish', 'cntB', {}),
    counter('cntB', 'fillB', KV_KEYS),
    stream('spC', 'PROF_C', 'prof.c.>', 'increment', 'doneIncr', {
      allowMsgCounter: true,
      defaultSubject: 'prof.c.x',
    }),
    stage(
      'fillB',
      'b',
      `for (let i = 0; i < ${KV_KEYS}; i++) node.send({ subject: 'prof.b.' + (i % 10), payload: 'v' + i });
return null;`,
      'spB'
    ),
    inject('injFillB', ['fillB']),
    reader('rdBatch', 'get-batch', 'doneBatch'),
    reader('rdLast', 'last-for', 'doneLast'),
    stage('mkBatch', 'b', 'msg.seq = 1; return msg;', 'rdBatch'),
    stage('mkLast', 'b', "msg.subjects = ['prof.b.>']; return msg;", 'rdLast'),
    inject('injBatch', ['mkBatch']),
    inject('injLast', ['mkLast']),
    done('doneBatch', 'batch', ', count: msg.count'),
    done('doneLast', 'last', ', count: msg.count'),
    done('doneIncr', 'incr'),
    inject('injIncr', ['mkIncr']),
    stage('mkIncr', 'c', "msg.payload = '1'; return msg;", 'spC'),
  ];
};

function buildFlow(url, newOps) {
  const fn = (id, func, wires) => ({
    id,
    type: 'function',
    z: 'tab',
    func,
    outputs: 1,
    x: 0,
    y: 0,
    wires: [wires],
  });
  const inject = (id, wires, props = []) => ({
    id,
    type: 'inject',
    z: 'tab',
    props: [{ p: 'payload' }, ...props],
    payload: '',
    payloadType: 'date',
    once: false,
    x: 0,
    y: 0,
    wires: [wires],
  });
  const done = (id, label, extra = '') =>
    fn(
      id,
      `const p = { done: '${label}'${extra} };
if (msg.error) p.error = String(msg.error);
return { payload: p };`,
      ['dbg']
    );
  // Counts messages; emits one debug message when `n` have arrived, then resets.
  const counter = (id, label, n) =>
    fn(
      id,
      `let c = (context.get('c') || 0) + 1;
if (c < ${n}) { context.set('c', c); return null; }
context.set('c', 0);
return { payload: { done: '${label}' } };`,
      ['dbg']
    );
  const srv = { server: 'srv', debug: false };
  return [
    { id: 'tab', type: 'tab', label: 'profile' },
    {
      id: 'srv',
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
    // messages
    inject('injMsgs', ['genMsgs']),
    fn(
      'genMsgs',
      `for (let i = 0; i < ${MSGS}; i++) node.send({ payload: 'm' + i });
return null;`,
      ['pub']
    ),
    {
      id: 'pub',
      type: 'nats-suite-publish',
      z: 'tab',
      ...srv,
      mode: 'publish',
      dataformat: 'string',
      datapointid: 'prof.msgs',
      outputs: 0,
      wires: [],
    },
    {
      id: 'sub',
      type: 'nats-suite-subscribe',
      z: 'tab',
      ...srv,
      dataformat: 'auto',
      datapointid: 'prof.msgs',
      subscriptionMode: 'static',
      queueGroup: '',
      wires: [['cnt']],
    },
    counter('cnt', 'msgs', MSGS),
    // streams (created on init; also the target of the info listing)
    {
      id: 'spR',
      type: 'nats-suite-stream-publisher',
      z: 'tab',
      ...srv,
      streamName: 'PROF_R',
      subjectPattern: 'prof.stream.>',
      operation: 'publish',
      createOnInit: true,
      wires: [[]],
    },
    {
      id: 'spOps',
      type: 'nats-suite-stream-publisher',
      z: 'tab',
      ...srv,
      streamName: 'PROF_R', // required at init; list ignores it
      operation: 'list',
      createOnInit: false,
      wires: [['doneStream']],
    },
    inject('injStreams', ['spOps']),
    inject(
      'injInfo',
      ['spOps'],
      [
        { p: 'operation', v: 'info', vt: 'str' },
        { p: 'stream', v: 'PROF_R', vt: 'str' },
      ]
    ),
    done('doneStream', 'stream', ', op: msg.operation'),
    // objects
    inject('injPut', ['mkPut']),
    fn(
      'mkPut',
      `let b = context.get('b');
if (!b) { b = Buffer.alloc(${OBJ_BYTES}, 7); context.set('b', b); }
msg.payload = b;
return msg;`,
      ['objPut']
    ),
    {
      id: 'objPut',
      type: 'nats-suite-object-put',
      z: 'tab',
      ...srv,
      bucket: 'profobj',
      objectName: 'big',
      nameFrom: 'config',
      dataFrom: 'payload',
      operation: 'put',
      wires: [['donePut']],
    },
    done('donePut', 'put', ', size: msg.size'),
    inject('injGet', ['objGet']),
    {
      id: 'objGet',
      type: 'nats-suite-object-get',
      z: 'tab',
      ...srv,
      bucket: 'profobj',
      objectName: 'big',
      nameFrom: 'config',
      outputFormat: 'buffer',
      operation: 'get',
      wires: [['doneGet']],
    },
    done(
      'doneGet',
      'get',
      ', size: Buffer.isBuffer(msg.payload) ? msg.payload.length : -1'
    ),
    // kv
    inject('injKvFill', ['genKeys']),
    fn(
      'genKeys',
      `for (let i = 0; i < ${KV_KEYS}; i++) node.send({ key: 'k' + i, payload: 'v' + i });
return null;`,
      ['kvPut']
    ),
    {
      id: 'kvPut',
      type: 'nats-suite-kv-put',
      z: 'tab',
      ...srv,
      bucket: 'profkv',
      operation: 'put',
      keyFrom: 'msg',
      valueFrom: 'payload',
      stringifyJSON: true,
      wires: [['cntKv']],
    },
    counter('cntKv', 'kvfill', KV_KEYS),
    inject('injKeys', ['kvGet']),
    {
      id: 'kvGet',
      type: 'nats-suite-kv-get',
      z: 'tab',
      ...srv,
      bucket: 'profkv',
      mode: 'keys',
      keyFrom: 'config',
      wires: [['doneKeys']],
    },
    done('doneKeys', 'keys', ', count: msg.count'),
    ...(newOps ? newOpsNodes(srv, inject, done, counter) : []),
  ];
}

async function main() {
  const outIdx = process.argv.indexOf('--out');
  const out = outIdx > 0 ? process.argv[outIdx + 1] : undefined;
  const nats = await startNats();
  let red;
  try {
    red = await startNodeRed({ packageDir: path.resolve(__dirname, '..') });
    const pid = red.child.pid;
    const newOps = process.argv.includes('--new-ops');
    const flow = buildFlow(nats.url, newOps);
    const time = async fn => {
      const t = performance.now();
      await fn();
      return performance.now() - t;
    };
    // Run one injected step and wait for its debug message; returns ms.
    const step = async (id, label, check = () => true) =>
      time(async () => {
        const [d] = await Promise.all([
          red.waitForDebug(d => d.msg?.payload?.done === label, PHASE_MS),
          red.inject(id),
        ]);
        if (d.msg.payload.error)
          throw new Error(`${label}: ${d.msg.payload.error}`);
        check(d.msg.payload);
      });
    const phases = {};

    // 1. redeploys
    const rssBefore = rssMiB(pid);
    const deployMs = [];
    for (let i = 0; i < DEPLOYS; i++) {
      deployMs.push(
        await time(() =>
          Promise.all([
            red.waitForStatus('sub', s => s.fill === 'green'),
            red.deploy(flow),
          ])
        )
      );
    }
    phases.redeploys = {
      count: DEPLOYS,
      medianMs: round(median(deployMs)),
      p95Ms: round(p95(deployMs)),
      rssMiBBefore: round(rssBefore),
      rssMiBAfter: round(rssMiB(pid)),
    };

    // 2. messages
    const msgsMs = await step('injMsgs', 'msgs');
    phases.messages = {
      count: MSGS,
      wallMs: round(msgsMs),
      msgsPerSec: Math.round(MSGS / (msgsMs / 1000)),
    };

    // 3. objects (RSS sampled during the phase)
    let peak = rssMiB(pid);
    let sampleError;
    const sample = () => {
      try {
        peak = Math.max(peak, rssMiB(pid));
      } catch (err) {
        sampleError ??= err; // child gone: report after the phase
      }
    };
    const sampler = setInterval(sample, SAMPLE_MS); // sampling interval, not a wait
    const putMs = [];
    const getMs = [];
    try {
      for (let i = 0; i < OBJ_RUNS; i++) {
        putMs.push(
          await step('injPut', 'put', p => {
            if (p.size !== OBJ_BYTES) throw new Error(`put size ${p.size}`);
          })
        );
        getMs.push(
          await step('injGet', 'get', p => {
            if (p.size !== OBJ_BYTES) throw new Error(`get size ${p.size}`);
          })
        );
      }
    } finally {
      sample();
      clearInterval(sampler);
    }
    if (sampleError) throw sampleError;
    phases.objects = {
      bytes: OBJ_BYTES,
      runs: OBJ_RUNS,
      putMedianMs: round(median(putMs)),
      getMedianMs: round(median(getMs)),
      rssMiBPeak: round(peak),
    };

    // 4. listings
    await step('injKvFill', 'kvfill');
    const runs = async (id, label, check) => {
      await step(id, label, check); // warm-up
      const ms = [];
      for (let i = 0; i < LIST_RUNS; i++) ms.push(await step(id, label, check));
      return round(median(ms));
    };
    phases.listings = {
      kvKeys: KV_KEYS,
      runs: LIST_RUNS,
      kvKeysMedianMs: await runs('injKeys', 'keys', p => {
        if (p.count !== KV_KEYS) throw new Error(`keys count ${p.count}`);
      }),
      streamListMedianMs: await runs('injStreams', 'stream', p => {
        if (p.op !== 'list') throw new Error(`stream op ${p.op}`);
      }),
      streamInfoMedianMs: await runs('injInfo', 'stream', p => {
        if (p.op !== 'info') throw new Error(`stream op ${p.op}`);
      }),
    };

    if (newOps) {
      await step('injFillB', 'fillB');
      const count = p => {
        if (p.count !== KV_KEYS && p.count !== 10)
          throw new Error(`count ${p.count}`);
      };
      phases.newOps = {
        messages: KV_KEYS,
        runs: LIST_RUNS,
        getBatchMedianMs: await runs('injBatch', 'batch', count),
        lastForMedianMs: await runs('injLast', 'last', count),
        incrementMedianMs: await runs('injIncr', 'incr'),
      };
    }
    const result = {
      node: process.version,
      natsImage: IMAGE,
      nodeRed: version('node-red'),
      natsJs: version('@nats-io/nats-core'),
      phases,
    };
    const json = JSON.stringify(result, null, 2);
    if (out) fs.writeFileSync(out, json + '\n');
    console.log(json);
    console.error(
      `\nnats-js ${result.natsJs} | node-red ${result.nodeRed} | ${result.node}`
    );
    for (const [name, v] of Object.entries(phases)) {
      console.error(
        `${name.padEnd(10)} ${Object.entries(v)
          .map(([k, x]) => `${k}=${x}`)
          .join(' ')}`
      );
    }
  } finally {
    try {
      await red?.stop();
    } finally {
      await nats.stop();
    }
  }
}

(async () => {
  try {
    await main();
  } catch (err) {
    console.error(err);
    process.exit(1);
  }
})();
