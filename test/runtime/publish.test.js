'use strict';
// nats-suite-publish through a real Node-RED child and a real NATS broker.
//
// Requirement -> kept test (old cases: test/publish.test.js "pub:", the cases of
// test/runtime/upgrade.test.js "up:" and test/runtime/contracts.test.js "ct:"):
//   exact bytes per dataformat + falsy payload matrix (D23)
//                                   -> 'payload matrix: ...'
//                                      (pub: dataformat x3, up: payload matrix publish columns)
//   subject precedence (D20): config / msg.topic / '' / _reply / _unsreply
//                                   -> 'subject precedence ...'
//                                      (pub: subject resolution x2, up: subject precedence publish part,
//                                       ct: publish reply mode: msg._reply wins)
//   invalid destination subjects in all modes, msg.error.code, msg kept for Catch
//                                   -> 'invalid destination subjects ...'
//                                      (ct: publish, request, and request-many reject each invalid form,
//                                       pub: Catch receives the original msg)
//   unknown dataformat per mode     -> 'unknown dataformat ...'
//   missing server config (R21)     -> 'missing server config ...' (ct: R21)
//   headers: static + msg, msg wins -> 'headers ...' (pub: enableHeaders)
//   a publish reaches the broker and Complete fires
//                                   -> 'a publish reaches the broker and Complete fires' (pub: Complete;
//                                      the order of the two is not asserted: it is not contractual)
//   request: reply parsed, auto-reply service end to end, plain reply, no responders
//                                   -> 'request: ...' (pub: request, auto-reply)
//   request timeout, fallback on/off-> 'request timeout: ...' (pub: timeout x2)
//   request-many: timer/count/stall/sentinel, hard maxWait, R68 legacy requestManyStall,
//     msg overrides, falsy maxWait, invalid maxWait, silent responder, no responders, reply headers
//                                   -> 'request-many: ...' (pub: requestMany x4, up: requestMany)
//   tracing destination threaded through publish, request, request-many, with delivery and
//   reply unchanged; tracing off emits nothing
//                                   -> 'tracing ...' (pub: tracing x3 and tracing off)
//   1.0.1 example 01 (publish and subscribe), baseline payloads
//                                   -> '1.0.1 example 01 ...' (ct: legacy example flows, file 01; also
//                                      the subscribe node's legacy check)
//   NOT_CONNECTED in every mode, close against a dead port and a blackhole within a limit
//                                   -> 'dead port and blackhole ...' (new: skill contract test)
//   partial redeploy (modified node, unmodified node)
//                                   -> 'partial redeploy ...' (new: skill contract test)
//   no NATS connection left behind by repeated deploys (broker connection count)
//                                   -> 'repeated deploys ...' (pub: redeploying does not grow the connection count)
//
// Dropped (duplicate of X):
//   pub: dataformat "json" / "string" / "buffer" exact bytes  (duplicate of 'payload matrix')
//   pub: subject resolution x2                                (duplicate of 'subject precedence')
//   pub: Catch receives node.error(err, msg)                  (duplicate of 'invalid destination subjects',
//                                                               which asserts the msg payload in Catch)
//   up: publish requestMany timer / no responders            (duplicate of 'request-many: ...')
//   ct/up: stream-publisher parts                             (T5-stream-publisher)
//   pub/up/ct: subscribe parts                                (subscribe.test.js)
const { setTimeout: sleep } = require('node:timers/promises');
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { once } = require('node:events');
const fs = require('node:fs');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { errors } = require('@nats-io/nats-core');
const { connect } = require('@nats-io/transport-node');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const uid = () => randomBytes(4).toString('hex');
const packageDir = path.resolve(__dirname, '../..');
const hex = s => Buffer.from(s).toString('hex');

describe('nats-suite-publish', () => {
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

  const serverCfg = (id, url, extra = {}) => ({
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
    ...extra,
  });
  const base = () => [
    { id: 'tab', type: 'tab', label: 'publish' },
    serverCfg('srv', nats.url),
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
  // Ids are prefixed: a property value equal to a node id is a config-node dependency.
  const wire = to => [
    to.map(t => (['dbg', 'dbgc', 'dbgd'].includes(t) ? t : `n-${t}`)),
  ];
  const inject = (id, to, props) => ({
    id: `i-${id}`,
    type: 'inject',
    z: 'tab',
    props: props.map(([p, v, vt]) => ({ p, v, vt })),
    once: false,
    wires: wire([].concat(to)),
  });
  const pub = (id, config, to = ['dbg']) => ({
    id: `n-${id}`,
    type: 'nats-suite-publish',
    z: 'tab',
    server: 'srv',
    debug: false,
    mode: 'publish',
    dataformat: 'string',
    datapointid: '',
    enableTopicOverride: false,
    requestTimeout: 5000,
    requestFallbackToPublish: true,
    enableAutoReply: false,
    enableHeaders: false,
    headers: '',
    ...config,
    wires: wire(to),
  });
  const fn = (id, func, to, outputs = 1) => ({
    id: `n-${id}`,
    type: 'function',
    z: 'tab',
    func,
    outputs,
    wires: outputs === 1 ? wire(to) : to.map(t => wire(t)[0]),
  });
  const green = id => red.waitForStatus(`n-${id}`, s => s.fill === 'green');
  const deploy = (flow, waits = [], type = 'full') =>
    Promise.all([...waits, red.deploy([...base(), ...flow], type)]);
  const debugOf = (dbg, pred) =>
    red.waitForDebug(d => d.id === dbg && pred(d.msg));
  // Inject and return the first msg on a debug node ('dbg' output, 'dbgc' Catch, 'dbgd' Complete).
  const fireOn = async (dbg, id, pred = () => true) =>
    (await Promise.all([debugOf(dbg, pred), red.inject(`i-${id}`)]))[0].msg;
  const fire = (id, pred) => fireOn('dbg', id, pred);
  const caught = (id, pred) => fireOn('dbgc', id, pred);
  // Read a broker subscription until `stop(seen)` is true; bounded; always unsubscribes.
  const collect = async (sub, stop, ms = 10_000) => {
    const seen = [];
    const ac = new AbortController();
    try {
      await Promise.race([
        (async () => {
          for await (const m of sub) {
            seen.push(m);
            if (stop(seen)) break;
          }
        })(),
        (async () => {
          await sleep(ms, undefined, { signal: ac.signal });
          throw new Error(`timed out; seen ${seen.map(m => m.subject)}`);
        })(),
      ]);
    } finally {
      ac.abort();
      sub.unsubscribe();
    }
    return seen;
  };
  const count = n => seen => seen.length >= n;
  // Observe a subscription until `n` messages arrived and `gate` settled, then keep observing for a
  // bounded settling window, so a duplicate or a stray copy on another subject shows up.
  const observe = async (sub, n, gate = undefined, settleMs = 300) => {
    const seen = [];
    const reached = Promise.withResolvers();
    const reader = (async () => {
      for await (const m of sub) {
        seen.push(m);
        if (seen.length === n) reached.resolve();
      }
    })();
    const ac = new AbortController();
    try {
      await Promise.race([
        Promise.all([reached.promise, gate]),
        (async () => {
          await sleep(10_000, undefined, { signal: ac.signal });
          throw new Error(`timed out; seen ${seen.map(m => m.subject)}`);
        })(),
      ]);
      await sleep(settleMs); // allow-timer: bounded settling window for duplicates, no event can announce "nothing more"
    } finally {
      ac.abort();
      sub.unsubscribe();
    }
    await reader;
    return seen;
  };
  // Retry `fn` until it stops throwing, bounded by a deadline.
  const until = async (fn, ms = 15_000) => {
    const end = Date.now() + ms;
    for (;;) {
      try {
        return await fn();
      } catch (err) {
        if (Date.now() > end) throw err;
        await sleep(100); // allow-timer: retry pacing until the deadline, the broker has no interest event
      }
    }
  };
  // A subscriber exists on the subject (a request times out or is answered).
  const hasInterest = subject =>
    until(async () => {
      try {
        await nc.request(subject, '{}', { timeout: 200 });
      } catch (err) {
        if (!(err instanceof errors.TimeoutError)) throw err;
      }
    });
  const hdrs = m =>
    m.headers
      ? Object.fromEntries(
          [...m.headers].map(([k, v]) => [k, v.length === 1 ? v[0] : v])
        )
      : null;

  const id = uid();
  const S = name => `pub.${id}.${name}`;

  describe('one deploy for every case that needs no lifecycle', () => {
    const matrixKeys = {
      zero: '0',
      false: 'false',
      empty: "''",
      null: 'null',
      undef: 'undefined',
      emptyBuffer: 'Buffer.alloc(0)',
      buffer: "Buffer.from('ab')",
      bin: 'Buffer.from([0, 1, 2, 255, 254, 253])',
      u8: 'new Uint8Array([1, 2])',
      object: '({ a: 1 })',
      string: "'s'",
      euro: "'€'",
    };
    const formats = ['string', 'json', 'buffer'];
    const invalidForms = {
      empty: '',
      whitespace: ' ',
      'inner-space': 'a b',
      tab: 'a\tb',
      newline: 'a\nb',
      star: 'a.*',
      'full-wildcard': 'a.>',
      'leading-dot': '.a',
      'trailing-dot': 'a.',
      'empty-token': 'a..b',
    };
    // Responders for the request and request-many cases (plain doubles on the broker).
    const subs = [];
    const respond = (name, callback) =>
      subs.push(nc.subscribe(S(name), { callback }));
    const timedReplies =
      (...steps) =>
      async (_e, m) => {
        for (const [delay, body, headers] of steps) {
          await sleep(delay);
          m.respond(body, headers);
        }
      };

    before(async () => {
      const { headers: natsHeaders } = require('@nats-io/nats-core');
      respond('plain', (_e, m) => m.respond('plain-reply'));
      respond('rm.timer', timedReplies([0, 'r1'], [300, 'r2']));
      respond('rm.three', timedReplies([0, 'a'], [0, 'b'], [0, 'c']));
      respond('rm.stall', timedReplies([0, 'r1'], [100, 'r2']));
      respond(
        'rm.flood',
        timedReplies(...Array.from({ length: 20 }, (_, i) => [100, String(i)]))
      );
      respond(
        'rm.sentinel',
        timedReplies([0, 'a'], [0, 'b'], [0, ''], [0, 'late'])
      );
      respond('rm.headers', async (_e, m) => {
        const h = natsHeaders();
        h.append('X-Responder-Id', 'only-one');
        h.append('X-Multi', 'a');
        h.append('X-Multi', 'b');
        m.respond('with-headers', { headers: h });
      });
      // Interest without any reply: the timeout and window paths.
      for (const n of ['req.silent', 'req.silent2', 'rm.silent', 'rm.silent2'])
        subs.push(nc.subscribe(S(n)));
      await nc.flush();

      const tracing = {
        publish: { mode: 'publish', datapointid: S('tr.publish') },
        request: { mode: 'request', datapointid: S('plain') },
        requestMany: {
          mode: 'requestMany',
          datapointid: S('plain'),
          requestManyMaxWait: 300,
        },
      };
      const matrixFn = fn(
        'mx',
        `const vals = { ${Object.entries(matrixKeys).map(([k, v]) => `${k}: () => ${v}`)} };
return ${JSON.stringify(formats)}.map(f => Object.keys(vals).map(k => ({ payload: vals[k](), topic: 'mx.${id}.' + f + '.' + k })));`,
        formats.map(f => [`mx-${f}`]),
        formats.length
      );
      const flow = [
        // tracing: one server config with a trace destination per mode
        ...Object.entries(tracing).flatMap(([m, cfg]) => [
          serverCfg(`srvT-${m}`, nats.url, {
            enableTracing: true,
            traceDestination: S(`trace.${m}`),
          }),
          { ...pub(`tr-${m}`, cfg), server: `srvT-${m}` },
          inject(`tr-${m}`, `tr-${m}`, [
            ['payload', `tr-${m}`, 'str'],
            ['tag', `tr-${m}`, 'str'],
          ]),
        ]),
        // tracing off: a destination is configured but the switch is off
        serverCfg('srvT-off', nats.url, {
          enableTracing: false,
          traceDestination: S('trace.off'),
        }),
        { ...pub('tr-off', { datapointid: S('tr.off') }), server: 'srvT-off' },
        inject('tr-off', 'tr-off', [['payload', 'tr-off', 'str']]),
        // payload matrix: one inject feeds every format with every value
        matrixFn,
        inject('mx', 'mx', []),
        ...formats.map(f =>
          pub(`mx-${f}`, { dataformat: f, enableTopicOverride: true })
        ),
        // subject precedence
        pub('pr-off', { datapointid: S('cfg'), enableTopicOverride: false }),
        pub('pr-on', { datapointid: S('cfg'), enableTopicOverride: true }),
        pub('pr-reply', { mode: 'reply' }),
        ...[
          ['off', 'pr-off', S('top')],
          ['on', 'pr-on', S('top')],
          ['empty', 'pr-on', ''],
        ].map(([k, to, topic]) =>
          inject(`pr-${k}`, to, [
            ['payload', `p-${k}`, 'str'],
            ['topic', topic, 'str'],
          ])
        ),
        inject('pr-both', 'pr-reply', [
          ['payload', 'p-both', 'str'],
          ['_reply', S('reply'), 'str'],
          ['_unsreply', S('uns'), 'str'],
        ]),
        inject('pr-uns', 'pr-reply', [
          ['payload', 'p-uns', 'str'],
          ['_unsreply', S('uns'), 'str'],
        ]),
        // invalid destination subjects
        pub('inv-publish', { enableTopicOverride: true }),
        pub('inv-request', {
          mode: 'request',
          enableTopicOverride: true,
          requestTimeout: 1000,
        }),
        pub('inv-many', {
          mode: 'requestMany',
          enableTopicOverride: true,
          requestManyMaxWait: 1000,
        }),
        pub('inv-reply', { mode: 'reply' }),
        pub('inv-cfg', { datapointid: 'a..b' }),
        ...['publish', 'request', 'many'].flatMap(m =>
          Object.entries(invalidForms).map(([k, topic]) =>
            inject(`inv-${m}-${k.replace(/ /g, '_')}`, `inv-${m}`, [
              ['payload', `inv-${m}-${k.replace(/ /g, '_')}`, 'str'],
              ['topic', topic, 'str'],
            ])
          )
        ),
        inject('inv-reply-none', 'inv-reply', [
          ['payload', 'inv-reply-none', 'str'],
        ]),
        inject('inv-reply-bad', 'inv-reply', [
          ['payload', 'inv-reply-bad', 'str'],
          ['_reply', 'a..b', 'str'],
        ]),
        inject('inv-cfg', 'inv-cfg', [['payload', 'inv-cfg', 'str']]),
        // unknown dataformat
        pub('bf-publish', { dataformat: 'xml', datapointid: S('bf') }),
        pub('bf-request', {
          mode: 'request',
          dataformat: 'xml',
          datapointid: S('plain'),
        }),
        pub('bf-many', {
          mode: 'requestMany',
          dataformat: 'xml',
          datapointid: S('plain'),
        }),
        ...['publish', 'request', 'many'].map(m =>
          inject(`bf-${m}`, `bf-${m}`, [['payload', `bf-${m}`, 'str']])
        ),
        // missing server config
        ...[
          ['none', ''],
          ['gone', 'nope'],
        ].flatMap(([k, server]) => [
          pub(`ns-${k}`, { server, datapointid: S('ns') }),
          inject(`ns-${k}`, `ns-${k}`, [
            ['payload', 'kept', 'str'],
            ['custom', 'also kept', 'str'],
          ]),
        ]),
        // headers
        pub('hd-on', {
          datapointid: S('hd.on'),
          enableHeaders: true,
          headers: JSON.stringify({ 'X-Static': 'cfg', 'X-Both': 'cfg' }),
        }),
        pub('hd-bad', {
          datapointid: S('hd.bad'),
          enableHeaders: true,
          headers: '{bad',
        }),
        pub('hd-off', { datapointid: S('hd.off') }),
        ...['on', 'bad', 'off'].map(k =>
          inject(`hd-${k}`, `hd-${k}`, [
            ['payload', `hd-${k}`, 'str'],
            ['headers', '{"X-Dynamic":"msg","X-Both":"msg","X-Num":5}', 'json'],
          ])
        ),
        // Complete
        pub('ok', { datapointid: S('ok') }),
        inject('ok', 'ok', [['payload', 'complete-me', 'str']]),
        {
          id: 'n-cmp',
          type: 'complete',
          z: 'tab',
          scope: ['n-ok'],
          uncaught: false,
          wires: [['dbgd']],
        },
        {
          id: 'dbgd',
          type: 'debug',
          z: 'tab',
          active: true,
          tosidebar: true,
          complete: 'true',
          wires: [],
        },
        // request
        pub('rq-plain', {
          mode: 'request',
          datapointid: S('plain'),
          enableAutoReply: true,
        }),
        pub('rq-svc', {
          mode: 'request',
          dataformat: 'json',
          datapointid: S('svc'),
        }),
        pub('rq-none', { mode: 'request', datapointid: S('nobody') }),
        // D20 in request mode: configured subject, msg.topic override, empty msg.topic
        pub('rq-p-off', {
          mode: 'request',
          datapointid: S('plain'),
          enableTopicOverride: false,
        }),
        pub('rq-p-on', {
          mode: 'request',
          datapointid: S('nobody'),
          enableTopicOverride: true,
        }),
        pub('rq-p-empty', {
          mode: 'request',
          datapointid: S('plain'),
          enableTopicOverride: true,
        }),
        ...[
          ['off', S('nobody')],
          ['on', S('plain')],
          ['empty', ''],
        ].map(([k, topic]) =>
          inject(`rq-p-${k}`, `rq-p-${k}`, [
            ['payload', `rq-p-${k}`, 'str'],
            ['tag', `rq-p-${k}`, 'str'],
            ['topic', topic, 'str'],
          ])
        ),
        pub('rq-nofb', {
          mode: 'request',
          datapointid: S('req.silent'),
          requestTimeout: 500,
          requestFallbackToPublish: false,
        }),
        pub('rq-fb', {
          mode: 'request',
          datapointid: S('req.silent2'),
          requestTimeout: 500,
          requestFallbackToPublish: true,
        }),
        ...['plain', 'svc', 'none', 'nofb', 'fb'].map(k =>
          inject(`rq-${k}`, `rq-${k}`, [
            ['payload', k === 'svc' ? 'q' : `rq-${k}`, 'str'],
            ['tag', `rq-${k}`, 'str'],
          ])
        ),
        // the service of rq-svc, built from nodes: subscribe -> publish (auto-reply) -> function -> publish
        {
          id: 'n-svc-sub',
          type: 'nats-suite-subscribe',
          z: 'tab',
          server: 'srv',
          debug: false,
          dataformat: 'string',
          datapointid: S('svc'),
          subscriptionMode: 'static',
          queueGroup: '',
          wires: wire(['svc-pub']),
        },
        pub(
          'svc-pub',
          { mode: 'reply', dataformat: 'json', enableAutoReply: true },
          ['svc-fn']
        ),
        // The node forwards its msg to the output after the real publish too, so the loop-back stops here.
        fn(
          'svc-fn',
          'if (msg.handled) return null; msg.handled = true; msg.payload = { handled: msg.payload }; return msg;',
          ['svc-pub']
        ),
        // request-many
        ...(() => {
          const rm = (name, cfg) =>
            pub(`rm-${name}`, {
              mode: 'requestMany',
              datapointid: S(cfg.subject ?? `rm.${name}`),
              requestManyStrategy: 'timer',
              requestManyMaxWait: 5000,
              requestManyStall: 200,
              requestManyMaxMessages: 0,
              ...cfg.node,
            });
          const go = (name, extra = []) =>
            inject(`rm-${name}`, `rm-${name}`, [
              ['payload', `rm-${name}`, 'str'],
              ['tag', `rm-${name}`, 'str'],
              ...extra,
            ]);
          return [
            // R68: timer keeps replies 300 ms apart although requestManyStall is 200
            rm('timer', { node: { requestManyMaxWait: 1000 } }),
            go('timer'),
            // msg-level strategy and max messages win over the config
            rm('count', {
              node: { requestManyMaxMessages: 3 },
              subject: 'rm.three',
            }),
            go('count', [
              ['requestManyStrategy', 'count', 'str'],
              ['requestManyMaxMessages', '2', 'num'],
            ]),
            rm('stall', { node: { requestManyStrategy: 'stall' } }),
            go('stall'),
            // maxWait is a hard limit even when replies keep arriving within the stall time
            rm('flood', {
              node: {
                requestManyStrategy: 'stall',
                requestManyStall: 300,
                requestManyMaxWait: 800,
              },
            }),
            go('flood'),
            rm('sentinel', {
              node: {
                requestManyStrategy: 'sentinel',
                requestManyMaxWait: 3000,
              },
            }),
            go('sentinel'),
            rm('silent', { node: {} }),
            go('silent', [['requestManyMaxWait', '500', 'num']]),
            rm('silent2', { node: { requestManyMaxWait: 600 } }),
            go('silent2', [['requestManyMaxWait', '0', 'num']]),
            rm('badwait', { node: {}, subject: 'rm.silent' }),
            go('badwait', [['requestManyMaxWait', '-5', 'num']]),
            rm('none', {
              node: { requestManyMaxWait: 10_000 },
              subject: 'rm.nobody',
            }),
            go('none'),
            rm('headers', { node: { requestManyMaxWait: 500 } }),
            go('headers'),
            // 3.5.0: first reply timeout, and stop when quiet for a non-stall strategy
            rm('first', {
              node: { requestManyMaxWait: 3000, requestManyFirstTimeout: 200 },
              subject: 'rm.silent',
            }),
            go('first'),
            rm('quiet', {
              node: { requestManyMaxWait: 3000, requestManyQuiet: 150 },
              subject: 'rm.timer',
            }),
            go('quiet'),
          ];
        })(),
      ];
      const greens = flow
        .filter(
          n =>
            n.type === 'nats-suite-publish' && n.server && n.server !== 'nope'
        )
        .map(n => n.id.slice(2))
        .map(green);
      await deploy(flow, [...greens, green('svc-sub')]);
      // The service must exist before the first request.
      await hasInterest(S('svc'));
    });
    after(() => {
      for (const s of subs) s.unsubscribe();
    });

    test('payload matrix: exact bytes per dataformat for every payload value (D23)', async () => {
      const sub = nc.subscribe(`mx.${id}.>`);
      await nc.flush();
      // undefined in buffer mode is the one failure: Buffer.from(undefined) throws.
      const [seen, err] = await Promise.all([
        collect(
          sub,
          count(formats.length * Object.keys(matrixKeys).length - 1)
        ),
        debugOf('dbgc', m => m.error?.source?.id === 'n-mx-buffer'),
        red.inject('i-mx'),
      ]);
      const got = {};
      for (const m of seen) {
        const [, , format, key] = m.subject.split('.');
        (got[format] ??= {})[key] = Buffer.from(m.data).toString('hex');
      }
      const bin = Buffer.from([0, 1, 2, 255, 254, 253]);
      const json = v => hex(JSON.stringify(v));
      const same = v => ({ string: v, json: v, buffer: v });
      const rows = {
        zero: same(hex('0')),
        false: same(hex('false')),
        empty: same(''),
        null: same(hex('null')),
        undef: { string: hex('undefined'), json: hex('undefined') },
        emptyBuffer: { string: '', json: json(Buffer.alloc(0)), buffer: '' },
        buffer: {
          string: hex('ab'),
          json: json(Buffer.from('ab')),
          buffer: hex('ab'),
        },
        // BUG(T5): string mode turns non-UTF-8 bytes into U+FFFD (a silent loss); pinned as 1.0.1 does.
        bin: {
          string: hex(String(bin)),
          json: json(bin),
          buffer: bin.toString('hex'),
        },
        u8: {
          string: hex('1,2'),
          json: hex('{"0":1,"1":2}'),
          buffer: hex('{"0":1,"1":2}'),
        },
        object: {
          string: hex('[object Object]'),
          json: json({ a: 1 }),
          buffer: json({ a: 1 }),
        },
        string: same(hex('s')),
        euro: same(hex('€')),
      };
      const expected = {};
      for (const [key, cols] of Object.entries(rows))
        for (const [format, v] of Object.entries(cols))
          (expected[format] ??= {})[key] = v;
      assert.deepEqual(got, expected);
      assert.match(
        err.msg.error.message,
        /The first argument must be of type string or an instance of Buffer/
      );
    });

    test('subject precedence: config, msg.topic, empty msg.topic, _reply over _unsreply (D20)', async () => {
      const sub = nc.subscribe(S('>'));
      await nc.flush();
      const [seen] = await Promise.all([
        observe(sub, 5),
        ...['off', 'on', 'empty', 'both', 'uns'].map(k =>
          red.inject(`i-pr-${k}`)
        ),
      ]);
      // Exactly one copy of each message, on the winning subject only.
      assert.deepEqual(seen.map(m => [m.string(), m.subject]).sort(), [
        // override off: config; on: msg.topic; '' falls back to config
        ['p-both', S('reply')],
        ['p-empty', S('cfg')],
        ['p-off', S('cfg')],
        ['p-on', S('top')],
        ['p-uns', S('uns')],
      ]);
    });

    test('invalid destination subjects reach Catch with INVALID_SUBJECT and the msg; request modes also output', async () => {
      const INVALID = 'INVALID_SUBJECT';
      const expectInvalid = async (tag, source, withOutput) => {
        const [c, out] = await Promise.all([
          debugOf('dbgc', m => m.payload === tag),
          withOutput ? debugOf('dbg', m => m.payload === tag) : undefined,
          red.inject(`i-${tag}`),
        ]);
        assert.deepEqual(
          [c.msg.error.code, c.msg.error.source.id, c.msg.payload],
          [INVALID, source, tag]
        );
        if (withOutput) assert.equal(out.msg.error.code, INVALID, tag);
      };
      const cases = [];
      for (const m of ['publish', 'request', 'many'])
        for (const k of Object.keys(invalidForms))
          cases.push(
            expectInvalid(`inv-${m}-${k}`, `n-inv-${m}`, m !== 'publish')
          );
      // reply mode with nothing or a bad _reply, and an invalid configured subject
      cases.push(
        expectInvalid('inv-reply-none', 'n-inv-reply', false),
        expectInvalid('inv-reply-bad', 'n-inv-reply', false),
        expectInvalid('inv-cfg', 'n-inv-cfg', false)
      );
      await Promise.all(cases);
    });

    test('unknown dataformat: Catch in every mode (request modes carry UNKNOWN_FORMAT)', async () => {
      const codes = {};
      await Promise.all(
        ['publish', 'request', 'many'].map(async m => {
          const c = await caught(`bf-${m}`, x => x.payload === `bf-${m}`);
          codes[m] = [c.error.source.id, c.error.code];
        })
      );
      assert.deepEqual(codes, {
        // BUG(T5): publish mode reports a bare Error without the code the request modes set.
        publish: ['n-bf-publish', undefined],
        request: ['n-bf-request', 'UNKNOWN_FORMAT'],
        many: ['n-bf-many', 'UNKNOWN_FORMAT'],
      });
    });

    test('missing server config (R21): input reaches Catch with NO_SERVER_CONFIG and the msg', async () => {
      for (const k of ['none', 'gone']) {
        const c = await caught(
          `ns-${k}`,
          m => m.error !== undefined && m.custom === 'also kept'
        );
        assert.deepEqual(
          [c.error.code, c.error.source.id, c.payload],
          ['NO_SERVER_CONFIG', `n-ns-${k}`, 'kept']
        );
      }
    });

    test('headers: static and msg headers, msg wins; bad static JSON is skipped; off ignores msg.headers', async () => {
      const sub = nc.subscribe(S('hd.>'));
      await nc.flush();
      const [seen] = await Promise.all([
        observe(sub, 3),
        ...['on', 'bad', 'off'].map(k => red.inject(`i-hd-${k}`)),
      ]);
      assert.deepEqual(
        Object.fromEntries(seen.map(m => [m.subject, [m.string(), hdrs(m)]])),
        {
          [S('hd.on')]: [
            'hd-on',
            {
              'X-Static': 'cfg',
              'X-Both': 'msg',
              'X-Dynamic': 'msg',
              'X-Num': '5',
            },
          ],
          [S('hd.bad')]: [
            'hd-bad',
            { 'X-Dynamic': 'msg', 'X-Both': 'msg', 'X-Num': '5' },
          ],
          [S('hd.off')]: ['hd-off', null],
        }
      );
    });

    test('a publish reaches the broker and Complete fires', async () => {
      const sub = nc.subscribe(S('ok'));
      await nc.flush();
      const [[delivered], done] = await Promise.all([
        collect(sub, count(1)),
        debugOf('dbgd', m => m.complete?.source?.id === 'n-ok'),
        red.inject('i-ok'),
      ]);
      assert.equal(delivered.string(), 'complete-me');
      assert.equal(done.msg.payload, 'complete-me');
    });

    test('request: a plain reply, a reply from an auto-reply service flow, and no responders', async () => {
      const [plain, svc, none] = await Promise.all(
        ['plain', 'svc', 'none'].map(k =>
          fire(`rq-${k}`, m => m.tag === `rq-${k}`)
        )
      );
      assert.deepEqual(
        [plain.payload, plain.error],
        ['plain-reply', undefined]
      );
      assert.equal(typeof plain.requestTime, 'number');
      // The service published once, after the function ran: the reply is the processed msg.
      assert.deepEqual([svc.payload, svc.error], [{ handled: 'q' }, undefined]);
      assert.equal(typeof svc.subject, 'string');
      // BUG(T5): nats.js 3 errors carry no `code`, so a missing responder reports the generic code.
      assert.deepEqual(
        [none.error.code, none.error.message],
        ['REQUEST_FAILED', `no responders: '${S('nobody')}'`]
      );
      assert.equal(none.fallback, undefined);
      // D20 in request mode: every variant reaches the responder on S('plain')
      const prec = await Promise.all(
        ['off', 'on', 'empty'].map(k =>
          fire(`rq-p-${k}`, m => m.tag === `rq-p-${k}`)
        )
      );
      assert.deepEqual(
        prec.map(m => [m.payload, m.error]),
        [
          ['plain-reply', undefined],
          ['plain-reply', undefined],
          ['plain-reply', undefined],
        ]
      );
    });

    test('request timeout: TIMEOUT without fallback; with fallback the request is published again', async () => {
      const subNo = nc.subscribe(S('req.silent'));
      const subFb = nc.subscribe(S('req.silent2'));
      await nc.flush();
      // Status waiters exist before the injects.
      const noStatus = red.waitForStatus(
        'n-rq-nofb',
        s => s.fill === 'yellow' && /timeout/.test(s.text)
      );
      const fbStatus = red.waitForStatus(
        'n-rq-fb',
        s => s.fill === 'green' && s.text === 'fallback publish'
      );
      const outNo = fire('rq-nofb', m => m.tag === 'rq-nofb');
      const outFb = fire('rq-fb', m => m.tag === 'rq-fb');
      const [no, fb, seenNo, seenFb] = await Promise.all([
        outNo,
        outFb,
        observe(subNo, 1, outNo),
        observe(subFb, 2, outFb),
        noStatus,
        fbStatus,
      ]);
      assert.deepEqual(
        [no.error.code, no.fallback, fb.fallback, fb.fallbackReason, fb.error],
        ['TIMEOUT', undefined, 'publish', 'request_timeout', undefined]
      );
      // Without fallback: only the request. With fallback: the request, then the plain publish.
      assert.deepEqual(
        [
          seenNo.map(m => [Boolean(m.reply), m.string()]),
          seenFb.map(m => [Boolean(m.reply), m.string()]),
        ],
        [
          [[true, 'rq-nofb']],
          [
            [true, 'rq-fb'],
            [false, 'rq-fb'],
          ],
        ]
      );
    });

    test('request-many: strategies, hard maxWait, overrides, R68 legacy stall, errors, headers', async () => {
      const timerStatus = red.waitForStatus('n-rm-timer', s =>
        /replies \(\d+ms\)/.test(s.text)
      );
      const run = async name => {
        const started = Date.now();
        const m = await fire(`rm-${name}`, x => x.tag === `rm-${name}`);
        return { m, ms: Date.now() - started };
      };
      // Run together: each case waits out its own window.
      const names = [
        'timer',
        'count',
        'stall',
        'flood',
        'sentinel',
        'silent',
        'silent2',
        'badwait',
        'none',
        'headers',
      ];
      const r = Object.fromEntries(
        await Promise.all(names.map(async n => [n, await run(n)]))
      );
      const view = n => [r[n].m.payload, r[n].m.replyCount, r[n].m.error?.code];
      // timer waits the whole window and keeps the reply 300 ms after the first (R68)
      assert.deepEqual(view('timer'), [['r1', 'r2'], 2, undefined]);
      assert.deepEqual(
        r.timer.m.replies.map(x => [x.payload, typeof x.subject]),
        [
          ['r1', 'string'],
          ['r2', 'string'],
        ]
      );
      // The node-reported time excludes the 2000 ms default: the configured 1000 ms window won.
      const timerMs = Number((await timerStatus).text.match(/\((\d+)ms\)/)[1]);
      assert.ok(timerMs >= 900 && timerMs < 1800, `timer ${timerMs}`);
      // msg.requestManyMaxMessages = 2 beats the configured 3
      assert.deepEqual(view('count'), [['a', 'b'], 2, undefined]);
      assert.ok(r.count.ms < 3000, `count ${r.count.ms}`);
      assert.deepEqual(view('stall'), [['r1', 'r2'], 2, undefined]);
      assert.ok(r.stall.ms < 3000, `stall ${r.stall.ms}`);
      assert.ok(r.flood.m.replyCount >= 3 && r.flood.m.error === undefined);
      assert.ok(r.flood.ms >= 700 && r.flood.ms < 1800, `flood ${r.flood.ms}`);
      // The empty sentinel reply is part of the result (an empty string payload).
      assert.deepEqual(view('sentinel'), [['a', 'b', ''], 3, undefined]);
      assert.ok(r.sentinel.ms < 2500, `sentinel ${r.sentinel.ms}`);
      // msg.requestManyMaxWait 500 beats the configured 5000; 0 falls back to the configured 600
      assert.deepEqual(view('silent'), [[], 0, undefined]);
      assert.ok(
        r.silent.ms >= 400 && r.silent.ms < 1800,
        `silent ${r.silent.ms}`
      );
      assert.deepEqual(view('silent2'), [[], 0, undefined]);
      assert.ok(
        r.silent2.ms >= 500 && r.silent2.ms < 1500,
        `silent2 ${r.silent2.ms}`
      );
      assert.deepEqual(view('badwait'), [
        'rm-badwait',
        undefined,
        'INVALID_MAX_WAIT',
      ]);
      assert.deepEqual(r.none.m.error, {
        message: `no responders: '${S('rm.nobody')}'`,
        code: 'REQUEST_MANY_FAILED',
      });
      assert.equal(r.none.m.replyCount, undefined);
      assert.ok(r.none.ms < 5000, `none ${r.none.ms}`);
      assert.deepEqual(r.headers.m.replies[0].headers, {
        'X-Responder-Id': 'only-one',
        'X-Multi': ['a', 'b'],
      });
    });

    test('request-many: first reply timeout fails a silent request; stop when quiet ends a timer request early (nats.js 3.5.0)', async () => {
      const run = async name => {
        const started = Date.now();
        const m = await fire(`rm-${name}`, x => x.tag === `rm-${name}`);
        return { m, ms: Date.now() - started };
      };
      const [first, quiet] = await Promise.all([run('first'), run('quiet')]);
      assert.equal(first.m.error?.code, 'TIMEOUT');
      assert.ok(first.ms < 2000, `first ${first.ms}`);
      // rm.timer answers at 0 and 300 ms: a 150 ms quiet time drops the second reply
      assert.deepEqual(quiet.m.payload, ['r1']);
      assert.ok(quiet.ms < 2000, `quiet ${quiet.ms}`);
    });

    test('tracing: the trace destination is sent and delivery and replies are unchanged; tracing off emits nothing', async () => {
      // Subscribe to all trace subjects before the flush, so no event is lost.
      const subs = Object.fromEntries(
        ['publish', 'request', 'requestMany'].map(m => [
          m,
          nc.subscribe(S(`trace.${m}`)),
        ])
      );
      const trace = m => collect(subs[m], count(1));
      const delivered = nc.subscribe(S('tr.publish'));
      const deliveredOff = nc.subscribe(S('tr.off'));
      const traceOff = nc.subscribe(S('trace.off'));
      await nc.flush();
      const [[tp], [dp], [tr], req, [tm], many] = await Promise.all([
        trace('publish'),
        collect(delivered, count(1)),
        trace('request'),
        fire('tr-request', m => m.tag === 'tr-request'),
        trace('requestMany'),
        fire('tr-requestMany', m => m.tag === 'tr-requestMany'),
        red.inject('i-tr-publish'),
      ]);
      const parsed = { publish: tp, request: tr, requestMany: tm };
      for (const [m, ev] of Object.entries(parsed)) {
        const t = JSON.parse(ev.string());
        assert.deepEqual(
          t.request.header['Nats-Trace-Dest'],
          [S(`trace.${m}`)],
          m
        );
        assert.ok(Array.isArray(t.events) && t.events.length > 0, m);
      }
      // Tracing must not swallow the message or the reply.
      assert.equal(dp.string(), 'tr-publish');
      assert.deepEqual([req.payload, req.error], ['plain-reply', undefined]);
      assert.deepEqual([many.payload, many.replyCount], [['plain-reply'], 1]);
      // Tracing off: the message is delivered, no trace event follows within the window.
      const [[off]] = await Promise.all([
        collect(deliveredOff, count(1)),
        red.inject('i-tr-off'),
      ]);
      assert.equal(off.string(), 'tr-off');
      await assert.rejects(collect(traceOff, count(1), 500), {
        message: 'timed out; seen ',
      }); // allow-timer: bounded negative check, accepts only its own timeout
    });
  });

  describe('lifecycle', () => {
    test('1.0.1 example 01 (publish and subscribe): starts without errors and matches the baseline payloads', async () => {
      const flow = JSON.parse(
        fs.readFileSync(
          path.join(
            packageDir,
            'test/fixtures/legacy/01-publish-subscribe.json'
          ),
          'utf8'
        )
      ).map(n =>
        n.type === 'nats-suite-server' ? { ...n, server: nats.url } : n
      );
      const green = [
        'publish-basic',
        'publish-headers',
        'publish-buffered',
        'subscribe-auto',
        'subscribe-json',
      ].map(id => red.waitForStatus(id, s => s.fill === 'green'));
      const after = red.lines.length;
      await Promise.all([...green, red.deploy(flow)]);
      assert.deepEqual(
        red.lines.slice(after).filter(l => /\[error\]/.test(l)),
        []
      );
      const steps = [
        ['inject-basic-json', { temperature: 23.5, humidity: 45 }],
        ['inject-with-headers', { message: 'Test with headers' }],
        ['inject-buffering', { id: 1, data: 'buffered message' }],
      ];
      for (const [injectId, expected] of steps) {
        const [out] = await Promise.all([
          red.waitForDebug(d => d.id === 'debug-subscribe'),
          red.inject(injectId),
        ]);
        assert.deepEqual(out.msg, expected, injectId);
      }
    });

    test('dead port and blackhole socket: NOT_CONNECTED in every mode, close within the limit', async () => {
      const probe = net.createServer().listen(0, '127.0.0.1');
      await once(probe, 'listening');
      const { port: dead } = probe.address();
      probe.close();
      await once(probe, 'close');
      const sockets = new Set();
      const hole = net.createServer(s => {
        sockets.add(s);
        s.on('error', () => {});
      });
      hole.listen(0, '127.0.0.1');
      await once(hole, 'listening');
      try {
        const urls = {
          dead: `nats://127.0.0.1:${dead}`,
          hole: `nats://127.0.0.1:${hole.address().port}`,
        };
        const flow = [
          serverCfg('srvDead', urls.dead, { timeout: 2000 }),
          serverCfg('srvHole', urls.hole, { timeout: 2000 }),
        ];
        for (const [k, server] of [
          ['dead', 'srvDead'],
          ['hole', 'srvHole'],
        ]) {
          for (const [m, mode] of [
            ['publish', 'publish'],
            ['request', 'request'],
            ['many', 'requestMany'],
          ]) {
            flow.push(
              { ...pub(`${k}-${m}`, { mode, datapointid: S('x') }), server },
              inject(`${k}-${m}`, `${k}-${m}`, [
                ['payload', `${k}-${m}`, 'str'],
              ])
            );
          }
        }
        const accepted = once(hole, 'connection', {
          signal: AbortSignal.timeout(10_000),
        });
        await deploy(flow);
        // The blackhole took the connection and says nothing: the close below happens against it.
        await accepted;
        const codes = {};
        await Promise.all(
          Object.keys(urls).flatMap(k =>
            ['publish', 'request', 'many'].map(async m => {
              const c = await caught(
                `${k}-${m}`,
                x => x.payload === `${k}-${m}`
              );
              codes[`${k}-${m}`] = [c.error.source.id, c.error.code];
            })
          )
        );
        assert.deepEqual(
          codes,
          Object.fromEntries(
            Object.keys(urls).flatMap(k =>
              ['publish', 'request', 'many'].map(m => [
                `${k}-${m}`,
                [`n-${k}-${m}`, 'NOT_CONNECTED'],
              ])
            )
          )
        );
        const after = red.lines.length;
        const started = Date.now();
        await red.deploy([]);
        const ms = Date.now() - started;
        assert.ok(ms < 5000, `close took ${ms} ms`);
        assert.deepEqual(
          red.lines
            .slice(after)
            .filter(l => /Close timed out|\[error\]/i.test(l)),
          []
        );
      } finally {
        for (const s of sockets) s.destroy();
        hole.close();
        await once(hole, 'close');
      }
    });

    test('repeated deploys leave no NATS connection behind (broker monitoring)', async () => {
      await red.deploy([]);
      // Only the test client is left.
      const connections = async n =>
        until(async () => assert.equal(await nats.connections(), n));
      await connections(1);
      for (let i = 0; i < 3; i++) {
        const sub = nc.subscribe(S('cc'));
        await nc.flush();
        await deploy(
          [
            pub('cc', { datapointid: S('cc') }),
            inject('cc', 'cc', [['payload', `cc${i}`, 'str']]),
          ],
          [green('cc')]
        );
        const [[m]] = await Promise.all([
          collect(sub, count(1)),
          red.inject('i-cc'),
        ]);
        assert.equal(m.string(), `cc${i}`);
        // One node connection while deployed. Removing only the publish node leaves the server
        // config without users: it must close its connection.
        await connections(2);
        await red.deploy(base(), 'nodes');
        await connections(1);
      }
    });

    test('partial redeploy: a modified publish node uses its new config, an unmodified one keeps working, one removal leaves the other working', async () => {
      const flow = subject => [
        pub('keep', { datapointid: S('keep') }),
        pub('mod', { datapointid: subject }),
        inject('keep', 'keep', [['payload', 'keep', 'str']]),
        inject('mod', 'mod', [['payload', 'mod', 'str']]),
      ];
      const once = async (subject, injectId) => {
        const sub = nc.subscribe(subject);
        await nc.flush();
        const [[m]] = await Promise.all([
          collect(sub, count(1)),
          red.inject(injectId),
        ]);
        return [m.subject, m.string()];
      };
      await deploy(flow(S('mod1')), [green('keep'), green('mod')]);
      assert.deepEqual(await once(S('mod1'), 'i-mod'), [S('mod1'), 'mod']);
      // only the modified node restarts
      await deploy(flow(S('mod2')), [green('mod')], 'nodes');
      assert.deepEqual(await once(S('mod2'), 'i-mod'), [S('mod2'), 'mod']);
      assert.deepEqual(await once(S('keep'), 'i-keep'), [S('keep'), 'keep']);
      // remove one node: the other keeps publishing
      await deploy([flow(S('mod2'))[0], flow(S('mod2'))[2]], [], 'nodes');
      assert.deepEqual(await once(S('keep'), 'i-keep'), [S('keep'), 'keep']);
    });
  });
});
