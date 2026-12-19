'use strict';
// nats-suite-server (the config node) against real brokers in a real Node-RED child:
// auth methods, TLS (R04), connection sharing and user counting.
// Reconnect after an outage is in reconnect.test.js; set-servers is in server-pool.test.js.
//
// Map (requirement -> kept test):
//   auth none / user+pass / token / nkey connect; wrong or missing credentials stay red
//   with a reason in the debug log                  -> 'auth and TLS matrix' (one deploy)
//   TLS: DNS SAN, IP SAN, untrusted CA, wrong name, TLS required but TLS off (R04)
//                                                   -> 'auth and TLS matrix' (certificates made at run time)
//   connect timeout is passed through (blackhole socket turns red within the limit);
//   a dead port turns red; close of both is bounded -> 'auth and TLS matrix' (final deploy([]) is timed)
//   credentials never appear in logs or statuses    -> 'auth and TLS matrix'
//   a URL with user info (user:pass@, token@, one entry of a list) is rejected: red status, an error
//   without the URL, no dial, no secret in logs, status, Catch or after a second deploy; label() and the
//   editor validator handle it (T8)                 -> 'a server URL with user info ...' and 'editor: ...'
//   a failed connect names its reason in a warn log without debug, once per distinct reason (T8)
//                                                   -> 'auth and TLS matrix' (quiet, dead)
//   getTraceOptions: no test of its own. Its guards (blank or padded destination) change nothing a
//   broker can see (probed: delivery and the trace header are the same with and without them), and
//   the trace event itself is covered by publish.test.js and stream-publisher.test.js. D29 candidate.
//   connection sharing, user counting (subscribe, object-get, object-put, service), status listener removal,
//   deferred close, reconnect on demand             -> 'users share one connection ...'
//   old tests that touched the server node only as a fixture (smoke, kv, publish, ...) stay with
//   their own node; test/promotion.test.js 'balance connection users' (fake RED, object-get, object-put,
//   service) is replaced by the real-broker connection-count test above, which uses the same three types.
//
// Gaps (not testable at reasonable cost, recorded for the report):
//   TLS-upgrade gossip and ignoreClusterUpdates (R58) are dropped by decision (PLAN.md, D28): no node exposes
//   ignoreClusterUpdates and TLS-upgrade gossip is nats.js internal. Plaintext gossip: server-pool.test.js.
//   jwt auth: needs an operator/account JWT chain and no JWT library is installed.
//   creds auth: the node has no creds-file method (only jwt + nkey seed, user+pass, token, nkey).
//   mTLS: tlsCertFile/tlsKeyFile are read by the node but no client-certificate case exists here.
//   pingInterval / maxPingOut: pass-through only, no observable effect inside a test window.
const { describe, test, before, after, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { once } = require('node:events');
const { execFile, execFileSync } = require('node:child_process');
const { promisify } = require('node:util');
const { setTimeout: sleep } = require('node:timers/promises');
const { randomBytes } = require('node:crypto');
const { connect } = require('@nats-io/transport-node');
const { createUser } = require('@nats-io/nkeys');
const { startNodeRed } = require('../helpers/node-red');
const { startNats, IMAGE } = require('../helpers/nats');
const { register } = require('../helpers/cleanup');

const run = promisify(execFile);
const packageDir = path.resolve(__dirname, '../..');
const uid = () => randomBytes(4).toString('hex');
const BOUND_MS = 5000;

// A pinned container with a published loopback port; readiness = the "ready" log line.
async function startRaw(args, mounts = []) {
  const name = `nrtest-${process.pid}-${uid()}`;
  const remove = () => run('docker', ['rm', '-f', '-v', name]);
  const sweep = () => {
    try {
      execFileSync('docker', ['rm', '-f', '-v', name], { stdio: 'ignore' });
    } catch {
      /* already gone */
    }
  };
  let started;
  const stop = async () => {
    try {
      await started;
    } catch {
      /* removal below still needed */
    }
    await remove();
    unregister();
  };
  const unregister = register(stop, sweep);
  try {
    started = run('docker', [
      'run',
      '-d',
      '--name',
      name,
      '--memory',
      '256m',
      '-p',
      '127.0.0.1::4222',
      ...mounts.flatMap(m => ['-v', `${m}:ro`]),
      IMAGE,
      ...args,
    ]);
    await started;
    const { stdout } = await run('docker', ['port', name, '4222/tcp']);
    const port = Number(stdout.trim().split('\n')[0].split(':').pop());
    const deadline = Date.now() + 30_000;
    for (;;) {
      const { stdout: out, stderr } = await run('docker', ['logs', name]);
      if (/Server is ready/.test(out + stderr)) break;
      if (Date.now() > deadline) throw new Error(`${name} not ready`);
      await sleep(100); // allow-timer: poll the ready line until the deadline
    }
    return { name, port, stop };
  } catch (err) {
    await stop();
    throw err;
  }
}

// ECDSA P-256, a CA, a server cert with SAN localhost + 127.0.0.1, one without the IP.
function makeCerts(dir) {
  const sh = (cmd, args) =>
    execFileSync(cmd, args, { cwd: dir, stdio: 'pipe' });
  sh('openssl', [
    'ecparam',
    '-name',
    'prime256v1',
    '-genkey',
    '-noout',
    '-out',
    'ca.key',
  ]);
  sh('openssl', [
    'req',
    '-x509',
    '-new',
    '-key',
    'ca.key',
    '-days',
    '2',
    '-subj',
    '/CN=test-ca',
    '-out',
    'ca.pem',
  ]);
  for (const [n, san] of [
    ['server', 'DNS:localhost,IP:127.0.0.1'],
    ['noip', 'DNS:localhost'],
  ]) {
    sh('openssl', [
      'ecparam',
      '-name',
      'prime256v1',
      '-genkey',
      '-noout',
      '-out',
      `${n}.key`,
    ]);
    sh('openssl', [
      'req',
      '-new',
      '-key',
      `${n}.key`,
      '-subj',
      '/CN=localhost',
      '-out',
      `${n}.csr`,
    ]);
    fs.writeFileSync(path.join(dir, `${n}.ext`), `subjectAltName=${san}`);
    sh('openssl', [
      'x509',
      '-req',
      '-in',
      `${n}.csr`,
      '-CA',
      'ca.pem',
      '-CAkey',
      'ca.key',
      '-CAcreateserial',
      '-days',
      '2',
      '-extfile',
      `${n}.ext`,
      '-out',
      `${n}.pem`,
    ]);
  }
  fs.chmodSync(dir, 0o755);
  for (const f of fs.readdirSync(dir)) fs.chmodSync(path.join(dir, f), 0o644);
}

const SECRETS = {
  pass: `pw-${uid()}`,
  token: `tok-${uid()}`,
  urlpass: `urlpw-${uid()}`,
  urltoken: `urltok-${uid()}`,
};

// The editor label and validator, run without a browser: the HTML script is evaluated with a stub RED.
function editorDefinition() {
  const html = fs.readFileSync(
    path.join(packageDir, 'nodes/nats-suite-server.html'),
    'utf8'
  );
  const script = html.match(
    /<script type="text\/javascript">([\s\S]*?)<\/script>/
  )[1];
  let def;
  new Function('RED', '$', script)(
    { nodes: { registerType: (n, d) => (def = d) } },
    {}
  );
  return def;
}

test('editor: label() hides user info even for an invalid imported node; the validator rejects it per entry', () => {
  const def = editorDefinition();
  const label = server => def.label.call({ server });
  const valid = v => def.defaults.server.validate.call({}, v);
  assert.equal(label('nats://alice:s3cret@h:4222'), 'nats://h:4222');
  assert.equal(label('nats://tok@h:4222'), 'nats://h:4222');
  assert.equal(
    label('nats://a:b@h1:4222, tok@h2:4222'),
    'nats://h1:4222,h2:4222'
  );
  assert.equal(label('nats:///tok@h:4222'), 'nats://h:4222');
  assert.equal(label(''), 'NATS Server');
  assert.deepEqual(
    [
      'nats://h:4222',
      'nats://h1:4222,nats://h2:4222',
      '',
      'nats://a:b@h:4222',
      'nats://tok@h:4222',
      'nats://h1:4222, nats://tok@h2:4222',
      'tok@h:4222',
      '//a:b@h:4222',
      'nats:///tok@h:4222',
    ].map(valid),
    [true, true, true, false, false, false, false, false, false]
  );
});

describe('nats-suite-server', () => {
  let nats, shared, red, tmp, tlsOk, tlsNoIp, authUsers, authToken;
  let dead, nkeySeed;
  const holes = {}; // name -> { server, sockets, port }

  const makeHole = async name => {
    const sockets = new Set();
    const server = net.createServer(s => {
      sockets.add(s);
      s.on('error', () => {});
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    holes[name] = { server, sockets, port: server.address().port };
  };

  before(async () => {
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'nr-server-'));
    const rmTmp = () => fs.rmSync(tmp, { recursive: true, force: true });
    register(async () => rmTmp(), rmTmp);
    makeCerts(tmp);
    const user = createUser();
    nkeySeed = new TextDecoder().decode(user.getSeed());
    const conf = (name, body) => {
      fs.writeFileSync(path.join(tmp, name), body);
      fs.chmodSync(path.join(tmp, name), 0o644);
    };
    conf(
      'auth.conf',
      `authorization {\n  users: [\n    {user: alice, password: "${SECRETS.pass}"}\n    {nkey: ${user.getPublicKey()}}\n  ]\n}\n`
    );
    // The token goes through a file, so a failed `docker run` cannot print it.
    conf('token.conf', `authorization {\n  token: "${SECRETS.token}"\n}\n`);
    const tlsArgs = n => [
      '--tls',
      '--tlscert',
      `/certs/${n}.pem`,
      '--tlskey',
      `/certs/${n}.key`,
    ];
    const certs = `${tmp}:/certs`;
    // Keep every handle that started, so `after` can stop it even when another start failed.
    const started = await Promise.allSettled([
      startNats(),
      startNats(),
      startRaw(tlsArgs('server'), [certs]),
      startRaw(tlsArgs('noip'), [certs]),
      startRaw(['-c', '/certs/auth.conf'], [certs]),
      startRaw(['-c', '/certs/token.conf'], [certs]),
    ]);
    [nats, shared, tlsOk, tlsNoIp, authUsers, authToken] = started.map(
      r => r.value
    );
    const failed = started.find(r => r.status === 'rejected');
    if (failed) throw failed.reason;
    // A closed port, and sockets that accept and never answer.
    const probe = net.createServer().listen(0, '127.0.0.1');
    await once(probe, 'listening');
    dead = probe.address().port;
    probe.close();
    await once(probe, 'close');
    await makeHole('short');
    await makeHole('long');
    red = await startNodeRed({ packageDir });
  });
  after(async () => {
    try {
      await red?.stop();
    } finally {
      for (const h of Object.values(holes)) {
        for (const sock of h.sockets) sock.destroy();
        h.server.close();
      }
      await Promise.allSettled(
        [nats, shared, tlsOk, tlsNoIp, authUsers, authToken].map(c => c?.stop())
      );
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
  afterEach(() => red.deploy([]));

  const cfg = (id, server, extra = {}, credentials) => ({
    id,
    type: 'nats-suite-server',
    name: `c-${id}`, // a name equal to an id would be read as a dependency
    server,
    authMethod: 'none',
    enableTLS: false,
    tlsRejectUnauthorized: true,
    reconnectTimeWait: 1000,
    timeout: 10000,
    pingInterval: 30000,
    maxPingOut: 3,
    debug: false,
    ...extra,
    ...(credentials && { credentials }),
  });
  // The pool node is the cheapest connection user: a config node with no user closes its connection.
  const pool = (id, server) => ({
    id,
    type: 'nats-suite-server-pool',
    z: 'tab',
    server,
    operation: 'get-servers',
    wires: [[]],
  });
  const tab = { id: 'tab', type: 'tab', label: 'server' };
  const loopback = port => `nats://127.0.0.1:${port}`;
  const caFile = () => path.join(tmp, 'ca.pem');
  // Record every status of a config node; the waiter never resolves, so it ends at stop().
  const watch = id => {
    const seen = [];
    (async () => {
      try {
        await red.waitForStatus(id, s => (seen.push(s), false), 600_000);
      } catch {
        /* ends when Node-RED stops */
      }
    })();
    return seen;
  };
  const until = async (fn, what, ms = 10_000) => {
    const deadline = Date.now() + ms;
    for (;;) {
      const v = await fn();
      if (v) return v;
      if (Date.now() > deadline) throw new Error(`timed out: ${what}`);
      await sleep(100); // allow-timer: poll until the deadline
    }
  };

  describe('matrix', () => {
    test('auth and TLS matrix: each config connects or stays red with a reason; credentials stay out of logs; close of a dead port and a blackhole is bounded', async () => {
      const tlsOn = { enableTLS: true, debug: true };
      const up = {
        authMethod: 'userpass',
        debug: true,
      };
      // [id, url, extra, credentials, expected, reason]
      const cases = [
        ['none', loopback(nats.port), {}, null, 'green'],
        [
          'userpass',
          loopback(authUsers.port),
          up,
          { user: 'alice', pass: SECRETS.pass },
          'green',
        ],
        [
          'nkey',
          loopback(authUsers.port),
          { authMethod: 'nkey', debug: true },
          { nkeySeed },
          'green',
        ],
        [
          'token',
          loopback(authToken.port),
          { authMethod: 'token', debug: true },
          { token: SECRETS.token },
          'green',
        ],
        [
          'tlsDns', // the DNS-only certificate: only the name can satisfy the check
          `nats://localhost:${tlsNoIp.port}`,
          { ...tlsOn, tlsCaFile: caFile() },
          null,
          'green',
        ],
        [
          'tlsIp',
          loopback(tlsOk.port),
          { ...tlsOn, tlsCaFile: caFile() },
          null,
          'green',
        ],
        [
          'badPass',
          loopback(authUsers.port),
          up,
          { user: 'alice', pass: 'wrong' },
          'red',
          /authorization|auth/i,
        ],
        [
          'badToken',
          loopback(authToken.port),
          { authMethod: 'token', debug: true },
          { token: 'wrong' },
          'red',
          /authorization|auth/i,
        ],
        [
          'noAuth',
          loopback(authUsers.port),
          { debug: true },
          null,
          'red',
          /authorization|auth/i,
        ],
        [
          'untrustedCa',
          loopback(tlsOk.port),
          tlsOn,
          null,
          'red',
          /self.signed|unable to verify|certificate/i,
        ],
        [
          'wrongName',
          loopback(tlsNoIp.port),
          { ...tlsOn, tlsCaFile: caFile() },
          null,
          'red',
          /altnames|does not match/i,
        ],
        [
          'tlsOff',
          loopback(tlsOk.port),
          { debug: true },
          null,
          'red',
          /tls|secure|authorization|closed|ECONNRESET/i,
        ],
        // No debug: the reason still reaches the log as a warning (T8).
        [
          'quiet',
          loopback(authUsers.port),
          { debug: false },
          null,
          'red',
          /authorization|auth/i,
        ],
        [
          'dead',
          loopback(dead),
          { debug: true, reconnectTimeWait: 300 },
          null,
          'red',
          /ECONNREFUSED|refused/i,
        ],
        [
          'holeShort',
          loopback(holes.short.port),
          { debug: true, timeout: 1000 },
          null,
          'red',
          /timeout|timed out/i,
        ],
        ['holeLong', loopback(holes.long.port), {}, null, 'dial'],
      ];
      const flow = [tab];
      const waits = [];
      const seen = {};
      for (const [id, url, extra, creds] of cases) {
        // ids are prefixed: authMethod 'none' would equal the id 'none'
        flow.push(
          cfg(`s-${id}`, url, extra, creds),
          pool(`u-${id}`, `s-${id}`)
        );
      }
      for (const [id, , , , want] of cases) {
        seen[id] = watch(`s-${id}`);
        if (want === 'green')
          waits.push(
            red.waitForStatus(
              `s-${id}`,
              s => s.fill === 'green' && s.text === 'connected',
              30_000
            )
          );
        if (want === 'red')
          waits.push(
            red.waitForStatus(
              `s-${id}`,
              // attempt >= 1: not the initial pre-dial "disconnected (0)"
              s => s.fill === 'red' && /^disconnected \([1-9]/.test(s.text),
              // the 1 s connect timeout must be honored, not the 10 s default
              id === 'holeShort' ? 6000 : 30_000
            )
          );
      }
      await Promise.all([...waits, red.deploy(flow)]);
      for (const [id, , , , want, reason] of cases) {
        if (want === 'red') {
          assert.ok(
            !seen[id].some(s => s.fill === 'green'),
            `${id} must never connect`
          );
          if (reason) {
            const logged = await red.waitForLog(
              new RegExp(
                `\\[nats-suite-server:c-s-${id}\\].*Connection failed(?: with error)?: .*`
              ),
              { ms: 5000 }
            );
            // boolean check: a failed assertion must not print the captured log line
            assert.ok(reason.test(logged), `${id}: readable reason`);
          }
        }
      }
      // The dead port retries many times with the same reason: one warning, not one per retry.
      assert.equal(
        red.lines.filter(l =>
          /c-s-dead\].*\[NATS\] Connection failed: /.test(l)
        ).length,
        1,
        'one warning per distinct reason'
      );
      // Credentials never appear in logs or statuses.
      const lines = red.lines.join('\n');
      for (const [k, v] of Object.entries({ ...SECRETS, nkeySeed })) {
        assert.ok(!lines.includes(v), `${k} must not appear in the log`);
        assert.ok(
          !JSON.stringify(seen).includes(v),
          `${k} must not appear in a status`
        );
      }
      // The long blackhole dial is still pending: the socket was accepted and the status is connecting.
      await until(
        async () => holes.long.sockets.size > 0,
        'long blackhole accepted the dial'
      );
      assert.ok(
        seen.holeLong.at(-1)?.fill === 'yellow' &&
          /^connecting/.test(seen.holeLong.at(-1).text),
        'long blackhole dial is pending'
      );
      // Close with two pending dials (dead port retrying, blackhole mid-dial) is bounded.
      const t0 = Date.now();
      await red.deploy([]);
      assert.ok(Date.now() - t0 < BOUND_MS, 'close must be bounded');
    });
  });

  describe('tls files', () => {
    // No TLS ('none') and self-signed with a CA file ('tlsDns', 'tlsIp') are in the matrix above.
    test('a configured TLS file that cannot be read is an explicit error: red, a reason in the log, no dial', async () => {
      const seen = watch('s-nofile');
      await Promise.all([
        red.waitForStatus(
          's-nofile',
          s => s.fill === 'red' && s.text === 'TLS file error'
        ),
        red.deploy([
          tab,
          cfg('s-nofile', loopback(tlsOk.port), {
            enableTLS: true,
            tlsCaFile: path.join(tmp, 'missing-ca.pem'),
          }),
          pool('u-nofile', 's-nofile'),
        ]),
      ]);
      const logged = await red.waitForLog(
        /c-s-nofile\].*TLS file could not be read: .*missing-ca\.pem/,
        { ms: 5000 }
      );
      assert.ok(logged, 'the reason is logged');
      assert.ok(!seen.some(s => s.fill === 'green'), 'must never connect');
    });

    test('a broker with a publicly trusted certificate connects without a CA file (system trust)', async () => {
      // The test CA stands in for a public CA: the child trusts it through NODE_EXTRA_CA_CERTS.
      const saved = process.env.NODE_EXTRA_CA_CERTS;
      process.env.NODE_EXTRA_CA_CERTS = caFile();
      let trusting;
      try {
        trusting = await startNodeRed({ packageDir });
      } finally {
        if (saved === undefined) delete process.env.NODE_EXTRA_CA_CERTS;
        else process.env.NODE_EXTRA_CA_CERTS = saved;
      }
      try {
        await Promise.all([
          trusting.waitForStatus(
            's-public',
            s => s.fill === 'green' && s.text === 'connected',
            30_000
          ),
          trusting.deploy([
            tab,
            cfg('s-public', loopback(tlsOk.port), { enableTLS: true }),
            pool('u-public', 's-public'),
          ]),
        ]);
      } finally {
        await trusting.stop();
      }
    });
  });

  describe('url user info (T8)', () => {
    test('a server URL with user info is rejected at runtime: red, no dial, no secret anywhere, also after a second deploy', async () => {
      const tokenUrl = `nats://${SECRETS.urltoken}@127.0.0.1:${authToken.port}`;
      const userUrl = `nats://alice:${SECRETS.urlpass}@127.0.0.1:${authUsers.port}`;
      const urls = {
        token: tokenUrl,
        user: userUrl,
        slashes: `nats:///${SECRETS.urltoken}@127.0.0.1:${authToken.port}`,
        schemeless: `alice:${SECRETS.urlpass}@127.0.0.1:${authUsers.port}`,
        // one bad entry in a list rejects the node
        mixed: `${loopback(nats.port)}, ${tokenUrl}`,
      };
      const flow = [
        tab,
        {
          id: 'i-get',
          type: 'inject',
          z: 'tab',
          props: [{ p: 'payload' }],
          payload: '',
          payloadType: 'str',
          wires: [['u-token']],
        },
        {
          id: 'n-catch',
          type: 'catch',
          z: 'tab',
          scope: null,
          wires: [['dbg']],
        },
        {
          id: 'dbg',
          type: 'debug',
          z: 'tab',
          active: true,
          complete: 'true',
          wires: [],
        },
      ];
      for (const [id, url] of Object.entries(urls))
        flow.push(
          cfg(`s-${id}`, url, { debug: true }),
          pool(`u-${id}`, `s-${id}`)
        );
      // pool() has no output wire; this one reaches the debug node.
      flow.find(n => n.id === 'u-token').wires = [['dbg']];
      const seen = {};
      for (const id of Object.keys(urls)) seen[id] = watch(`s-${id}`);
      const deployTwice = async () => {
        await Promise.all([
          red.waitForStatus(
            's-token',
            s => s.fill === 'red' && s.text === 'URL has credentials'
          ),
          red.deploy(flow),
        ]);
      };
      await deployTwice();
      const [caught] = await Promise.all([
        red.waitForDebug(d => d.msg?.error?.code === 'NOT_CONNECTED'),
        red.inject('i-get'),
      ]);
      await deployTwice();
      await red.waitForLog(/c-s-mixed\].*The server URL has user info/, {
        ms: 5000,
      });
      for (const id of Object.keys(urls)) {
        assert.ok(
          !seen[id].some(s => s.fill === 'green'),
          `${id} must never connect`
        );
        assert.ok(
          seen[id].some(s => s.text === 'URL has credentials'),
          `${id} is red with a short reason`
        );
      }
      // The /flows export still holds the URL as imported (Node-RED stores it before the node starts);
      // the log, every status and the Catch message must not.
      const outside = red.lines.join('\n') + JSON.stringify([seen, caught.msg]);
      for (const secret of [SECRETS.urlpass, SECRETS.urltoken])
        assert.ok(
          !outside.includes(secret),
          'no secret in a log, status or msg'
        );
    });
  });

  describe('lifecycle', () => {
    test('users share one connection; the last user leaving closes it and detaches every status listener; a new user reconnects', async () => {
      const subject = `share.${uid()}`;
      const sub = id => ({
        id,
        type: 'nats-suite-subscribe',
        z: 'tab',
        server: 'srv',
        dataformat: 'string',
        datapointid: subject,
        subscriptionMode: 'static',
        queueGroup: '',
        wires: [[`d-${id}`]],
      });
      const users = {
        a: sub('a'),
        b: sub('b'),
        c: sub('c'),
        // The other node types that register a connection user and a status listener.
        og: {
          id: 'og',
          type: 'nats-suite-object-get',
          z: 'tab',
          server: 'srv',
          bucket: `lc-${uid()}`,
          operation: 'get',
          storage: 'file',
          wires: [[]],
        },
        op: {
          id: 'op',
          type: 'nats-suite-object-put',
          z: 'tab',
          server: 'srv',
          bucket: `lc-${uid()}`,
          operation: 'put',
          storage: 'file',
          wires: [[]],
        },
        sv: {
          id: 'sv',
          type: 'nats-suite-service',
          z: 'tab',
          server: 'srv',
          mode: 'service',
          serviceName: `lc-${uid()}`,
          autoStart: false,
          wires: [[]],
        },
      };
      const dbgs = ['a', 'b', 'c'].map(id => ({
        id: `d-${id}`,
        type: 'debug',
        z: 'tab',
        active: true,
        complete: 'true',
        wires: [],
      }));
      const flow = ids => [
        tab,
        cfg('srv', loopback(shared.port)),
        ...dbgs,
        ...ids.map(id => users[id]),
      ];
      const nc = await connect({ servers: loopback(shared.port) });
      // Broker connection ids, without this test client.
      const cids = async () => {
        const { stdout } = await run('docker', [
          'port',
          shared.name,
          '8222/tcp',
        ]);
        const mon = stdout.trim().split('\n')[0].split(':').pop();
        const res = await fetch(`http://127.0.0.1:${mon}/connz`);
        return (await res.json()).connections
          .map(c => c.cid)
          .filter(cid => cid !== nc.info.client_id);
      };
      const deliver = async (text, ...ids) => {
        await Promise.all([
          ...ids.map(id =>
            red.waitForDebug(d => d.id === `d-${id}` && d.msg?.payload === text)
          ),
          (async () => {
            nc.publish(subject, text);
            await nc.flush();
          })(),
        ]);
      };
      try {
        assert.deepEqual(await cids(), []);
        const all = ['a', 'b', 'og', 'op', 'sv'];
        const seen = Object.fromEntries(
          [...all, 'c'].map(id => [id, watch(id)])
        );
        await Promise.all([
          ...all.map(id => red.waitForStatus(id, s => s.fill === 'green')),
          red.deploy(flow(all)),
        ]);
        const [first] = await until(async () => {
          const ids = await cids();
          return ids.length === 1 && ids;
        }, 'one shared connection for five users');
        await deliver('both', 'a', 'b');

        // Remove four of five users: the same connection stays and still delivers.
        await red.deploy(flow(['a']), 'flows');
        const mark = Object.fromEntries(all.map(id => [id, seen[id].length]));
        await sleep(600); // allow-timer: bounded wait for a deferred close that must not happen
        assert.deepEqual(
          await cids(),
          [first],
          'same connection, not reopened'
        );
        await deliver('kept', 'a');

        // Remove the last user: the connection closes.
        await red.deploy(flow([]), 'flows');
        mark.a = seen.a.length;
        await until(
          async () => (await cids()).length === 0,
          'last user leaves, connection closes'
        );
        // A new user opens the connection on demand, without redeploying the config node.
        await Promise.all([
          red.waitForStatus('c', s => s.fill === 'green'),
          red.deploy(flow(['c']), 'flows'),
        ]);
        const [second] = await cids();
        assert.notEqual(second, first, 'a new connection');
        await deliver('back', 'c');
        // The close and the reconnect changed the config status; no removed node may paint again.
        for (const id of all) {
          assert.deepEqual(
            seen[id].slice(mark[id]).filter(s => s.fill),
            [],
            `${id}: status listener must be detached`
          );
        }
      } finally {
        await nc.close();
      }
      // Closing the config node closes the connection.
      await red.deploy([]);
      await until(
        async () => (await cids()).length === 0,
        'config close releases the connection'
      );
    });
  });
});
