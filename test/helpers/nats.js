'use strict';
// One pinned NATS container per test file. OS-assigned host port; no --rm so
// crash logs survive until stop() removes it.
const { execFileSync, execFile } = require('node:child_process');
const { promisify } = require('node:util');
const { setTimeout: sleep } = require('node:timers/promises');
const { connect } = require('@nats-io/transport-node');
const { register } = require('./cleanup');

const run = promisify(execFile);
const IMAGE =
  process.env.NATS_IMAGE ||
  'nats:2.15.4@sha256:a12897667ebef56d372cf2d3cc18bdea3491c1af362e641e28668f71e83fe23d';

async function startNats({ timeoutMs = 30_000 } = {}) {
  const name = `nrtest-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  const remove = () => run('docker', ['rm', '-f', '-v', name]);
  // Sync last resort for interrupts; stop() handles the normal path.
  const sweep = () => {
    try {
      execFileSync('docker', ['rm', '-f', '-v', name], { stdio: 'ignore' });
    } catch {
      /* already gone */
    }
  };
  let started, stopping, unregister;
  // Wait for an in-flight `docker run`, so an interrupt cannot leak the container.
  const stop = () =>
    (stopping ??= (async () => {
      try {
        await started;
      } catch {
        /* a failed start still needs the removal below */
      }
      // `docker rm -f` exits 0 for a missing container; any other failure keeps the sweep.
      await remove();
      unregister();
    })());
  unregister = register(stop, sweep);
  try {
    started = run('docker', [
      'run',
      '-d',
      '--name',
      name,
      '--memory',
      '512m',
      '-p',
      '127.0.0.1::4222',
      IMAGE,
      '-js',
    ]);
    await started;
    const { stdout } = await run('docker', ['port', name, '4222/tcp']);
    const port = Number(stdout.trim().split('\n')[0].split(':').pop());
    const url = `nats://127.0.0.1:${port}`;
    // Readiness = a real client connect + flush, retried until the deadline.
    // ponytail: polling; the server prints "Server is ready" but connect is the real proof.
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      let nc;
      try {
        // reconnect:false, so a failed flush rejects instead of waiting.
        nc = await connect({ servers: url, timeout: 1000, reconnect: false });
        // Bound flush by the remaining deadline: it has no timeout of its own.
        const ac = new AbortController();
        try {
          const won = await Promise.race([
            (async () => {
              await nc.flush();
              return 'pong';
            })(),
            sleep(Math.max(deadline - Date.now(), 0), 'timeout', {
              signal: ac.signal,
            }),
          ]);
          if (won !== 'pong') throw new Error('flush timed out');
        } finally {
          ac.abort();
        }
        break;
      } catch (err) {
        if (Date.now() > deadline)
          throw new Error(`NATS not ready: ${err.message}`, { cause: err });
        await sleep(100); // allow-timer: retry pacing until the deadline, no readiness event exists before the port accepts
      } finally {
        try {
          await nc?.close();
        } catch {
          /* already closed */
        }
      }
    }
    return { name, port, url, stop };
  } catch (err) {
    await stop();
    throw err;
  }
}
module.exports = { startNats, IMAGE };
