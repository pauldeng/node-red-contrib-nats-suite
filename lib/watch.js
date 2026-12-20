'use strict';

const { flash } = require('./status');

const WATCHING = { fill: 'green', shape: 'dot', text: 'watching' };

// The watch loop shared by kv-get and object-get.
//   open()      -> async iterable with stop() (kv.watch(opts) / os.watch(opts))
//   toMsg(e)    -> the msg to send for one entry
//   label(e)    -> short status text for one entry
// Returns { start, stop, close, isWatching }. start() is safe to call twice;
// close() (call from the node's close handler) stops the loop and makes an
// in-flight start() end without watching.
function createWatcher(node, { open, toMsg, label }) {
  let watcher = null;
  let task = null;
  let pending = null;
  let watching = false;
  let closing = false;
  let retry = null;

  const consume = async w => {
    try {
      for await (const entry of w) {
        if (!watching) break;
        node.send(toMsg(entry));
        flash(
          node,
          { fill: 'blue', shape: 'dot', text: label(entry) },
          1000,
          () => watching && WATCHING
        );
      }
    } catch (err) {
      watching = false;
      watcher = null;
      task = null;
      if (!closing) {
        node.error(`Watch error: ${err.message}`);
        node.status({ fill: 'red', shape: 'ring', text: 'watch error' });
      }
    }
  };

  const start = async () => {
    if (watching || retry) return;
    pending ??= (async () => {
      try {
        const w = await open();
        if (closing) {
          await w.stop();
          return;
        }
        watcher = w;
        watching = true;
        node.status(WATCHING);
        task = consume(w);
      } catch (err) {
        // The bucket may be created later: wait for it instead of failing.
        if (err.code !== 'BUCKET_NOT_FOUND' || closing) throw err;
        node.status({
          fill: 'yellow',
          shape: 'ring',
          text: 'waiting for bucket',
        });
        retry = setTimeout(async () => {
          retry = null;
          try {
            await start();
          } catch (e) {
            node.error(`Failed to start watch: ${e.message}`);
          }
        }, 5000);
      } finally {
        pending = null;
      }
    })();
    await pending;
  };

  const stop = async () => {
    watching = false;
    if (watcher) {
      const [w, t] = [watcher, task];
      watcher = task = null;
      await w.stop();
      await t;
    }
  };

  const close = async () => {
    closing = true;
    clearTimeout(retry);
    try {
      await pending;
    } catch {
      // the failed start was already reported to its caller
    }
    await stop();
  };

  return { start, stop, close, isWatching: () => watching };
}

module.exports = { createWatcher };
