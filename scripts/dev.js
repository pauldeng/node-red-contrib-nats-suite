'use strict';
// Dev stack: one pinned NATS container + one Node-RED with a kept userDir.
const path = require('node:path');
const { startNats } = require('../test/helpers/nats');
const { startNodeRed } = require('../test/helpers/node-red');

async function main() {
  const root = path.resolve(__dirname, '..');
  const nats = await startNats();
  let red;
  try {
    // keepUserDir: dev flows survive restarts. Ctrl+C: test/helpers/cleanup.js stops both gracefully.
    red = await startNodeRed({
      packageDir: root,
      keepUserDir: path.join(root, '.dev'),
      log: true,
    });
    console.log(`NATS:   ${nats.url}\nEditor: ${red.base}\nCtrl+C to stop`);
  } catch (err) {
    try {
      await red?.stop();
    } catch {
      /* report the start error below */
    }
    await nats.stop();
    throw err;
  }
}
(async () => {
  try {
    await main();
  } catch (err) {
    console.error(err);
    process.exitCode = 1;
  }
})();
