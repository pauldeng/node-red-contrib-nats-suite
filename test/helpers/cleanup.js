'use strict';
// One owner for interrupt cleanup. Helpers register an async cleanup (graceful,
// may wait for an in-flight start) and a sync sweep (last resort on 'exit').
const tasks = new Set();
let exiting = false;

async function onSignal() {
  if (exiting) return;
  exiting = true;
  await Promise.allSettled([...tasks].map(t => t.cleanup()));
  process.exit(130);
}
process.on('SIGINT', onSignal);
process.on('SIGTERM', onSignal);
process.on('exit', () => {
  for (const t of tasks) t.sweep();
});

function register(cleanup, sweep) {
  const task = { cleanup, sweep };
  tasks.add(task);
  return () => tasks.delete(task);
}
module.exports = { register };
