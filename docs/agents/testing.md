# Testing

Drive each node through a real Node-RED child process (`test/helpers/node-red.js`) and a real pinned NATS container (`test/helpers/nats.js`). Do not use `node-red-node-test-helper`, an in-process runtime, or a NATS mock.

A pure helper in `lib/` can use host-side `node:test` with fakes (`test/runtime/lib.test.js`). Such a test does not prove a node contract.

Register `waitForStatus` and `waitForDebug` before `deploy` and before `inject`. `waitForDebug` has no replay buffer. The first matching event wins.

Wait for a real signal when one exists. Use a timeout only when the signal can never come (a dead broker, a request with no reply).

A test that finds a real bug must fail before the fix. Keep the failure text for the commit body.

[TESTING.md](../TESTING.md) has the tiers, the commands, the gates, and the steps to add a test.
