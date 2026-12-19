# Testing

Drive nodes through a real Node-RED child process (`test/helpers/node-red.js`) and a real pinned NATS container (`test/helpers/nats.js`). No `node-red-node-test-helper`, no in-process runtime, no NATS mocks.

Pure helpers in `lib/` may use host-side `node:test` with fakes (`test/runtime/lib.test.js`) — they must not claim to prove a node contract.

Register `waitForStatus` / `waitForDebug` **before** `deploy` / `inject`. `waitForDebug` has no replay buffer; the first matching event wins.

`npm test` expands `test/runtime/**/*.test.js`. A focused run is `node --test --test-concurrency=1 test/runtime/<file>.test.js`.

`.html` changes: parse defaults vs `node-input-*` ids (see `test/runtime/editor-source.test.js`); inspect both themes after a hard reload. DOM assertions are not visual proof.
