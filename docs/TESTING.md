# Testing

## Tiers

| Tier             | Where | What                                                                                                |
| ---------------- | ----- | --------------------------------------------------------------------------------------------------- |
| Static           | CI    | lint (with the complexity limits), format, `npm run check:docs`, pack check, `npm audit --omit=dev` |
| Runtime          | CI    | `test/runtime/*` against nats 2.15.4, with one outage and recovery case                             |
| Runtime floor    | CI    | the same tests against the nats 2.14 floor (see `test:ci` in `package.json`)                        |
| Editor smoke     | CI    | `test/ui/smoke.spec.js` in the Node-RED editor                                                      |
| Local, full      | Local | all tests with `LOCAL_TIER=1` (`npm run test:local`), all `test/ui/*`                               |
| Before a release | Local | a clean install of the tarball, the example flows, `node scripts/profile.js`                        |

A missing Docker or service fails a test. A test does not skip itself.

## Commands

```bash
npm test                               # runtime tests, one file at a time
node --test --test-concurrency=1 test/runtime/kv.test.js   # one file
npm run coverage                       # runtime tests with the c8 gate
npm run test:ui:smoke                  # editor smoke test
npm run test:ci                        # the CI tier, writes results/*.xml
npm run test:local                     # the full local tier
```

## Gates

- **Coverage.** c8 measures `nodes/` and `lib/` and fails below the floors in `.c8rc.json`. Raise a floor when the coverage goes up. Never lower it. Playwright reports the editor coverage. It does not gate it.
- **Complexity.** `eslint.config.js` sets `complexity`, `max-depth`, and `max-lines-per-function` as errors. The limits only go down. The module wrapper and the node constructor are exempt from the line limit because they hold the state of one node.
- **Required cases.** `scripts/check-required-cases.js` reads `results/<deployment>.xml` and `test/required-cases.json`. A missing, skipped, or failed case fails the tier.

## Requirement to test map

| File                                                | It protects                                                           |
| --------------------------------------------------- | --------------------------------------------------------------------- |
| `test/runtime/chain.test.js`                        | one node wired to the next, `TARGET_MISMATCH`                         |
| `test/runtime/publish.test.js`                      | payload bytes per format, subject precedence, request and reply       |
| `test/runtime/subscribe.test.js`                    | subscribe output, queue groups, headers                               |
| `test/runtime/stream-publisher.test.js`             | stream create and update, publish, batch, counters                    |
| `test/runtime/stream-consumer.test.js`              | fetch and consume, settlement modes, redelivery, ack policy mismatch  |
| `test/runtime/kv.test.js`                           | KV get, put, watch, history, TTL                                      |
| `test/runtime/object.test.js`                       | Object Store get, put, watch, large objects                           |
| `test/runtime/service.test.js`                      | service run, discovery, stats, health                                 |
| `test/runtime/server.test.js`                       | auth, TLS, connection sharing, user counting                          |
| `test/runtime/server-pool.test.js`                  | a server list change moves the shared connection                      |
| `test/runtime/reconnect.test.js`                    | outage and recovery with no redeploy                                  |
| `test/runtime/headers.test.js`                      | header names from the network and from `msg.headers`                  |
| `test/runtime/lib.test.js`                          | pure `lib/` helpers (no NATS)                                         |
| `test/runtime/upgrade.test.js`, `contracts.test.js` | example flows import, connect, and redeploy; 1.0.1 payloads           |
| `test/runtime/editor-source.test.js`                | editor source: defaults and controls, help type, registration, colors |
| `test/ui/*.spec.js`                                 | dialogs open, save, and reopen with their values; editor smoke        |

## Add a test

1. Choose the file of the node. Do not start a new file for one case.
2. Use the helpers in `test/helpers/` (a real Node-RED child, a real pinned NATS). Use a unique stream, bucket, and subject for each case.
3. Register `waitForStatus` and `waitForDebug` before `deploy` and `inject`.
4. Make the test fail first. Break the code on purpose or run it before the fix. Then make it pass.
5. Run the one file, then `npm run coverage`. If the test protects a case that must not be skipped, add the pair to `test/required-cases.json`.
