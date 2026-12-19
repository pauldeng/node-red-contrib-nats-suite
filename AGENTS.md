# Agent instructions

This package holds 11 Node-RED nodes that wrap `@nats-io/*`. This file holds only what the code does not show. Versions and floors are in [package.json](package.json). Do not copy them here.

## Rules and reasons

- Do not push, open a pull request, tag, or publish without the owner's request. A release cannot be undone.
- Do not commit unless the owner asks. Do not add a `Co-Authored-By` trailer for an agent.
- Do not add a runtime dependency. Each one adds supply-chain risk. The six `@nats-io/*` packages are enough.
- Do not add a fallback for a missing flow property. The editor defaults apply to new nodes only.
- Read the sources before you change a file (see [sources.md](docs/agents/sources.md)). Do not claim a nats.js behavior from memory.
- Choose the design with less code and fewer options when two designs meet the need.
- Report and fix only real bugs that a user can meet in normal use. Do not add speculative hardening.
- Do not mock NATS in a node test. A mock hides the real server behavior.
- Do not lower a coverage or complexity limit. The limits only go down (complexity) or up (coverage).
- Do not put credentials or a user name in a URL, a log, or a status. Use Node-RED credentials.

## Commands

```bash
npm run lint                  # eslint (includes the complexity limits)
npm run format:check          # prettier on code and Markdown
npm run lint:md               # markdownlint on tracked Markdown
npm run check:docs            # links, anchors, paths, line limits, help options
npm test                      # runtime tests (needs Docker)
node --test --test-concurrency=1 test/runtime/<file>.test.js   # one file
npm run test:ui:smoke         # editor smoke test (needs Playwright)
npm run test:ci               # the full CI tier
npm run coverage              # runtime tests and the c8 gate (.c8rc.json)
npm pack --dry-run            # check the package files
```

Each test file starts its own Node-RED child. A `nodes/*.js` change needs no restart. After a `nodes/*.html` change in `npm run dev`, reload the editor with `Ctrl+Shift+R`.

## Read first

| The task touches            | Read                                                                |
| --------------------------- | ------------------------------------------------------------------- |
| Any dependency or API claim | [sources.md](docs/agents/sources.md)                                |
| `done()`, close, connection | [runtime.md](docs/agents/runtime.md)                                |
| Connection, `lib/`, errors  | [ARCHITECTURE.md](docs/ARCHITECTURE.md)                             |
| A test                      | [testing.md](docs/agents/testing.md), [TESTING.md](docs/TESTING.md) |
| `nodes/*.html`, help        | [editor.md](docs/agents/editor.md)                                  |
| NATS client, `lib/` layout  | [nats-and-layout.md](docs/agents/nats-and-layout.md)                |
| A new NATS feature          | [FEATURES.md](docs/FEATURES.md)                                     |
| A release                   | [RELEASE.md](docs/RELEASE.md)                                       |
| Performance                 | [PROFILE.md](docs/PROFILE.md)                                       |
