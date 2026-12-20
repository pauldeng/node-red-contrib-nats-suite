'use strict';
/* eslint-disable no-empty-pattern -- Playwright fixtures need the destructuring form */
// One NATS container (only when a test asks for it) and one real Node-RED child per run.
// The editor JS coverage of every test is written for coverage-report.js (report only).
const base = require('@playwright/test');
const fs = require('node:fs');
const path = require('node:path');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const ROOT = path.resolve(__dirname, '../..');
const RAW = path.join(ROOT, 'coverage', 'editor-raw');

exports.test = base.test.extend({
  nats: [
    async ({}, use) => {
      const nats = await startNats();
      try {
        await use(nats);
      } finally {
        await nats.stop();
      }
    },
    { scope: 'worker' },
  ],
  nr: [
    async ({ nats }, use) => {
      const nr = await startNodeRed({ packageDir: ROOT });
      // No test may reach a developer's broker: every server config points at the fixture.
      const deploy = nr.deploy;
      nr.deploy = (flows, type) =>
        deploy(
          flows.map(n =>
            n.type === 'nats-suite-server' ? { ...n, server: nats.url } : n
          ),
          type
        );
      try {
        await use(nr);
      } finally {
        await nr.stop();
      }
    },
    { scope: 'worker' },
  ],
  // Browser console errors of the test; specs assert on it.
  errors: async ({ page }, use) => {
    const errors = [];
    page.on('pageerror', err => errors.push(`pageerror: ${err.message}`));
    page.on('console', m => {
      if (m.type() === 'error' && !/Failed to load resource/.test(m.text()))
        errors.push(`console: ${m.text()}`);
    });
    await use(errors);
  },
  coverage: [
    async ({ page }, use, testInfo) => {
      await page.coverage.startJSCoverage({
        reportAnonymousScripts: true,
        resetOnNavigation: false,
      });
      await use();
      const entries = await page.coverage.stopJSCoverage();
      fs.mkdirSync(RAW, { recursive: true });
      fs.writeFileSync(
        path.join(RAW, `${testInfo.testId}.json`),
        JSON.stringify(entries.filter(e => e.source?.includes('nats-suite')))
      );
    },
    { auto: true },
  ],
});
exports.expect = base.expect;
