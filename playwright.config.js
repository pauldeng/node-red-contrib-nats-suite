'use strict';
const { defineConfig } = require('@playwright/test');

module.exports = defineConfig({
  testDir: 'test/ui',
  testMatch: '*.spec.js',
  outputDir: 'test-results',
  globalSetup: './test/ui/coverage-report.js',
  globalTeardown: './test/ui/coverage-teardown.js',
  timeout: 60_000,
  workers: 1,
  retries: 0,
  forbidOnly: !!process.env.CI,
  reporter: [
    ['list'],
    ['junit', { outputFile: process.env.PW_JUNIT || 'results/playwright.xml' }],
  ],
  use: {
    browserName: 'chromium',
    headless: true,
    trace: 'retain-on-failure',
  },
});
