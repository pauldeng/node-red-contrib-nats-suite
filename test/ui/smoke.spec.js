'use strict';
/* eslint-disable no-undef -- page.evaluate callbacks run in the editor (RED, $, document) */
// CI smoke: import example 01 through the editor, edit a node, Deploy, inject, read Debug.
const fs = require('node:fs');
const path = require('node:path');
const { test, expect } = require('./fixtures');
const E = require('./editor');

test('@smoke import example 01, edit, deploy, inject, read Debug', async ({
  page,
  nr,
  nats,
  errors,
}) => {
  const example = fs
    .readFileSync(
      path.resolve(__dirname, '../../examples/01-publish-subscribe.json'),
      'utf8'
    )
    .replaceAll('nats://localhost:4222', nats.url);
  // Start from an empty workspace: an earlier test in this worker may hold
  // the same node ids, and Node-RED then asks before importing.
  await nr.deploy([]);
  await E.gotoEditor(page, nr);

  // Import dialog (Ctrl+I): paste, Import.
  await page.evaluate(() => RED.actions.invoke('core:show-import-dialog'));
  await page.locator('#red-ui-clipboard-dialog-import-text').fill(example);
  await page
    .locator('#red-ui-clipboard-dialog-import-text')
    .dispatchEvent('keyup');
  await page.locator('#red-ui-clipboard-dialog-ok').click();
  await page
    .locator('#red-ui-clipboard-dialog-ok')
    .waitFor({ state: 'hidden' });

  // Open a node dialog, edit a value, Done.
  const sub = 'subscribe-auto';
  await E.openNode(page, sub);
  await page.fill('#node-input-name', 'Smoke subscribe');
  await E.closeDialog(page);
  expect(await page.evaluate(id => RED.nodes.node(id).name, sub)).toBe(
    'Smoke subscribe'
  );

  await page.evaluate(() => RED.workspaces.show('publish-subscribe-examples'));
  // Deploy, then wait until the subscription is live and click the inject button.
  await page.locator('#red-ui-header-button-deploy').click();
  await page.waitForFunction(() => !RED.nodes.dirty());
  await page.evaluate(() => RED.sidebar.show('debug'));
  const inject = 'inject-basic-json';
  await expect(async () => {
    await page
      .locator(`[id="${inject}"] .red-ui-flow-node-button-button`)
      .click({ timeout: 2000 });
    await expect(
      page.locator('.red-ui-debug-msg', { hasText: '23.5' }).first()
    ).toBeVisible({ timeout: 2000 });
  }).toPass({ timeout: 30_000 });
  expect(errors).toEqual([]);
});
