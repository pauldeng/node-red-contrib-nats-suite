'use strict';
/* eslint-disable no-undef -- page.evaluate callbacks run in the editor (RED, $, document) */
// Editor helpers: readiness by real state, programmatic dialog opening, settled tray.
const { expect } = require('@playwright/test');

// Section 18 sizes.
const SIZES = [
  { name: '800x600', width: 800, height: 600 },
  { name: '1440x900', width: 1440, height: 900 },
  { name: '1920x1080', width: 1920, height: 1080 },
  { name: '2560x1440', width: 2560, height: 1440 },
];

const settled = page =>
  page.waitForFunction(() =>
    [...document.querySelectorAll('.red-ui-tray')].every(t =>
      t
        .getAnimations({ subtree: true })
        // an endless animation (spinner, pulse) never settles
        .every(
          a =>
            a.playState !== 'running' ||
            a.effect.getComputedTiming().iterations === Infinity
        )
    )
  );

async function gotoEditor(page, nr, theme = 'light') {
  await page.addInitScript(
    t => localStorage.setItem('view-dark-theme', t),
    theme
  );
  await page.goto(nr.base + '/');
  await page.waitForFunction(
    () =>
      window.RED?.workspaces?.active() &&
      getComputedStyle(document.querySelector('#red-ui-loading-progress'))
        .display === 'none'
  );
}
async function openNode(page, id) {
  // Under load the editor can ignore an edit() that arrives while the import
  // tray is still closing, so ask again until the dialog is open.
  await expect(async () => {
    if (!(await page.locator('#node-dialog-ok').isVisible())) {
      await page.evaluate(id => RED.editor.edit(RED.nodes.node(id)), id);
    }
    await expect(page.locator('#node-dialog-ok')).toBeVisible({
      timeout: 2000,
    });
  }).toPass({ timeout: 15_000 });
  await settled(page);
}
async function openConfig(page, type, id) {
  await page.evaluate(([t, i]) => RED.editor.editConfig('', t, i), [type, id]);
  await expect(page.locator('#node-config-dialog-ok')).toBeVisible();
  await settled(page);
}
async function closeDialog(page, { save = true, config = false } = {}) {
  const sel = `#node-${config ? 'config-' : ''}dialog-${save ? 'ok' : 'cancel'}`;
  await expect(async () => {
    // the editor can swallow a click during a redraw; retry the whole gesture
    if ((await page.locator(sel).count()) === 0) return;
    await page.locator(sel).click({ timeout: 2000 });
    await page.waitForSelector(sel, { state: 'detached', timeout: 2000 });
  }).toPass({ timeout: 20_000 });
}
// Horizontal overflow of the tray body in px.
const overflow = page =>
  page.evaluate(
    () =>
      document.querySelector('.red-ui-tray-body').scrollWidth -
      document.querySelector('.red-ui-tray-body-wrapper').clientWidth
  );

module.exports = {
  SIZES,
  gotoEditor,
  openNode,
  openConfig,
  closeDialog,
  overflow,
  settled,
};
