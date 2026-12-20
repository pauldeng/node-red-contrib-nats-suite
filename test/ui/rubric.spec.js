'use strict';
/* eslint-disable no-undef -- page.evaluate callbacks run in the editor (RED, $, document) */
// Section 18 checks that a script can make. Findings are WRITTEN to rubric-failures.md and
// never fail the spec (R64): T7 fixes them.
const fs = require('node:fs');
const path = require('node:path');
const { test, expect } = require('./fixtures');
const E = require('./editor');
const { NODES, SRV, flow } = require('./nodes');

const REPORT = path.join(__dirname, 'rubric-failures.md');
const failures = new Map(); // dialog -> Set of findings

// Visible controls of the open tray: id, labelled?, in typedInput widget?
const scan = page =>
  page.evaluate(() =>
    [
      ...document.querySelectorAll(
        '.red-ui-tray-content input, .red-ui-tray-content select, .red-ui-tray-content textarea'
      ),
    ]
      .filter(
        el =>
          el.type !== 'hidden' &&
          !el.id.startsWith('red-ui-trap') &&
          el.getClientRects().length &&
          !el.closest(
            '.red-ui-typedInput-container, .red-ui-editableList-container'
          )
      )
      .map(el => ({
        id: el.id,
        disabled: el.disabled,
        labelled: !!(
          el.getAttribute('aria-label') ||
          el.closest('label') ||
          (el.id && document.querySelector(`label[for="${el.id}"]`))
        ),
      }))
  );

const EXPECTED_RED = { 'nats-suite-subscribe': ['node-input-datapointid'] };

// Run fn once for each tab of the open dialog (once when it has no tabs).
async function eachTab(page, fn) {
  const tabs = page.locator(
    '.red-ui-tray-content form .red-ui-tabs li:visible > a'
  );
  const count = await tabs.count();
  for (let i = 0; i < Math.max(count, 1); i++) {
    if (count) await tabs.nth(i).click();
    await fn(
      count ? await tabs.nth(i).innerText() : 'dialog',
      tabs.nth(i),
      count
    );
  }
}
// Tab from a known start (the tab link, else the Done button); record where focus really goes.
async function checkFocus(page, start, add, label, config) {
  const ids = (await scan(page))
    .filter(c => !c.disabled)
    .map(c => c.id)
    .filter(Boolean);
  if (!ids.length) return;
  await (
    start ?? page.locator(`#node-${config ? 'config-' : ''}dialog-ok`)
  ).focus();
  const visited = [];
  for (let i = 0; i < ids.length * 2 + 15; i++) {
    await page.keyboard.press('Tab');
    visited.push(
      await page.evaluate(
        () => document.activeElement?.id || document.activeElement?.tagName
      )
    );
  }
  const missed = ids.filter(id => !visited.includes(id));
  if (missed.length)
    add(
      `[${label}] Tab never focuses: ${missed.join(', ')} (focus went to: ${[...new Set(visited)].slice(0, 12).join(', ')})`
    );
}

const dialogs = [
  ...NODES.map(n => ({
    name: n.type,
    open: async (page, nr) => {
      // New-node path: the editor's registered defaults, not sparse JSON.
      await nr.deploy(flow({ ...n, props: {} }).slice(0, 2));
      await E.gotoEditor(page, nr);
      const defaults = await page.evaluate(type => {
        const out = {};
        for (const [k, d] of Object.entries(RED.nodes.getType(type).defaults))
          if (!d.type) out[k] = d.value;
        return out;
      }, n.type);
      await nr.deploy(flow({ ...n, props: defaults }));
      await page.reload();
      await E.gotoEditor(page, nr);
      await E.openNode(page, n.id);
    },
  })),
  {
    name: 'nats-suite-server',
    config: true,
    open: async (page, nr) => {
      await nr.deploy([{ id: 'f1', type: 'tab', label: 'ui' }, SRV]);
      await E.gotoEditor(page, nr);
      await E.openConfig(page, SRV.type, SRV.id);
    },
  },
];

for (const d of dialogs)
  test(`rubric ${d.name}`, async ({ page, nr }) => {
    const found = new Set();
    failures.set(d.name, found);
    const add = msg => found.add(msg);
    await page.setViewportSize(E.SIZES[1]);
    await d.open(page, nr);
    await eachTab(page, async (label, tab, count) => {
      // A required field with no sensible default is red on a new node, as in
      // core nodes (the mqtt in topic). Those are listed here, nothing else.
      const errs = await page
        .locator('.red-ui-tray-content .input-error:visible')
        .evaluateAll(
          (els, ok) => els.filter(e => !ok.includes(e.id)).length,
          EXPECTED_RED[d.name] || []
        );
      if (errs)
        add(
          `[${label}] .input-error on open: ${errs} field(s) (new node, registered defaults)`
        );
      const unlabelled = (await scan(page)).filter(c => !c.labelled);
      if (unlabelled.length)
        add(
          `[${label}] no label for: ${unlabelled.map(c => c.id || '(no id)').join(', ')}`
        );
      await checkFocus(page, count ? tab : null, add, label, d.config);
    });
    for (const size of E.SIZES) {
      await page.setViewportSize(size);
      await E.settled(page);
      await eachTab(page, async label => {
        const over = await E.overflow(page);
        if (over > 20)
          add(`[${label}] horizontal scroll ${over}px at ${size.name}`);
      });
    }
    await page.setViewportSize(E.SIZES[1]);
    await E.closeDialog(page, { save: false, config: !!d.config });
    expect(true).toBe(true); // findings are data, not assertions
  });

test.afterAll(() => {
  const lines = [
    '# UI rubric failures (T6, generated by `test/ui/rubric.spec.js`)',
    '',
    'Automated section 18 checks: label for each control (item 11), `.input-error` on open (item 6), horizontal scroll over 20px (tray padding) at 800x600, 1440x900, 1920x1080, 2560x1440 (item 8), Tab reaches each control (item 11). Input for T7; the specs do not fail on these (R64). Light theme only: the dark theme is left to T7. Dialogs start from the registered defaults of a new node. Per tab. Regenerate with `npx playwright test rubric`.',
    '',
  ];
  for (const [name, set] of failures) {
    lines.push(`## ${name} (${set.size})`, '');
    lines.push(...(set.size ? [...set].map(f => `- ${f}`) : ['- none']), '');
  }
  fs.writeFileSync(REPORT, lines.join('\n'));
});
