'use strict';
/* eslint-disable no-undef -- page.evaluate callbacks run in the editor (RED, $, document) */
// Section 18 procedure step 1: capture every dialog, mode, theme and size for the UI review.
// Runs only with REVIEW=1 (never in CI): `REVIEW=1 npx playwright test review`.
// Output: .ui-review/<node>/<mode>-<theme>-<size>.png plus index.html (contact sheet).
// Only fake credentials and localhost URLs; credential and URL inputs are masked in every image.
const fs = require('node:fs');
const path = require('node:path');
const { test } = require('./fixtures');
const E = require('./editor');
const { NODES, SRV } = require('./nodes');

const run = process.env.REVIEW === '1' ? test : test.skip;
const OUT = path.resolve(__dirname, '../../.ui-review');
const THEMES = ['light', 'dark'];
const REF = E.SIZES[1]; // 1440x900: help, canvas and the MQTT reference

// The select that changes the visible fields of each dialog, with its values (from the HTML).
const MODES = {
  server: ['authMethod', ['none', 'userpass', 'token', 'jwt', 'nkey']],
  'server-pool': ['operation', ['get-servers', 'set-servers']],
  publish: ['mode', ['publish', 'reply', 'request', 'requestMany']],
  subscribe: ['subscriptionMode', ['static', 'dynamic']],
  'stream-publisher': [
    'operation',
    [
      'publish',
      'create',
      'update',
      'update-subjects',
      'info',
      'delete',
      'purge',
      'list',
    ],
  ],
  'stream-consumer': [
    'operation',
    [
      'consume',
      'create',
      'info',
      'delete',
      'list',
      'pause',
      'resume',
      'monitor',
    ],
  ],
  'kv-get': ['mode', ['get', 'watch', 'keys']],
  'kv-put': [
    'operation',
    [
      'put',
      'create',
      'update',
      'delete',
      'purge',
      'bucket-create',
      'bucket-info',
      'bucket-delete',
    ],
  ],
  'object-get': ['operation', ['get', 'list', 'watch']],
  'object-put': [
    'operation',
    [
      'put',
      'delete',
      'link',
      'bucket-create',
      'bucket-info',
      'bucket-delete',
      'bucket-list',
      'seal',
    ],
  ],
  service: [
    'mode',
    ['discover', 'stats', 'ping', 'service', 'health', 'nats-stats'],
  ],
};

// Credential and URL inputs, masked in every capture.
const MASK_IDS = [
  'server',
  'url',
  'broker',
  'user',
  'pass',
  'token',
  'jwt',
  'nkey',
  'seed',
  'creds',
  'tls',
];
const MASK = [
  'input[type=password]',
  ...MASK_IDS.map(i => `[id*="input-${i}"]`),
]
  .map(s => `.red-ui-tray ${s}`)
  .join(',');

// ids are the short type name so every node is addressable in the one review flow
const NATS = NODES.map((n, i) => ({
  ...n,
  id: n.type.replace('nats-suite-', ''),
  x: 200 + (i % 4) * 260,
  y: 80 + Math.floor(i / 4) * 80,
}));
const MQTT = [
  { id: 'mqtt-broker', type: 'mqtt-broker', broker: 'localhost', port: '1883' },
  {
    id: 'mqtt-in',
    type: 'mqtt in',
    z: 'f1',
    topic: 'demo',
    broker: 'mqtt-broker',
    x: 200,
    y: 360,
    wires: [[]],
  },
  {
    id: 'mqtt-out',
    type: 'mqtt out',
    z: 'f1',
    topic: 'demo',
    broker: 'mqtt-broker',
    x: 460,
    y: 360,
    wires: [],
  },
];
const FLOW = [
  { id: 'f1', type: 'tab', label: 'review' },
  SRV,
  ...NATS.map(n => ({
    ...n.props,
    id: n.id,
    type: n.type,
    z: 'f1',
    server: 'srv1',
    x: n.x,
    y: n.y,
    wires: n.type.endsWith('server-pool') ? [[]] : undefined,
  })),
  ...MQTT,
];

async function shot(page, node, name, opts = {}) {
  const dir = path.join(OUT, node);
  fs.mkdirSync(dir, { recursive: true });
  await page.screenshot({
    path: path.join(dir, `${name}.png`),
    mask: [page.locator(MASK)],
    ...opts,
  });
}
// fill the masked fields with fake values, so the masking is exercised and not just empty boxes
const fakeFill = page =>
  page.evaluate(sel => {
    for (const el of document.querySelectorAll(sel))
      if (el.offsetParent && /^(INPUT|TEXTAREA)$/.test(el.tagName))
        el.value = /server|url|broker/.test(el.id)
          ? 'nats://fake-user:fake-pass@localhost:4222'
          : 'fake-secret-value';
  }, MASK);
const TABS = '.red-ui-tray-content form .red-ui-tabs li:visible > a';

// Click the tab that holds el (RED.tabs switches on mouseup, so use a real click).
async function showTabOf(page, el) {
  const id = await el.evaluate(e => {
    const tabs = document.querySelectorAll(
      '.red-ui-tray-content form .red-ui-tabs li > a'
    );
    return [...tabs]
      .find(t => document.querySelector(t.getAttribute('href'))?.contains(e))
      ?.getAttribute('href');
  });
  if (id) await page.locator(`${TABS}[href="${id}"]`).click();
}

// First tab at every size, each other visible tab at the reference size.
async function sizes(page, node, mode, theme) {
  const tabs = page.locator(TABS);
  if (await tabs.count()) await tabs.first().click();
  for (const size of E.SIZES) {
    await page.setViewportSize(size);
    await E.settled(page);
    await shot(page, node, `${mode}-${theme}-${size.name}`);
  }
  await page.setViewportSize(REF);
  for (let i = 1; i < (await tabs.count()); i++) {
    const label = (await tabs.nth(i).innerText()).trim().toLowerCase();
    await tabs.nth(i).click();
    await E.settled(page);
    await shot(page, node, `${mode}-${label}-${theme}-${REF.name}`);
  }
}

for (const theme of THEMES) {
  run(`capture ${theme} theme`, async ({ page, nr }) => {
    test.setTimeout(900_000);
    if (theme === THEMES[0]) {
      fs.rmSync(OUT, { recursive: true, force: true });
    }
    await page.setViewportSize(REF);
    // New-node state: deploy once, read each type's registered defaults in the
    // editor, then redeploy with them (sparse JSON would show empty selects).
    await nr.deploy(FLOW);
    await E.gotoEditor(page, nr, theme);
    const defaults = await page.evaluate(
      types => {
        const out = {};
        for (const t of types) {
          out[t] = {};
          for (const [k, d] of Object.entries(RED.nodes.getType(t).defaults))
            if (!d.type) out[t][k] = d.value;
        }
        return out;
      },
      [
        ...new Set(
          FLOW.map(n => n.type).filter(t => t.startsWith('nats-suite-'))
        ),
      ]
    );
    await nr.deploy(
      FLOW.map(n =>
        n.type.startsWith('nats-suite-') ? { ...defaults[n.type], ...n } : n
      )
    );
    await page.reload();
    await E.gotoEditor(page, nr, theme);

    for (const [node, [select, values]] of Object.entries(MODES)) {
      const config = node === 'server';
      for (const value of values) {
        if (config) await E.openConfig(page, 'nats-suite-server', 'srv1');
        else await E.openNode(page, node);
        const sel = page.locator(
          `#node-${config ? 'config-' : ''}input-${select}`
        );
        await showTabOf(page, sel);
        await sel.selectOption(value);
        await E.settled(page);
        if (config) await fakeFill(page);
        await sizes(page, node, value, theme);
        await E.closeDialog(page, { save: false, config });
      }
      // help sidebar and node on the canvas: one size
      await page.evaluate(
        t => RED.sidebar.help.show(t, true),
        config ? 'nats-suite-server' : 'nats-suite-' + node
      );
      await E.settled(page);
      await shot(page, node, `help-${theme}-${REF.name}`);
    }
    // canvas with the deployed status, one image per node
    await page.evaluate(() => RED.sidebar.show('help', true));
    await page.evaluate(() => RED.sidebar.hide?.());
    await page.waitForTimeout(3000); // let the connection statuses settle
    for (const n of NATS) {
      const node = page.locator(`#${n.id}`);
      const box = (await node.count()) ? await node.boundingBox() : null;
      if (!box) continue;
      const pad = 40;
      await shot(page, n.id, `canvas-${theme}-${REF.name}`, {
        clip: {
          x: Math.max(0, box.x - pad),
          y: Math.max(0, box.y - pad),
          width: box.width + 2 * pad + 120, // status text sits to the right/below
          height: box.height + 2 * pad,
        },
      });
    }

    // reference: core MQTT dialogs
    for (const [dir, id, cfg] of [
      ['mqtt-in', 'mqtt-in'],
      ['mqtt-out', 'mqtt-out'],
      ['mqtt-broker', 'mqtt-broker', true],
    ]) {
      if (cfg) await E.openConfig(page, 'mqtt-broker', id);
      else await E.openNode(page, id);
      await shot(page, dir, `default-${theme}-${REF.name}`);
      await E.closeDialog(page, { save: false, config: !!cfg });
    }
  });
}

run('contact sheet', async () => {
  const groups = fs
    .readdirSync(OUT, { withFileTypes: true })
    .filter(d => d.isDirectory())
    .map(d => [
      d.name,
      fs
        .readdirSync(path.join(OUT, d.name))
        .filter(f => f.endsWith('.png'))
        .sort(),
    ]);
  const total = groups.reduce((s, [, f]) => s + f.length, 0);
  const html =
    `<!doctype html><meta charset="utf-8"><title>NATS suite UI review</title>
<style>body{font:14px sans-serif;margin:1em}h2{margin:1.2em 0 .3em}a{display:inline-block;margin:2px;text-align:center;font-size:10px;color:#333;text-decoration:none}img{width:200px;border:1px solid #888;display:block}</style>
<h1>NATS suite UI review (${total} images)</h1>` +
    groups
      .map(
        ([node, files]) =>
          `<h2>${node}</h2>` +
          files
            .map(
              f =>
                `<a href="${node}/${f}"><img loading="lazy" src="${node}/${f}">${f.replace('.png', '')}</a>`
            )
            .join('')
      )
      .join('\n');
  fs.writeFileSync(path.join(OUT, 'index.html'), html);
  console.log(
    `ui-review: ${total} images, contact sheet ${path.join(OUT, 'index.html')}`
  );
});
