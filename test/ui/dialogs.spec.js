'use strict';
/* eslint-disable no-undef -- page.evaluate callbacks run in the editor (RED, $, document) */
// One regression spec per dialog (10 node types + the server config node): edit, save, reopen,
// values persist; a 1.0.1 flow opens with its values and no browser exception; screenshots at
// the section 18 sizes. Rubric findings are recorded by rubric.spec.js, not asserted here.
const fs = require('node:fs');
const path = require('node:path');
const { test, expect } = require('./fixtures');
const E = require('./editor');
const { NODES, SRV, flow } = require('./nodes');

const SHOTS = path.join(__dirname, 'screenshots');
const LEGACY = path.resolve(__dirname, '../fixtures/legacy');
const control = (page, suffix, config) =>
  page.locator(`#node-${config ? 'config-' : ''}input-${suffix}`);

async function set(page, loc, value) {
  const tag = await loc.evaluate(el => el.tagName);
  if (tag === 'SELECT') await loc.selectOption(value);
  else await loc.fill(value);
}
async function shots(page, name) {
  fs.mkdirSync(SHOTS, { recursive: true });
  for (const size of E.SIZES) {
    await page.setViewportSize(size);
    await E.settled(page);
    await page.screenshot({
      path: path.join(SHOTS, `${name}-${size.name}.png`),
    });
  }
  await page.setViewportSize(E.SIZES[1]);
}

for (const n of NODES) {
  const short = n.type.replace('nats-suite-', '');
  test(`${short} dialog persists edits`, async ({ page, nr, errors }) => {
    await nr.deploy(flow(n));
    await E.gotoEditor(page, nr);
    await E.openNode(page, n.id);
    await shots(page, short);
    // some dialogs start with collapsed sections
    await page.evaluate(() =>
      $('.nats-section-header.collapsed').trigger('click')
    );
    await E.settled(page);
    await page.fill('#node-input-name', 'edited');
    for (const [id, v] of n.edit) await set(page, control(page, id), v);
    await E.closeDialog(page);
    // the saved node object, not only the reopened controls
    const saved = await page.evaluate(
      ([id, keys]) => keys.map(k => RED.nodes.node(id)[k]),
      [n.id, ['name', ...n.edit.map(([k]) => k)]]
    );
    expect(saved).toEqual(['edited', ...n.edit.map(([, v]) => v)]);
    await E.openNode(page, n.id);
    await expect(page.locator('#node-input-name')).toHaveValue('edited');
    for (const [id, v] of n.edit)
      await expect(control(page, id)).toHaveValue(v);
    await E.closeDialog(page, { save: false });
    expect(errors).toEqual([]);
  });

  test(`${short} dialog opens a 1.0.1 flow`, async ({ page, nr, errors }) => {
    let id;
    let want;
    if (n.legacy) {
      const [file, nodeId] = n.legacy;
      const legacy = JSON.parse(
        fs.readFileSync(path.join(LEGACY, `${file}.json`), 'utf8')
      );
      await nr.deploy(legacy);
      id = nodeId;
      want = legacy.find(x => x.id === nodeId);
    } else {
      await nr.deploy(n.legacyFlow);
      id = 'sp1';
      want = n.legacyFlow[2];
    }
    await E.gotoEditor(page, nr);
    await E.openNode(page, id);
    await expect(page.locator('#node-input-name')).toHaveValue(want.name ?? '');
    for (const key of [
      'bucket',
      'streamName',
      'serviceName',
      'datapointid',
      'operation',
    ])
      if (want[key] !== undefined)
        await expect(control(page, key)).toHaveValue(want[key]);
    await E.closeDialog(page, { save: false });
    expect(errors).toEqual([]);
  });
}

test('server config dialog persists edits and opens a 1.0.1 flow', async ({
  page,
  nr,
  nats,
  errors,
}) => {
  const legacy = JSON.parse(
    fs.readFileSync(path.join(LEGACY, '01-publish-subscribe.json'), 'utf8')
  );
  await nr.deploy(legacy);
  await E.gotoEditor(page, nr);
  await E.openConfig(page, 'nats-suite-server', 'example-nats-server');
  await expect(control(page, 'server', true)).toHaveValue(nats.url);
  await E.closeDialog(page, { save: false, config: true });

  await nr.deploy([{ id: 'f1', type: 'tab', label: 'ui' }, SRV]);
  await page.reload();
  await page.waitForFunction(() => window.RED?.workspaces?.active());
  await E.openConfig(page, 'nats-suite-server', SRV.id);
  await shots(page, 'server');
  await control(page, 'server', true).fill('nats://localhost:4333');
  await E.closeDialog(page, { config: true });
  expect(await page.evaluate(id => RED.nodes.node(id).server, SRV.id)).toBe(
    'nats://localhost:4333'
  );
  await E.openConfig(page, 'nats-suite-server', SRV.id);
  await expect(control(page, 'server', true)).toHaveValue(
    'nats://localhost:4333'
  );
  await E.closeDialog(page, { save: false, config: true });
  expect(errors).toEqual([]);
});

test('1.0.1 stream-consumer without dataformat stays valid after Done', async ({
  page,
  nr,
  errors,
}) => {
  await nr.deploy(
    JSON.parse(fs.readFileSync(path.join(LEGACY, '02-jetstream.json'), 'utf8'))
  );
  await E.gotoEditor(page, nr);
  await E.openNode(page, 'stream-consumer');
  await expect(page.locator('#node-input-dataformat')).not.toHaveValue('');
  await E.closeDialog(page);
  expect(
    await page.evaluate(() => RED.nodes.node('stream-consumer').valid)
  ).toBe(true);
  expect(errors).toEqual([]);
});
