'use strict';
// Static parsers of the editor sources (nodes/*.html) and the package map.
// No broker, no Node-RED, no browser. Kept after T5d because no test/ui spec
// asserts these properties (hex literals, duplicate ids, help type, defaults vs
// controls, registration). Moved from test/promotion.test.js (first two tests),
// test/editor-theme-core.test.js and test/editor-theme-kv-object-service.test.js.

const fs = require('node:fs');
const path = require('node:path');
const { test } = require('node:test');
const assert = require('node:assert/strict');

const packageJson = require('../../package.json');
const repoRoot = path.join(__dirname, '../..');

test('every package node mapping loads and registers its declared type', () => {
  for (const [type, relativePath] of Object.entries(
    packageJson['node-red'].nodes
  )) {
    const registered = [];
    require(path.join(repoRoot, relativePath))({
      nodes: {
        registerType(name) {
          registered.push(name);
        },
      },
    });
    assert.deepEqual(registered, [type], `${relativePath} registration`);
    assert.ok(
      fs.existsSync(
        path.join(repoRoot, relativePath.replace(/\.js$/, '.html'))
      ),
      `${type} must include its editor HTML`
    );
  }
});

test('every editor default and credential has a matching control', () => {
  for (const relativePath of Object.values(packageJson['node-red'].nodes)) {
    const editorPath = path.join(
      repoRoot,
      relativePath.replace(/\.js$/, '.html')
    );
    const html = fs.readFileSync(editorPath, 'utf8');
    const properties = new Set();

    for (const section of ['defaults', 'credentials']) {
      const block = html.match(
        new RegExp(`${section}:\\s*\\{([\\s\\S]*?)^ {4}\\},`, 'm')
      )?.[1];
      if (!block) continue;
      for (const match of block.matchAll(/^ {6}([A-Za-z_$][\w$]*):/gm)) {
        properties.add(match[1]);
      }
    }

    const controls = new Set(
      [...html.matchAll(/\bid=["']node-(?:config-)?input-([^"']+)["']/g)].map(
        match => match[1]
      )
    );
    for (const property of properties) {
      assert.ok(controls.has(property), `${editorPath}: missing ${property}`);
    }
    for (const control of controls) {
      assert.ok(
        properties.has(control),
        `${editorPath}: ${control} is not persisted`
      );
    }
  }
});

const HTML_FILES = Object.values(packageJson['node-red'].nodes).map(js =>
  path.join(repoRoot, js.replace(/\.js$/, '.html'))
);

// The node's palette color (registerType color) is the one legitimate hex literal.
const PALETTE_COLOR_LINE = /^\s*color:\s*['"]#[0-9a-fA-F]{3,8}['"],?\s*$/m;

for (const file of HTML_FILES) {
  const html = fs.readFileSync(file, 'utf8');
  const name = path.basename(file);

  test(`${name}: no hex colors or inline color styles`, () => {
    const withoutPalette = html.replace(PALETTE_COLOR_LINE, '');
    assert.deepEqual(withoutPalette.match(/#[0-9a-fA-F]{3,8}\b/g) || [], []);
    assert.equal(
      html.match(/style\s*=\s*["'][^"']*(?:background|color)\s*:/i),
      null,
      'inline style sets background/color directly'
    );
  });

  test(`${name}: no duplicate DOM id`, () => {
    const ids = [...html.matchAll(/\bid=["']([^"']+)["']/g)].map(m => m[1]);
    const seen = new Set();
    const duplicates = ids.filter(id =>
      seen.has(id) ? true : (seen.add(id), false)
    );
    assert.deepEqual(duplicates, []);
  });

  test(`${name}: help block uses text/markdown`, () => {
    const helpTag = html.match(/<script\s+type="([^"]+)"\s+data-help-name=/);
    assert.ok(helpTag, 'no data-help-name script found');
    assert.equal(helpTag[1], 'text/markdown');
    // Indented markdown renders as raw text (Prettier indents it unless told not to).
    const help = html.slice(html.indexOf('data-help-name='));
    assert.doesNotMatch(help, /^[ \t]+(: |### )/m);
    assert.doesNotMatch(
      help,
      /^: [^:\n]+ : [^\n]*:/m,
      'extra : in a help list line'
    );
  });
}
