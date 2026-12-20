'use strict';
// scripts/check-docs.js on a small real git repo: one clean doc, then one broken link,
// anchor, npm script, path, and line limit. A fenced block is never checked.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { check } = require('../../scripts/check-docs');

function run(readme) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'check-docs-'));
  try {
    fs.mkdirSync(path.join(root, 'lib'));
    fs.mkdirSync(path.join(root, 'nodes'));
    fs.writeFileSync(path.join(root, 'lib', 'x.js'), '');
    fs.writeFileSync(
      path.join(root, 'package.json'),
      '{"scripts":{"lint":"x"}}'
    );
    fs.writeFileSync(path.join(root, 'README.md'), readme);
    execFileSync('git', ['init', '-q'], { cwd: root });
    execFileSync('git', ['add', '.'], { cwd: root });
    return check(root).errors;
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
}

test('a clean doc has no errors', () => {
  const md =
    '# Top\n\n## Two words\n\n[a](#two-words) [b](README.md#top) `npm run lint` `lib/x.js`\n\n```sh\n[x](gone.md)\n```\n';
  assert.deepEqual(run(md), []);
});

test('each kind of defect is reported', () => {
  const md = `# Top\n\n[a](gone.md) [b](#nope) \`npm run nope\` \`lib/gone.js\`\n${'x\n'.repeat(150)}`;
  const errors = run(md).join('\n');
  for (const part of [
    'broken link',
    'broken anchor',
    'unknown npm script',
    'missing path',
    'limit 150',
  ])
    assert.match(errors, new RegExp(part));
});
