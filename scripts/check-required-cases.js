'use strict';
// Fails when a required (deployment, test name) pair in test/required-cases.json is missing,
// skipped, or failed in results/<deployment>.xml.
const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const { required } = JSON.parse(
  fs.readFileSync(path.join(root, 'test', 'required-cases.json'), 'utf8')
);
const unescape = s =>
  s
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&amp;/g, '&');

// name -> 'pass' | 'skip' | 'fail', or null when the result file is missing.
function results(deployment) {
  const file = path.join(root, 'results', `${deployment}.xml`);
  if (!fs.existsSync(file)) return null;
  const out = new Map();
  const re = /<testcase((?:"[^"]*"|[^>"])*?)(?:\/>|>([\s\S]*?)<\/testcase>)/g;
  for (const [, attrs, body = ''] of fs
    .readFileSync(file, 'utf8')
    .matchAll(re)) {
    const name = unescape(/\bname="([^"]*)"/.exec(attrs)[1]);
    const state = /<(failure|error)\b/.test(body)
      ? 'fail'
      : /<skipped\b/.test(body)
        ? 'skip'
        : 'pass';
    // A name can repeat in a file: any non-pass state wins.
    if (out.get(name) !== 'fail' && out.get(name) !== 'skip')
      out.set(name, state);
  }
  return out;
}

const cache = {};
const problems = [];
for (const { deployment, name } of required) {
  cache[deployment] ??= results(deployment);
  const got = cache[deployment];
  const state = got === null ? 'no result file' : (got.get(name) ?? 'missing');
  if (state !== 'pass') problems.push(`${deployment}: ${state}: ${name}`);
}
if (problems.length > 0) {
  console.error(`required cases not passed:\n  ${problems.join('\n  ')}`);
  process.exit(1);
}
console.log(`${required.length}/${required.length} required cases passed`);
