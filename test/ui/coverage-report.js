'use strict';
// Editor JS coverage: raw V8 files written by fixtures.js, summarised per nodes/*.html.
// Report only, never a gate (D8). globalSetup empties the raw dir; globalTeardown prints.
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.resolve(__dirname, '../..');
const RAW = path.join(ROOT, 'coverage', 'editor-raw');

function covered(entry) {
  const mask = new Uint8Array(entry.source.length);
  const ranges = entry.functions.flatMap(fn => fn.ranges);
  // longest first so inner ranges override; the uncovered one wins on a tie
  ranges.sort(
    (a, b) =>
      b.endOffset - b.startOffset - (a.endOffset - a.startOffset) ||
      (b.count > 0) - (a.count > 0)
  );
  for (const r of ranges)
    mask.fill(r.count > 0 ? 1 : 0, r.startOffset, r.endOffset);
  return mask;
}

module.exports = async function setup() {
  fs.rmSync(RAW, { recursive: true, force: true });
};
module.exports.report = function report() {
  const files = fs.existsSync(RAW) ? fs.readdirSync(RAW) : [];
  const entries = files.flatMap(f =>
    JSON.parse(fs.readFileSync(path.join(RAW, f), 'utf8'))
  );
  console.log(
    `\nEditor coverage of nodes/*.html, approximate: non-blank lines whose first character ran (${files.length} test runs)`
  );
  const nodes = path.join(ROOT, 'nodes');
  for (const name of fs.readdirSync(nodes).filter(n => n.endsWith('.html'))) {
    const html = fs.readFileSync(path.join(nodes, name), 'utf8');
    const body = html.match(
      /<script type="text\/javascript">([\s\S]*?)<\/script>/
    )?.[1];
    if (!body) continue;
    const lines = body.split('\n');
    const hit = lines.map(() => false);
    let seen = false;
    for (const entry of entries) {
      const at = entry.source.indexOf(body);
      if (at < 0) continue;
      seen = true;
      const mask = covered(entry);
      let off = at;
      lines.forEach((line, i) => {
        const first = line.search(/\S/);
        if (first >= 0 && mask[off + first]) hit[i] = true;
        off += line.length + 1;
      });
    }
    const total = lines.filter(l => l.trim()).length;
    const n = lines.filter((l, i) => l.trim() && hit[i]).length;
    console.log(
      `  ${name.padEnd(36)} ${seen ? `${((n / total) * 100).toFixed(1)} % (${n}/${total})` : 'unavailable'}`
    );
  }
};
