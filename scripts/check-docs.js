#!/usr/bin/env node
'use strict';
// Doc check for the tracked Markdown files (git ls-files '*.md'):
// - relative links and their #anchors exist
// - `npm run <name>` (and `npm test`) name a script in package.json
// - backticked repository paths exist
// - line limits (LIMITS)
// - each option in a node's `defaults` appears in its help, by key or by editor label (a warning, not a failure: help is written per node; HELP_EXCEPTIONS lists options that need no help)
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const LIMITS = [
  [/^README\.md$/, 150],
  [/^AGENTS\.md$/, 60],
  [/^docs\/agents\/[^/]+\.md$/, 100],
  [/^docs\/PROFILE\.md$/, 100],
];
// Options that a help text does not need to name: the common ones every node has.
const HELP_EXCEPTIONS = new Set(['name', 'server']);
const PATH_START =
  /^(\.{1,2}\/)*(test|scripts|lib|nodes|docs|examples|\.github)\//;
const FILE_LIKE = /^(?:(?:\.{1,2}\/)+|[\w-][\w./-]*\/)[\w./-]*\.[A-Za-z0-9]+$/;
const FENCE = /^\s*(`{3,}|~{3,})/;

// Calls fn(line, index, fenced) for each line.
function eachLine(text, fn) {
  let fence = null;
  text.split('\n').forEach((line, i) => {
    const m = FENCE.exec(line);
    if (m) {
      if (!fence) {
        fence = m[1];
        return;
      }
      if (m[1][0] === fence[0] && m[1].length >= fence.length) {
        fence = null;
        return;
      }
    }
    fn(line, i, fence !== null);
  });
}

const slug = h =>
  h
    .trim()
    .replace(/`/g, '')
    .toLowerCase()
    .replace(/[^\p{L}\p{N}\s_-]/gu, '')
    .replace(/\s/g, '-');

function anchorsOf(file) {
  const seen = new Map();
  const set = new Set();
  eachLine(fs.readFileSync(file, 'utf8'), (line, _i, fenced) => {
    const m = !fenced && /^#{1,6}\s+(.+?)\s*#*\s*$/.exec(line);
    if (!m) return;
    const base = slug(m[1].replace(/\[([^\]]*)\]\([^)]*\)/g, '$1'));
    const n = seen.get(base) || 0;
    seen.set(base, n + 1);
    set.add(n ? `${base}-${n}` : base);
  });
  return set;
}

function checkFile(root, rel, scripts) {
  const bad = [];
  const file = path.join(root, rel);
  const dir = path.dirname(file);
  const text = fs.readFileSync(file, 'utf8');
  const limit = LIMITS.find(([re]) => re.test(rel))?.[1];
  const count = text.replace(/\n$/, '').split('\n').length;
  if (limit && count > limit)
    bad.push(`${rel}: ${count} lines, limit ${limit}`);
  eachLine(text, (line, i, fenced) => {
    const where = `${rel}:${i + 1}`;
    for (const m of line.matchAll(
      /npm (?:run(?:-script)? ([\w:.-]+)|(test))\b/g
    )) {
      const name = m[1] || m[2];
      if (!Object.hasOwn(scripts, name))
        bad.push(`${where}: unknown npm script "${name}"`);
    }
    if (fenced) return;
    const prose = line.replace(/`[^`]*`/g, '');
    for (const m of prose.matchAll(/\]\(([^)\s]+)(?:\s+"[^"]*")?\)/g)) {
      if (/^[a-z][a-z0-9+.-]*:/i.test(m[1])) continue;
      const [target, anchor] = m[1].split('#');
      const targetFile = target ? path.resolve(dir, target) : file;
      if (!fs.existsSync(targetFile))
        bad.push(`${where}: broken link "${m[1]}"`);
      else if (anchor && targetFile.endsWith('.md')) {
        if (!anchorsOf(targetFile).has(anchor.toLowerCase()))
          bad.push(`${where}: broken anchor "${m[1]}"`);
      }
    }
    for (const m of line.matchAll(/`([^`\s]+)`/g)) {
      const p = m[1];
      if (
        p.endsWith('.png') || // screenshot names, files are not tracked
        /[*<>{}$:|()=,]/.test(p) ||
        (!PATH_START.test(p) && !FILE_LIKE.test(p))
      )
        continue;
      const abs = /^\.{1,2}\//.test(p)
        ? path.resolve(dir, p)
        : path.join(root, p);
      if (!fs.existsSync(abs)) bad.push(`${where}: missing path "${p}"`);
    }
  });
  return bad;
}

// Each key of `defaults` must appear in the help of the same node file.
function checkHelp(root) {
  const bad = [];
  const dir = path.join(root, 'nodes');
  for (const f of fs.readdirSync(dir).filter(n => n.endsWith('.html'))) {
    const html = fs.readFileSync(path.join(dir, f), 'utf8');
    const help = /<script type="text\/markdown"[^>]*>([\s\S]*?)<\/script>/.exec(
      html
    )?.[1];
    const block = /defaults:\s*\{/.exec(html);
    if (!help || !block) continue;
    // Top-level keys: scan the braces of the defaults object.
    let depth = 0;
    let i = block.index + block[0].length - 1;
    const start = i;
    for (; i < html.length; i++) {
      if (html[i] === '{') depth++;
      if (html[i] === '}' && --depth === 0) break;
    }
    const body = html.slice(start + 1, i);
    let d = 0;
    let top = '';
    for (const ch of body) {
      if (ch === '{' || ch === '(' || ch === '[') d++;
      if (ch === '}' || ch === ')' || ch === ']') d--;
      top += d === 0 ? ch : ' ';
    }
    for (const m of top.matchAll(/(?:^|[,{\s])(\w+)\s*:/g)) {
      const key = m[1];
      if (HELP_EXCEPTIONS.has(key)) continue;
      const label = new RegExp(
        `<label[^>]*for="node-(?:config-)?input-${key}"[^>]*>([\\s\\S]*?)</label>`
      ).exec(html)?.[1];
      const text = label
        ?.replace(/<[^>]*>/g, '')
        .trim()
        .toLowerCase();
      const found =
        new RegExp(`\\b${key}\\b`).test(help) ||
        (text && help.toLowerCase().includes(text));
      if (!found) bad.push(`nodes/${f}: option "${key}" is not in the help`);
    }
  }
  return bad;
}

function check(root) {
  const pkg = JSON.parse(
    fs.readFileSync(path.join(root, 'package.json'), 'utf8')
  );
  const files = execFileSync('git', ['ls-files', '*.md'], {
    cwd: root,
    encoding: 'utf8',
  })
    .split('\n')
    .filter(Boolean);
  return {
    errors: files.flatMap(f => checkFile(root, f, pkg.scripts || {})),
    warnings: checkHelp(root),
  };
}

module.exports = { check };

if (require.main === module) {
  const { errors, warnings } = check(path.resolve(__dirname, '..'));
  for (const w of warnings) console.warn(`warn: ${w}`);
  for (const e of errors) console.error(e);
  process.exit(errors.length ? 1 : 0);
}
