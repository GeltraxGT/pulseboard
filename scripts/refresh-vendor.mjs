#!/usr/bin/env node
// Refresh vendor/restless/ from a local Restless checkout.
//
// Restless is not on npm yet (see GeltraxGT/restless#29), so PulseBoard
// vendors the built JS of @geltraxgt/restless-{protocol,client,server,edge}.
// This script automates what used to be a manual copy:
//
//   node scripts/refresh-vendor.mjs [--from <restless-checkout>] [--dry-run] [--no-build]
//
// --from defaults to $RESTLESS_DIR, else ../restless, else
// ../pb-npm-restless (first that looks like a Restless checkout).
// --dry-run writes nothing: it reports the plan and, when built dist/
// files already exist in the checkout, whether each vendored file
// would change. --no-build skips `npm install`/`npm run build` in the
// checkout and copies the existing dist/ as-is.
//
// The only rewrite applied to copied files is the protocol import
// specifier: "@geltraxgt/restless-protocol" (or legacy
// "@restless/protocol") -> "./protocol.js". Bare imports that remain
// (ws, node:*) are PulseBoard's own dependencies. After copying, the
// script fails if any @geltraxgt/ or @restless/ specifier survives,
// and stamps vendor/restless/README.md with the source commit.
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const vendorDir = join(root, 'vendor', 'restless');
const FILES = [
  ['packages/protocol/dist/src/index.js', 'protocol.js'],
  ['packages/client/dist/src/index.js', 'client.js'],
  ['packages/server/dist/src/index.js', 'server.js'],
  ['packages/server/dist/src/stores.js', 'stores.js'],
  ['packages/edge/dist/src/index.js', 'edge.js'],
];

const args = process.argv.slice(2);
const dryRun = args.includes('--dry-run');
const noBuild = args.includes('--no-build');
const fromIdx = args.indexOf('--from');
if (args.includes('--help') || args.includes('-h')) {
  console.log('usage: node scripts/refresh-vendor.mjs [--from <restless-checkout>] [--dry-run] [--no-build]');
  process.exit(0);
}

function isRestlessCheckout(dir) {
  try {
    const pkg = JSON.parse(readFileSync(join(dir, 'packages/protocol/package.json'), 'utf8'));
    return /restless-protocol$/.test(pkg.name);
  } catch { return false; }
}

let src = fromIdx >= 0 ? resolve(args[fromIdx + 1]) : null;
if (!src) {
  const candidates = [process.env.RESTLESS_DIR,
    join(root, '..', 'restless'), join(root, '..', 'pb-npm-restless')]
    .filter(Boolean).map((d) => resolve(d));
  src = candidates.find(isRestlessCheckout);
  if (!src) {
    console.error('no Restless checkout found; pass --from <path> or set RESTLESS_DIR');
    console.error(`looked in: ${candidates.join(', ')}`);
    process.exit(1);
  }
}
if (!isRestlessCheckout(src)) {
  console.error(`${src} does not look like a Restless checkout (packages/protocol/package.json)`);
  process.exit(1);
}

let commit = 'unknown';
try {
  commit = execFileSync('git', ['-C', src, 'rev-parse', '--short', 'HEAD'],
    { encoding: 'utf8' }).trim();
} catch { /* not a git checkout; stamp stays "unknown" */ }
console.log(`source: ${src} @ ${commit}${dryRun ? ' (dry-run, nothing will be written)' : ''}`);

if (!dryRun && !noBuild) {
  if (!existsSync(join(src, 'node_modules'))) {
    console.log('installing Restless deps (npm install --ignore-scripts)…');
    execFileSync('npm', ['install', '--ignore-scripts'], { cwd: src, stdio: 'inherit' });
  }
  console.log('building Restless (npm run build)…');
  execFileSync('npm', ['run', 'build'], { cwd: src, stdio: 'inherit' });
}

const rewrite = (code) => code
  .replaceAll('"@geltraxgt/restless-protocol"', '"./protocol.js"')
  .replaceAll('"@restless/protocol"', '"./protocol.js"');
const sha = (buf) => createHash('sha256').update(buf).digest('hex').slice(0, 12);

let changed = 0;
for (const [from, to] of FILES) {
  const fromPath = join(src, from);
  const toPath = join(vendorDir, to);
  if (!existsSync(fromPath)) {
    console.log(`  ${to}: source ${from} missing — ${dryRun ? 'would build first' : 'build did not produce it'}`);
    if (!dryRun) process.exit(1);
    continue;
  }
  const next = rewrite(readFileSync(fromPath, 'utf8'));
  if (/(?:from\s+|import\s*\(\s*)"@(geltraxgt|restless)\//.test(next)) {
    console.error(`  ${to}: unrewritten scoped import survives; refusing to vendor`);
    process.exit(1);
  }
  const prev = existsSync(toPath) ? readFileSync(toPath, 'utf8') : null;
  const same = prev === next;
  if (!same) changed++;
  console.log(`  ${to}: ${same ? 'unchanged' : prev === null ? 'new' : 'CHANGED'} `
    + `(${next.length} bytes, sha256 ${sha(next)}${prev !== null && !same ? `, was ${sha(prev)}` : ''})`);
  if (!dryRun && !same) {
    mkdirSync(vendorDir, { recursive: true });
    writeFileSync(toPath, next);
  }
}

if (!dryRun) {
  const license = join(src, 'LICENSE');
  if (existsSync(license)) writeFileSync(join(vendorDir, 'LICENSE'), readFileSync(license));
  writeFileSync(join(vendorDir, 'README.md'), `# Vendored Restless

Built JavaScript of \`@geltraxgt/restless-protocol\`,
\`@geltraxgt/restless-client\` and \`@geltraxgt/restless-server\`
(+ \`stores.js\`) copied from https://github.com/GeltraxGT/restless
at commit \`${commit}\`, with the protocol import specifier rewritten
to \`./protocol.js\`. Restless is not published to npm yet
(GeltraxGT/restless#29), so PulseBoard vendors it honestly instead of
faking a registry dependency. MIT, see LICENSE in this folder.

Refresh: \`npm run refresh-vendor -- --from <restless-checkout>\`
(add \`--dry-run\` to preview). See docs/DEPENDENCIES.md for the
file:/git alternatives and the post-publish switch to registry deps.
Do not edit these files by hand.
`);
}
console.log(dryRun
  ? `dry-run: ${changed} file(s) would change; nothing written`
  : `done: ${changed} file(s) updated, vendor/restless/README.md stamped @ ${commit}`);
