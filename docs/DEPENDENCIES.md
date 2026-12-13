# Dependencies: how PulseBoard gets Restless

Restless (`@geltraxgt/restless-{protocol,client,server,edge}`) is **not on
npm yet** — publishing is prepared in GeltraxGT/restless (release
workflow + RELEASING.md) but blocked on the owner creating the npm
`geltraxgt` org and an `NPM_TOKEN` secret (GeltraxGT/restless#29).
Until then PulseBoard vendors the built JS. This doc records the
options honestly, including the ones that don't work yet.

## Current: vendored build (`vendor/restless/`)

`vendor/restless/{protocol,client,server,stores,edge}.js` are the built
files from GeltraxGT/restless, protocol import rewritten to
`./protocol.js`, MIT LICENSE alongside, source commit stamped in
`vendor/restless/README.md`. `ws` stays a normal registry dependency.

Refresh after any Restless change:

```sh
git clone https://github.com/GeltraxGT/restless ../restless  # once
npm run refresh-vendor -- --from ../restless --dry-run       # preview
npm run refresh-vendor -- --from ../restless                 # build + copy + stamp
npm test
```

`scripts/refresh-vendor.mjs` installs/builds the checkout if needed,
copies the five files, rewrites the one import specifier, refuses to
vendor if a scoped specifier survives, and re-stamps the README.
`--dry-run` writes nothing and reports per-file change + hashes;
`--no-build` copies the existing `dist/` as-is. Without `--from` it
looks at `$RESTLESS_DIR`, then `../restless`, then `../pb-npm-restless`.

Trade-off: no types, no semver, refresh is a commit in this repo.
Benefit: zero install-time magic, works offline, exact bytes reviewed
in the diff.

## Alternative: `file:` dependencies (works, with overrides)

Point at a sibling Restless checkout's package directories:

```jsonc
{
  "dependencies": {
    "@geltraxgt/restless-server": "file:../restless/packages/server",
    "@geltraxgt/restless-client": "file:../restless/packages/client"
  },
  "overrides": {
    // server/client depend on @geltraxgt/restless-protocol@^0.1.0,
    // which is not on the registry yet — redirect it locally too:
    "@geltraxgt/restless-protocol": "file:../restless/packages/protocol"
  }
}
```

Caveats, verified against npm's behaviour: `file:` deps are symlinked
(not copied) when the target is a directory, so Restless must be built
first (`npm run build` in the checkout) and stays a live sibling —
this repo no longer builds standalone from a fresh clone. Imports
would change from `../vendor/restless/server.js` to
`@geltraxgt/restless-server`, and the browser bundle in `public/`
would need a bundler or import map instead of a plain file path.
Not adopted: vendoring keeps PulseBoard self-contained.

## Alternative: git dependency (does not work cleanly today)

`"@geltraxgt/restless-server": "github:GeltraxGT/restless"` installs
the whole monorepo, whose root `package.json` is the private
`restless-monorepo` — there is no per-package entry point, and npm has
no subdirectory syntax for git deps. It would only work if Restless
added a root `prepare` build plus root-level exports re-exporting the
packages, which would muddy the monorepo. Not adopted.

## After the first npm publish (the switch)

Once `v0.1.0` is published (owner steps in restless `RELEASING.md`):

```sh
npm install @geltraxgt/restless-server @geltraxgt/restless-client
```

Then: change imports in `src/server.mjs`, `bench/bench.mjs`,
`test/integration.test.mjs` from `../vendor/restless/*.js` to the
package names; serve/bundle the client for `public/app.js` (import
map to `node_modules/@geltraxgt/restless-client/dist/src/index.js`
plus its protocol sibling, or a small bundler step); delete
`vendor/restless/` and `scripts/refresh-vendor.mjs`; drop this doc's
vendoring section. Types come free from the packages.
