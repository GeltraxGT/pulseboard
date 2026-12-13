# Vendored Restless

Built JavaScript of `@geltraxgt/restless-protocol`,
`@geltraxgt/restless-client` and `@geltraxgt/restless-server`
(+ `stores.js`) copied from https://github.com/GeltraxGT/restless
at commit `a9ae4c0`, with the protocol import specifier rewritten
to `./protocol.js`. Restless is not published to npm yet
(GeltraxGT/restless#29), so PulseBoard vendors it honestly instead of
faking a registry dependency. MIT, see LICENSE in this folder.

Refresh: `npm run refresh-vendor -- --from <restless-checkout>`
(add `--dry-run` to preview). See docs/DEPENDENCIES.md for the
file:/git alternatives and the post-publish switch to registry deps.
Do not edit these files by hand.
