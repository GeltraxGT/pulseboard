# Vendored Restless

Built JavaScript of `@restless/protocol`, `@restless/client`,
`@restless/server` and `@restless/edge` copied from
https://github.com/GeltraxGT/restless (`server.js`/`edge.js` at `8aade5b`, restless PR #30;
the rest at `abb25bb`),
with `@restless/protocol` imports rewritten to `./protocol.js`. Restless is not published to npm yet, so PulseBoard
vendors it honestly instead of faking a registry dependency. MIT,
see LICENSE in this folder. Refresh: build restless, copy
`packages/{protocol,client,server,edge}/dist/src/index.js` (+ `stores.js`),
rewrite the import specifier.
