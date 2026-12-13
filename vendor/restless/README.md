# Vendored Restless

Built JavaScript of `@restless/protocol`, `@restless/client` and
`@restless/server` copied from https://github.com/GeltraxGT/restless
at commit `abb25bb`, with `@restless/protocol` imports rewritten to
`./protocol.js`. Restless is not published to npm yet, so PulseBoard
vendors it honestly instead of faking a registry dependency. MIT,
see LICENSE in this folder. Refresh: build restless, copy
`packages/{protocol,client,server}/dist/src/index.js` (+ `stores.js`),
rewrite the import specifier.
