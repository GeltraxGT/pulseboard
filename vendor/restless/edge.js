/**
 * @geltraxgt/restless-edge — public live queries as signed, content-addressed chunks.
 *
 * A snapshot (or diff against an earlier snapshot) of a public query is
 * serialised as canonical JSON, addressed by its sha256 (the content-
 * addressing idea is borrowed from Git; this code is from scratch), and
 * signed with HMAC-SHA256. Because the address is derived from the content,
 * chunks are immutable and safe to cache aggressively on a CDN / at the
 * edge: the handler serves strong ETags, `Cache-Control` with
 * stale-while-revalidate, and 304s on If-None-Match.
 *
 * Content negotiation (issue #28): the handler negotiates `br` / `gzip` /
 * `identity` from `Accept-Encoding` (q-values honoured, see
 * {@link negotiateContentEncoding}), compresses chunks at/above a byte
 * threshold when that is actually smaller, and serves a per-encoding
 * strong ETag (`"<hash>"`, `"<hash>-gzip"`, `"<hash>-br"`) with
 * `Vary: Accept-Encoding`, so a shared cache can never hand compressed
 * bytes to an identity client (or vice versa) under one validator.
 *
 * Publishing is synchronous and store-backed (in-memory by default), so
 * `edge.publish(...)` returns its result directly; `await` on it also works.
 *
 * Fix 4 (auto-publish + snapshot boot): snapshot chunks may carry a
 * publisher `seq`. The edge tracks the latest snapshot per query+args
 * and serves it at `<basePath>/latest/<query>?args=<json>` — a mutable
 * pointer with revalidation cache headers (ETag + max-age=0 + SWR),
 * while the content-addressed chunk URL it points at stays immutable
 * and aggressively cacheable. `createEdgeAutoPublisher` adapts an edge
 * to the hook `@geltraxgt/restless-server` calls on every public-query change,
 * and advertises the snapshot URL template for the welcome frame.
 */
import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import { brotliCompressSync, constants as zlibConstants, gzipSync } from 'node:zlib';
const HASH_RE = /^[a-f0-9]{64}$/;
/**
 * Canonical JSON: object keys sorted recursively, no whitespace. Two
 * values that are deep-equal as JSON produce the identical string,
 * regardless of key insertion order — that is what makes the sha256 of
 * this string a stable content address.
 *
 * Only JSON values are accepted. `undefined`, functions, symbols, bigints,
 * non-finite numbers, class instances (including Date) and circular
 * structures throw a TypeError instead of being silently dropped or
 * coerced the way JSON.stringify would, because silent coercion would let
 * distinct inputs collide on one address.
 */
export function canonicalJSON(value) {
    return encode(value, new Set());
}
function encode(value, seen) {
    if (value === null)
        return 'null';
    switch (typeof value) {
        case 'string':
            return JSON.stringify(value);
        case 'boolean':
            return value ? 'true' : 'false';
        case 'number':
            if (!Number.isFinite(value)) {
                throw new TypeError(`canonicalJSON: non-finite number ${value} is not JSON`);
            }
            return JSON.stringify(value);
        case 'object': {
            if (seen.has(value)) {
                throw new TypeError('canonicalJSON: circular structure is not JSON');
            }
            seen.add(value);
            try {
                if (Array.isArray(value)) {
                    return `[${value.map((item) => encode(item, seen)).join(',')}]`;
                }
                const proto = Object.getPrototypeOf(value);
                if (proto !== Object.prototype && proto !== null) {
                    throw new TypeError('canonicalJSON: only plain objects are JSON; convert class instances first');
                }
                const keys = Object.keys(value).sort();
                const parts = keys.map((key) => `${JSON.stringify(key)}:${encode(value[key], seen)}`);
                return `{${parts.join(',')}}`;
            }
            finally {
                seen.delete(value);
            }
        }
        default:
            throw new TypeError(`canonicalJSON: ${typeof value} is not JSON`);
    }
}
/** sha256 hex digest of a string (UTF-8) or Buffer. */
export function sha256Hex(input) {
    return createHash('sha256').update(input).digest('hex');
}
function normaliseBasePath(basePath) {
    const trimmed = basePath.replace(/\/+$/, '');
    if (!trimmed.startsWith('/')) {
        throw new TypeError(`basePath must start with "/", got ${JSON.stringify(basePath)}`);
    }
    return trimmed;
}
/**
 * Pick a content encoding from an `Accept-Encoding` header value.
 *
 * Rules (RFC 9110 §12.5.3): explicit tokens carry q-values (default 1);
 * `*` covers unlisted codings; `identity` is acceptable unless refused
 * via `identity;q=0` or `*;q=0` with no explicit identity entry.
 * Among acceptable compressed codings the highest q wins, ties prefer
 * `br` (smaller for JSON). No header at all means identity (safe for
 * unknown clients; browsers/fetch always send the header). Returns
 * null when nothing we can serve is acceptable — the caller answers
 * 406 rather than sending bytes the client refused.
 */
export function negotiateContentEncoding(header) {
    if (header === undefined)
        return 'identity';
    const value = Array.isArray(header) ? header.join(',') : header;
    const q = new Map();
    for (const part of value.split(',')) {
        const [rawName, ...params] = part.split(';');
        const name = rawName.trim().toLowerCase();
        if (!name)
            continue;
        let quality = 1;
        for (const param of params) {
            const eq = param.indexOf('=');
            if (eq === -1)
                continue;
            if (param.slice(0, eq).trim().toLowerCase() === 'q') {
                const parsed = Number(param.slice(eq + 1).trim());
                quality = Number.isFinite(parsed) ? Math.min(1, Math.max(0, parsed)) : 0;
            }
        }
        q.set(name, quality);
    }
    const qualityOf = (name) => {
        const explicit = q.get(name);
        if (explicit !== undefined)
            return explicit;
        const wildcard = q.get('*');
        if (name === 'identity') {
            // Identity is refused only by identity;q=0, or *;q=0 with no
            // explicit identity entry (handled above).
            return wildcard === 0 ? 0 : 1;
        }
        return wildcard ?? 0;
    };
    const compressed = ['br', 'gzip']
        .map((name) => ({ name, quality: qualityOf(name) }))
        .filter((c) => c.quality > 0)
        .sort((a, b) => b.quality - a.quality); // stable: br stays first on ties
    if (compressed.length > 0)
        return compressed[0].name;
    return qualityOf('identity') > 0 ? 'identity' : null;
}
function compressChunk(encoding, payload) {
    return encoding === 'br'
        ? brotliCompressSync(payload, {
            params: { [zlibConstants.BROTLI_PARAM_QUALITY]: 5 },
        })
        : gzipSync(payload, { level: 6 });
}
function etagMatches(ifNoneMatch, etag) {
    // If-None-Match is a comma-separated list of entity tags, or "*".
    // Comparison for GET/HEAD is weak, so a W/ prefix still matches.
    return ifNoneMatch.split(',').some((candidate) => {
        const tag = candidate.trim().replace(/^W\//, '');
        return tag === '*' || tag === etag;
    });
}
export function createEdge(options) {
    if (!options || typeof options !== 'object') {
        throw new TypeError('createEdge: options object with a secret is required');
    }
    const { secret } = options;
    if ((typeof secret !== 'string' && !Buffer.isBuffer(secret)) ||
        secret.length === 0) {
        throw new TypeError('createEdge: secret must be a non-empty string or Buffer');
    }
    const store = options.store ?? new Map();
    const defaultMaxAge = options.maxAge ?? 31536000;
    const defaultSwr = options.staleWhileRevalidate ?? 86400;
    const defaultBasePath = normaliseBasePath(options.basePath ?? '/edge');
    const defaultLatestMaxAge = options.latestMaxAge ?? 0;
    const defaultLatestSwr = options.latestStaleWhileRevalidate ?? 30;
    const defaultCompressionThreshold = options.compressionThresholdBytes ?? 1024;
    // Latest snapshot pointer per query+args (canonical-JSON key).
    const latestByKey = new Map();
    function latestKey(query, args) {
        return canonicalJSON({ query, args: args ?? {} });
    }
    function checkSeq(seq) {
        if (seq !== undefined && (!Number.isInteger(seq) || seq < 0)) {
            throw new TypeError(`publish: seq must be a non-negative integer, got ${seq}`);
        }
    }
    function sign(canonical) {
        return createHmac('sha256', secret).update(canonical).digest('hex');
    }
    function publishChunk(chunk) {
        if (typeof chunk.query !== 'string' || chunk.query.length === 0) {
            throw new TypeError('publish: query must be a non-empty string');
        }
        // No timestamp is mixed into the chunk: identical query+args+data must
        // republish to the identical hash, or content addressing (and every
        // cache holding the old URL) is pointless. Callers who need distinct
        // generations pass `version`.
        const canonical = canonicalJSON(chunk);
        const hash = sha256Hex(canonical);
        const signed = { hash, chunk, signature: sign(canonical) };
        store.set(hash, signed);
        const result = {
            hash,
            url: `${defaultBasePath}/${hash}`,
            etag: `"${hash}"`,
            signature: signed.signature,
            chunk,
            signed,
        };
        if (chunk.kind === 'snapshot') {
            const key = latestKey(chunk.query, chunk.args);
            const current = latestByKey.get(key);
            const currentSeq = current?.chunk.kind === 'snapshot' ? current.chunk.seq : undefined;
            // Never move the pointer backwards to an older publisher seq.
            if (currentSeq === undefined || chunk.seq === undefined || chunk.seq >= currentSeq) {
                latestByKey.set(key, result);
            }
        }
        return result;
    }
    function verifyChunk(chunk, signature) {
        if (typeof signature !== 'string' || !HASH_RE.test(signature))
            return false;
        if (!chunk || typeof chunk !== 'object')
            return false;
        const c = chunk;
        if (c.kind !== 'snapshot' && c.kind !== 'diff')
            return false;
        if (typeof c.query !== 'string')
            return false;
        let expected;
        try {
            expected = sign(canonicalJSON(chunk));
        }
        catch {
            return false; // not JSON any more => tampered or malformed
        }
        return timingSafeEqual(Buffer.from(expected, 'hex'), Buffer.from(signature, 'hex'));
    }
    const edge = {
        publish(query, args, data, opts) {
            checkSeq(opts?.seq);
            const chunk = { kind: 'snapshot', query, args: args ?? {}, data };
            if (opts?.version !== undefined)
                chunk.version = opts.version;
            if (opts?.seq !== undefined)
                chunk.seq = opts.seq;
            return publishChunk(chunk);
        },
        publishDiff(inputOrQuery, args, base, patch, opts) {
            const input = typeof inputOrQuery === 'string'
                ? {
                    query: inputOrQuery,
                    args,
                    base: base,
                    patch: patch,
                    version: opts?.version,
                    seq: opts?.seq,
                }
                : inputOrQuery;
            if (typeof input.base !== 'string' || !HASH_RE.test(input.base)) {
                throw new TypeError('publishDiff: base must be the sha256 hash of a snapshot chunk');
            }
            if (!Array.isArray(input.patch)) {
                throw new TypeError('publishDiff: patch must be an array of PatchOp');
            }
            checkSeq(input.seq);
            const chunk = {
                kind: 'diff',
                query: input.query,
                args: input.args,
                base: input.base,
                patch: input.patch,
            };
            if (input.version !== undefined)
                chunk.version = input.version;
            if (input.seq !== undefined)
                chunk.seq = input.seq;
            return publishChunk(chunk);
        },
        verify(signedOrChunk, signature) {
            if (signature !== undefined) {
                return verifyChunk(signedOrChunk, signature);
            }
            const signed = signedOrChunk;
            if (!signed || typeof signed !== 'object')
                return false;
            if (typeof signed.hash !== 'string' || !HASH_RE.test(signed.hash))
                return false;
            let actualHash;
            try {
                actualHash = sha256Hex(canonicalJSON(signed.chunk));
            }
            catch {
                return false;
            }
            if (!timingSafeEqual(Buffer.from(actualHash, 'hex'), Buffer.from(signed.hash, 'hex'))) {
                return false;
            }
            return verifyChunk(signed.chunk, signed.signature);
        },
        get(hash) {
            return HASH_RE.test(hash) ? store.get(hash) : undefined;
        },
        has(hash) {
            if (!HASH_RE.test(hash))
                return false;
            return store.has ? store.has(hash) : store.get(hash) !== undefined;
        },
        latest(query, args) {
            try {
                return latestByKey.get(latestKey(query, args));
            }
            catch {
                return undefined;
            }
        },
        snapshotUrl(query, args) {
            const encodedArgs = encodeURIComponent(canonicalJSON(args ?? {}));
            return `${defaultBasePath}/latest/${encodeURIComponent(query)}?args=${encodedArgs}`;
        },
        snapshotUrlTemplate() {
            return `${defaultBasePath}/latest/{query}?args={args}`;
        },
        handler(opts) {
            const maxAge = opts?.maxAge ?? defaultMaxAge;
            const swr = opts?.staleWhileRevalidate ?? defaultSwr;
            const basePath = normaliseBasePath(opts?.basePath ?? defaultBasePath);
            const cacheControl = `public, max-age=${maxAge}, stale-while-revalidate=${swr}`;
            const latestMaxAge = opts?.latestMaxAge ?? defaultLatestMaxAge;
            const latestSwr = opts?.latestStaleWhileRevalidate ?? defaultLatestSwr;
            // The latest pointer is mutable: revalidate every time (ETag ->
            // 304 when unchanged), but allow serving stale briefly while a
            // CDN refreshes in the background.
            const latestCacheControl = `public, max-age=${latestMaxAge}, stale-while-revalidate=${latestSwr}`;
            // Allow mounting under a prefix (app.use('/cdn', handler)): the path
            // may carry any prefix before the basePath segment.
            const escapedBase = basePath.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
            const route = new RegExp(`(?:^|.*)${escapedBase}/([a-f0-9]{64})$`);
            const latestRoute = new RegExp(`(?:^|.*)${escapedBase}/latest/([^/]+)$`);
            const compressionThreshold = opts?.compressionThresholdBytes ?? defaultCompressionThreshold;
            // Compressed variants of immutable chunks, keyed `<hash>:<enc>`.
            // Safe to cache forever in principle (content-addressed); bounded
            // anyway so a long-lived handler cannot grow without limit.
            const variantCache = new Map();
            const VARIANT_CACHE_MAX = 256;
            return (req, res) => {
                const sendJson = (status, body, headers = {}) => {
                    const payload = JSON.stringify(body);
                    res.writeHead(status, {
                        'Content-Type': 'application/json',
                        'Content-Length': Buffer.byteLength(payload),
                        ...headers,
                    });
                    res.end(req.method === 'HEAD' ? undefined : payload);
                };
                // Serve one signed chunk (immutable route or latest pointer)
                // with content negotiation. The ETag is per-encoding: the
                // compressed bytes are a different representation, so they must
                // not share the identity strong validator. If-None-Match is
                // compared against the *selected* encoding's tag — a client
                // whose Accept-Encoding changed gets a fresh 200, never a 304
                // for bytes it did not ask for.
                const serveChunk = (signed, chunkCacheControl, extraHeaders = {}) => {
                    const identity = JSON.stringify(signed);
                    const identityBytes = Buffer.byteLength(identity);
                    let encoding = negotiateContentEncoding(req.headers['accept-encoding']);
                    if (encoding === null) {
                        sendJson(406, {
                            error: 'not_acceptable',
                            message: 'no acceptable content-encoding (offered: br, gzip, identity)',
                        }, { 'Cache-Control': 'no-store', Vary: 'Accept-Encoding' });
                        return;
                    }
                    let body = identity;
                    if (encoding !== 'identity' &&
                        Number.isFinite(compressionThreshold) &&
                        compressionThreshold >= 0 &&
                        identityBytes >= compressionThreshold) {
                        const cacheKey = `${signed.hash}:${encoding}`;
                        let compressed = variantCache.get(cacheKey);
                        if (compressed) {
                            variantCache.delete(cacheKey); // LRU touch
                            variantCache.set(cacheKey, compressed);
                        }
                        else {
                            compressed = compressChunk(encoding, identity);
                            variantCache.set(cacheKey, compressed);
                            while (variantCache.size > VARIANT_CACHE_MAX) {
                                const oldest = variantCache.keys().next().value;
                                if (oldest === undefined)
                                    break;
                                variantCache.delete(oldest);
                            }
                        }
                        if (compressed.length < identityBytes) {
                            body = compressed;
                        }
                        else {
                            encoding = 'identity'; // compression did not pay; say so
                        }
                    }
                    else {
                        encoding = 'identity';
                    }
                    const etag = encoding === 'identity' ? `"${signed.hash}"` : `"${signed.hash}-${encoding}"`;
                    const headers = {
                        'Content-Type': 'application/json',
                        ETag: etag,
                        'Cache-Control': chunkCacheControl,
                        Vary: 'Accept-Encoding',
                        ...extraHeaders,
                    };
                    if (encoding !== 'identity')
                        headers['Content-Encoding'] = encoding;
                    const ifNoneMatch = req.headers['if-none-match'];
                    if (typeof ifNoneMatch === 'string' && etagMatches(ifNoneMatch, etag)) {
                        res.writeHead(304, headers);
                        res.end();
                        return;
                    }
                    res.writeHead(200, {
                        ...headers,
                        'Content-Length': Buffer.isBuffer(body) ? body.length : identityBytes,
                    });
                    res.end(req.method === 'HEAD' ? undefined : body);
                };
                let pathname;
                let searchParams;
                try {
                    const parsed = new URL(req.url ?? '/', 'http://edge.invalid');
                    pathname = parsed.pathname;
                    searchParams = parsed.searchParams;
                }
                catch {
                    sendJson(400, { error: 'bad_request', message: 'unparseable URL' });
                    return;
                }
                const latestMatch = latestRoute.exec(pathname);
                if (latestMatch) {
                    if (req.method !== 'GET' && req.method !== 'HEAD') {
                        sendJson(405, { error: 'method_not_allowed', message: 'edge chunks are read-only' }, { Allow: 'GET, HEAD', 'Cache-Control': 'no-store' });
                        return;
                    }
                    let query;
                    let args = {};
                    try {
                        query = decodeURIComponent(latestMatch[1]);
                        const rawArgs = searchParams.get('args');
                        if (rawArgs !== null)
                            args = JSON.parse(rawArgs);
                    }
                    catch {
                        sendJson(400, { error: 'bad_request', message: 'latest needs a query and JSON args' }, { 'Cache-Control': 'no-store' });
                        return;
                    }
                    const result = edge.latest(query, args);
                    if (!result) {
                        sendJson(404, { error: 'not_found', message: `no edge snapshot for ${query}` }, { 'Cache-Control': 'no-store' });
                        return;
                    }
                    // Where the immutable copy lives, for clients/CDNs that
                    // want to pin this exact generation.
                    serveChunk(result.signed, latestCacheControl, {
                        'Content-Location': result.url,
                    });
                    return;
                }
                const match = route.exec(pathname);
                if (!match) {
                    sendJson(404, { error: 'not_found', message: `no edge chunk at ${pathname}` }, { 'Cache-Control': 'no-store' });
                    return;
                }
                if (req.method !== 'GET' && req.method !== 'HEAD') {
                    sendJson(405, { error: 'method_not_allowed', message: 'edge chunks are read-only' }, { Allow: 'GET, HEAD', 'Cache-Control': 'no-store' });
                    return;
                }
                const hash = match[1];
                const signed = store.get(hash);
                if (!signed) {
                    // Do not let caches pin a miss: the chunk may be published later
                    // under exactly this hash.
                    sendJson(404, { error: 'not_found', message: `unknown chunk ${hash}` }, { 'Cache-Control': 'no-store' });
                    return;
                }
                serveChunk(signed, cacheControl);
            };
        },
    };
    return edge;
}
/**
 * Adapt an {@link Edge} to the server's auto-publish hook:
 *
 *   const edge = createEdge({ secret });
 *   const server = createRestlessServer({
 *     edge: createEdgeAutoPublisher(edge, { baseUrl: 'https://cdn.example.com' }),
 *   });
 *   server.live('board', fn, { public: true, publicArgs: [{}] });
 *   // mount edge.handler() on your http server / CDN origin
 *
 * Every change to a public query then republishes a signed,
 * content-addressed snapshot chunk, the latest pointer moves, and
 * the welcome frame advertises `snapshotUrlTemplate` so clients can
 * boot from the edge and diff-catch-up by seq.
 */
export function createEdgeAutoPublisher(edge, options = {}) {
    const base = (options.baseUrl ?? '').replace(/\/+$/, '');
    return {
        edge,
        publish(query, args, data, opts) {
            return edge.publish(query, args ?? {}, data, { seq: opts.seq });
        },
        snapshotUrl(query, args) {
            return `${base}${edge.snapshotUrl(query, args)}`;
        },
        snapshotUrlTemplate: `${base}${edge.snapshotUrlTemplate()}`,
        latest(query, args) {
            return edge.latest(query, args);
        },
    };
}
