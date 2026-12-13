/**
 * Pluggable stores for multi-node Restless deployments.
 *
 * A single process needs none of this: the server's built-in
 * in-memory sessions / idempotency cache / local-only publish remain
 * the default and behave exactly as before.
 *
 * To run more than one node behind a load balancer, give every node
 * the same three stores (see `createRedisStores` in
 * `@geltraxgt/restless-server/redis`, or implement these interfaces yourself):
 *
 * - {@link PubSubStore} — publish fan-out. When a node recomputes
 *   live queries (after an action or `publish()`), it broadcasts a
 *   small "recompute" notice; every other node recomputes its own
 *   local subscriptions and pushes diffs to its own sockets. App
 *   state itself is NOT replicated by Restless — handlers on every
 *   node must read from a shared source of truth (your database).
 * - {@link IdempotencyStore} — action dedupe across nodes, so a
 *   retry that lands on a different node returns the original result
 *   instead of re-running the handler.
 * - {@link SessionStore} — resumable sessions across nodes: seq,
 *   replay ring buffer and subscription descriptors, so a client
 *   that reconnects to another node can resume instead of
 *   re-subscribing for fresh snapshots.
 *
 * All values crossing a store boundary must be JSON-serialisable
 * (they are, for the frames/args/results the protocol already
 * carries; `user` is whatever your `auth` returned, so keep that
 * JSON-shaped if you share sessions).
 *
 * The `Memory*` implementations below are the in-process versions of
 * the same interfaces. Sharing one instance between two server
 * objects in one process is how the tests (and local multi-node
 * experiments) exercise the fan-out without Redis. They provide no
 * cross-process sharing on their own.
 */
import { clone } from "./protocol.js";
function live(entry) {
    return entry !== undefined && (entry.expiresAt === null || entry.expiresAt > Date.now());
}
export class MemorySessionStore {
    sessions = new Map();
    async get(sessionId) {
        const entry = this.sessions.get(sessionId);
        if (!live(entry)) {
            this.sessions.delete(sessionId);
            return null;
        }
        return clone(entry.value);
    }
    async set(session, ttlMs) {
        this.sessions.set(session.id, {
            value: clone(session),
            expiresAt: ttlMs === undefined ? null : Date.now() + ttlMs,
        });
    }
    async delete(sessionId) {
        this.sessions.delete(sessionId);
    }
    get size() {
        return this.sessions.size;
    }
}
export class MemoryIdempotencyStore {
    records = new Map();
    maxEntries;
    /** Bounded like the built-in cache: oldest entries evict first. */
    constructor(maxEntries = 1000) {
        this.maxEntries = maxEntries;
    }
    async get(scope) {
        const entry = this.records.get(scope);
        if (!live(entry)) {
            this.records.delete(scope);
            return null;
        }
        return clone(entry.value);
    }
    async tryClaim(scope, owner, ttlMs) {
        // No await between check and set: atomic within one process.
        const entry = this.records.get(scope);
        if (live(entry))
            return false;
        this.records.set(scope, {
            value: { state: "pending", owner, createdAt: Date.now() },
            expiresAt: Date.now() + ttlMs,
        });
        this.evict();
        return true;
    }
    async complete(scope, result, ttlMs) {
        this.records.set(scope, {
            value: { state: "done", result: clone(result), createdAt: Date.now() },
            expiresAt: Date.now() + ttlMs,
        });
        this.evict();
    }
    async release(scope, owner) {
        const entry = this.records.get(scope);
        if (live(entry) && entry.value.state === "pending" && entry.value.owner === owner) {
            this.records.delete(scope);
        }
    }
    evict() {
        while (this.records.size > this.maxEntries) {
            const oldest = this.records.keys().next().value;
            this.records.delete(oldest);
        }
    }
    get size() {
        return this.records.size;
    }
}
/**
 * In-process pub/sub bus. One shared instance fans out to every
 * subscriber, including the publisher's own server (the server
 * ignores notices carrying its own node id, exactly as it must with
 * Redis, where a node also receives its own publications).
 * Delivery is asynchronous (microtask), never re-entrant.
 */
export class MemoryPubSub {
    channels = new Map();
    async publish(channel, message) {
        const handlers = this.channels.get(channel);
        if (!handlers)
            return;
        for (const handler of [...handlers]) {
            queueMicrotask(() => {
                try {
                    handler(message);
                }
                catch {
                    // A broken subscriber must not break the publisher.
                }
            });
        }
    }
    async subscribe(channel, handler) {
        let handlers = this.channels.get(channel);
        if (!handlers) {
            handlers = new Set();
            this.channels.set(channel, handlers);
        }
        handlers.add(handler);
        return async () => {
            handlers.delete(handler);
        };
    }
    async close() {
        this.channels.clear();
    }
}
/** A fresh set of in-memory stores. Share the returned object
 *  between server instances to simulate (or test) a multi-node
 *  deployment in one process. */
export function createMemoryStores() {
    return {
        session: new MemorySessionStore(),
        idempotency: new MemoryIdempotencyStore(),
        pubsub: new MemoryPubSub(),
    };
}
