import { pathToFileURL } from "node:url";
let server, store, closing, started = false;
const send = message => { if (process.connected) process.send(message); };
function close() { return closing ??= (async () => { await server?.stop?.(); await store?.closeAsync(); })(); }
process.on("message", message => {
    if (message.type !== "start" || started) return;
    started = true;
    void (async () => {
        // Bundle exports the real Cache implementation and one coherent set of its peers.
        const { MemoryCacheStore, CacheBehavior, buildCacheDeclaration, McpServerBuilder, DirectTransport, BrokerAccessGuard } = await import(pathToFileURL(message.bundle).href);
        store = new MemoryCacheStore({ maxEntries: 128, defaultTtlMs: 30000, limits: { maxIdsPerCall: 128, maxValueBytes: 262144, maxTtlMs: 30000, maxScanItems: 128 } });
        const transport = new DirectTransport(message.providerUrl, { secret: message.secret });
        server = new McpServerBuilder().withName(message.slot).withTransport(transport).register(new CacheBehavior(store, new BrokerAccessGuard(transport.broker))).build();
        await server.start();
        if (!(await transport.broker.declare(buildCacheDeclaration({ version: "1", namespace: "uns://opentelemetry/records" }))).accepted) throw new Error("Declaration refused");
        send({ type: "ready", pid: process.pid, freshMemoryStore: true });
    })().catch(async () => { send({ type: "failed", code: "cache-fixture-failed" }); await close().catch(() => {}); process.exitCode = 1; process.disconnect(); });
});
process.once("disconnect", () => { void close().finally(() => process.exit()); });
