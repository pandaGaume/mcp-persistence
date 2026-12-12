import { McpServerBuilder } from "@cyanmycelium/mcp-core";
import { DirectTransport } from "@cyanmycelium/mcp-broker-provider";
import { BrokerAccessGuard } from "@cyanmycelium/mcp-uns";
import { BrokerVaultCredentialsResolver, PersistenceBehavior, SqlDocumentStore, SqlitePersistenceRegistry, SqlitePersistenceStore, buildPersistenceDeclaration, sqlConnector } from "../../dist/index.js";

// The parent supplies only its isolated broker credentials and explicit CI SQL targets.
// This worker never discovers or opens a machine-local database automatically.
let server, disk, registry, credentials, store, behavior, closing;
let dataCalls = 0, connectCalls = 0;
const context = { subject: "trusted-worker-fixture" };
const metadataMethods = new Set(["getCapabilitiesAsync", "getCapabilitiesSnapshot", "getSupportAsync", "isSupport", "closeAsync"]);
const send = value => { if (process.connected) process.send(value); };
function observed(target) {
    return new Proxy(target, {
        get(object, property) {
            const value = Reflect.get(object, property, object);
            if (typeof value !== "function") return value;
            return (...args) => { if (!metadataMethods.has(String(property))) dataCalls++; return value.apply(object, args); };
        },
    });
}
async function start(config) {
    disk = new SqlitePersistenceStore({ directory: config.directory, allowFileSyncOnly: process.platform === "win32", retentionMs: 86400000, collections: config.driver === "sqlite" ? { limits: { maxEntriesPerAppend: 3, maxPageSize: 2 } } : false });
    registry = new SqlitePersistenceRegistry(disk.directory);
    if (config.driver === "sqlite") store = disk;
    else {
        credentials = new BrokerVaultCredentialsResolver({ brokerUrl: config.origin, token: () => config.vaultToken, prefixes: ["persistence"] });
        let connect = async () => { throw new Error("SQL fixture absent; no SQL connection is allowed"); };
        if (config.sql) {
            const serverId = `${config.driver}-server`;
            const remote = await registry.registerServerAsync({ id: serverId, driver: config.driver, host: config.sql.host, port: config.sql.port, credentialsRef: { slot: "vault", path: `persistence/${config.driver}` }, expectedRevision: 0, idempotencyKey: `server-${config.slot}` }, context);
            const database = await registry.registerDatabaseAsync({ id: config.databaseId, serverId, name: config.sql.database, expectedRevision: 0, idempotencyKey: `database-${config.slot}` }, context);
            connect = sqlConnector(remote, database, credentials, [{ driver: config.driver, host: config.sql.host, port: config.sql.port, allowPlaintext: true }]);
        }
        store = new SqlDocumentStore(config.driver, async () => { connectCalls++; return connect(); }, 86400000, config.databaseId);
    }
    const transport = new DirectTransport(config.providerUrl, { secret: config.providerSecret });
    behavior = new PersistenceBehavior(observed(store), new BrokerAccessGuard(transport.broker), { namespace: config.root });
    await behavior.initializeAsync();
    server = new McpServerBuilder().withName(config.slot).withTransport(transport).register(behavior).build();
    await server.start();
    const declaration = await transport.broker.declare(buildPersistenceDeclaration({ version: "multi-instance-1", namespace: config.root }));
    if (!declaration.accepted) throw new Error("Fixture declaration refused");
    send({ type: "ready", pid: process.pid, driver: config.driver });
}
function close() { return closing ??= stopResources(); }
async function stopResources() {
    await server?.stop?.();
    await credentials?.closeAsync();
    await registry?.closeAsync();
    if (store && store !== disk) await store.closeAsync();
    await disk?.closeAsync();
}
process.on("message", async message => {
    try {
        if (message.type === "start") return await start(message.config);
        if (message.type === "stats") return send({ type: "result", requestId: message.requestId, value: { dataCalls, connectCalls } });
        if (message.type === "localHasRecord") {
            let exists = false;
            try { await disk.getAsync(message.key, context); exists = true; }
            catch (error) { if (error?.code !== "not_found") throw error; }
            return send({ type: "result", requestId: message.requestId, value: exists });
        }
        if (message.type === "directUnsupported") {
            const codes = [];
            const calls = [
                () => store.beginArtifactAsync({ namespace: "unsupported", mimeType: "application/octet-stream", size: 0, hash: { algorithm: "sha256", value: "0".repeat(64) }, provenance: null, idempotencyKey: "unsupported-artifact" }, context),
                () => store.queryEntriesAsync({ namespace: "unsupported", collection: "unavailable" }, context),
            ];
            for (const call of calls) { try { await call(); codes.push("unexpected-success"); } catch (error) { codes.push(error?.code ?? "unexpected-error"); } }
            return send({ type: "result", requestId: message.requestId, value: codes });
        }
        if (message.type === "refresh") { await behavior.refreshCapabilitiesAsync(); return send({ type: "result", requestId: message.requestId, value: true }); }
        if (message.type === "stop") { await close(); send({ type: "stopped" }); process.disconnect(); }
    } catch (error) {
        // Never forward SQL configuration, driver diagnostics, credentials or stack traces.
        send({ type: "failure", requestId: message.requestId, code: typeof error?.code === "string" ? error.code : "fixture_failed" });
        if (message.type === "start") { await close().catch(() => {}); process.exitCode = 1; process.disconnect(); }
    }
});
process.on("disconnect", () => { void close().finally(() => process.exit()); });
