import { McpServerBuilder } from "@cyanmycelium/mcp-core";
import { DirectTransport } from "@cyanmycelium/mcp-broker-provider";
import { BrokerAccessGuard } from "@cyanmycelium/mcp-uns";
import { BrokerVaultCredentialsResolver, PersistenceBehavior, SqlDocumentStore, SqlitePersistenceRegistry, SqlitePersistenceStore, buildPersistenceDeclaration, sqlConnector } from "../../dist/index.js";

let server, store, registry, disk, credentials, closing, connect;
const context = { subject: "trusted-sql-telemetry-fixture" };
const send = message => { if (process.connected) process.send(message); };
async function stop() {
    await server?.stop?.(); await credentials?.closeAsync(); await store?.closeAsync(); await registry?.closeAsync(); await disk?.closeAsync();
}
function close() { return closing ??= stop(); }
process.on("message", message => {
    void (async () => {
        if (message.type === "start") {
            const config = message.config;
            disk = new SqlitePersistenceStore({ directory: config.directory, allowFileSyncOnly: process.platform === "win32" });
            registry = new SqlitePersistenceRegistry(disk.directory);
            let remote;
            try { remote = await registry.getServerAsync(config.driver, context); }
            catch (error) { if (error?.code !== "not_found") throw error; remote = await registry.registerServerAsync({ id: config.driver, driver: config.driver, host: config.sql.host, port: config.sql.port, credentialsRef: { slot: "vault", path: `persistence/${config.driver}` }, expectedRevision: 0, idempotencyKey: "fixture-server" }, context); }
            let database;
            try { database = await registry.getDatabaseAsync(config.databaseId, context); }
            catch (error) { if (error?.code !== "not_found") throw error; database = await registry.registerDatabaseAsync({ id: config.databaseId, serverId: config.driver, name: config.sql.database, expectedRevision: 0, idempotencyKey: "fixture-database" }, context); }
            credentials = new BrokerVaultCredentialsResolver({ brokerUrl: config.origin, token: () => config.vaultToken, prefixes: ["persistence"] });
            connect = sqlConnector(remote, database, credentials, [{ driver: config.driver, host: config.sql.host, port: config.sql.port, allowPlaintext: true }]);
            store = new SqlDocumentStore(config.driver, connect, Infinity, config.databaseId, config.collections);
            const transport = new DirectTransport(config.providerUrl, { secret: config.providerSecret });
            const behavior = new PersistenceBehavior(store, new BrokerAccessGuard(transport.broker), { namespace: config.root });
            await behavior.initializeAsync();
            server = new McpServerBuilder().withName(config.slot).withTransport(transport).register(behavior).build();
            await server.start();
            if (!(await transport.broker.declare(buildPersistenceDeclaration({ version: "sql-telemetry-1", namespace: config.root }))).accepted) throw new Error("Declaration refused");
            send({ type: "ready", pid: process.pid });
        }
        if (message.type === "inspect") {
            const session = await connect();
            try {
                const rows = await session.query("SELECT payload FROM mcp_persistence_collection_entries WHERE ns=? AND collection=? LIMIT 33", [message.namespace, message.collection]);
                if (rows.length > 32) throw new Error("Inspection bound exceeded");
                const text = JSON.stringify(rows);
                send({ type: "result", requestId: message.requestId, value: { records: rows.length, privateSentinelsAbsent: message.sentinels.every(value => !text.includes(value)) } });
            } finally { await session.close(); }
        }
        if (message.type === "stop") { await close(); process.disconnect(); }
    })().catch(async error => {
        send({ type: "failed", requestId: message.requestId, code: typeof error?.code === "string" ? error.code : "fixture-failed" });
        await close().catch(() => {}); process.exitCode = 1; process.disconnect();
    });
});
process.once("disconnect", () => { void close().finally(() => process.exit()); });


