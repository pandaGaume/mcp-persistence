import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve, sep } from "node:path";
import { startTestBroker, type ITestBroker } from "@cyanmycelium/mcp-broker/testing";
import { DirectTransport } from "@cyanmycelium/mcp-broker-provider";
import { McpClient, McpServerBuilder, ToolSupport, type IMcpServer } from "@cyanmycelium/mcp-core";
import { StreamableHttpTransport } from "@cyanmycelium/mcp-core/node";
import { BrokerAccessGuard } from "@cyanmycelium/mcp-uns";
import { MemoryVaultStore, VaultBehavior, VaultKeyPair, VaultSlotStore, buildVaultDeclaration } from "@cyanmycelium/mcp-vault";
import { PERSISTENCE_OPERATIONS, PersistenceSlotStore, type IPutDocument } from "../src/index.js";
import { validateSlotClient } from "./protocol.validator.js";

type Driver = "sqlite" | "postgresql" | "mysql";
type SqlFixture = { host: string; port: number; database: string; username: string; password: string };
type Statistics = { dataCalls: number; connectCalls: number };
type Schema = { properties: Record<string, Schema>; $defs: Record<string, Schema>; oneOf: Schema[]; const?: string; maximum?: number; maxItems?: number };
const drivers: Driver[] = ["sqlite", "postgresql", "mysql"];
const sqlEnvironment = { postgresql: "PERSISTENCE_TEST_POSTGRES", mysql: "PERSISTENCE_TEST_MYSQL" } as const;
const nativeTarget = (driver: Driver) => driver === "sqlite" ? "default" : `${driver}-main`;
const rootOf = (driver: Driver) => `/multi-instance/${driver}`;
const slotOf = (driver: Driver) => `support-${driver}`;
const context = { subject: "untrusted-client-subject-is-not-an-identity" };
let sequence = 0;

// A fresh authenticated broker and three genuine child processes. SQL I/O is only
// enabled by the existing isolated CI fixtures, never discovered on the host.
describe("operation support across three isolated provider processes", () => {
    let broker: ITestBroker, vaultServer: IMcpServer, directory: string;
    const workers = new Map<Driver, ChildProcess>();
    const clients: McpClient[] = [];
    const operators = new Map<Driver, PersistenceSlotStore>();
    const readers = new Map<Driver, PersistenceSlotStore>();
    const strangers = new Map<Driver, PersistenceSlotStore>();
    const raw = new Map<Driver, McpClient>();
    const pids = new Map<Driver, number>();
    const fixtures = new Map<Driver, SqlFixture>();
    const namespace = `case-${randomUUID()}`;
    const slot = async (name: string, driver: Driver) => {
        const client = new McpClient({ name, version: "1" }, new StreamableHttpTransport(broker.mcpUrl(slotOf(driver)), { headers: broker.bearer(name) }), 15000);
        clients.push(client); await client.connect();
        return { client, store: new PersistenceSlotStore(slotOf(driver), validateSlotClient(client)) };
    };
    function request<T>(driver: Driver, type: string, data: object = {}): Promise<T> {
        const worker = workers.get(driver)!;
        return new Promise((resolveRequest, reject) => {
            const requestId = ++sequence;
            const timer = setTimeout(() => finish(new Error("Worker request deadline")), 10000);
            const finish = (error?: Error, value?: T) => {
                clearTimeout(timer); worker.off("message", onMessage); worker.off("exit", onExit);
                if (error) reject(error); else resolveRequest(value!);
            };
            const onExit = () => finish(new Error("Worker exited before reply"));
            const onMessage = (message: unknown) => {
                const result = message as { type: string; requestId?: number; value?: T; code?: string };
                if (result.requestId !== requestId) return;
                if (result.type === "failure") finish(new Error(`Worker operation failed (${result.code})`));
                else if (result.type === "result") finish(undefined, result.value);
            };
            worker.on("message", onMessage); worker.once("exit", onExit);
            worker.send({ type, requestId, ...data });
        });
    }
    async function startProvider(driver: Driver): Promise<void> {
        const worker = fork(new URL("./fixtures/operation-provider.mjs", import.meta.url), [], { stdio: ["ignore", "pipe", "pipe", "ipc"] });
        workers.set(driver, worker);
        // Drain output without retaining credentials or native driver diagnostics.
        worker.stdout?.on("data", () => {}); worker.stderr?.on("data", () => {});
        const fixture = fixtures.get(driver);
        await new Promise<void>((ready, reject) => {
            const timer = setTimeout(() => finish(new Error("Provider startup deadline")), 20000);
            const finish = (error?: Error) => {
                clearTimeout(timer); worker.off("message", onMessage); worker.off("exit", onExit); worker.off("error", onError);
                if (error) reject(error); else ready();
            };
            const onExit = () => finish(new Error("Provider exited before readiness"));
            const onError = () => finish(new Error("Provider process failed"));
            const onMessage = (message: unknown) => {
                const result = message as { type: string; pid?: number; code?: string };
                if (result.type === "failure") finish(new Error(`Provider startup failed (${result.code})`));
                if (result.type === "ready") { pids.set(driver, result.pid!); finish(); }
            };
            worker.on("message", onMessage); worker.once("exit", onExit); worker.once("error", onError);
            worker.send({ type: "start", config: { driver, slot: slotOf(driver), root: rootOf(driver), databaseId: nativeTarget(driver), directory: join(directory, driver), origin: new URL(broker.mcpUrl("vault")).origin, providerUrl: broker.providerUrl(slotOf(driver)), providerSecret: broker.providerSecret("persistence"), vaultToken: `${driver}-vault`, ...(fixture ? { sql: { host: fixture.host, port: fixture.port, database: fixture.database } } : {}) } });
        });
    }
    beforeAll(async () => {
        directory = mkdtempSync(join(tmpdir(), "mcp-operation-providers-"));
        broker = await startTestBroker({
            callers: { operator: { groups: ["operators"] }, reader: { groups: ["readers"] }, stranger: { groups: ["strangers"] }, ...Object.fromEntries(drivers.map(driver => [`${driver}-vault`, { groups: ["persistence-services"] }])) },
            // Broker1.11 permits one owner per domain, so these independent slots share
            // one provider principal with an explicit union of the three resource roots.
            providers: { vault: { allowedResources: ["/multi-vault/**"] }, persistence: { allowedResources: drivers.map(driver => `${rootOf(driver)}/**`) } },
            policy: {
                slotResources: { vault: "/multi-vault", ...Object.fromEntries(drivers.map(driver => [slotOf(driver), rootOf(driver)])) },
                roles: { transport: { capabilities: ["mcp.tools.list", "mcp.tools.call", "mcp.resources.read"] }, operator: { capabilities: ["persistence.read", "persistence.write", "persistence.delete", "persistence.admin", "persistence.configure"] }, reader: { capabilities: ["persistence.read"] }, vaultOwner: { capabilities: ["vault.read", "vault.write", "vault.share"] }, vaultReader: { capabilities: ["vault.read"] } },
                assignments: [
                    ...drivers.flatMap(driver => [
                        ...["operators", "readers", "strangers"].map(group => ({ subject: `group:${group}`, role: "transport", resource: rootOf(driver) })),
                        { subject: "group:operators", role: "operator", resource: `${rootOf(driver)}/**` },
                        { subject: "group:readers", role: "reader", resource: `${rootOf(driver)}/**` },
                    ]),
                    { subject: "group:operators", role: "transport", resource: "/multi-vault" }, { subject: "group:operators", role: "vaultOwner", resource: "/multi-vault/**" },
                    { subject: "group:persistence-services", role: "transport", resource: "/multi-vault" }, { subject: "group:persistence-services", role: "vaultReader", resource: "/multi-vault/audiences/persistence" },
                ],
            },
        });
        const transport = new DirectTransport(broker.providerUrl("vault"), { secret: broker.providerSecret("vault") });
        vaultServer = new McpServerBuilder().withName("vault").withTransport(transport).register(new VaultBehavior(new MemoryVaultStore(), new BrokerAccessGuard(transport.broker), { keyPair: VaultKeyPair.generate(), namespace: "/multi-vault" })).build();
        await vaultServer.start(); expect((await transport.broker.declare(buildVaultDeclaration({ version: "1", namespace: "/multi-vault" }))).accepted).toBe(true);
        const vaultClient = new McpClient({ name: "operator", version: "1" }, new StreamableHttpTransport(broker.mcpUrl("vault"), { headers: broker.bearer("operator") }), 15000);
        clients.push(vaultClient); await vaultClient.connect();
        const vault = new VaultSlotStore("vault", vaultClient);
        for (const driver of ["postgresql", "mysql"] as const) {
            const value = process.env[sqlEnvironment[driver]];
            if (!value) continue;
            const fixture = JSON.parse(value) as SqlFixture; fixtures.set(driver, fixture);
            await vault.writeAsync({ path: `persistence/${driver}`, content: { kind: "keys", data: { username: fixture.username, password: fixture.password } } });
            await vault.shareAsync({ path: `persistence/${driver}`, audiences: ["persistence"] });
        }
        for (const driver of drivers) {
            await startProvider(driver);
            const operator = await slot("operator", driver), reader = await slot("reader", driver), stranger = await slot("stranger", driver);
            operators.set(driver, operator.store); readers.set(driver, reader.store); strangers.set(driver, stranger.store); raw.set(driver, operator.client);
        }
    });
    afterAll(async () => {
        for (const client of clients) client.disconnect();
        for (const worker of workers.values()) {
            if (worker.exitCode !== null || worker.signalCode !== null) continue;
            await new Promise<void>(done => {
                const timer = setTimeout(() => worker.kill("SIGKILL"), 3000);
                worker.once("exit", () => { clearTimeout(timer); done(); });
                if (worker.connected) worker.send({ type: "stop" }); else worker.kill("SIGKILL");
            });
        }
        await vaultServer?.stop?.(); await broker?.stop();
        if (directory) { if (!resolve(directory).startsWith(resolve(tmpdir()) + sep + "mcp-operation-providers-")) throw new Error("Unsafe fixture cleanup"); rmSync(directory, { recursive: true, force: true }); }
    });
    const put = (driver: Driver, id: string = randomUUID()): IPutDocument => ({ namespace, id, kind: "controlled-fixture", schemaVersion: "1", payload: { backend: driver, exact: "18446744073709551615" }, references: [], expectedRevision: 0, idempotencyKey: randomUUID() });

    it("uses three distinct child processes and discovers capabilities without SQL connections", async () => {
        expect(new Set(pids.values()).size).toBe(3);
        expect([...pids.values()]).not.toContain(process.pid);
        for (const driver of drivers) expect(await request<Statistics>(driver, "stats")).toEqual({ dataCalls: 0, connectCalls: 0 });
    });
    for (const driver of drivers) {
        it(`${driver}: the same slot client reports an explicit operation matrix for its native target`, async () => {
            const client = operators.get(driver)!;
            const capabilities = await client.getCapabilitiesAsync();
            expect(capabilities.target).toEqual({ databaseId: nativeTarget(driver), driver });
            expect(Object.keys(capabilities.operations!).sort()).toEqual([...PERSISTENCE_OPERATIONS].sort());
            for (const operation of PERSISTENCE_OPERATIONS) {
                const descriptor = await client.getSupportAsync(operation);
                expect(descriptor).toEqual(capabilities.operations![operation]);
                expect(descriptor).toMatchObject({ operation, databaseId: nativeTarget(driver) });
                expect(await client.isSupport(operation)).toBe(descriptor.isSupport);
                expect(descriptor.isSupport).toBe([ToolSupport.Full, ToolSupport.Partial].includes(descriptor.support));
            }
            expect(await client.isSupport("get", { databaseId: nativeTarget(driver) })).toBe(true);
            expect(await client.getCapabilitiesAsync(undefined, { databaseId: "default" })).toEqual(capabilities);
            expect(await client.isSupport("get", { databaseId: "default" })).toBe(true);
            const beforeWrongTarget = await request<Statistics>(driver, "stats");
            await expect(client.getSupportAsync("get", { databaseId: "other-target" })).rejects.toMatchObject({ code: "operation_not_supported" });
            await expect(strangers.get(driver)!.getSupportAsync("get", { databaseId: "other-target" })).rejects.toMatchObject({ code: "policy_denied" });
            expect(await request<Statistics>(driver, "stats")).toEqual(beforeWrongTarget);
            expect(await client.isSupport("collections.query")).toBe(driver === "sqlite");
            expect(await client.isSupport("getArtifact")).toBe(driver === "sqlite");
            if (driver === "sqlite") expect(capabilities.collections).toMatchObject({ supported: true, limits: { maxEntriesPerAppend: 3, maxPageSize: 2 } });
            else {
                expect(capabilities.durability).toBe("server-configured"); expect(capabilities.limits.maxArtifactBytes).toBe(0);
                expect(capabilities.collections).toEqual({ supported: false });
            }
        });
        it(`${driver}: native catalogue and JSON schemas reflect support and bounds`, async () => {
            const capabilities = await operators.get(driver)!.getCapabilitiesAsync();
            const tools = await raw.get(driver)!.listTools();
            const byName = (name: string) => tools.find(tool => tool.name === `persistence.${name}`)!;
            for (const name of ["get", "put", "list", "delete", "purge"]) expect(byName(name)).toBeTruthy();
            expect((byName("list").inputSchema as unknown as Schema).properties.limit!.maximum).toBe(capabilities.limits.maxPageSize);
            expect(tools.some(tool => tool.name === "persistence.getArtifact")).toBe(driver === "sqlite");
            expect(tools.some(tool => tool.name === "persistence.collections.query")).toBe(driver === "sqlite");
            const putSchema = byName("put").inputSchema as unknown as Schema;
            const referenceTypes = putSchema.$defs.Reference!.oneOf.map(variant => variant.properties.type!.const);
            expect(referenceTypes).toEqual(driver === "sqlite" ? ["document", "artifact"] : ["document"]);
            const purge = byName("purge").inputSchema as unknown as Schema;
            expect(purge.properties.target!.oneOf.map(variant => variant.properties.type!.const)).toEqual(driver === "sqlite" ? ["document", "artifact"] : ["document"]);
            if (driver === "sqlite") expect((byName("collections.append").inputSchema as unknown as Schema).properties.entries!.maxItems).toBe(3);
            else expect(tools.filter(tool => /Artifact|uploadAccess|collections\./.test(tool.name))).toEqual([]);
            // A refresh uses Core's existing cache invalidation, without replacing the MCP server.
            await request(driver, "refresh");
            expect((await raw.get(driver)!.listTools()).map(tool => tool.name)).toEqual(tools.map(tool => tool.name));
        });
        it(`${driver}: denied writes never invoke a backend or open a SQL connection`, async () => {
            const before = await request<Statistics>(driver, "stats");
            await expect(readers.get(driver)!.putAsync(put(driver), context)).rejects.toMatchObject({ code: "policy_denied" });
            await expect(strangers.get(driver)!.getAsync({ namespace, id: "hidden" }, context)).rejects.toMatchObject({ code: "policy_denied" });
            expect(await request<Statistics>(driver, "stats")).toEqual(before);
        });
    }
    for (const driver of ["postgresql", "mysql"] as const) {
        it(`${driver}: unsupported artifact and collection requests cause no SQL I/O`, async () => {
            const before = await request<Statistics>(driver, "stats");
            await expect(operators.get(driver)!.beginArtifactAsync({ namespace, mimeType: "application/octet-stream", size: 0, hash: { algorithm: "sha256", value: "0".repeat(64) }, provenance: null, idempotencyKey: randomUUID() }, context)).rejects.toThrow("MCP error -32602: Unknown tool: persistence.beginArtifact");
            await expect(raw.get(driver)!.callTool("persistence.collections.query", { namespace, collection: "unavailable" })).rejects.toThrow("MCP error -32602: Unknown tool: persistence.collections.query");
            expect(await request<string[]>(driver, "directUnsupported")).toEqual(["operation_not_supported", "operation_not_supported"]);
            const unsupportedReference = { ...put(driver), references: [{ type: "artifact" as const, namespace, id: "local-artifact" }] };
            await expect(operators.get(driver)!.putAsync(unsupportedReference, context)).rejects.toMatchObject({ code: "operation_not_supported" });
            expect(await request<Statistics>(driver, "stats")).toEqual(before);
        });
    }
    it("SQLite remains usable with exact values, collection bounds and cursor isolation", async () => {
        const client = operators.get("sqlite")!;
        const first = put("sqlite", "a"), second = put("sqlite", "b");
        await client.putAsync(first, context); await client.putAsync(second, context);
        expect((await client.getAsync(first, context)).payload).toEqual(first.payload);
        const page = await client.listAsync({ namespace, limit: 1 }, context);
        expect(page.nextCursor).toBeTruthy();
        expect((await client.listAsync({ namespace, limit: 1, cursor: page.nextCursor }, context)).items[0]!.id).not.toBe(page.items[0]!.id);
        await expect(client.listAsync({ namespace: "another", limit: 1, cursor: page.nextCursor }, context)).rejects.toMatchObject({ code: "invalid_request" });
        const append = await raw.get("sqlite")!.callTool("persistence.collections.append", { namespace, collection: "samples", entries: [{ id: "entry", sortKey: "0001", payload: { nano: "1797069600000000001" }, indexes: { backend: "sqlite" } }], idempotencyKey: randomUUID() });
        expect(append.isError).not.toBe(true); expect(append.structuredContent).toMatchObject({ accepted: 1 });
        const read = await raw.get("sqlite")!.callTool("persistence.collections.query", { namespace, collection: "samples" });
        expect(read.structuredContent).toMatchObject({ items: [{ id: "entry", payload: { nano: "1797069600000000001" } }] });
    });
    for (const driver of ["postgresql", "mysql"] as const) {
        describe.skipIf(!process.env[sqlEnvironment[driver]])(`${driver}: REAL SQL through broker and sealed Vault (requires ${sqlEnvironment[driver]})`, () => {
            it("writes to its selected SQL backend, preserves immutable revisions and never falls back to local SQLite", async () => {
                const client = operators.get(driver)!;
                const input = put(driver), saved = await client.putAsync(input, context);
                expect(await client.putAsync(input, context)).toEqual(saved);
                await expect(client.putAsync({ ...input, payload: null }, context)).rejects.toMatchObject({ code: "idempotency_conflict" });
                expect((await client.getAsync({ ...input, databaseId: nativeTarget(driver) }, context)).payload).toEqual(input.payload);
                expect(await request<boolean>(driver, "localHasRecord", { key: { namespace, id: input.id } })).toBe(false);
                expect((await request<Statistics>(driver, "stats")).connectCalls).toBeGreaterThan(0);
                const results = await Promise.allSettled([client.putAsync({ ...input, expectedRevision: 1, idempotencyKey: randomUUID() }, context), client.putAsync({ ...input, expectedRevision: 1, idempotencyKey: randomUUID() }, context)]);
                expect(results.filter(result => result.status === "fulfilled")).toHaveLength(1);
                expect(results.filter(result => result.status === "rejected")).toMatchObject([{ reason: { code: "revision_conflict" } }]);
                expect((await client.getAsync({ ...input, revision: 1 }, context)).payload).toEqual(input.payload);
            });
            it("rejects crossed targets before I/O and binds document cursors to their query", async () => {
                const client = operators.get(driver)!;
                const before = await request<Statistics>(driver, "stats");
                await expect(client.getAsync({ namespace, id: "absent", databaseId: "other-target" }, context)).rejects.toMatchObject({ code: "operation_not_supported" });
                expect(await request<Statistics>(driver, "stats")).toEqual(before);
                await client.putAsync(put(driver), context); await client.putAsync(put(driver), context);
                const page = await client.listAsync({ namespace, databaseId: nativeTarget(driver), limit: 1 }, context);
                expect(page.nextCursor).toBeTruthy();
                expect((await client.listAsync({ namespace, databaseId: "default", cursor: page.nextCursor, limit: 1 }, context)).items[0]!.id).not.toBe(page.items[0]!.id);
                await expect(client.listAsync({ namespace: "other", databaseId: "default", cursor: page.nextCursor, limit: 1 }, context)).rejects.toMatchObject({ code: "invalid_request" });
            });
        });
    }
    it.skipIf(!process.env.PERSISTENCE_TEST_POSTGRES || !process.env.PERSISTENCE_TEST_MYSQL)("REAL SQL: identical logical IDs remain isolated across all three provider targets", async () => {
        const id = randomUUID();
        for (const driver of drivers) await operators.get(driver)!.putAsync(put(driver, id), context);
        for (const driver of drivers) expect((await operators.get(driver)!.getAsync({ namespace, id }, context)).payload).toMatchObject({ backend: driver });
        const page = await operators.get("postgresql")!.listAsync({ namespace, limit: 1 }, context);
        expect(page.nextCursor).toBeTruthy();
        await expect(operators.get("mysql")!.listAsync({ namespace, limit: 1, cursor: page.nextCursor }, context)).rejects.toMatchObject({ code: "invalid_request" });
    });
});
