import { afterEach, describe, expect, it, vi } from "vitest";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { LoopbackTransport, McpClient, McpServerBuilder, ToolSupport, type IMcpRequestContext, type McpTool } from "@cyanmycelium/mcp-core";
import { StreamableHttpTransport } from "@cyanmycelium/mcp-core/node";
import { BrokerAccessGuard, type IAccessCheck, type IAccessGuard } from "@cyanmycelium/mcp-uns";
import { startTestBroker } from "@cyanmycelium/mcp-broker/testing";
import { DirectTransport } from "@cyanmycelium/mcp-broker-provider";
import { SqlitePersistenceStore } from "../src/sqlite/sqlite.persistence.store.js";
import { SqlDocumentStore } from "../src/sql/sql.document.store.js";
import { PersistenceBehavior } from "../src/server/persistence.behavior.js";
import { PersistenceSlotStore } from "../src/server/persistence.slot.store.js";
import { buildPersistenceDeclaration } from "../src/server/declaration.js";
import { PERSISTENCE_TOOLS } from "../src/contract/persistence.protocol.js";
import { collectionCapabilities } from "../src/contract/collection.validation.js";
import type { IPersistenceCapabilities } from "../src/contract/persistence.types.js";

type Schema = { properties: Record<string, Schema>; $defs: Record<string, Schema>; oneOf: Schema[]; const?: string; maximum?: number; maxItems?: number; maxProperties?: number };
const schema = (tools: readonly McpTool[], name: string) => tools.find(tool => tool.name === `persistence.${name}`)!.inputSchema as Schema;
const names = (behavior: PersistenceBehavior) => behavior.getTools().map(tool => tool.name.replace(/^persistence\./, ""));
const authorize: IAccessGuard = { async authorizeAsync(checks) { return checks.map(() => ({ allowed: true, reason: "fixture" })); }, report() {} };
const calls: (readonly IAccessCheck[])[] = [];
const directories: string[] = [];
const stores: SqlitePersistenceStore[] = [];
function sqlite(options: Partial<ConstructorParameters<typeof SqlitePersistenceStore>[0]> = {}) {
    const directory = mkdtempSync(join(tmpdir(), "persistence-catalog-")); directories.push(directory);
    const store = new SqlitePersistenceStore({ directory, allowFileSyncOnly: process.platform === "win32", ...options }); stores.push(store); return store;
}
function sql(driver: "postgresql" | "mysql" = "postgresql", retentionMs = 1) {
    const connect = vi.fn(async () => { throw new Error("SQL I/O is forbidden in catalog tests"); });
    return { store: new SqlDocumentStore(driver, connect, retentionMs, `${driver}-main`), connect };
}
afterEach(async () => { vi.restoreAllMocks(); calls.length = 0; for (const store of stores.splice(0)) await store.closeAsync(); for (const directory of directories.splice(0)) rmSync(directory, { recursive: true, force: true }); });

describe("native Core catalog per persistence instance", () => {
    it("uses enabled SQLite capabilities and bounded schemas without modifying the global contract", async () => {
        const original = JSON.stringify(PERSISTENCE_TOOLS);
        const disk = sqlite({ retentionMs: 1, limits: { maxPageSize: 7, maxReferences: 4, maxArtifactBytes: 1024 }, collections: { limits: { maxEntriesPerAppend: 3, maxIdsPerQuery: 2, maxFilters: 5, maxPageSize: 6, maxIndexesPerEntry: 8 } } });
        const behavior = new PersistenceBehavior(disk, authorize, { namespace: "/catalog" });
        await behavior.initializeAsync();
        const tools = behavior.getTools();
        expect(names(behavior)).toEqual(expect.arrayContaining(["getArtifact", "purge", "collections.append", "isSupport"]));
        expect(schema(tools, "list").properties.limit!.maximum).toBe(7);
        expect(schema(tools, "put").properties.references!.maxItems).toBe(4);
        expect(schema(tools, "beginArtifact").properties.size!.maximum).toBe(1024);
        expect(schema(tools, "collections.append").properties.entries!.maxItems).toBe(3);
        expect(schema(tools, "collections.append").$defs.CollectionInput!.properties.indexes!.maxProperties).toBe(8);
        expect(schema(tools, "collections.query").properties.limit!.maximum).toBe(6);
        expect(schema(tools, "collections.query").properties.ids!.maxItems).toBe(2);
        expect(schema(tools, "collections.query").properties.filters!.maxItems).toBe(5);
        expect(JSON.stringify(PERSISTENCE_TOOLS)).toBe(original);
    });
    it.each(["postgresql", "mysql"] as const)("hides %s unsupported operations and specializes references and purge", async driver => {
        const { store, connect } = sql(driver);
        const behavior = new PersistenceBehavior(store, authorize, { namespace: "/catalog" });
        await behavior.initializeAsync();
        expect(names(behavior).sort()).toEqual(["capabilities", "isSupport", "get", "put", "list", "listRevisions", "delete", "purge"].sort());
        const tools = behavior.getTools();
        expect(schema(tools, "put").$defs.Reference!.oneOf.map(variant => variant.properties.type!.const)).toEqual(["document"]);
        expect(schema(tools, "purge").properties.target!.oneOf.map(variant => variant.properties.type!.const)).toEqual(["document"]);
        expect(behavior.getResourceTemplates().some(template => template.uriTemplate.startsWith("persistence://artifacts/"))).toBe(false);
        for (const locale of ["default:en", "default:fr"]) {
            const grammar = behavior.getGrammar(locale)!;
            expect(grammar.check({ tools, resources: behavior.getResources(), templates: behavior.getResourceTemplates() })).toEqual([]);
            expect(grammar.toJSON().tools?.["persistence.getArtifact"]).toBeUndefined();
            expect(grammar.toJSON().server?.instructions).toBeTruthy();
        }
        expect(connect).not.toHaveBeenCalled();
    });
    it.each(["postgresql", "mysql"] as const)("advertises explicitly enabled %s collections and exact limits without SQL I/O", async driver => {
        const connect = vi.fn(async () => { throw new Error("Metadata must not connect to SQL"); });
        const store = new SqlDocumentStore(driver, connect, Infinity, "archive", { limits: { maxPageSize: 9, maxEntriesPerAppend: 4, maxIdsPerQuery: 3 } });
        const behavior = new PersistenceBehavior(store, authorize, { namespace: "/catalog" });
        await behavior.initializeAsync();
        expect(names(behavior)).toEqual(expect.arrayContaining(["collections.append", "collections.query", "collections.groups", "collections.status", "collections.prune"]));
        expect(schema(behavior.getTools(), "collections.query").properties.limit!.maximum).toBe(9);
        expect(schema(behavior.getTools(), "collections.query").properties.ids!.maxItems).toBe(3);
        expect(schema(behavior.getTools(), "collections.append").properties.entries!.maxItems).toBe(4);
        expect((await store.getCapabilitiesAsync()).operations!["collections.append"]).toMatchObject({ databaseId: "archive", support: ToolSupport.Full, isSupport: true });
        expect(connect).not.toHaveBeenCalled();
    });
    it("publishes a bounded router collection union only when configured, without discovering private aliases", async () => {
        const disk = sqlite();
        const resolveAsync = vi.fn(async () => sql().store);
        const behavior = new PersistenceBehavior(disk, authorize, { namespace: "/catalog", databases: {
            resolveAsync,
            getCollectionCapabilitiesSnapshot: () => collectionCapabilities({ limits: { maxEntriesPerAppend: 5, maxPageSize: 8 } }),
        } });
        await behavior.initializeAsync();
        expect(names(behavior)).toContain("collections.append");
        expect(schema(behavior.getTools(), "collections.append").properties.entries!.maxItems).toBe(5);
        expect(schema(behavior.getTools(), "collections.query").properties.limit!.maximum).toBe(8);
        expect(JSON.stringify(behavior.getTools())).not.toContain("postgresql-main");
        expect(resolveAsync).not.toHaveBeenCalled();
        expect((await disk.getCapabilitiesAsync()).collections).toEqual({ supported: false });
    });
    it("keeps router collection schemas wide enough for both configured native and routed targets", async () => {
        const disk = sqlite({ collections: { limits: { maxPageSize: 12, maxEntriesPerAppend: 2 } } });
        const behavior = new PersistenceBehavior(disk, authorize, { namespace: "/catalog", databases: {
            resolveAsync: async () => sql().store,
            getCollectionCapabilitiesSnapshot: () => collectionCapabilities({ limits: { maxPageSize: 5, maxEntriesPerAppend: 7 } }),
        } });
        await behavior.initializeAsync();
        expect(schema(behavior.getTools(), "collections.query").properties.limit!.maximum).toBe(12);
        expect(schema(behavior.getTools(), "collections.append").properties.entries!.maxItems).toBe(7);
        expect((await disk.getCapabilitiesAsync()).collections).toMatchObject({ limits: { maxPageSize: 12, maxEntriesPerAppend: 2 } });
    });
    it("masks disabled collections and retention purge rather than inferring support from method presence", async () => {
        const disk = sqlite();
        const behavior = new PersistenceBehavior(disk, authorize, { namespace: "/catalog" });
        expect(names(behavior)).not.toContain("purge");
        expect(names(behavior).some(name => name.startsWith("collections."))).toBe(false);
        const result = await behavior.executeToolAsync("", "persistence.purge", { namespace: "n", target: { type: "document", id: "d", revision: 1 }, idempotencyKey: "one" });
        expect(result).toMatchObject({ isError: true, structuredContent: { error: { code: "retention_blocked" } } });
    });
    it("does not infer purge support from a router when the native retention is disabled", async () => {
        const disk = sqlite(), resolveAsync = vi.fn(async () => sql("postgresql", Infinity).store);
        const behavior = new PersistenceBehavior(disk, authorize, { namespace: "/catalog", databases: { resolveAsync } });
        await behavior.initializeAsync();
        expect(names(behavior)).not.toContain("purge");
        expect(resolveAsync).not.toHaveBeenCalled();
    });
    it("refuses hidden operations at runtime without SQL or local fallback", async () => {
        const { store, connect } = sql();
        const behavior = new PersistenceBehavior(store, authorize, { namespace: "/catalog" });
        const invocations: [string, Record<string, unknown>][] = [
            ["beginArtifact", { namespace: "n", size: 0, hash: { algorithm: "sha256", value: "0".repeat(64) }, mimeType: "application/octet-stream", provenance: {}, idempotencyKey: "one" }],
            ["getArtifact", { namespace: "n", id: "a" }],
            ["commitArtifact", { namespace: "n", uploadId: "u", idempotencyKey: "one" }],
            ["abortArtifact", { namespace: "n", uploadId: "u", idempotencyKey: "one" }],
            ["uploadAccess", { namespace: "n", uploadId: "u" }],
            ["purge", { namespace: "n", target: { type: "artifact", id: "a" }, idempotencyKey: "one" }],
            ["collections.append", { namespace: "n", collection: "c", entries: [], idempotencyKey: "one" }],
            ["collections.query", { namespace: "n", collection: "c" }],
            ["collections.groups", { namespace: "n", collection: "c", groupBy: "tenantId" }],
            ["collections.status", { namespace: "n", collection: "c" }],
            ["collections.prune", { namespace: "n", collection: "c", beforeStoredAtMs: 1, idempotencyKey: "one" }],
        ];
        for (const [name, args] of invocations) expect(await behavior.executeToolAsync("", `persistence.${name}`, args)).toMatchObject({ isError: true, structuredContent: { error: { code: "operation_not_supported" } } });
        expect(connect).not.toHaveBeenCalled();
    });
    it("authorizes a target before resolving or revealing its support and capabilities", async () => {
        const disk = sqlite(), resolveAsync = vi.fn(async () => sql().store);
        const guard: IAccessGuard = { async authorizeAsync(checks) { calls.push(checks); return checks.map(() => ({ allowed: false, reason: "fixture-denied" })); }, report() {} };
        const behavior = new PersistenceBehavior(disk, guard, { namespace: "/catalog", databases: { resolveAsync } });
        for (const [name, args] of [["capabilities", {}], ["isSupport", { operation: "get" }], ["get", { namespace: "n", id: "d" }]] as const) {
            expect(await behavior.executeToolAsync("", `persistence.${name}`, { databaseId: "private-db", ...args })).toMatchObject({ isError: true, structuredContent: { error: { code: "policy_denied" } } });
        }
        expect(resolveAsync).not.toHaveBeenCalled();
        expect(calls.every(checks => checks[0]!.resourcePath === "/catalog/databases/private-db")).toBe(true);
        expect(JSON.stringify(behavior.getTools())).not.toContain("private-db");
    });
    it("uses the native SQL target for omitted databaseId and scopes authorization consistently", async () => {
        const { store, connect } = sql();
        const guard: IAccessGuard = { async authorizeAsync(checks) { calls.push(checks); return checks.map(() => ({ allowed: false, reason: "denied" })); }, report() {} };
        const support = vi.spyOn(store, "getSupportAsync");
        const behavior = new PersistenceBehavior(store, guard, { namespace: "/catalog" });
        const result = await behavior.executeToolAsync("", "persistence.isSupport", { operation: "get" });
        expect(result).toMatchObject({ isError: true, structuredContent: { error: { code: "policy_denied" } } });
        expect(calls[0]![0]!.resourcePath).toBe("/catalog/databases/postgresql-main");
        expect(support).not.toHaveBeenCalled(); expect(connect).not.toHaveBeenCalled();
    });
    it("routes every operation to the selected backend and never falls back to default artifacts", async () => {
        const disk = sqlite(), { store, connect } = sql();
        const read = vi.spyOn(disk, "getAsync"), artifact = vi.spyOn(disk, "getArtifactAsync");
        const remoteRead = vi.spyOn(store, "getAsync").mockResolvedValue({ namespace: "n", id: "d", databaseId: "postgresql-main", kind: "k", schemaVersion: "1", revision: 1, createdAt: "2026-01-01T00:00:00Z", updatedAt: "2026-01-01T00:00:00Z", deleted: false, payload: {}, references: [] });
        const behavior = new PersistenceBehavior(disk, authorize, { namespace: "/catalog", databases: { async resolveAsync() { return store; } } });
        expect(await behavior.executeToolAsync("", "persistence.get", { databaseId: "postgresql-main", namespace: "n", id: "d" })).toMatchObject({ structuredContent: { databaseId: "postgresql-main" } });
        expect(await behavior.executeToolAsync("", "persistence.getArtifact", { databaseId: "postgresql-main", namespace: "n", id: "d" })).toMatchObject({ isError: true, structuredContent: { error: { code: "operation_not_supported" } } });
        expect(remoteRead).toHaveBeenCalledOnce(); expect(read).not.toHaveBeenCalled(); expect(artifact).not.toHaveBeenCalled(); expect(connect).not.toHaveBeenCalled();
    });
    it("canonicalizes absent/default/native SQL metadata targets and rejects other aliases strictly", async () => {
        const { store, connect } = sql();
        const guard: IAccessGuard = { async authorizeAsync(checks) { calls.push(checks); return checks.map(() => ({ allowed: true, reason: "fixture" })); }, report() {} };
        const behavior = new PersistenceBehavior(store, guard, { namespace: "/catalog" });
        for (const target of [{}, { databaseId: "default" }, { databaseId: "postgresql-main" }]) {
            expect(await behavior.executeToolAsync("", "persistence.capabilities", target)).toMatchObject({ structuredContent: { target: { databaseId: "postgresql-main" } } });
            expect(await behavior.executeToolAsync("", "persistence.isSupport", { ...target, operation: "get" })).toMatchObject({ structuredContent: { databaseId: "postgresql-main", isSupport: true, support: ToolSupport.Full } });
        }
        expect(calls.every(checks => checks[0]!.resourcePath === "/catalog/databases/postgresql-main")).toBe(true);
        expect(await behavior.executeToolAsync("", "persistence.capabilities", { databaseId: "other" })).toMatchObject({ isError: true, structuredContent: { error: { code: "operation_not_supported" } } });
        expect(calls.at(-1)![0]!.resourcePath).toBe("/catalog/databases/other");
        expect(connect).not.toHaveBeenCalled();
    });
    it("bounds reference authorization with the selected target limits before expanding checks", async () => {
        const disk = sqlite({ limits: { maxReferences: 1 } });
        const guard: IAccessGuard = { async authorizeAsync(checks) { calls.push(checks); return checks.map(() => ({ allowed: true, reason: "fixture" })); }, report() {} };
        const put = vi.spyOn(disk, "putAsync");
        const behavior = new PersistenceBehavior(disk, guard, { namespace: "/catalog" });
        const result = await behavior.executeToolAsync("", "persistence.put", { namespace: "n", id: "d", expectedRevision: 0, kind: "k", schemaVersion: "1", payload: {}, references: [{ type: "document", namespace: "n", id: "a", revision: 1 }, { type: "document", namespace: "n", id: "b", revision: 1 }], idempotencyKey: "one" });
        expect(result).toMatchObject({ isError: true, structuredContent: { error: { code: "invalid_request" } } });
        expect(calls).toEqual([]); expect(put).not.toHaveBeenCalled();
    });
    it("bootstraps an undiscovered SlotStore conservatively, then initializes over native MCP", async () => {
        const disk = sqlite();
        const origin = new PersistenceBehavior(disk, authorize, { namespace: "/origin" }); await origin.initializeAsync();
        const [serverEnd, clientEnd] = LoopbackTransport.createPair();
        const server = new McpServerBuilder().withName("origin").withTransport(serverEnd).register(origin).build();
        const client = new McpClient({ name: "proxy", version: "1" }, clientEnd, 3000);
        await server.start();
        try {
            await client.connect();
            const proxy = new PersistenceBehavior(new PersistenceSlotStore("origin", client), authorize, { namespace: "/proxy" });
            expect(names(proxy).sort()).toEqual(["capabilities", "isSupport"]);
            await proxy.initializeAsync();
            expect(names(proxy).sort()).toEqual(names(origin).sort());
        } finally { client.disconnect(); await server.stop?.(); }
    });
    it("reauthorizes SQL native capabilities resources after a successful read and rejects expired caller references", async () => {
        const root = "/catalog-auth", uri = "persistence://capabilities", { store, connect } = sql();
        const broker = await startTestBroker({
            callers: { operator: { groups: ["operators"] }, reader: { groups: ["readers"] } },
            providers: { persistence: { allowedResources: [`${root}/**`] } },
            policy: {
                slotResources: { catalog: root },
                roles: { transport: { capabilities: ["mcp.tools.list", "mcp.tools.call", "mcp.resources.read"] }, targetReader: { capabilities: ["persistence.read"] } },
                assignments: [
                    { subject: "group:operators", role: "transport", resource: root },
                    { subject: "group:readers", role: "transport", resource: root },
                    { subject: "group:operators", role: "targetReader", resource: `${root}/databases/postgresql-main` },
                ],
            },
        });
        const transport = new DirectTransport(broker.providerUrl("catalog"), { secret: broker.providerSecret("persistence") });
        const brokerGuard = new BrokerAccessGuard(transport.broker);
        let capturedMeta: IMcpRequestContext["meta"];
        const guard: IAccessGuard = {
            async authorizeAsync(checks, request) { if (!capturedMeta && request?.meta) capturedMeta = request.meta; return brokerGuard.authorizeAsync(checks, request); },
            report(decision, outcome, errorCode) { brokerGuard.report(decision, outcome, errorCode); },
        };
        const behavior = new PersistenceBehavior(store, guard, { namespace: root }); await behavior.initializeAsync();
        const server = new McpServerBuilder().withName("catalog").withTransport(transport).register(behavior).build();
        const client = (name: string) => new McpClient({ name, version: "1" }, new StreamableHttpTransport(broker.mcpUrl("catalog"), { headers: broker.bearer(name) }), 3000);
        const operator = client("operator"), reader = client("reader");
        try {
            await server.start(); expect((await transport.broker.declare(buildPersistenceDeclaration({ version: "1", namespace: root }))).accepted).toBe(true);
            await operator.connect(); await reader.connect();
            expect(JSON.parse((await operator.readResource(uri)).text!).target.databaseId).toBe("postgresql-main");
            expect(capturedMeta?.["io.cyanmycelium/caller"]).toBeTruthy();
            const completedContext: IMcpRequestContext = { sequence: 0, requestId: "completed-resource", method: "resources/read", meta: capturedMeta };
            await expect(reader.readResource(uri)).rejects.toThrow();
            expect(await reader.callTool("persistence.capabilities", {})).toMatchObject({ isError: true, structuredContent: { error: { code: "policy_denied" } } });
            expect(await operator.callTool("persistence.capabilities", {})).toMatchObject({ structuredContent: { target: { databaseId: "postgresql-main" } } });
            expect(await behavior.readResourceAsync(uri, completedContext)).toBeUndefined();
            expect(await behavior.executeToolAsync("", "persistence.capabilities", {}, completedContext)).toMatchObject({ isError: true });
            expect(await behavior.readResourceAsync(uri)).toBeUndefined();
            expect(connect).not.toHaveBeenCalled();
        } finally { operator.disconnect(); reader.disconnect(); await server.stop?.(); await broker.stop(); }
    });
    it("refreshes the native Core catalog and grammar, notifies a live session and evicts cached root capabilities", async () => {
        const disk = sqlite();
        const behavior = new PersistenceBehavior(disk, authorize, { namespace: "/catalog" }); await behavior.initializeAsync();
        const [serverEnd, clientEnd] = LoopbackTransport.createPair();
        const server = new McpServerBuilder().withName("catalog").withTransport(serverEnd).withGrammarResolver(() => "default:fr").register(behavior).build();
        const client = new McpClient({ name: "catalog-fixture", version: "1" }, clientEnd, 3000);
        await server.start();
        try {
            await client.connect();
            expect((await client.listTools()).some(tool => tool.name === "persistence.get")).toBe(true);
            expect(JSON.parse((await client.readResource("persistence://capabilities")).text!).limits.maxPageSize).toBe(200);
            const next: IPersistenceCapabilities = structuredClone(disk.getCapabilitiesSnapshot());
            next.operations!.get = { operation: "get", databaseId: "default", isSupport: false, support: ToolSupport.None, reason: "fixture-disabled" };
            next.limits.maxPageSize = 9;
            vi.spyOn(disk, "getCapabilitiesAsync").mockResolvedValue(next);
            let changes = 0; client.onToolsChanged!.subscribe(() => { changes++; });
            await behavior.refreshCapabilitiesAsync();
            await vi.waitFor(() => expect(changes).toBeGreaterThan(0));
            const refreshed = await client.listTools();
            expect(refreshed.some(tool => tool.name === "persistence.get")).toBe(false);
            expect(schema(refreshed, "list").properties.limit!.maximum).toBe(9);
            expect(behavior.getGrammar("default:fr")!.toJSON().tools?.["persistence.get"]).toBeUndefined();
            expect(JSON.parse((await client.readResource("persistence://capabilities")).text!).limits.maxPageSize).toBe(9);
            const forced = await behavior.executeToolAsync("", "persistence.get", { namespace: "n", id: "d" });
            expect(forced).toMatchObject({ isError: true, structuredContent: { error: { code: "operation_not_supported" } } });
        } finally { client.disconnect(); await server.stop?.(); }
    });
});
