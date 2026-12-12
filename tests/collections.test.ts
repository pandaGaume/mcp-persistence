import { createRequire } from "node:module";
import { randomUUID, createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve, sep } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { McpClient, McpServerBuilder } from "@cyanmycelium/mcp-core";
import { StreamableHttpTransport } from "@cyanmycelium/mcp-core/node";
import { DirectTransport } from "@cyanmycelium/mcp-broker-provider";
import { BrokerAccessGuard } from "@cyanmycelium/mcp-uns";
import { startTestBroker } from "@cyanmycelium/mcp-broker/testing";
import { SqlitePersistenceStore, PersistenceBehavior, buildPersistenceDeclaration, type ICollectionEntryInput, type IIndexedCollectionOptions } from "../src/index.js";

const context = { subject: "trusted-test" }, location = { namespace: "telemetry", collection: "records" };
const cleanup: (() => void | Promise<void>)[] = [];
afterEach(async () => { vi.useRealTimers(); for (const action of cleanup.splice(0).reverse()) await action(); });
function store(options: IIndexedCollectionOptions = {}, directory?: string) {
    const dir = directory ?? mkdtempSync(join(tmpdir(), "mcp-indexed-"));
    if (!directory) cleanup.push(() => { if (!resolve(dir).startsWith(resolve(tmpdir()) + sep + "mcp-indexed-")) throw new Error("Unsafe test cleanup"); rmSync(dir, { recursive: true, force: true }); });
    const disk = new SqlitePersistenceStore({ directory: dir, allowFileSyncOnly: process.platform === "win32", collections: options });
    cleanup.push(() => disk.closeAsync()); return disk;
}
function entry(id: string, key: string, tenant = "red", service = "service-a", received = "2026-12-12T10:00:00.001Z"): ICollectionEntryInput {
    return { id, sortKey: key.padStart(20, "0"), payload: { nano: "1797069600000000001", value: "18446744073709551615" }, indexes: { tenantId: tenant, serviceId: service, severity: 9, receivedAt: received, serviceName: "name-" + service } };
}
const append = (disk: SqlitePersistenceStore, entries: ICollectionEntryInput[], idempotencyKey = randomUUID()) => disk.appendEntriesAsync({ ...location, entries, idempotencyKey }, context);

describe("generic SQLite indexed collections", () => {
    it("preserves exact strings, hashes, index types, batch reads and immutable ids", async () => {
        const disk = store();
        expect(await append(disk, [entry("a", "1"), entry("b", "2", "blue")])).toEqual({ accepted: 2, duplicates: 0, sequence: 2 });
        const red = await disk.queryEntriesAsync({ ...location, filters: [{ index: "tenantId", op: "eq", value: "red" }, { index: "severity", op: "gte", value: 9 }] }, context);
        expect(red.items).toHaveLength(1);
        expect(red.items[0]!.payload).toEqual({ nano: "1797069600000000001", value: "18446744073709551615" });
        expect(red.items[0]!.payloadHash).toBe(createHash("sha256").update('{"nano":"1797069600000000001","value":"18446744073709551615"}').digest("hex"));
        expect((await disk.queryEntriesAsync({ ...location, filters: [{ index: "severity", op: "eq", value: "9" }] }, context)).items).toEqual([]);
        const metadata = await disk.queryEntriesAsync({ ...location, ids: ["a", "b"], projection: "ids" }, context);
        expect(metadata.items).toHaveLength(2); expect(metadata.items[0]).not.toHaveProperty("payload");
        expect(metadata.items[0]).toHaveProperty("payloadHash");
        expect((await append(disk, [entry("a", "1")])).duplicates).toBe(1);
        await expect(append(disk, [{ ...entry("a", "1"), payload: { changed: true } }])).rejects.toMatchObject({ code: "idempotency_conflict" });
    });
    it("rolls back the entire batch, indexes, counters and receipt on a quota failure", async () => {
        const disk = store({ limits: { maxCollectionEntries: 1 } });
        const key = randomUUID();
        await expect(append(disk, [entry("a", "1"), entry("b", "2")], key)).rejects.toMatchObject({ code: "quota_exceeded" });
        expect((await disk.queryEntriesAsync(location, context)).items).toEqual([]);
        expect(await disk.getCollectionStatusAsync(location, context)).toMatchObject({ sequence: 0, rejected: 2 });
        expect(await append(disk, [entry("a", "1")], key)).toMatchObject({ accepted: 1, sequence: 1 });
        await expect(append(disk, [entry("new", "2"), { ...entry("a", "1"), payload: "conflict" }])).rejects.toMatchObject({ code: "idempotency_conflict" });
        expect((await disk.queryEntriesAsync({ ...location, ids: ["new"] }, context)).items).toEqual([]);
    });
    it("rolls back byte quotas and keeps string collation binary", async () => {
        const disk = store({ limits: { maxCollectionBytes: 1 } });
        await expect(append(disk, [entry("large", "1")])).rejects.toMatchObject({ code: "quota_exceeded" });
        expect((await disk.queryEntriesAsync(location, context)).items).toEqual([]);
        const sorted = store();
        await append(sorted, [{ ...entry("astral", "1"), sortKey: "😀" }, { ...entry("private", "2"), sortKey: "\ue000" }]);
        const page = await sorted.queryEntriesAsync({ ...location, from: "\ue000", to: "😁" }, context);
        expect(page.items.map(item => item.id)).toEqual(["private", "astral"]);
    });
    it("atomically enforces scalar cardinality quotas across writers", async () => {
        const disk = store({ cardinalityLimits: { serviceId: 1 } });
        const results = await Promise.allSettled([append(disk, [entry("a", "1", "red", "one")]), append(disk, [entry("b", "2", "red", "two")])]);
        expect(results.filter(result => result.status === "fulfilled")).toHaveLength(1);
        const status = await disk.getCollectionStatusAsync(location, context);
        expect(status.records).toBe(1); expect(status.cardinalityLimits).toEqual({ serviceId: 1 });
    });
    it("persists admission sequences, data, compact idempotence receipts and cursor keys after restart", async () => {
        let disk = store(); const dir = disk.directory, key = randomUUID();
        const request = { ...location, entries: [entry("a", "1"), entry("b", "3")], idempotencyKey: key };
        const receipt = await disk.appendEntriesAsync(request, context);
        const first = await disk.queryEntriesAsync({ ...location, limit: 1 }, context);
        await disk.closeAsync(); disk = store({}, dir);
        expect(await disk.appendEntriesAsync(request, context)).toEqual(receipt);
        const next = await disk.queryEntriesAsync({ ...location, limit: 1, cursor: first.nextCursor }, context);
        expect(next.items[0]!.id).toBe("b"); expect(next.snapshotSequence).toBe(2);
        expect((await disk.getCollectionStatusAsync(location, context)).accepted).toBe(2);
    });
    it("binds signed snapshot pagination to collection, filters, subject and direction", async () => {
        const disk = store();
        await append(disk, [entry("a", "1"), entry("b", "3")]);
        const request = { ...location, limit: 1 };
        const first = await disk.queryEntriesAsync(request, context);
        await append(disk, [entry("late", "2")]);
        expect((await disk.queryEntriesAsync({ ...request, cursor: first.nextCursor }, context)).items[0]!.id).toBe("b");
        for (const changed of [{ collection: "other" }, { order: "desc" as const }, { filters: [{ index: "tenantId", op: "eq" as const, value: "blue" }] }]) {
            await expect(disk.queryEntriesAsync({ ...request, ...changed, cursor: first.nextCursor }, context)).rejects.toMatchObject({ code: "invalid_request" });
        }
        await expect(disk.queryEntriesAsync({ ...request, cursor: first.nextCursor }, { subject: "other" })).rejects.toMatchObject({ code: "invalid_request" });
        expect((await disk.queryEntriesAsync({ ...location, from: "00000000000000000002", to: "00000000000000000004", order: "desc" }, context)).items.map(item => item.id)).toEqual(["b", "late"]);
    });
    it("groups indexed services with stable pages, string time bounds and representative indexes", async () => {
        const disk = store();
        await append(disk, [entry("a", "1", "red", "one", "2026-12-12T10:00:00.001Z"), entry("b", "2", "red", "one", "2026-12-12T10:00:00.003Z"), entry("c", "3", "red", "two"), entry("d", "4", "blue", "foreign")]);
        const request = { ...location, groupBy: "serviceId", timeIndex: "receivedAt", sampleIndexes: ["serviceName"], filters: [{ index: "tenantId", op: "eq" as const, value: "red" }], limit: 1 };
        const first = await disk.groupEntriesAsync(request, context);
        expect(first.items).toEqual([{ value: "one", count: 2, first: "2026-12-12T10:00:00.001Z", last: "2026-12-12T10:00:00.003Z", samples: { serviceName: "name-one" } }]);
        await append(disk, [entry("new", "5", "red", "new-service")]);
        const second = await disk.groupEntriesAsync({ ...request, cursor: first.nextCursor }, context);
        expect(second.items[0]!.value).toBe("two"); expect(second.nextCursor).toBeUndefined();
        const scoped = await disk.getCollectionStatusAsync({ ...location, filters: [{ index: "tenantId", op: "eq", value: "blue" }] }, context);
        expect(scoped).toMatchObject({ records: 1, accepted: 1, rejected: 0, counterScope: "filtered-retained" });
    });
    it("returns reusable group cursors near the scalar-value byte ceiling", async () => {
        const disk = store();
        const firstValue = "a".repeat(4094), lastValue = "b".repeat(4094);
        await append(disk, [{ ...entry("a", "1"), indexes: { group: firstValue } }, { ...entry("b", "2"), indexes: { group: lastValue } }]);
        const request = { ...location, groupBy: "group", limit: 1 };
        const first = await disk.groupEntriesAsync(request, context);
        expect(first.nextCursor!.length).toBeGreaterThan(4096);
        expect(first.nextCursor!.length).toBeLessThanOrEqual(16384);
        const second = await disk.groupEntriesAsync({ ...request, cursor: first.nextCursor }, context);
        expect(second.items[0]!.value).toBe(lastValue);
        expect(second.nextCursor).toBeUndefined();
    });
    it("keeps actual MCP response bytes bounded including cursors and escaped payloads", async () => {
        const disk = store({ limits: { maxEntryBytes: 2048, maxResponseBytes: 8192 } });
        await append(disk, Array.from({ length: 20 }, (_, i) => ({ ...entry("row-" + i, String(i)), payload: { escaped: "\\u0000".repeat(30) } })));
        let cursor: string | undefined, seen = 0;
        do {
            const page = await disk.queryEntriesAsync({ ...location, limit: 20, ...(cursor ? { cursor } : {}) }, context);
            const wire = { content: [{ type: "text", text: JSON.stringify(page) }], structuredContent: page };
            expect(Buffer.byteLength(JSON.stringify(wire)) + 128).toBeLessThanOrEqual(8192);
            seen += page.items.length; cursor = page.nextCursor;
        } while (cursor);
        expect(seen).toBe(20);
        expect(() => store({ limits: { maxIndexValueBytes: 4097 } })).toThrow("protocol ceilings");
    });
    it("keeps the legacy schema until opt-in, upgrades existing data and never downgrades a version3 root", async () => {
        const dir = mkdtempSync(join(tmpdir(), "mcp-indexed-migration-"));
        cleanup.push(() => { if (!resolve(dir).startsWith(resolve(tmpdir()) + sep + "mcp-indexed-")) throw new Error("Unsafe cleanup"); rmSync(dir, { recursive: true, force: true }); });
        const base = { directory: dir, allowFileSyncOnly: process.platform === "win32" };
        const sqlite = createRequire(import.meta.url)("node:sqlite") as { DatabaseSync: new(path: string, options: { readOnly: boolean }) => { prepare(sql: string): { get(): Record<string, unknown> }; close(): void } };
        const version = () => { const db = new sqlite.DatabaseSync(join(dir, "store.sqlite"), { readOnly: true }); try { return Number(db.prepare("PRAGMA user_version").get().user_version); } finally { db.close(); } };
        let disk = new SqlitePersistenceStore(base); cleanup.push(() => disk.closeAsync());
        const saved = await disk.putAsync({ namespace: "legacy", id: "document", kind: "test", schemaVersion: "1", payload: { retained: true }, expectedRevision: 0, references: [], idempotencyKey: randomUUID() }, context);
        await disk.closeAsync(); expect(version()).toBe(2);
        disk = new SqlitePersistenceStore({ ...base, collections: {} });
        expect(await disk.getAsync({ namespace: "legacy", id: "document" }, context)).toEqual(saved);
        await disk.closeAsync(); expect(version()).toBe(3);
        disk = new SqlitePersistenceStore({ ...base, collections: false });
        expect((await disk.getCapabilitiesAsync()).collections).toEqual({ supported: false });
        expect(await disk.getAsync({ namespace: "legacy", id: "document" }, context)).toEqual(saved);
        await disk.closeAsync(); expect(version()).toBe(3);
    });
    it("excludes expired entries before physical pruning and retains their admission age after restart", async () => {
        vi.useFakeTimers(); vi.setSystemTime(10_000);
        let disk = store({ retentionMs: 100 }); const dir = disk.directory;
        await append(disk, [entry("a", "1"), entry("b", "2")]);
        vi.setSystemTime(10_100);
        expect((await disk.queryEntriesAsync(location, context)).items).toEqual([]);
        expect((await disk.groupEntriesAsync({ ...location, groupBy: "serviceId" }, context)).items).toEqual([]);
        expect(await disk.getCollectionStatusAsync(location, context)).toMatchObject({ records: 0, storedRecords: 2, expired: 2 });
        await disk.closeAsync(); disk = store({ retentionMs: 100 }, dir);
        expect((await disk.queryEntriesAsync(location, context)).items).toEqual([]);
        const request = { ...location, beforeStoredAtMs: 10_100, limit: 1, idempotencyKey: randomUUID() };
        expect(await disk.pruneEntriesAsync(request, context)).toEqual({ deleted: 1, hasMore: true });
        expect(await disk.pruneEntriesAsync(request, context)).toEqual({ deleted: 1, hasMore: true });
        expect(await disk.pruneEntriesAsync({ ...request, idempotencyKey: randomUUID() }, context)).toEqual({ deleted: 1, hasMore: false });
        expect(await disk.getCollectionStatusAsync(location, context)).toMatchObject({ records: 0, storedRecords: 0, expired: 2, sequence: 2 });
    });
    it("rejects distinct isolated surrogates before SQLite can collapse their typed indexes", async () => {
        const disk = store();
        for (const [index, value] of ["\ud800", "\ud801"].entries()) {
            await expect(append(disk, [{ ...entry("invalid-" + index, "1"), indexes: { exact: value } }])).rejects.toMatchObject({ code: "invalid_request", message: "Invalid Unicode scalar index value" });
            await expect(disk.queryEntriesAsync({ ...location, filters: [{ index: "exact", op: "eq", value }] }, context)).rejects.toMatchObject({ code: "invalid_request" });
        }
        await append(disk, [{ ...entry("valid", "1"), indexes: { exact: "\ufffd" } }]);
        expect((await disk.queryEntriesAsync({ ...location, filters: [{ index: "exact", op: "eq", value: "\ufffd" }] }, context)).items.map(item => item.id)).toEqual(["valid"]);
        expect((await disk.getCollectionStatusAsync(location, context)).records).toBe(1);
    });
    it("refuses unsupported and unsafe inputs without exposing SQL or other namespaces", async () => {
        const disk = store();
        await append(disk, [entry("a", "1")]);
        expect((await disk.queryEntriesAsync({ namespace: "other", collection: "records" }, context)).items).toEqual([]);
        await expect(disk.queryEntriesAsync({ ...location, limit: 0 }, context)).rejects.toMatchObject({ code: "invalid_request" });
        await expect(append(disk, [{ ...entry("bad", "1"), indexes: { unsafe: 9007199254740992 } }])).rejects.toMatchObject({ code: "invalid_request" });
        const disabled = new SqlitePersistenceStore({ directory: mkdtempSync(join(tmpdir(), "mcp-indexed-disabled-")), allowFileSyncOnly: process.platform === "win32" });
        cleanup.push(() => disabled.closeAsync());
        expect((await disabled.getCapabilitiesAsync()).collections).toEqual({ supported: false });
        expect(() => disabled.queryEntriesAsync(location, context)).toThrow("not enabled");
    });
});

describe("indexed collections through broker authorization", () => {
    it("authorizes collection reads/writes before SQL and keeps prune admin-only", async () => {
        const root = "/indexed-test", path = root + "/namespaces/telemetry/collections/records";
        const broker = await startTestBroker({
            callers: { writer: {}, reader: {}, stranger: {} }, providers: { persistence: { allowedResources: [root + "/**"] } },
            policy: { roles: { transport: { capabilities: ["mcp.tools.call","mcp.tools.list"] }, read: { capabilities: ["persistence.read"] }, write: { inherits: ["read"], capabilities: ["persistence.write"] } },
                assignments: [{ subject: "user:writer", role: "transport", resource: root }, { subject: "user:reader", role: "transport", resource: root }, { subject: "user:stranger", role: "transport", resource: root }, { subject: "user:writer", role: "write", resource: path }, { subject: "user:reader", role: "read", resource: path }],
                slotResources: { persistence: root } },
        });
        cleanup.push(() => broker.stop());
        const disk = store();
        const transport = new DirectTransport(broker.providerUrl("persistence"), { secret: broker.providerSecret("persistence") });
        const server = new McpServerBuilder().withName("persistence").withTransport(transport).register(new PersistenceBehavior(disk, new BrokerAccessGuard(transport.broker), { namespace: root })).build();
        await server.start(); await transport.broker.declare(buildPersistenceDeclaration({ version: "3", namespace: root }));
        cleanup.push(() => server.stop());
        const clients: Record<string, McpClient> = {};
        for (const caller of ["writer","reader","stranger"]) {
            const client = new McpClient({ name: caller, version: "1" }, new StreamableHttpTransport(broker.mcpUrl("persistence"), { headers: broker.bearer(caller) }), 5000);
            await client.connect(); clients[caller] = client; cleanup.push(() => client.disconnect());
        }
        expect((await clients.writer!.callTool("persistence.collections.append", { ...location, entries: [entry("a","1")], idempotencyKey: randomUUID() })).isError).not.toBe(true);
        const secret = "private-index-content";
        const malformed = await clients.writer!.callTool("persistence.collections.append", { ...location, entries: [{ ...entry("invalid", "2"), indexes: { exact: secret + "\ud800" } }], idempotencyKey: randomUUID() });
        expect(malformed.isError).toBe(true);
        expect(JSON.stringify(malformed)).not.toContain(secret);
        expect(JSON.stringify(malformed)).not.toContain("\\ud800");
        const result = await clients.reader!.callTool("persistence.collections.query", location);
        expect(result.isError).not.toBe(true); expect(result.structuredContent?.items).toHaveLength(1);
        expect((await clients.stranger!.callTool("persistence.collections.query", location)).isError).toBe(true);
        expect((await clients.reader!.callTool("persistence.collections.append", { ...location, entries: [entry("b","2")], idempotencyKey: randomUUID() })).isError).toBe(true);
        expect((await clients.writer!.callTool("persistence.collections.query", { ...location, namespace: "foreign" })).isError).toBe(true);
        expect((await clients.writer!.callTool("persistence.collections.prune", { ...location, beforeStoredAtMs: Date.now(), idempotencyKey: randomUUID() })).isError).toBe(true);
        expect((await disk.getCollectionStatusAsync(location, context)).records).toBe(1);
    });
});