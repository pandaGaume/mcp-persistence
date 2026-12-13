import { afterEach, describe, expect, it, vi } from "vitest";
import { createHash, randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { SqlDocumentStore } from "../src/sql/sql.document.store.js";
import { sqlConnector, type SqlConnect, type ISqlSession } from "../src/sql/sql.connection.js";
import type { ICollectionEntryInput, IIndexedCollectionOptions } from "../src/contract/collections.types.js";
import { collectionCapabilities } from "../src/contract/collection.validation.js";

const context = { subject: "sql-collections-test" };
const cleanup: SqlDocumentStore[] = [];
afterEach(async () => { for (const store of cleanup.splice(0)) await store.closeAsync(); });
function row(id: string, key: string, tenant = "red", service = "one"): ICollectionEntryInput {
    return { id, sortKey: key.padStart(20, "0"), payload: { nano: "1797069600000000001", uint64: "18446744073709551615" }, indexes: { tenant, service, number: 9, received: "00000000000000000002" } };
}
const location = () => ({ namespace: "sql-collections-" + randomUUID(), collection: "records" });
const append = (store: SqlDocumentStore, key: ReturnType<typeof location>, entries: ICollectionEntryInput[], idempotencyKey = randomUUID()) => store.appendEntriesAsync({ ...key, entries, idempotencyKey }, context);

describe("SQL collections metadata and validation without database access", () => {
    it.each(["postgresql", "mysql"] as const)("%s exposes the shared profile and rejects invalid inputs before connecting", async driver => {
        const connect = vi.fn(async (): Promise<ISqlSession> => { throw new Error("Unexpected SQL I/O"); });
        const options = { retentionMs: 2000, limits: { maxCollectionEntries: 12 }, cardinalityLimits: { service: 3 } };
        const store = new SqlDocumentStore(driver, connect, Infinity, "archive", options); cleanup.push(store);
        expect((await store.getCapabilitiesAsync()).collections).toEqual(collectionCapabilities(options));
        expect(await store.isSupport("collections.append")).toBe(true);
        await expect(append(store, location(), [{ ...row("unsafe", "1"), indexes: { unsafe: 9007199254740992 } }])).rejects.toMatchObject({ code: "invalid_request" });
        await expect(append(store, location(), [{ ...row("bad", "1"), indexes: { unicode: "\ud800" } }])).rejects.toMatchObject({ code: "invalid_request" });
        await expect(store.queryEntriesAsync({ ...location(), databaseId: "elsewhere" }, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(store.queryEntriesAsync({ ...location(), filters: [{ index: "tenant", op: "bad" as "eq", value: "red" }] }, context)).rejects.toMatchObject({ code: "invalid_request" });
        expect(connect).not.toHaveBeenCalled();
    });
});

for (const driver of ["postgresql", "mysql"] as const) {
    const env = driver === "postgresql" ? "PERSISTENCE_TEST_POSTGRES" : "PERSISTENCE_TEST_MYSQL";
    describe.skipIf(!process.env[env])(`${driver} REAL indexed collections (isolated CI fixture only)`, () => {
        function connect(): SqlConnect {
            const fixture = JSON.parse(process.env[env]!) as { host: string; port: number; database: string; username: string; password: string };
            const metadata = { revision: 1, managed: false, createdAt: "2026-12-13T00:00:00.000Z", updatedAt: "2026-12-13T00:00:00.000Z" };
            const reference = { slot: "vault", path: "persistence/collections" };
            const base = sqlConnector({ id: "server", driver, host: fixture.host, port: fixture.port, credentialsRef: reference, ...metadata }, { id: "database", serverId: "server", name: fixture.database, ...metadata }, { resolveAsync: async () => ({ path: reference.path, version: 1, createdTime: metadata.createdAt, content: { kind: "keys", data: { username: fixture.username, password: fixture.password } } }) }, [{ driver, host: fixture.host, port: fixture.port, allowPlaintext: true }]);
            return async () => {
                const session = await base();
                return { close: () => session.close(), query: async (sql, values) => {
                    try { return await session.query(sql, values); }
                    catch (error) {
                        const code = (error as { code?: unknown }).code;
                        // CI diagnostics contain the fixed SQL template and error code, never parameters or driver messages.
                        console.error("SQL collection diagnostic", driver, typeof code === "string" && /^[A-Z0-9_]{1,32}$/.test(code) ? code : "unknown", sql);
                        throw error;
                    }
                } };
            };
        }
        function store(options: false | IIndexedCollectionOptions = {}, alias = "archive"): SqlDocumentStore {
            const result = new SqlDocumentStore(driver, connect(), Infinity, alias, options); cleanup.push(result); return result;
        }
        it("keeps exact binary UTF8 ordering, trailing spaces, scalar types, nanoseconds and hashes", async () => {
            const disk = store(), key = location();
            await append(disk, key, [{ ...row("😀", "1"), sortKey: "😀", indexes: { exact: "x ", number: 9 } }, { ...row("\ue000", "2"), sortKey: "\ue000", indexes: { exact: "x", number: "9" } }]);
            const page = await disk.queryEntriesAsync({ ...key, from: "\ue000", to: "😁" }, context);
            expect(page.items.map(item => item.id)).toEqual(["\ue000", "😀"]);
            expect(page.items[0]!.payload).toEqual({ nano: "1797069600000000001", uint64: "18446744073709551615" });
            expect(page.items[0]!.payloadHash).toBe(createHash("sha256").update('{"nano":"1797069600000000001","uint64":"18446744073709551615"}').digest("hex"));
            for (const [value, expected] of [["x", "\ue000"], ["x ", "😀"]]) expect((await disk.queryEntriesAsync({ ...key, filters: [{ index: "exact", op: "eq", value: value! }] }, context)).items.map(item => item.id)).toEqual([expected]);
            expect((await disk.queryEntriesAsync({ ...key, filters: [{ index: "number", op: "eq", value: 9 }] }, context)).items.map(item => item.id)).toEqual(["😀"]);
            const metadata = await disk.queryEntriesAsync({ ...key, ids: ["😀", "\ue000"], projection: "ids" }, context);
            expect(metadata.items).toHaveLength(2); expect(metadata.items[0]).not.toHaveProperty("payload");
            const sql = await connect()();
            try { expect((await sql.query("SELECT payload FROM mcp_persistence_collection_entries WHERE ns=? AND collection=?", [key.namespace, key.collection])).map(item => JSON.parse(item.payload as string))).toHaveLength(2); }
            finally { await sql.close(); }
        });
        it("rolls back complete batches and idempotence receipts on row/byte/conflicting-id failures", async () => {
            const disk = store({ limits: { maxCollectionEntries: 1 } }), key = location(), token = randomUUID();
            await expect(append(disk, key, [row("a", "1"), row("b", "2")], token)).rejects.toMatchObject({ code: "quota_exceeded" });
            expect(await disk.getCollectionStatusAsync(key, context)).toMatchObject({ records: 0, sequence: 0, rejected: 2 });
            expect(await append(disk, key, [row("a", "1")], token)).toEqual({ accepted: 1, duplicates: 0, sequence: 1 });
            await expect(append(disk, key, [row("new", "2"), { ...row("a", "1"), payload: "conflict" }])).rejects.toMatchObject({ code: "idempotency_conflict" });
            expect((await disk.queryEntriesAsync({ ...key, ids: ["new"] }, context)).items).toEqual([]);
            const byteLimited = store({ limits: { maxCollectionBytes: 1 } }), other = location();
            await expect(append(byteLimited, other, [row("large", "1")])).rejects.toMatchObject({ code: "quota_exceeded" });
            expect((await byteLimited.getCollectionStatusAsync(other, context)).records).toBe(0);
        });
        it("enforces cardinality quotas atomically between distinct writers", async () => {
            const options = { cardinalityLimits: { service: 1 } }, first = store(options), second = store(options), key = location();
            const results = await Promise.allSettled([append(first, key, [row("a", "1", "red", "one")]), append(second, key, [row("b", "2", "red", "two")])]);
            expect(results.filter(result => result.status === "fulfilled")).toHaveLength(1);
            expect(results.filter(result => result.status === "rejected")).toMatchObject([{ reason: { code: "quota_exceeded" } }]);
            expect(await first.getCollectionStatusAsync(key, context)).toMatchObject({ records: 1, sequence: 1, rejected: 1 });
        });
        it("refuses incompatible operator profiles even before replaying append or prune receipts", async () => {
            const first = store(), key = location(), request = { ...key, entries: [row("a", "1")], idempotencyKey: randomUUID() };
            const receipt = await first.appendEntriesAsync(request, context); await first.closeAsync();
            const changed = store({ limits: { maxCollectionEntries: 2 } });
            await expect(changed.appendEntriesAsync(request, context)).rejects.toMatchObject({ code: "invalid_request" });
            await expect(changed.queryEntriesAsync(key, context)).rejects.toMatchObject({ code: "invalid_request" });
            const reopened = store(); expect(await reopened.appendEntriesAsync(request, context)).toEqual(receipt);
            const prune = { ...key, beforeStoredAtMs: Number.MAX_SAFE_INTEGER, limit: 1, idempotencyKey: randomUUID() };
            expect(await reopened.pruneEntriesAsync(prune, context)).toEqual({ deleted: 1, hasMore: false });
            await expect(changed.pruneEntriesAsync(prune, context)).rejects.toMatchObject({ code: "invalid_request" });
        });
        it("preserves snapshot cursors across restart/default aliases and binds them to target/query/subject", async () => {
            const first = store(), key = location(); await append(first, key, [row("a", "1"), row("b", "3")]);
            const query = { ...key, databaseId: "archive", limit: 1 }, page = await first.queryEntriesAsync(query, context);
            await append(first, key, [row("late", "2")]); await first.closeAsync();
            const reopened = store(), next = await reopened.queryEntriesAsync({ ...query, databaseId: "default", cursor: page.nextCursor }, context);
            expect(next.items.map(item => item.id)).toEqual(["b"]); expect(next.snapshotSequence).toBe(2);
            await expect(reopened.queryEntriesAsync({ ...query, collection: "different", cursor: page.nextCursor }, context)).rejects.toMatchObject({ code: "invalid_request" });
            await expect(reopened.queryEntriesAsync({ ...query, cursor: page.nextCursor }, { subject: "other" })).rejects.toMatchObject({ code: "invalid_request" });
            await expect(store({}, "other-alias").queryEntriesAsync({ ...key, limit: 1, cursor: page.nextCursor }, context)).rejects.toMatchObject({ code: "invalid_request" });
        });
        it("groups full long binary values and selects a timed sample ahead of a later missing timestamp", async () => {
            const disk = store(), key = location(), a = "a".repeat(4093) + "1", b = "a".repeat(4093) + "2";
            await append(disk, key, [{ ...row("timed", "1"), indexes: { group: a, received: "02", sample: "timed" } }, { ...row("missing", "2"), indexes: { group: a, sample: "missing" } }, { ...row("other", "3"), indexes: { group: b, received: "03", sample: "other" } }]);
            const query = { ...key, groupBy: "group", timeIndex: "received", sampleIndexes: ["sample"], limit: 1 }, page = await disk.groupEntriesAsync(query, context);
            expect(page.items).toEqual([{ value: a, count: 2, first: "02", last: "02", samples: { sample: "timed" } }]);
            expect(page.nextCursor!.length).toBeGreaterThan(4096);
            expect((await disk.groupEntriesAsync({ ...query, cursor: page.nextCursor }, context)).items[0]!.value).toBe(b);
            expect((await disk.queryEntriesAsync({ ...key, filters: [{ index: "group", op: "gte", value: b }] }, context)).items.map(item => item.id)).toEqual(["other"]);
        });
        it("retains SQL admission age after restart, hides expired rows and prunes physical quota explicitly", async () => {
            const options = { retentionMs: 3000 }, disk = store(options), key = location(); await append(disk, key, [row("old", "1")]);
            const admitted = (await disk.queryEntriesAsync(key, context)).items[0]!; await disk.closeAsync();
            const reopened = store(options); expect((await reopened.queryEntriesAsync(key, context)).items[0]!.storedAtMs).toBe(admitted.storedAtMs);
            await delay(3200); await append(reopened, key, [row("fresh", "2")]);
            expect(await reopened.getCollectionStatusAsync(key, context)).toMatchObject({ records: 1, storedRecords: 2, expired: 1, durability: "server-configured" });
            expect((await reopened.queryEntriesAsync(key, context)).items.map(item => item.id)).toEqual(["fresh"]);
            const request = { ...key, beforeStoredAtMs: Number.MAX_SAFE_INTEGER, limit: 1, idempotencyKey: randomUUID() };
            expect(await reopened.pruneEntriesAsync(request, context)).toEqual({ deleted: 1, hasMore: false });
            expect(await reopened.pruneEntriesAsync(request, context)).toEqual({ deleted: 1, hasMore: false });
            expect(await reopened.getCollectionStatusAsync(key, context)).toMatchObject({ records: 1, storedRecords: 1, expired: 1 });
        });
        it("bounds the complete encoded MCP response without dropping the unread page tail", async () => {
            const disk = store({ limits: { maxEntryBytes: 2048, maxResponseBytes: 8192 } }), key = location();
            await append(disk, key, Array.from({ length: 20 }, (_, i) => ({ ...row("row-" + i, String(i)), payload: { escaped: "\u0000".repeat(20) } })));
            let cursor: string | undefined, seen = 0;
            do { const page = await disk.queryEntriesAsync({ ...key, ...(cursor ? { cursor } : {}) }, context); seen += page.items.length; expect(Buffer.byteLength(JSON.stringify({ content: [{ type: "text", text: JSON.stringify(page) }], structuredContent: page })) + 128).toBeLessThanOrEqual(8192); cursor = page.nextCursor; expect(seen).toBeLessThanOrEqual(20); } while (cursor);
            expect(seen).toBe(20);
        });
        it("counts collection rows against document namespace quota even when this writer disables collections", async () => {
            const disk = store(), key = location(); await append(disk, key, [row("a", "1")]);
            const sql = await connect()();
            try {
                const original = (await sql.query("SELECT bytes FROM mcp_persistence_collection_entries WHERE ns=? AND collection=?", [key.namespace, key.collection]))[0]!.bytes;
                await sql.query("UPDATE mcp_persistence_collection_entries SET bytes=? WHERE ns=? AND collection=?", [100 * 1024 ** 3, key.namespace, key.collection]);
                try {
                    const disabled = store(false);
                    await expect(disabled.putAsync({ namespace: key.namespace, id: "document", expectedRevision: 0, kind: "test", schemaVersion: "1", payload: {}, references: [], idempotencyKey: randomUUID() }, context)).rejects.toMatchObject({ code: "quota_exceeded" });
                    await expect(disabled.getAsync({ namespace: key.namespace, id: "document" }, context)).rejects.toMatchObject({ code: "not_found" });
                } finally { await sql.query("UPDATE mcp_persistence_collection_entries SET bytes=? WHERE ns=? AND collection=?", [Number(original), key.namespace, key.collection]); }
            } finally { await sql.close(); }
        });
    });
}
