import { afterEach, describe, expect, it, vi } from "vitest";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve, sep } from "node:path";
import { ToolSupport } from "@cyanmycelium/mcp-core";
import { SqlitePersistenceStore, SqlDocumentStore, PersistenceSlotStore, PERSISTENCE_OPERATIONS, type IPersistenceStore, type IPersistenceCapabilities } from "../src/index.js";
import type { ISqlSession } from "../src/sql/sql.connection.js";

const context = { subject: "trusted-test" };
const cleanup: (() => void | Promise<void>)[] = [];
afterEach(async () => { for (const action of cleanup.splice(0).reverse()) await action(); });
function sqlite(collections = false, retentionMs?: number): SqlitePersistenceStore {
    const directory = mkdtempSync(join(tmpdir(), "persistence-support-"));
    cleanup.push(() => { if (!resolve(directory).startsWith(resolve(tmpdir()) + sep + "persistence-support-")) throw new Error("Unsafe cleanup path"); rmSync(directory, { recursive: true, force: true }); });
    const store = new SqlitePersistenceStore({ directory, allowFileSyncOnly: process.platform === "win32", collections: collections ? {} : false, ...(retentionMs === undefined ? {} : { retentionMs }) });
    cleanup.push(() => store.closeAsync()); return store;
}
const targetRequest = { namespace: "sample", id: "record", databaseId: "foreign" };

describe("uniform operation and target support", () => {
    it("reflects SQLite configuration with the native Core enum and protects its default target", async () => {
        const disabled = sqlite(), enabled = sqlite(true, 0);
        expect(await disabled.getSupportAsync("get")).toEqual({ operation: "get", databaseId: "default", isSupport: true, support: ToolSupport.Full });
        expect(await disabled.getSupportAsync("collections.query")).toMatchObject({ isSupport: false, support: ToolSupport.None, reason: "collections-disabled" });
        expect(await disabled.getSupportAsync("purge.document")).toMatchObject({ isSupport: false, reason: "retention-disabled" });
        expect(await enabled.getSupportAsync("purge.artifact")).toMatchObject({ isSupport: true, support: ToolSupport.Partial });
        expect(await enabled.isSupport("collections.append", { databaseId: "default" })).toBe(true);
        expect(Object.keys((await enabled.getCapabilitiesAsync()).operations!)).toEqual([...PERSISTENCE_OPERATIONS]);
        await expect(enabled.getCapabilitiesAsync(undefined, { databaseId: "foreign" })).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(enabled.getAsync(targetRequest, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(enabled.listAsync({ namespace: "sample", databaseId: "foreign" }, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(Promise.resolve().then(() => enabled.queryEntriesAsync({ namespace: "sample", collection: "rows", databaseId: "foreign" }, context))).rejects.toMatchObject({ code: "operation_not_supported" });
        const bytes = { [Symbol.asyncIterator]: vi.fn(async function* () { yield new Uint8Array([1]); }) };
        await expect(enabled.writeArtifactAsync({ namespace: "sample", uploadId: "upload", databaseId: "foreign", bytes }, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        expect(bytes[Symbol.asyncIterator]).not.toHaveBeenCalled();
    });
    it.each(["postgresql", "mysql"] as const)("describes %s and refuses unsupported operations without connecting or consuming bytes", async driver => {
        const connect = vi.fn(async (): Promise<ISqlSession> => { throw new Error("Unexpected I/O"); });
        const store: IPersistenceStore = new SqlDocumentStore(driver, connect, Infinity, "archive");
        const capabilities = await store.getCapabilitiesAsync(undefined, { databaseId: "archive" });
        expect(capabilities).toMatchObject({ target: { databaseId: "archive", driver }, durability: "server-configured", limits: { maxArtifactBytes: 0 }, collections: { supported: false } });
        expect(await store.isSupport("put")).toBe(true);
        expect(await store.getSupportAsync("put")).toMatchObject({ support: ToolSupport.Partial, reason: "document-references-only" });
        expect(await store.isSupport("beginArtifact")).toBe(false);
        expect(await store.isSupport("purge.document")).toBe(false);
        expect((await store.getCapabilitiesAsync(undefined, { databaseId: "default" })).target?.databaseId).toBe("archive");
        expect(await store.getSupportAsync("get", { databaseId: "default" })).toMatchObject({ databaseId: "archive", isSupport: true });
        await expect(store.getAsync(targetRequest, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(store.getSupportAsync("invented" as "get")).rejects.toMatchObject({ code: "invalid_request" });
        await expect(store.getArtifactAsync({ namespace: "sample", id: "artifact" }, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(store.putAsync({ namespace: "sample", id: "record", expectedRevision: 0, kind: "sample", schemaVersion: "1", payload: {}, references: [{ type: "artifact", namespace: "sample", id: "artifact" }], idempotencyKey: "artifact-ref" }, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(store.inspectUploadAsync("sample", "upload", context)).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(store.queryEntriesAsync({ namespace: "sample", collection: "rows" }, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(store.purgeAsync({ namespace: "sample", target: { type: "artifact", id: "artifact" }, idempotencyKey: "one" }, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        await expect(store.purgeAsync({ namespace: "sample", target: { type: "document", id: "record", revision: 1 }, idempotencyKey: "two" }, context)).rejects.toMatchObject({ code: "retention_blocked" });
        const bytes = { [Symbol.asyncIterator]: vi.fn(async function* () { yield new Uint8Array([1]); }) };
        await expect(store.writeArtifactAsync({ namespace: "sample", uploadId: "upload", bytes }, context)).rejects.toMatchObject({ code: "operation_not_supported" });
        expect(bytes[Symbol.asyncIterator]).not.toHaveBeenCalled(); expect(connect).not.toHaveBeenCalled();
    });
    it("binds SQL cursors to aliases even when the aliases share a database key", async () => {
        const query = vi.fn(async (sql: string): Promise<Record<string, unknown>[]> => {
            if (sql.includes("WHERE id=?") && sql.startsWith("SELECT value")) return [{ value: sql.includes("cursor-key") ? "ab".repeat(32) : "1" }];
            if (sql.startsWith("SELECT value")) return [{ value: "1" }];
            if (sql.startsWith("SELECT r.document")) return [{ document: JSON.stringify({ id: "a" }) }, { document: JSON.stringify({ id: "b" }) }];
            return [];
        });
        // Both stores intentionally receive the same persisted key, as two aliases for one SQL database do.
        const connect = async (): Promise<ISqlSession> => ({ query: async (sql, values) => {
            if (sql === "SELECT value FROM mcp_persistence_meta WHERE id=?") return [{ value: values?.[0] === "cursor-key" ? "ab".repeat(32) : "1" }];
            return query(sql);
        }, close: async () => {} });
        const first = new SqlDocumentStore("postgresql", connect, Infinity, "first"), second = new SqlDocumentStore("postgresql", connect, Infinity, "second");
        const page = await first.listAsync({ namespace: "sample", limit: 1 }, context);
        expect(page.nextCursor).toBeTruthy();
        await expect(second.listAsync({ namespace: "sample", limit: 1, cursor: page.nextCursor }, context)).rejects.toMatchObject({ code: "invalid_request" });
    });
    it("keeps remote collections conservative until discovery and verifies target-bound support replies", async () => {
        const local = sqlite(true), capabilities: IPersistenceCapabilities = await local.getCapabilitiesAsync();
        const call = vi.fn(async (name: string, args: Record<string, unknown>) => ({ structuredContent: name === "persistence.capabilities" ? capabilities : name === "persistence.isSupport" ? { operation: args.operation, databaseId: "default", isSupport: true, support: ToolSupport.Full } : { items: [], snapshotSequence: 0 } }));
        const store = new PersistenceSlotStore("remote", { callTool: call });
        expect(store.collectionsEnabled).toBe(false);
        await store.getCapabilitiesAsync(); expect(store.collectionsEnabled).toBe(true);
        expect(await store.isSupport("get")).toBe(true);
        expect(await store.getSupportAsync("readArtifact")).toMatchObject({ isSupport: false, support: ToolSupport.None, reason: "transfer-not-configured" });
        expect(store.getCapabilitiesSnapshot().operations?.writeArtifact).toMatchObject({ isSupport: false, reason: "transfer-not-configured" });
        const withTransfer = new PersistenceSlotStore("remote-transfer", { callTool: call }, { baseUrl: "http://127.0.0.1:12345" });
        expect((await withTransfer.getCapabilitiesAsync()).operations?.readArtifact).toMatchObject({ isSupport: true, support: ToolSupport.Full });
        expect(await withTransfer.isSupport("writeArtifact")).toBe(true);
        expect(capabilities.operations?.readArtifact).toMatchObject({ isSupport: true, support: ToolSupport.Full });
        const customCapabilities = { ...capabilities, target: { databaseId: "default", driver: "custom_engine" } };
        const custom = new PersistenceSlotStore("custom", { callTool: async () => ({ structuredContent: customCapabilities }) });
        expect((await custom.getCapabilitiesAsync()).target?.driver).toBe("custom_engine");
        const malformed = new PersistenceSlotStore("malformed", { callTool: async () => ({ structuredContent: { ...customCapabilities, target: { databaseId: "default", driver: "../private" } } }) });
        await expect(malformed.getCapabilitiesAsync()).rejects.toMatchObject({ code: "integrity_error", message: "Invalid capabilities driver identifier" });
        await expect(store.getSupportAsync("get", { databaseId: "other" })).rejects.toMatchObject({ code: "integrity_error" });
        await store.queryEntriesAsync({ namespace: "sample", collection: "rows", databaseId: "default" }, context);
        expect(call).toHaveBeenLastCalledWith("persistence.collections.query", { namespace: "sample", collection: "rows", databaseId: "default" });
        expect(JSON.stringify(call.mock.calls)).not.toContain(context.subject);
    });
});
