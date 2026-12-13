import { createHash } from "node:crypto";
import type { ICollectionLimits, IIndexedCollectionOptions, ICollectionCapabilities, ICollectionEntryInput } from "./collections.types.js";
import { canonical, digest, fail, integer, segment, text } from "./validation.js";
export const DEFAULT_COLLECTION_LIMITS: ICollectionLimits = {
    maxEntriesPerAppend: 1000, maxEntryBytes: 262144, maxAppendBytes: 1048576,
    maxIndexesPerEntry: 512, maxIndexValueBytes: 4096, maxPageSize: 200,
    maxResponseBytes: 1048576, maxIdsPerQuery: 200, maxFilters: 256,
    maxCollectionEntries: 1_000_000, maxCollectionBytes: 1024 ** 3,
};
export interface CollectionScalarIndex { kind: string; textValue: string; numberValue: number | null; key: string }
export function collectionScalar(value: unknown, maximum: number): CollectionScalarIndex {
    if (typeof value !== "string" && typeof value !== "boolean" && (typeof value !== "number" || !Number.isFinite(value))) fail("invalid_request", "Expected a finite scalar index value");
    if (typeof value === "number" && Number.isInteger(value) && !Number.isSafeInteger(value)) fail("invalid_request", "Unsafe integer index value; use a string");
    if (typeof value === "string") { try { encodeURIComponent(value); } catch { fail("invalid_request", "Invalid Unicode scalar index value"); } }
    const encoded = canonical(value);
    if (Buffer.byteLength(encoded) > maximum) fail("quota_exceeded", "Scalar index value exceeds limit");
    return { kind: typeof value, textValue: typeof value === "string" ? value : String(value), numberValue: typeof value === "number" ? value : typeof value === "boolean" ? Number(value) : null, key: typeof value + ":" + encoded };
}
export function boundedCollectionText(value: unknown, maximum = 256): string {
    text(value, maximum);
    if (typeof value !== "string" || value.includes("\u0000") || Buffer.byteLength(value) > maximum) fail("invalid_request", "Invalid bounded collection key");
    try { encodeURIComponent(value); } catch { fail("invalid_request", "Invalid Unicode collection key"); }
    return value;
}
export function normalizeCollectionOptions(options: IIndexedCollectionOptions = {}) {
        if (options.limits !== undefined && (!options.limits || typeof options.limits !== "object" || Array.isArray(options.limits) || Object.keys(options.limits).some(k => !Object.hasOwn(DEFAULT_COLLECTION_LIMITS, k)))) fail("invalid_request", "Unknown or malformed collection limit");
        if (options.cardinalityLimits !== undefined && (!options.cardinalityLimits || typeof options.cardinalityLimits !== "object" || Array.isArray(options.cardinalityLimits))) fail("invalid_request", "Invalid collection cardinality limits");
        const limits = { ...DEFAULT_COLLECTION_LIMITS, ...options.limits };
        for (const value of Object.values(limits)) integer(value, 1);
        if (limits.maxEntriesPerAppend > 1000 || limits.maxIndexValueBytes > 4096 || limits.maxPageSize > 200 || limits.maxIdsPerQuery > 200 || limits.maxFilters > 256 || limits.maxIndexesPerEntry > 512) fail("invalid_request", "Collection limits exceed protocol ceilings");
        const cardinalityLimits = { ...options.cardinalityLimits };
        if (Object.keys(cardinalityLimits).length > 32) fail("invalid_request", "Too many cardinality limits");
        for (const [name, maximum] of Object.entries(cardinalityLimits)) { segment(name); integer(maximum, 1); }
        if (limits.maxResponseBytes < 1024) fail("invalid_request", "Collection response budget is too small");
        if (limits.maxEntryBytes * 4 > limits.maxResponseBytes) fail("invalid_request", "Collection entry limit must fit a bounded MCP response");
        const retentionMs = options.retentionMs === undefined || options.retentionMs === null ? null : integer(options.retentionMs, 1);
        return { limits, retentionMs, cardinalityLimits };
}
export function collectionCapabilities(options: false | IIndexedCollectionOptions): ICollectionCapabilities {
    return options === false ? { supported: false } : { supported: true, contract: "persistence.collections.v1", ...normalizeCollectionOptions(options) };
}
export function normalizeCollectionEntry(entry: ICollectionEntryInput, limits: ICollectionLimits): { entry: ICollectionEntryInput; payload: string; indexes: string; fingerprint: string; hash: string; bytes: number } {
        if (!entry || typeof entry !== "object") fail("invalid_request", "Collection entry must be an object");
        if (Object.keys(entry).some(k => !["id", "sortKey", "payload", "indexes"].includes(k))) fail("invalid_request", "Unknown collection entry field");
        boundedCollectionText(entry.id); boundedCollectionText(entry.sortKey);
        if (!entry.indexes || typeof entry.indexes !== "object" || Array.isArray(entry.indexes) || Object.keys(entry.indexes).length > limits.maxIndexesPerEntry) fail("invalid_request", "Invalid collection indexes");
        for (const [name, value] of Object.entries(entry.indexes)) { segment(name); collectionScalar(value, limits.maxIndexValueBytes); }
        const payload = canonical(entry.payload), indexes = canonical(entry.indexes), fingerprint = digest(entry);
        const bytes = Buffer.byteLength(canonical(entry)) + Object.entries(entry.indexes).reduce((sum, [name, value]) => sum + Buffer.byteLength(name) + Buffer.byteLength(canonical(value)) + 128, 128);
        if (bytes > limits.maxEntryBytes) fail("quota_exceeded", "Collection entry exceeds byte limit");
        return { entry, payload, indexes, fingerprint, hash: createHash("sha256").update(payload).digest("hex"), bytes };
}
