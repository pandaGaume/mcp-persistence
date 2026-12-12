import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import type { Json, IStoreContext } from "../contract/persistence.types.js";
import type {
    CollectionScalar, ICollectionAppend, ICollectionAppendResult, ICollectionEntry, ICollectionEntryInput,
    ICollectionFilter, ICollectionGroup, ICollectionGroups, ICollectionGroupPage, ICollectionKey, ICollectionLimits,
    ICollectionPage, ICollectionPrune, ICollectionPruneResult, ICollectionQuery, ICollectionStatus, IIndexedCollectionOptions,
} from "../contract/collections.types.js";
import { canonical, digest, fail, integer, segment, text } from "../contract/validation.js";

type Input = string | number | null;
type Row = Record<string, Input>;
export interface ICollectionDatabase {
    exec(sql: string): void;
    prepare(sql: string): { get(...args: Input[]): Row | undefined; all(...args: Input[]): Row[]; run(...args: Input[]): unknown };
}
export const COLLECTION_SCHEMA = `
CREATE TABLE IF NOT EXISTS collection_entries(
 ns TEXT NOT NULL,collection TEXT NOT NULL,id TEXT NOT NULL,sortKey TEXT COLLATE BINARY NOT NULL,
 seq INTEGER NOT NULL,storedAtMs INTEGER NOT NULL,payloadHash TEXT NOT NULL,fingerprint TEXT NOT NULL,
 payload TEXT NOT NULL,indexes TEXT NOT NULL,bytes INTEGER NOT NULL,
 PRIMARY KEY(ns,collection,id),UNIQUE(ns,collection,seq));
CREATE INDEX IF NOT EXISTS collection_order ON collection_entries(ns,collection,sortKey COLLATE BINARY,id COLLATE BINARY);
CREATE INDEX IF NOT EXISTS collection_admission ON collection_entries(ns,collection,storedAtMs,id);
CREATE TABLE IF NOT EXISTS collection_indexes(
 ns TEXT NOT NULL,collection TEXT NOT NULL,entryId TEXT NOT NULL,name TEXT NOT NULL,kind TEXT NOT NULL,
 textValue TEXT COLLATE BINARY NOT NULL,numberValue REAL,valueKey TEXT COLLATE BINARY NOT NULL,
 PRIMARY KEY(ns,collection,entryId,name),
 FOREIGN KEY(ns,collection,entryId) REFERENCES collection_entries(ns,collection,id) ON DELETE CASCADE);
CREATE INDEX IF NOT EXISTS collection_index_text ON collection_indexes(ns,collection,name,kind,textValue COLLATE BINARY,entryId);
CREATE INDEX IF NOT EXISTS collection_index_number ON collection_indexes(ns,collection,name,kind,numberValue,entryId);
CREATE INDEX IF NOT EXISTS collection_index_group ON collection_indexes(ns,collection,name,valueKey COLLATE BINARY,entryId);
CREATE TABLE IF NOT EXISTS collection_stats(
 ns TEXT NOT NULL,collection TEXT NOT NULL,seq INTEGER NOT NULL DEFAULT 0,
 accepted INTEGER NOT NULL DEFAULT 0,rejected INTEGER NOT NULL DEFAULT 0,expired INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(ns,collection));
`;
export const DEFAULT_COLLECTION_LIMITS: ICollectionLimits = {
    maxEntriesPerAppend: 1000, maxEntryBytes: 262144, maxAppendBytes: 1048576,
    maxIndexesPerEntry: 512, maxIndexValueBytes: 4096, maxPageSize: 200,
    maxResponseBytes: 1048576, maxIdsPerQuery: 200, maxFilters: 256,
    maxCollectionEntries: 1_000_000, maxCollectionBytes: 1024 ** 3,
};
interface Cursor { query: string; snapshot: number; after: string[]; expires: number }
interface Scalar { kind: string; textValue: string; numberValue: number | null; key: string }
function scalar(value: unknown, maximum: number): Scalar {
    if (typeof value !== "string" && typeof value !== "boolean" && (typeof value !== "number" || !Number.isFinite(value))) fail("invalid_request", "Expected a finite scalar index value");
    if (typeof value === "number" && Number.isInteger(value) && !Number.isSafeInteger(value)) fail("invalid_request", "Unsafe integer index value; use a string");
    if (typeof value === "string") { try { encodeURIComponent(value); } catch { fail("invalid_request", "Invalid Unicode scalar index value"); } }
    const encoded = canonical(value);
    if (Buffer.byteLength(encoded) > maximum) fail("quota_exceeded", "Scalar index value exceeds limit");
    return { kind: typeof value, textValue: typeof value === "string" ? value : String(value), numberValue: typeof value === "number" ? value : typeof value === "boolean" ? Number(value) : null, key: typeof value + ":" + encoded };
}
function boundedText(value: unknown, maximum = 256): string {
    text(value, maximum);
    if (typeof value !== "string" || value.includes("\u0000") || Buffer.byteLength(value) > maximum) fail("invalid_request", "Invalid bounded collection key");
    try { encodeURIComponent(value); } catch { fail("invalid_request", "Invalid Unicode collection key"); }
    return value;
}
type Mutation = <T>(method: string, request: ICollectionKey & { idempotencyKey: string }, context: IStoreContext, action: () => T) => T;

/** Generic append-only collections over the owning persistence SQLite transaction. */
export class SqliteIndexedCollections {
    readonly limits: ICollectionLimits;
    readonly retentionMs: number | null;
    readonly cardinalityLimits: Record<string, number>;
    constructor(
        private readonly db: ICollectionDatabase, private readonly key: Buffer,
        private readonly mutation: Mutation, private readonly durability: ICollectionStatus["durability"],
        options: IIndexedCollectionOptions = {}, private readonly checkNamespaceQuota: (namespace: string) => void = () => {},
    ) {
        if (options.limits !== undefined && (!options.limits || typeof options.limits !== "object" || Array.isArray(options.limits) || Object.keys(options.limits).some(k => !Object.hasOwn(DEFAULT_COLLECTION_LIMITS, k)))) fail("invalid_request", "Unknown or malformed collection limit");
        if (options.cardinalityLimits !== undefined && (!options.cardinalityLimits || typeof options.cardinalityLimits !== "object" || Array.isArray(options.cardinalityLimits))) fail("invalid_request", "Invalid collection cardinality limits");
        this.limits = { ...DEFAULT_COLLECTION_LIMITS, ...options.limits };
        for (const value of Object.values(this.limits)) integer(value, 1);
        if (this.limits.maxEntriesPerAppend > 1000 || this.limits.maxIndexValueBytes > 4096 || this.limits.maxPageSize > 200 || this.limits.maxIdsPerQuery > 200 || this.limits.maxFilters > 256 || this.limits.maxIndexesPerEntry > 512) fail("invalid_request", "Collection limits exceed protocol ceilings");
        this.cardinalityLimits = { ...options.cardinalityLimits };
        if (Object.keys(this.cardinalityLimits).length > 32) fail("invalid_request", "Too many cardinality limits");
        for (const [name, maximum] of Object.entries(this.cardinalityLimits)) { segment(name); integer(maximum, 1); }
        if (this.limits.maxResponseBytes < 1024) fail("invalid_request", "Collection response budget is too small");
        if (this.limits.maxEntryBytes * 4 > this.limits.maxResponseBytes) fail("invalid_request", "Collection entry limit must fit a bounded MCP response");
        this.retentionMs = options.retentionMs === undefined || options.retentionMs === null ? null : integer(options.retentionMs, 1);
    }
    private check(request: ICollectionKey, context: IStoreContext): void {
        segment(request.namespace); segment(request.collection); text(context.subject, 512); context.signal?.throwIfAborted();
    }
    private expiry(): number { return this.retentionMs === null ? -1 : Date.now() - this.retentionMs; }
    private stats(request: ICollectionKey): Row {
        return this.db.prepare("SELECT * FROM collection_stats WHERE ns=? AND collection=?").get(request.namespace, request.collection)
            ?? { seq: 0, accepted: 0, rejected: 0, expired: 0 };
    }
    private ensure(request: ICollectionKey): void {
        this.db.prepare("INSERT OR IGNORE INTO collection_stats(ns,collection) VALUES(?,?)").run(request.namespace, request.collection);
    }
    private normalize(entry: ICollectionEntryInput): { entry: ICollectionEntryInput; payload: string; indexes: string; fingerprint: string; hash: string; bytes: number } {
        if (!entry || typeof entry !== "object") fail("invalid_request", "Collection entry must be an object");
        if (Object.keys(entry).some(k => !["id", "sortKey", "payload", "indexes"].includes(k))) fail("invalid_request", "Unknown collection entry field");
        boundedText(entry.id); boundedText(entry.sortKey);
        if (!entry.indexes || typeof entry.indexes !== "object" || Array.isArray(entry.indexes) || Object.keys(entry.indexes).length > this.limits.maxIndexesPerEntry) fail("invalid_request", "Invalid collection indexes");
        for (const [name, value] of Object.entries(entry.indexes)) { segment(name); scalar(value, this.limits.maxIndexValueBytes); }
        const payload = canonical(entry.payload), indexes = canonical(entry.indexes), fingerprint = digest(entry);
        const bytes = Buffer.byteLength(canonical(entry)) + Object.entries(entry.indexes).reduce((sum, [name, value]) => sum + Buffer.byteLength(name) + Buffer.byteLength(canonical(value)) + 128, 128);
        if (bytes > this.limits.maxEntryBytes) fail("quota_exceeded", "Collection entry exceeds byte limit");
        return { entry, payload, indexes, fingerprint, hash: createHash("sha256").update(payload).digest("hex"), bytes };
    }
    async append(request: ICollectionAppend, context: IStoreContext): Promise<ICollectionAppendResult> {
        this.check(request, context);
        if (!Array.isArray(request.entries) || request.entries.length === 0 || request.entries.length > this.limits.maxEntriesPerAppend) fail("invalid_request", "Invalid collection append count");
        if (Buffer.byteLength(canonical(request)) > this.limits.maxAppendBytes) fail("quota_exceeded", "Append exceeds byte limit");
        const entries = request.entries.map(e => this.normalize(e));
        if (new Set(entries.map(e => e.entry.id)).size !== entries.length) fail("invalid_request", "Duplicate id within append batch");
        try {
            return this.mutation("collections.append", request, context, () => {
                this.ensure(request);
                let sequence = Number(this.stats(request).seq), accepted = 0, duplicates = 0;
                const storedAtMs = Date.now();
                for (const item of entries) {
                    const old = this.db.prepare("SELECT fingerprint FROM collection_entries WHERE ns=? AND collection=? AND id=?").get(request.namespace, request.collection, item.entry.id);
                    if (old) { if (old.fingerprint !== item.fingerprint) fail("idempotency_conflict", "Immutable collection id has different content"); duplicates++; continue; }
                    if (!Number.isSafeInteger(++sequence)) fail("quota_exceeded", "Collection sequence exhausted");
                    this.db.prepare("INSERT INTO collection_entries VALUES(?,?,?,?,?,?,?,?,?,?,?)").run(request.namespace, request.collection, item.entry.id, item.entry.sortKey, sequence, storedAtMs, item.hash, item.fingerprint, item.payload, item.indexes, item.bytes);
                    for (const [name, value] of Object.entries(item.entry.indexes)) {
                        const s = scalar(value, this.limits.maxIndexValueBytes);
                        this.db.prepare("INSERT INTO collection_indexes VALUES(?,?,?,?,?,?,?,?)").run(request.namespace, request.collection, item.entry.id, name, s.kind, s.textValue, s.numberValue, s.key);
                    }
                    accepted++;
                }
                const usage = this.db.prepare("SELECT COUNT(*) AS n,COALESCE(SUM(bytes),0) AS bytes FROM collection_entries WHERE ns=? AND collection=?").get(request.namespace, request.collection)!;
                if (Number(usage.n) > this.limits.maxCollectionEntries || Number(usage.bytes) > this.limits.maxCollectionBytes) fail("quota_exceeded", "Collection storage quota exceeded");
                for (const [name, maximum] of Object.entries(this.cardinalityLimits)) {
                    const distinct = this.db.prepare("SELECT COUNT(DISTINCT i.valueKey) AS n FROM collection_indexes i JOIN collection_entries e ON e.ns=i.ns AND e.collection=i.collection AND e.id=i.entryId WHERE i.ns=? AND i.collection=? AND i.name=? AND e.storedAtMs>?").get(request.namespace, request.collection, name, this.expiry())!;
                    if (Number(distinct.n) > maximum) fail("quota_exceeded", "Collection index cardinality quota exceeded");
                }
                this.db.prepare("UPDATE collection_stats SET seq=?,accepted=accepted+? WHERE ns=? AND collection=?").run(sequence, accepted, request.namespace, request.collection);
                return { accepted, duplicates, sequence };
            });
        } catch (error) {
            // The append transaction rolled back. Count the refused attempt without retaining its payload.
            try {
                this.db.exec("BEGIN IMMEDIATE"); this.ensure(request);
                this.db.prepare("UPDATE collection_stats SET rejected=rejected+? WHERE ns=? AND collection=?").run(request.entries.length, request.namespace, request.collection);
                this.checkNamespaceQuota(request.namespace); this.db.exec("COMMIT");
            } catch { try { this.db.exec("ROLLBACK"); } catch { /* Preserve the original storage error. */ } }
            throw error;
        }
    }
    private filters(filters: readonly ICollectionFilter[] | undefined, values: Input[], alias = "e"): string {
        if (filters === undefined) return "";
        if (!Array.isArray(filters) || filters.length > this.limits.maxFilters) fail("invalid_request", "Too many collection filters");
        return filters.map((filter, index) => {
            if (!filter || !["eq", "gte", "lte"].includes(filter.op)) fail("invalid_request", "Unsupported collection filter");
            segment(filter.index);
            const s = scalar(filter.value, this.limits.maxIndexValueBytes), a = "f" + index;
            const operator = filter.op === "eq" ? "=" : filter.op === "gte" ? ">=" : "<=";
            const field = s.kind === "string" ? "textValue COLLATE BINARY" : "numberValue";
            values.push(filter.index, s.kind, s.kind === "string" ? s.textValue : s.numberValue);
            return ` AND EXISTS(SELECT 1 FROM collection_indexes ${a} WHERE ${a}.ns=${alias}.ns AND ${a}.collection=${alias}.collection AND ${a}.entryId=${alias}.id AND ${a}.name=? AND ${a}.kind=? AND ${a}.${field}${operator}?)`;
        }).join("");
    }
    private where(request: ICollectionQuery, snapshot: number, values: Input[], minimumStoredAt = this.expiry()): string {
        values.push(request.namespace, request.collection, snapshot, minimumStoredAt);
        let sql = "e.ns=? AND e.collection=? AND e.seq<=? AND e.storedAtMs>?";
        if (request.from !== undefined) { boundedText(request.from); values.push(request.from); sql += " AND e.sortKey>=? COLLATE BINARY"; }
        if (request.to !== undefined) { boundedText(request.to); values.push(request.to); sql += " AND e.sortKey<? COLLATE BINARY"; }
        if (request.from !== undefined && request.to !== undefined && Buffer.compare(Buffer.from(request.from), Buffer.from(request.to)) >= 0) fail("invalid_request", "Collection range must have from before to");
        if (request.ids !== undefined) {
            if (!Array.isArray(request.ids) || request.ids.length === 0 || request.ids.length > this.limits.maxIdsPerQuery) fail("invalid_request", "Invalid batch id lookup");
            for (const id of request.ids) values.push(boundedText(id));
            sql += " AND e.id IN (" + request.ids.map(() => "?").join(",") + ")";
        }
        return sql + this.filters(request.filters, values);
    }
    private binding(kind: string, request: object, context: IStoreContext): string {
        const input = { ...request } as Record<string, unknown>; delete input.cursor;
        return digest({ kind, input, subject: context.subject });
    }
    private readCursor(cursor: string | undefined, query: string, request: ICollectionKey): Cursor {
        if (cursor === undefined) return { query, snapshot: Number(this.stats(request).seq), after: [], expires: Date.now() + 900_000 };
        try {
            text(cursor, 16384);
            const [body, tag, extra] = cursor.split(".");
            if (!body || !tag || extra !== undefined) throw new Error();
            const actual = Buffer.from(tag, "base64url"), expected = createHmac("sha256", this.key).update(body).digest();
            if (actual.length !== expected.length || !timingSafeEqual(actual, expected)) throw new Error();
            const result = JSON.parse(Buffer.from(body, "base64url").toString("utf8")) as Cursor;
            if (result.query !== query || result.expires <= Date.now() || !Number.isSafeInteger(result.snapshot) || result.snapshot < 0 || !Array.isArray(result.after) || !result.after.every(v => typeof v === "string")) throw new Error();
            return result;
        } catch { fail("invalid_request", "Invalid, expired or mismatched collection cursor"); }
    }
    private cursor(state: Cursor, after: string[]): string {
        const body = Buffer.from(JSON.stringify({ ...state, after })).toString("base64url");
        return body + "." + createHmac("sha256", this.key).update(body).digest("base64url");
    }
    private limit(value?: number): number { return value === undefined ? Math.min(50, this.limits.maxPageSize) : integer(value, 1, this.limits.maxPageSize); }
    private entry(row: Row, projection: "full" | "ids"): ICollectionEntry {
        return { id: String(row.id), sortKey: String(row.sortKey), sequence: Number(row.seq), storedAtMs: Number(row.storedAtMs), payloadHash: String(row.payloadHash), indexes: JSON.parse(String(row.indexes)) as Record<string, CollectionScalar>, ...(projection === "full" ? { payload: JSON.parse(String(row.payload)) as Json } : {}) };
    }
    private fitsResponse(value: unknown): boolean {
        const result = { content: [{ type: "text", text: JSON.stringify(value) }], structuredContent: value };
        return Buffer.byteLength(JSON.stringify(result)) + 128 <= this.limits.maxResponseBytes;
    }
    async query(request: ICollectionQuery, context: IStoreContext): Promise<ICollectionPage> {
        this.check(request, context);
        if (request.order !== undefined && request.order !== "asc" && request.order !== "desc") fail("invalid_request", "Invalid collection order");
        if (request.projection !== undefined && request.projection !== "full" && request.projection !== "ids") fail("invalid_request", "Invalid collection projection");
        const projection = request.projection ?? "full", limit = this.limit(request.limit);
        const state = this.readCursor(request.cursor, this.binding("query", request, context), request), values: Input[] = [];
        let where = this.where(request, state.snapshot, values);
        const direction = request.order === "desc" ? "DESC" : "ASC", operator = direction === "DESC" ? "<" : ">";
        if (state.after.length) { if (state.after.length !== 2) fail("invalid_request", "Invalid query cursor"); where += ` AND (e.sortKey${operator}? COLLATE BINARY OR(e.sortKey=? COLLATE BINARY AND e.id${operator}? COLLATE BINARY))`; values.push(state.after[0]!, state.after[0]!, state.after[1]!); }
        const columns = projection === "ids" ? "e.id,e.sortKey,e.seq,e.storedAtMs,e.payloadHash,e.indexes" : "e.*";
        const rows = this.db.prepare(`SELECT ${columns} FROM collection_entries e WHERE ${where} ORDER BY e.sortKey COLLATE BINARY ${direction},e.id COLLATE BINARY ${direction} LIMIT ?`).all(...values, limit + 1);
        const items: ICollectionEntry[] = []; let bytes = 512;
        for (const row of rows.slice(0, limit)) {
            const item = this.entry(row, projection), size = Buffer.byteLength(canonical(item)) * 3 + 128;
            if (bytes + size > this.limits.maxResponseBytes) { if (!items.length) fail("quota_exceeded", "Collection entry exceeds response limit"); break; }
            items.push(item); bytes += size;
        }
        while (true) {
            const last = items.at(-1), hasMore = rows.length > items.length;
            const result = { items, snapshotSequence: state.snapshot, ...(hasMore && last ? { nextCursor: this.cursor(state, [last.sortKey, last.id]) } : {}) };
            if (this.fitsResponse(result)) return result;
            if (items.length <= 1) fail("quota_exceeded", "Collection entry exceeds response limit");
            items.pop();
        }
    }
    async groups(request: ICollectionGroups, context: IStoreContext): Promise<ICollectionGroupPage> {
        this.check(request, context); segment(request.groupBy);
        if (request.timeIndex !== undefined) segment(request.timeIndex);
        if (request.sampleIndexes !== undefined && (!Array.isArray(request.sampleIndexes) || request.sampleIndexes.length > 128)) fail("invalid_request", "Too many sample indexes");
        for (const name of request.sampleIndexes ?? []) segment(name);
        const limit = this.limit(request.limit), state = this.readCursor(request.cursor, this.binding("groups", request, context), request), values: Input[] = [];
        const minimumStoredAt = this.expiry();
        let where = this.where(request, state.snapshot, values, minimumStoredAt);
        values.push(request.groupBy);
        where += " AND g.name=?";
        if (state.after.length) { if (state.after.length !== 1) fail("invalid_request", "Invalid groups cursor"); where += " AND g.valueKey>? COLLATE BINARY"; values.push(state.after[0]!); }
        const keys = this.db.prepare(`SELECT DISTINCT g.valueKey FROM collection_entries e JOIN collection_indexes g ON g.ns=e.ns AND g.collection=e.collection AND g.entryId=e.id WHERE ${where} ORDER BY g.valueKey COLLATE BINARY LIMIT ?`).all(...values, limit + 1);
        const items: ICollectionGroup[] = []; let responseBytes = 512;
        for (const keyRow of keys.slice(0, limit)) {
            const params: Input[] = [], base = this.where(request, state.snapshot, params, minimumStoredAt);
            params.push(request.groupBy, keyRow.valueKey!);
            const groupWhere = base + " AND g.name=? AND g.valueKey=?";
            const matching = this.db.prepare(`SELECT COUNT(*) AS n FROM collection_entries e JOIN collection_indexes g ON g.ns=e.ns AND g.collection=e.collection AND g.entryId=e.id WHERE ${groupWhere}`).get(...params)!;
            const extra = request.timeIndex === undefined ? "" : " LEFT JOIN collection_indexes t ON t.ns=e.ns AND t.collection=e.collection AND t.entryId=e.id AND t.name=?";
            const sampleParams: Input[] = request.timeIndex === undefined ? [] : [request.timeIndex];
            const sample = this.db.prepare(`SELECT e.indexes FROM collection_entries e JOIN collection_indexes g ON g.ns=e.ns AND g.collection=e.collection AND g.entryId=e.id ${extra} WHERE ${groupWhere} ORDER BY ${request.timeIndex === undefined ? "e.seq" : "t.textValue COLLATE BINARY"} DESC,e.seq DESC LIMIT 1`).get(...sampleParams, ...params)!;
            const indexes = JSON.parse(String(sample.indexes)) as Record<string, CollectionScalar>, samples: Record<string, CollectionScalar> = Object.create(null) as Record<string, CollectionScalar>;
            for (const name of request.sampleIndexes ?? []) if (Object.hasOwn(indexes, name)) samples[name] = indexes[name]!;
            let range: { first?: CollectionScalar; last?: CollectionScalar } = {};
            if (request.timeIndex !== undefined) {
                const kinds = this.db.prepare("SELECT DISTINCT t.kind FROM collection_entries e JOIN collection_indexes g ON g.ns=e.ns AND g.collection=e.collection AND g.entryId=e.id JOIN collection_indexes t ON t.ns=e.ns AND t.collection=e.collection AND t.entryId=e.id AND t.name=? WHERE " + groupWhere).all(request.timeIndex, ...params);
                if (kinds.some(row => row.kind !== "string")) fail("unsupported_format", "Group timeIndex requires consistently ordered string values");
                const timeParams: Input[] = [request.timeIndex, ...params];
                const bounds = this.db.prepare(`SELECT MIN(t.textValue COLLATE BINARY) AS first,MAX(t.textValue COLLATE BINARY) AS last FROM collection_entries e JOIN collection_indexes g ON g.ns=e.ns AND g.collection=e.collection AND g.entryId=e.id JOIN collection_indexes t ON t.ns=e.ns AND t.collection=e.collection AND t.entryId=e.id AND t.name=? WHERE ${groupWhere}`).get(...timeParams)!;
                if (bounds.first !== null) range = { first: String(bounds.first), last: String(bounds.last) };
            }
            const encoded = String(keyRow.valueKey), value = JSON.parse(encoded.slice(encoded.indexOf(":") + 1)) as CollectionScalar;
            const item: ICollectionGroup = { value, count: Number(matching.n), ...range, samples }, size = Buffer.byteLength(canonical(item)) * 3 + 128;
            if (responseBytes + size > this.limits.maxResponseBytes) { if (!items.length) fail("quota_exceeded", "Group exceeds response limit"); break; }
            items.push(item); responseBytes += size;
        }
        while (true) {
            const result = { items, snapshotSequence: state.snapshot, ...(keys.length > items.length && items.length ? { nextCursor: this.cursor(state, [String(keys[items.length - 1]!.valueKey)]) } : {}) };
            if (this.fitsResponse(result)) return result;
            if (items.length <= 1) fail("quota_exceeded", "Collection group exceeds response limit");
            items.pop();
        }
    }
    async status(request: ICollectionKey & { filters?: readonly ICollectionFilter[] }, context: IStoreContext): Promise<ICollectionStatus> {
        this.check(request, context);
        const stats = this.stats(request), values: Input[] = [], allValues: Input[] = [], cutoff = this.expiry();
        const where = this.where(request, Number(stats.seq), values, cutoff);
        const allWhere = this.where(request, Number(stats.seq), allValues, -1);
        const row = this.db.prepare("SELECT COUNT(*) AS n,COALESCE(SUM(e.bytes),0) AS bytes FROM collection_entries e WHERE " + where).get(...values)!;
        const stored = this.db.prepare("SELECT COUNT(*) AS n,COALESCE(SUM(e.bytes),0) AS bytes FROM collection_entries e WHERE " + allWhere).get(...allValues)!;
        const filtered = request.filters !== undefined && request.filters.length > 0;
        return { supported: true, contract: "persistence.collections.v1", durability: this.durability,
            records: Number(row.n), bytes: Number(row.bytes), storedRecords: Number(stored.n), storedBytes: Number(stored.bytes),
            accepted: filtered ? Number(row.n) : Number(stats.accepted), rejected: filtered ? 0 : Number(stats.rejected),
            expired: (filtered ? 0 : Number(stats.expired)) + Number(stored.n) - Number(row.n),
            counterScope: filtered ? "filtered-retained" : "collection-lifetime",
            sequence: Number(stats.seq), retentionMs: this.retentionMs, limits: { ...this.limits }, cardinalityLimits: { ...this.cardinalityLimits } };
    }
    async prune(request: ICollectionPrune, context: IStoreContext): Promise<ICollectionPruneResult> {
        this.check(request, context); integer(request.beforeStoredAtMs);
        const limit = this.limit(request.limit), cutoff = Math.min(request.beforeStoredAtMs, this.retentionMs === null ? Date.now() : this.expiry());
        return this.mutation("collections.prune", request, context, () => {
            this.ensure(request);
            const rows = this.db.prepare("SELECT id FROM collection_entries WHERE ns=? AND collection=? AND storedAtMs<=? ORDER BY storedAtMs,id LIMIT ?").all(request.namespace, request.collection, cutoff, limit + 1);
            for (const row of rows.slice(0, limit)) this.db.prepare("DELETE FROM collection_entries WHERE ns=? AND collection=? AND id=?").run(request.namespace, request.collection, row.id!);
            this.db.prepare("UPDATE collection_stats SET expired=expired+? WHERE ns=? AND collection=?").run(Math.min(rows.length, limit), request.namespace, request.collection);
            return { deleted: Math.min(rows.length, limit), hasMore: rows.length > limit };
        });
    }
}