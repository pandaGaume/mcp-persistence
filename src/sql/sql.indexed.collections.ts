import { createHmac, timingSafeEqual } from "node:crypto";
import type { Json, IStoreContext } from "../contract/persistence.types.js";
import type { CollectionScalar, ICollectionAppend, ICollectionAppendResult, ICollectionEntry, ICollectionFilter, ICollectionGroup, ICollectionGroups, ICollectionGroupPage, ICollectionKey, ICollectionLimits, ICollectionPage, ICollectionPrune, ICollectionPruneResult, ICollectionQuery, ICollectionStatus, IIndexedCollectionOptions } from "../contract/collections.types.js";
import { boundedCollectionText, collectionScalar, normalizeCollectionEntry, normalizeCollectionOptions } from "../contract/collection.validation.js";
import { canonical, digest, fail, integer, segment, text } from "../contract/validation.js";
import type { ISqlSession } from "./sql.connection.js";

type Input = string | number | boolean | null;
type Row = Record<string, unknown>;
type MutationRequest = ICollectionKey & { idempotencyKey: string };
export interface ISqlCollectionOwner {
    readonly databaseId: string;
    key(): Buffer;
    read<T>(context: IStoreContext, action: (db: ISqlSession) => Promise<T>): Promise<T>;
    mutate<T>(method: string, request: MutationRequest, context: IStoreContext, action: (db: ISqlSession) => Promise<T>, beforeReplay?: (db: ISqlSession) => Promise<void>): Promise<T>;
    write<T>(context: IStoreContext, action: (db: ISqlSession) => Promise<T>): Promise<T>;
    quota(db: ISqlSession, namespace: string, pendingBytes?: number): Promise<void>;
}
interface Cursor { query: string; snapshot: number; after: string[]; expires: number }
const ENTRIES = "mcp_persistence_collection_entries", INDEXES = "mcp_persistence_collection_indexes", STATS = "mcp_persistence_collection_stats";
function numeric(value: unknown): number { const n = Number(value); if (!Number.isSafeInteger(n) || n < 0) fail("integrity_error", "Invalid SQL collection counter"); return n; }
function binaryText(value: unknown): string { return Buffer.isBuffer(value) ? value.toString("utf8") : typeof value === "string" ? value : fail("integrity_error", "Invalid SQL binary value"); }
function hex(value: string): string { return Buffer.from(value, "utf8").toString("hex"); }

/** Indexed collections share the owning store's connection, transaction, lock, quota and replay ledger. */
export class SqlIndexedCollections {
    readonly limits: ICollectionLimits;
    readonly retentionMs: number | null;
    readonly cardinalityLimits: Record<string, number>;
    private readonly policy: string;
    constructor(private readonly driver: "postgresql" | "mysql", private readonly owner: ISqlCollectionOwner, options: IIndexedCollectionOptions) {
        const normalized = normalizeCollectionOptions(options);
        this.limits = normalized.limits; this.retentionMs = normalized.retentionMs; this.cardinalityLimits = normalized.cardinalityLimits;
        this.policy = canonical(normalized);
    }
    private get bin(): string { return this.driver === "postgresql" ? "decode(?, 'hex')" : "UNHEX(?)"; }
    async initializeSchema(db: ISqlSession): Promise<void> {
        const mysql = this.driver === "mysql", suffix = mysql ? " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin" : "";
        const key = mysql ? "VARBINARY(256)" : "BYTEA", scalar = mysql ? "VARBINARY(4096)" : "BYTEA", valueKey = mysql ? "VARBINARY(4112)" : "BYTEA", large = mysql ? "LONGTEXT" : "TEXT";
        await db.query(`CREATE TABLE IF NOT EXISTS ${ENTRIES} (ns VARCHAR(128) NOT NULL,collection VARCHAR(128) NOT NULL,id ${key} NOT NULL,sort_key ${key} NOT NULL,seq BIGINT NOT NULL,stored_at_ms BIGINT NOT NULL,payload_hash VARCHAR(64) NOT NULL,fingerprint VARCHAR(64) NOT NULL,payload ${large} NOT NULL,indexes_json ${large} NOT NULL,bytes BIGINT NOT NULL,PRIMARY KEY(ns,collection,id),UNIQUE(ns,collection,seq)${mysql ? ",KEY mcp_collection_order(ns,collection,sort_key,id),KEY mcp_collection_admission(ns,collection,stored_at_ms,id)" : ""})${suffix}`);
        await db.query(`CREATE TABLE IF NOT EXISTS ${INDEXES} (ns VARCHAR(128) NOT NULL,collection VARCHAR(128) NOT NULL,entry_id ${key} NOT NULL,name VARCHAR(128) NOT NULL,kind VARCHAR(16) NOT NULL,text_value ${scalar} NOT NULL,number_value ${mysql ? "DOUBLE" : "DOUBLE PRECISION"},value_key ${valueKey} NOT NULL,PRIMARY KEY(ns,collection,entry_id,name),FOREIGN KEY(ns,collection,entry_id) REFERENCES ${ENTRIES}(ns,collection,id) ON DELETE CASCADE${mysql ? ",KEY mcp_collection_text(ns,collection,name,kind,text_value(256)),KEY mcp_collection_number(ns,collection,name,kind,number_value),KEY mcp_collection_group(ns,collection,name,value_key(256))" : ""})${suffix}`);
        await db.query(`CREATE TABLE IF NOT EXISTS ${STATS} (ns VARCHAR(128) NOT NULL,collection VARCHAR(128) NOT NULL,seq BIGINT NOT NULL DEFAULT 0,accepted BIGINT NOT NULL DEFAULT 0,rejected BIGINT NOT NULL DEFAULT 0,expired BIGINT NOT NULL DEFAULT 0,policy ${large} NOT NULL,PRIMARY KEY(ns,collection))${suffix}`);
        if (!mysql) for (const [name, table, columns] of [
            ["mcp_collection_order", ENTRIES, "ns,collection,sort_key,id"], ["mcp_collection_admission", ENTRIES, "ns,collection,stored_at_ms,id"],
            ["mcp_collection_text", INDEXES, "ns,collection,name,kind,substring(text_value from 1 for 256)"],
            ["mcp_collection_number", INDEXES, "ns,collection,name,kind,number_value"],
            ["mcp_collection_group", INDEXES, "ns,collection,name,substring(value_key from 1 for 256)"],
        ]) await db.query(`CREATE INDEX IF NOT EXISTS ${name} ON ${table} (${columns})`);
    }
    private check(request: ICollectionKey, context: IStoreContext): void { segment(request.namespace); segment(request.collection); text(context.subject, 512); context.signal?.throwIfAborted(); }
    private async clock(db: ISqlSession): Promise<number> {
        const expression = this.driver === "postgresql" ? "FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)" : "FLOOR(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000)";
        return numeric((await db.query(`SELECT ${expression} AS now_ms`))[0]?.now_ms);
    }
    private expiry(now: number): number { return this.retentionMs === null ? -1 : now - this.retentionMs; }
    private async stats(db: ISqlSession, r: ICollectionKey): Promise<Row> {
        const row = (await db.query(`SELECT * FROM ${STATS} WHERE ns=? AND collection=?`, [r.namespace, r.collection]))[0];
        if (row && row.policy !== this.policy) fail("invalid_request", "Collection operator policy differs from its persisted policy");
        return row ?? { seq: 0, accepted: 0, rejected: 0, expired: 0 };
    }
    private async ensure(db: ISqlSession, r: ICollectionKey): Promise<Row> {
        const insert = this.driver === "postgresql" ? `INSERT INTO ${STATS}(ns,collection,policy) VALUES(?,?,?) ON CONFLICT(ns,collection) DO NOTHING` : `INSERT IGNORE INTO ${STATS}(ns,collection,policy) VALUES(?,?,?)`;
        await db.query(insert, [r.namespace, r.collection, this.policy]); return this.stats(db, r);
    }
    async append(request: ICollectionAppend, context: IStoreContext): Promise<ICollectionAppendResult> {
        this.check(request, context);
        if (!Array.isArray(request.entries) || !request.entries.length || request.entries.length > this.limits.maxEntriesPerAppend) fail("invalid_request", "Invalid collection append count");
        if (Buffer.byteLength(canonical(request)) > this.limits.maxAppendBytes) fail("quota_exceeded", "Append exceeds byte limit");
        const entries = request.entries.map(e => normalizeCollectionEntry(e, this.limits));
        if (new Set(entries.map(e => e.entry.id)).size !== entries.length) fail("invalid_request", "Duplicate id within append batch");
        try {
            return await this.owner.mutate("collections.append", request, context, async db => {
                const stats = await this.ensure(db, request), now = await this.clock(db);
                let sequence = numeric(stats.seq), accepted = 0, duplicates = 0;
                const oldRows = await db.query(`SELECT id,fingerprint FROM ${ENTRIES} WHERE ns=? AND collection=? AND id IN (${entries.map(() => this.bin).join(",")})`, [request.namespace, request.collection, ...entries.map(item => hex(item.entry.id))]);
                const oldIds = new Map(oldRows.map(row => [binaryText(row.id), String(row.fingerprint)]));
                const pending: Input[][] = [], indexRows: Input[][] = [];
                for (const item of entries) {
                    const old = oldIds.get(item.entry.id);
                    if (old !== undefined) { if (old !== item.fingerprint) fail("idempotency_conflict", "Immutable collection id has different content"); duplicates++; continue; }
                    if (!Number.isSafeInteger(++sequence)) fail("quota_exceeded", "Collection sequence exhausted");
                    pending.push([request.namespace, request.collection, hex(item.entry.id), hex(item.entry.sortKey), sequence, now, item.hash, item.fingerprint, item.payload, item.indexes, item.bytes]);
                    for (const [name, value] of Object.entries(item.entry.indexes)) {
                        const scalar = collectionScalar(value, this.limits.maxIndexValueBytes);
                        indexRows.push([request.namespace, request.collection, hex(item.entry.id), name, scalar.kind, hex(scalar.textValue), scalar.numberValue, hex(scalar.key)]);
                    }
                    accepted++;
                }
                // Bound each SQL statement as well as the outer MCP append; no per-index network round trip.
                for (let offset = 0; offset < pending.length; offset += 500) {
                    const batch = pending.slice(offset, offset + 500);
                    await db.query(`INSERT INTO ${ENTRIES}(ns,collection,id,sort_key,seq,stored_at_ms,payload_hash,fingerprint,payload,indexes_json,bytes) VALUES ${batch.map(() => `(?,?,${this.bin},${this.bin},?,?,?,?,?,?,?)`).join(",")}`, batch.flat());
                }
                for (let offset = 0; offset < indexRows.length; offset += 500) {
                    const batch = indexRows.slice(offset, offset + 500);
                    await db.query(`INSERT INTO ${INDEXES}(ns,collection,entry_id,name,kind,text_value,number_value,value_key) VALUES ${batch.map(() => `(?,?,${this.bin},?,?,${this.bin},?,${this.bin})`).join(",")}`, batch.flat());
                }
                const usage = (await db.query(`SELECT COUNT(*) AS n,COALESCE(SUM(bytes),0) AS bytes FROM ${ENTRIES} WHERE ns=? AND collection=?`, [request.namespace, request.collection]))[0]!;
                if (numeric(usage.n) > this.limits.maxCollectionEntries || numeric(usage.bytes) > this.limits.maxCollectionBytes) fail("quota_exceeded", "Collection storage quota exceeded");
                for (const [name, maximum] of Object.entries(this.cardinalityLimits)) {
                    const row = (await db.query(`SELECT COUNT(DISTINCT i.value_key) AS n FROM ${INDEXES} i JOIN ${ENTRIES} e ON e.ns=i.ns AND e.collection=i.collection AND e.id=i.entry_id WHERE i.ns=? AND i.collection=? AND i.name=? AND e.stored_at_ms>?`, [request.namespace, request.collection, name, this.expiry(now)]))[0]!;
                    if (numeric(row.n) > maximum) fail("quota_exceeded", "Collection index cardinality quota exceeded");
                }
                await db.query(`UPDATE ${STATS} SET seq=?,accepted=accepted+? WHERE ns=? AND collection=?`, [sequence, accepted, request.namespace, request.collection]);
                return { accepted, duplicates, sequence };
            }, async db => { await this.stats(db, request); });
        } catch (error) {
            try { await this.owner.write(context, async db => { await this.ensure(db, request); await db.query(`UPDATE ${STATS} SET rejected=rejected+? WHERE ns=? AND collection=?`, [entries.length, request.namespace, request.collection]); await this.owner.quota(db, request.namespace); }); } catch { /* Preserve the original refused mutation. */ }
            throw error;
        }
    }
    private filters(filters: readonly ICollectionFilter[] | undefined, values: Input[], alias = "e"): string {
        if (filters === undefined) return "";
        if (!Array.isArray(filters) || filters.length > this.limits.maxFilters) fail("invalid_request", "Too many collection filters");
        return filters.map((filter, index) => {
            if (!filter || !["eq", "gte", "lte"].includes(filter.op)) fail("invalid_request", "Unsupported collection filter");
            segment(filter.index); const scalar = collectionScalar(filter.value, this.limits.maxIndexValueBytes), a = "f" + index;
            const operator = filter.op === "eq" ? "=" : filter.op === "gte" ? ">=" : "<=";
            values.push(filter.index, scalar.kind);
            let prefix = "";
            if (this.driver === "postgresql" && scalar.kind === "string") {
                prefix = ` AND substring(${a}.text_value from 1 for 256)${operator}${this.bin}`;
                values.push(Buffer.from(scalar.textValue, "utf8").subarray(0, 256).toString("hex"));
            }
            values.push(scalar.kind === "string" ? hex(scalar.textValue) : scalar.numberValue);
            return ` AND EXISTS(SELECT 1 FROM ${INDEXES} ${a} WHERE ${a}.ns=${alias}.ns AND ${a}.collection=${alias}.collection AND ${a}.entry_id=${alias}.id AND ${a}.name=? AND ${a}.kind=?${prefix} AND ${a}.${scalar.kind === "string" ? "text_value" : "number_value"}${operator}${scalar.kind === "string" ? this.bin : "?"})`;
        }).join("");
    }
    private where(request: ICollectionQuery, snapshot: number, values: Input[], cutoff: number): string {
        values.push(request.namespace, request.collection, snapshot, cutoff);
        let sql = "e.ns=? AND e.collection=? AND e.seq<=? AND e.stored_at_ms>?";
        if (request.from !== undefined) { boundedCollectionText(request.from); values.push(hex(request.from)); sql += ` AND e.sort_key>=${this.bin}`; }
        if (request.to !== undefined) { boundedCollectionText(request.to); values.push(hex(request.to)); sql += ` AND e.sort_key<${this.bin}`; }
        if (request.from !== undefined && request.to !== undefined && Buffer.compare(Buffer.from(request.from), Buffer.from(request.to)) >= 0) fail("invalid_request", "Collection range must have from before to");
        if (request.ids !== undefined) {
            if (!Array.isArray(request.ids) || !request.ids.length || request.ids.length > this.limits.maxIdsPerQuery) fail("invalid_request", "Invalid batch id lookup");
            for (const id of request.ids) values.push(hex(boundedCollectionText(id)));
            sql += " AND e.id IN (" + request.ids.map(() => this.bin).join(",") + ")";
        }
        return sql + this.filters(request.filters, values);
    }
    private binding(kind: string, request: object, context: IStoreContext): string {
        const input = { ...request, databaseId: this.owner.databaseId } as Record<string, unknown>; delete input.cursor;
        return digest({ kind, input, subject: context.subject });
    }
    private readCursor(cursor: string | undefined, query: string, snapshot: number, now: number): Cursor {
        if (cursor === undefined) return { query, snapshot, after: [], expires: now + 900_000 };
        try {
            text(cursor, 16384); const [body, tag, extra] = cursor.split("."); if (!body || !tag || extra !== undefined) throw new Error();
            const actual = Buffer.from(tag, "base64url"), expected = createHmac("sha256", this.owner.key()).update(body).digest();
            if (actual.length !== expected.length || !timingSafeEqual(actual, expected)) throw new Error();
            const result = JSON.parse(Buffer.from(body, "base64url").toString("utf8")) as Cursor;
            if (result.query !== query || result.expires <= now || !Number.isSafeInteger(result.snapshot) || result.snapshot < 0 || !Array.isArray(result.after) || !result.after.every(value => typeof value === "string")) throw new Error();
            return result;
        } catch { fail("invalid_request", "Invalid, expired or mismatched collection cursor"); }
    }
    private cursor(state: Cursor, after: string[]): string {
        const body = Buffer.from(JSON.stringify({ ...state, after })).toString("base64url");
        const result = body + "." + createHmac("sha256", this.owner.key()).update(body).digest("base64url");
        if (result.length > 16384) fail("quota_exceeded", "Collection cursor exceeds protocol limit");
        return result;
    }
    private limit(value?: number): number { return value === undefined ? Math.min(50, this.limits.maxPageSize) : integer(value, 1, this.limits.maxPageSize); }
    private entry(row: Row, projection: "full" | "ids"): ICollectionEntry {
        return { id: binaryText(row.id), sortKey: binaryText(row.sort_key), sequence: numeric(row.seq), storedAtMs: numeric(row.stored_at_ms), payloadHash: String(row.payload_hash), indexes: JSON.parse(String(row.indexes_json)) as Record<string, CollectionScalar>, ...(projection === "full" ? { payload: JSON.parse(String(row.payload)) as Json } : {}) };
    }
    private fitsResponse(value: unknown): boolean { return Buffer.byteLength(JSON.stringify({ content: [{ type: "text", text: JSON.stringify(value) }], structuredContent: value })) + 128 <= this.limits.maxResponseBytes; }
    async query(request: ICollectionQuery, context: IStoreContext): Promise<ICollectionPage> {
        this.check(request, context);
        if (request.order !== undefined && request.order !== "asc" && request.order !== "desc") fail("invalid_request", "Invalid collection order");
        if (request.projection !== undefined && request.projection !== "full" && request.projection !== "ids") fail("invalid_request", "Invalid collection projection");
        const projection = request.projection ?? "full", limit = this.limit(request.limit);
        // Validate every bound/filter before opening the connection as well as when building the snapshot query.
        this.where(request, 0, [], -1);
        return this.owner.read(context, async db => {
            const stats = await this.stats(db, request), now = await this.clock(db), state = this.readCursor(request.cursor, this.binding("query", request, context), numeric(stats.seq), now), values: Input[] = [];
            let where = this.where(request, state.snapshot, values, this.expiry(now));
            const direction = request.order === "desc" ? "DESC" : "ASC", operator = direction === "DESC" ? "<" : ">";
            if (state.after.length) { if (state.after.length !== 2) fail("invalid_request", "Invalid query cursor"); where += ` AND (e.sort_key${operator}${this.bin} OR(e.sort_key=${this.bin} AND e.id${operator}${this.bin}))`; values.push(hex(state.after[0]!), hex(state.after[0]!), hex(state.after[1]!)); }
            const columns = projection === "ids" ? "e.id,e.sort_key,e.seq,e.stored_at_ms,e.payload_hash,e.indexes_json" : "e.*";
            const rows = await db.query(`SELECT ${columns} FROM ${ENTRIES} e WHERE ${where} ORDER BY e.sort_key ${direction},e.id ${direction} LIMIT ${limit + 1}`, values);
            const items: ICollectionEntry[] = []; let bytes = 512;
            for (const row of rows.slice(0, limit)) {
                const item = this.entry(row, projection), size = Buffer.byteLength(canonical(item)) * 3 + 128;
                if (bytes + size > this.limits.maxResponseBytes) { if (!items.length) fail("quota_exceeded", "Collection entry exceeds response limit"); break; }
                items.push(item); bytes += size;
            }
            while (true) {
                const last = items.at(-1), result = { items, snapshotSequence: state.snapshot, ...(rows.length > items.length && last ? { nextCursor: this.cursor(state, [last.sortKey, last.id]) } : {}) };
                if (this.fitsResponse(result)) return result;
                if (items.length <= 1) fail("quota_exceeded", "Collection entry exceeds response limit"); items.pop();
            }
        });
    }
    async groups(request: ICollectionGroups, context: IStoreContext): Promise<ICollectionGroupPage> {
        this.check(request, context); segment(request.groupBy); if (request.timeIndex !== undefined) segment(request.timeIndex);
        if (request.sampleIndexes !== undefined && (!Array.isArray(request.sampleIndexes) || request.sampleIndexes.length > 128)) fail("invalid_request", "Too many sample indexes");
        for (const name of request.sampleIndexes ?? []) segment(name);
        const limit = this.limit(request.limit); this.where(request, 0, [], -1);
        return this.owner.read(context, async db => {
            const stats = await this.stats(db, request), now = await this.clock(db), state = this.readCursor(request.cursor, this.binding("groups", request, context), numeric(stats.seq), now), values: Input[] = [], cutoff = this.expiry(now);
            let where = this.where(request, state.snapshot, values, cutoff); values.push(request.groupBy); where += " AND g.name=?";
            if (state.after.length) { if (state.after.length !== 1) fail("invalid_request", "Invalid groups cursor"); where += ` AND g.value_key>${this.bin}`; values.push(hex(state.after[0]!)); }
            const keys = await db.query(`SELECT DISTINCT g.value_key FROM ${ENTRIES} e JOIN ${INDEXES} g ON g.ns=e.ns AND g.collection=e.collection AND g.entry_id=e.id WHERE ${where} ORDER BY g.value_key LIMIT ${limit + 1}`, values);
            const items: ICollectionGroup[] = []; let bytes = 512;
            for (const keyRow of keys.slice(0, limit)) {
                const params: Input[] = [], base = this.where(request, state.snapshot, params, cutoff), encoded = binaryText(keyRow.value_key);
                params.push(request.groupBy, hex(encoded)); const groupWhere = base + ` AND g.name=? AND g.value_key=${this.bin}`;
                const matching = (await db.query(`SELECT COUNT(*) AS n FROM ${ENTRIES} e JOIN ${INDEXES} g ON g.ns=e.ns AND g.collection=e.collection AND g.entry_id=e.id WHERE ${groupWhere}`, params))[0]!;
                const extra = request.timeIndex === undefined ? "" : ` LEFT JOIN ${INDEXES} t ON t.ns=e.ns AND t.collection=e.collection AND t.entry_id=e.id AND t.name=?`;
                const sampleParams: Input[] = request.timeIndex === undefined ? [] : [request.timeIndex];
                const sample = (await db.query(`SELECT e.indexes_json FROM ${ENTRIES} e JOIN ${INDEXES} g ON g.ns=e.ns AND g.collection=e.collection AND g.entry_id=e.id ${extra} WHERE ${groupWhere} ORDER BY ${request.timeIndex === undefined ? "e.seq DESC" : "CASE WHEN t.text_value IS NULL THEN 1 ELSE 0 END ASC,t.text_value DESC"},e.seq DESC LIMIT 1`, [...sampleParams, ...params]))[0];
                if (!sample) fail("integrity_error", "SQL collection group lost its representative entry");
                const indexes = JSON.parse(String(sample.indexes_json)) as Record<string, CollectionScalar>, samples: Record<string, CollectionScalar> = Object.create(null) as Record<string, CollectionScalar>;
                for (const name of request.sampleIndexes ?? []) if (Object.hasOwn(indexes, name)) samples[name] = indexes[name]!;
                let range: { first?: CollectionScalar; last?: CollectionScalar } = {};
                if (request.timeIndex !== undefined) {
                    const join = ` FROM ${ENTRIES} e JOIN ${INDEXES} g ON g.ns=e.ns AND g.collection=e.collection AND g.entry_id=e.id JOIN ${INDEXES} t ON t.ns=e.ns AND t.collection=e.collection AND t.entry_id=e.id AND t.name=? WHERE ${groupWhere}`;
                    const timeParams: Input[] = [request.timeIndex, ...params], kinds = await db.query("SELECT DISTINCT t.kind" + join, timeParams);
                    if (kinds.some(row => row.kind !== "string")) fail("unsupported_format", "Group timeIndex requires consistently ordered string values");
                    const first = (await db.query("SELECT t.text_value AS value" + join + " ORDER BY t.text_value ASC LIMIT 1", timeParams))[0];
                    const last = (await db.query("SELECT t.text_value AS value" + join + " ORDER BY t.text_value DESC LIMIT 1", timeParams))[0];
                    if (first && last) range = { first: binaryText(first.value), last: binaryText(last.value) };
                }
                const value = JSON.parse(encoded.slice(encoded.indexOf(":") + 1)) as CollectionScalar, item: ICollectionGroup = { value, count: numeric(matching.n), ...range, samples }, size = Buffer.byteLength(canonical(item)) * 3 + 128;
                if (bytes + size > this.limits.maxResponseBytes) { if (!items.length) fail("quota_exceeded", "Group exceeds response limit"); break; }
                items.push(item); bytes += size;
            }
            while (true) {
                const result = { items, snapshotSequence: state.snapshot, ...(keys.length > items.length && items.length ? { nextCursor: this.cursor(state, [binaryText(keys[items.length - 1]!.value_key)]) } : {}) };
                if (this.fitsResponse(result)) return result;
                if (items.length <= 1) fail("quota_exceeded", "Collection group exceeds response limit"); items.pop();
            }
        });
    }
    async status(request: ICollectionKey & { filters?: readonly ICollectionFilter[] }, context: IStoreContext): Promise<ICollectionStatus> {
        this.check(request, context); this.where(request, 0, [], -1);
        return this.owner.read(context, async db => {
            const stats = await this.stats(db, request), now = await this.clock(db), values: Input[] = [], allValues: Input[] = [];
            const where = this.where(request, numeric(stats.seq), values, this.expiry(now)), allWhere = this.where(request, numeric(stats.seq), allValues, -1);
            const row = (await db.query(`SELECT COUNT(*) AS n,COALESCE(SUM(e.bytes),0) AS bytes FROM ${ENTRIES} e WHERE ${where}`, values))[0]!, stored = (await db.query(`SELECT COUNT(*) AS n,COALESCE(SUM(e.bytes),0) AS bytes FROM ${ENTRIES} e WHERE ${allWhere}`, allValues))[0]!;
            const filtered = request.filters !== undefined && request.filters.length > 0;
            return { supported: true, contract: "persistence.collections.v1", durability: "server-configured", records: numeric(row.n), bytes: numeric(row.bytes), storedRecords: numeric(stored.n), storedBytes: numeric(stored.bytes), accepted: filtered ? numeric(row.n) : numeric(stats.accepted), rejected: filtered ? 0 : numeric(stats.rejected), expired: (filtered ? 0 : numeric(stats.expired)) + numeric(stored.n) - numeric(row.n), counterScope: filtered ? "filtered-retained" : "collection-lifetime", sequence: numeric(stats.seq), retentionMs: this.retentionMs, limits: { ...this.limits }, cardinalityLimits: { ...this.cardinalityLimits } };
        });
    }
    async prune(request: ICollectionPrune, context: IStoreContext): Promise<ICollectionPruneResult> {
        this.check(request, context); integer(request.beforeStoredAtMs); const limit = this.limit(request.limit);
        return this.owner.mutate("collections.prune", request, context, async db => {
            await this.ensure(db, request); const now = await this.clock(db), cutoff = Math.min(request.beforeStoredAtMs, this.retentionMs === null ? now : this.expiry(now));
            const rows = await db.query(`SELECT id FROM ${ENTRIES} WHERE ns=? AND collection=? AND stored_at_ms<=? ORDER BY stored_at_ms,id LIMIT ${limit + 1}`, [request.namespace, request.collection, cutoff]);
            if (rows.length) await db.query(`DELETE FROM ${ENTRIES} WHERE ns=? AND collection=? AND id IN (${rows.slice(0, limit).map(() => this.bin).join(",")})`, [request.namespace, request.collection, ...rows.slice(0, limit).map(row => hex(binaryText(row.id)))]);
            await db.query(`UPDATE ${STATS} SET expired=expired+? WHERE ns=? AND collection=?`, [Math.min(rows.length, limit), request.namespace, request.collection]);
            return { deleted: Math.min(rows.length, limit), hasMore: rows.length > limit };
        }, async db => { await this.stats(db, request); });
    }
}
