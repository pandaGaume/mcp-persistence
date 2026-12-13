import type { IPersistenceTarget } from "./persistence.support.js";
import type { Json, IStoreContext } from "./persistence.types.js";

export type CollectionScalar = string | number | boolean;
export interface ICollectionKey extends IPersistenceTarget { namespace: string; collection: string }
export interface ICollectionEntryInput {
    id: string;
    sortKey: string;
    payload: Json;
    indexes: Record<string, CollectionScalar>;
}
export interface ICollectionEntryMetadata {
    id: string;
    sortKey: string;
    sequence: number;
    storedAtMs: number;
    payloadHash: string;
    indexes: Record<string, CollectionScalar>;
}
export interface ICollectionEntry extends ICollectionEntryMetadata { payload?: Json }
export interface ICollectionFilter { index: string; op: "eq" | "gte" | "lte"; value: CollectionScalar }
export interface ICollectionAppend extends ICollectionKey { entries: readonly ICollectionEntryInput[]; idempotencyKey: string }
export interface ICollectionAppendResult { accepted: number; duplicates: number; sequence: number }
export interface ICollectionQuery extends ICollectionKey {
    from?: string; to?: string;
    filters?: readonly ICollectionFilter[];
    ids?: readonly string[];
    order?: "asc" | "desc";
    projection?: "full" | "ids";
    limit?: number; cursor?: string;
}
export interface ICollectionPage { items: ICollectionEntry[]; snapshotSequence: number; nextCursor?: string }
export interface ICollectionGroups extends ICollectionKey {
    groupBy: string;
    timeIndex?: string;
    sampleIndexes?: readonly string[];
    from?: string; to?: string;
    filters?: readonly ICollectionFilter[];
    limit?: number; cursor?: string;
}
export interface ICollectionGroup {
    value: CollectionScalar;
    count: number;
    first?: CollectionScalar;
    last?: CollectionScalar;
    samples: Record<string, CollectionScalar>;
}
export interface ICollectionGroupPage { items: ICollectionGroup[]; snapshotSequence: number; nextCursor?: string }
export interface ICollectionLimits {
    maxEntriesPerAppend: number; maxEntryBytes: number; maxAppendBytes: number;
    maxIndexesPerEntry: number; maxIndexValueBytes: number; maxPageSize: number;
    maxResponseBytes: number; maxIdsPerQuery: number; maxFilters: number; maxCollectionEntries: number; maxCollectionBytes: number;
}
export type ICollectionCapabilities = { supported: false } | { supported: true; contract: "persistence.collections.v1"; retentionMs: number | null; limits: ICollectionLimits; cardinalityLimits: Record<string, number> };
export interface ICollectionStatus {
    supported: true; contract: "persistence.collections.v1";
    durability: "file-sync" | "file-and-directory-sync" | "server-configured";
    records: number; bytes: number; storedRecords: number; storedBytes: number; counterScope: "collection-lifetime" | "filtered-retained"; cardinalityLimits: Record<string, number>; accepted: number; rejected: number; expired: number;
    sequence: number; retentionMs: number | null; limits: ICollectionLimits;
}
export interface ICollectionPrune extends ICollectionKey { beforeStoredAtMs: number; limit?: number; idempotencyKey: string }
export interface ICollectionPruneResult { deleted: number; hasMore: boolean }
export interface IIndexedCollectionStore {
    readonly collectionsEnabled: boolean;
    appendEntriesAsync(request: ICollectionAppend, context: IStoreContext): Promise<ICollectionAppendResult>;
    queryEntriesAsync(request: ICollectionQuery, context: IStoreContext): Promise<ICollectionPage>;
    groupEntriesAsync(request: ICollectionGroups, context: IStoreContext): Promise<ICollectionGroupPage>;
    getCollectionStatusAsync(request: ICollectionKey & { filters?: readonly ICollectionFilter[] }, context: IStoreContext): Promise<ICollectionStatus>;
    pruneEntriesAsync(request: ICollectionPrune, context: IStoreContext): Promise<ICollectionPruneResult>;
}
export interface IIndexedCollectionOptions {
    retentionMs?: number | null;
    limits?: Partial<ICollectionLimits>;
    cardinalityLimits?: Record<string, number>;
}