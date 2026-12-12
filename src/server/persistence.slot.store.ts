import { ToolSupport } from "@cyanmycelium/mcp-core";
import { operationSupport, assertPersistenceTarget, normalizePersistenceOperation, normalizePersistenceTarget, type IPersistenceTarget, type IPersistenceOperationSupport, type PersistenceOperation } from "../contract/persistence.support.js";
import type { ICollectionAppend, ICollectionAppendResult, ICollectionQuery, ICollectionPage, ICollectionGroups, ICollectionGroupPage, ICollectionKey, ICollectionFilter, ICollectionStatus, ICollectionPrune, ICollectionPruneResult } from "../contract/collections.types.js";
import type { IPersistenceStore } from "../contract/persistence.store.js";
import type { IArtifact, IBeginArtifact, IDeleteDocument, IDocument, IDocumentKey, IFinishArtifact, IListDocuments, IPage, IPageRequest, IPersistenceCapabilities, IPurge, IPutDocument, IStoreContext, IUpload } from "../contract/persistence.types.js";
import { PersistenceError, type PersistenceErrorCode } from "../contract/errors.js";
import { fail, segment } from "../contract/validation.js";
import type { ICheckCredentials, ICredentialsCheck, IListDatabases, IPersistenceRegistry, IRegisteredDatabase, IRegisteredServer, IRegisterDatabase, IRegisterServer } from "../contract/configuration.types.js";

export interface ISlotClient {
    callTool(name: string, args: Record<string, unknown>): Promise<{ content?: readonly unknown[]; structuredContent?: unknown; isError?: boolean }>;
}
export function slotPayload(result: Awaited<ReturnType<ISlotClient["callTool"]>>): unknown {
    let payload = result.structuredContent;
    if (payload === undefined) {
        const block = result.content?.find(b => typeof b === "object" && b !== null && (b as { type?: string }).type === "text") as { text?: string } | undefined;
        try { payload = JSON.parse(block?.text ?? "null"); } catch { fail("integrity_error", "Malformed persistence response"); }
    }
    if (result.isError) {
        const error = (payload as { error?: { code?: string; message?: string } } | null)?.error;
        throw new PersistenceError((error?.code ?? "store_unavailable") as PersistenceErrorCode, error?.message ?? "Persistence operation failed");
    }
    return payload;
}
export interface ITransferClientOptions {
    baseUrl: string;
    /** The same bearer credentials used by the MCP client. Never sent to an arbitrary redirected URL. */
    headers?: () => Record<string, string>;
}
export class PersistenceSlotStore implements IPersistenceStore, IPersistenceRegistry {
    private readonly capabilitySnapshots = new Map<string, IPersistenceCapabilities>();
    /** Remote collection support stays conservative until default capabilities have been loaded. */
    get collectionsEnabled(): boolean { return this.capabilitySnapshots.get("default")?.collections?.supported === true; }
    constructor(readonly id: string, private readonly client: ISlotClient, private readonly transfer?: ITransferClientOptions) {
        if (transfer) {
            const url = new URL(transfer.baseUrl);
            if (url.username || url.password || url.search || url.hash || (url.protocol !== "https:" && !(url.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)))) fail("invalid_request", "Transfer endpoint requires HTTPS or loopback HTTP");
        }
    }
    private async call<T>(method: string, request: object, context?: IStoreContext): Promise<T> {
        context?.signal?.throwIfAborted();
        return slotPayload(await this.client.callTool(`persistence.${method}`, { ...request })) as T;
    }
    async getCapabilitiesAsync(signal?: AbortSignal, target?: IPersistenceTarget): Promise<IPersistenceCapabilities> {
        signal?.throwIfAborted(); const databaseId = normalizePersistenceTarget(target);
        const capabilities = structuredClone(await this.call<IPersistenceCapabilities>("capabilities", target?.databaseId === undefined ? {} : { databaseId }));
        if ((capabilities.target && databaseId !== "default" && capabilities.target.databaseId !== databaseId) || (!capabilities.target && databaseId !== "default")) fail("integrity_error", "Persistence capabilities describe another target");
        if (capabilities.target) {
            if (typeof capabilities.target.databaseId !== "string") fail("integrity_error", "Invalid capabilities target");
            normalizePersistenceTarget({ databaseId: capabilities.target.databaseId });
            try { segment(capabilities.target.driver); } catch { fail("integrity_error", "Invalid capabilities driver identifier"); }
        }
        if (capabilities.operations) for (const [operation, descriptor] of Object.entries(capabilities.operations)) {
            if (descriptor.operation !== operation || descriptor.databaseId !== (capabilities.target?.databaseId ?? databaseId) || !Object.values(ToolSupport).includes(descriptor.support) || descriptor.isSupport !== (descriptor.support === ToolSupport.Full || descriptor.support === ToolSupport.Partial)) fail("integrity_error", "Inconsistent target operation capabilities");
        }
        if (!this.transfer && capabilities.operations) for (const operation of ["readArtifact", "writeArtifact"] as const)
            capabilities.operations[operation] = operationSupport(operation, capabilities.target?.databaseId ?? databaseId, ToolSupport.None, "transfer-not-configured");
        this.capabilitySnapshots.set(databaseId, structuredClone(capabilities));
        if (databaseId === "default" && capabilities.target) this.capabilitySnapshots.set(capabilities.target.databaseId, structuredClone(capabilities));
        return capabilities;
    }
    getCapabilitiesSnapshot(target?: IPersistenceTarget): IPersistenceCapabilities {
        const value = this.capabilitySnapshots.get(normalizePersistenceTarget(target));
        if (!value) fail("operation_not_supported", "Load target capabilities before using a remote capability snapshot");
        return structuredClone(value);
    }
    async getSupportAsync(operation: PersistenceOperation, target?: IPersistenceTarget, signal?: AbortSignal): Promise<IPersistenceOperationSupport> {
        const name = normalizePersistenceOperation(operation), databaseId = normalizePersistenceTarget(target); signal?.throwIfAborted();
        const result = await this.call<IPersistenceOperationSupport>("isSupport", { operation: name, ...(target?.databaseId === undefined ? {} : { databaseId }) });
        const expectedTarget = databaseId === "default" ? this.capabilitySnapshots.get("default")?.target?.databaseId : databaseId;
        if (typeof result.databaseId !== "string") fail("integrity_error", "Invalid operation support target");
        normalizePersistenceTarget({ databaseId: result.databaseId });
        if (result.operation !== name || (expectedTarget !== undefined && result.databaseId !== expectedTarget) || !Object.values(ToolSupport).includes(result.support) || result.isSupport !== (result.support === ToolSupport.Full || result.support === ToolSupport.Partial)) fail("integrity_error", "Invalid target operation support response");
        return !this.transfer && (name === "readArtifact" || name === "writeArtifact") ? operationSupport(name, result.databaseId, ToolSupport.None, "transfer-not-configured") : result;
    }
    async isSupport(operation: PersistenceOperation, target?: IPersistenceTarget, signal?: AbortSignal): Promise<boolean> { return (await this.getSupportAsync(operation, target, signal)).isSupport; }
    appendEntriesAsync(r: ICollectionAppend, c: IStoreContext): Promise<ICollectionAppendResult> { return this.call("collections.append", r, c); }
    queryEntriesAsync(r: ICollectionQuery, c: IStoreContext): Promise<ICollectionPage> { return this.call("collections.query", r, c); }
    groupEntriesAsync(r: ICollectionGroups, c: IStoreContext): Promise<ICollectionGroupPage> { return this.call("collections.groups", r, c); }
    getCollectionStatusAsync(r: ICollectionKey & { filters?: readonly ICollectionFilter[] }, c: IStoreContext): Promise<ICollectionStatus> { return this.call("collections.status", r, c); }
    pruneEntriesAsync(r: ICollectionPrune, c: IStoreContext): Promise<ICollectionPruneResult> { return this.call("collections.prune", r, c); }
    getAsync(r: IDocumentKey & { revision?: number }, c: IStoreContext): Promise<IDocument> { return this.call("get", { namespace: r.namespace, id: r.id, ...(r.databaseId === undefined ? {} : { databaseId: r.databaseId }), ...(r.revision === undefined ? {} : { revision: r.revision }) }, c); }
    putAsync(r: IPutDocument, c: IStoreContext): Promise<IDocument> { return this.call("put", r, c); }
    listAsync(r: IListDocuments, c: IStoreContext): Promise<IPage<IDocument>> { return this.call("list", r, c); }
    listRevisionsAsync(r: IDocumentKey & IPageRequest, c: IStoreContext): Promise<IPage<IDocument>> { return this.call("listRevisions", { namespace: r.namespace, id: r.id, ...(r.databaseId === undefined ? {} : { databaseId: r.databaseId }), ...(r.limit === undefined ? {} : { limit: r.limit }), ...(r.cursor === undefined ? {} : { cursor: r.cursor }) }, c); }
    deleteAsync(r: IDeleteDocument, c: IStoreContext): Promise<IDocument> { return this.call("delete", r, c); }
    purgeAsync(r: IPurge, c: IStoreContext): Promise<void> { return this.call("purge", r, c); }
    beginArtifactAsync(r: IBeginArtifact, c: IStoreContext): Promise<IUpload> { return this.call("beginArtifact", r, c); }
    inspectUploadAsync(namespace: string, uploadId: string, c: IStoreContext, target?: IPersistenceTarget): Promise<IUpload> { const databaseId = normalizePersistenceTarget(target); return this.call("uploadAccess", { namespace, uploadId, ...(target?.databaseId === undefined ? {} : { databaseId }) }, c); }
    commitArtifactAsync(r: IFinishArtifact, c: IStoreContext): Promise<IArtifact> { return this.call("commitArtifact", r, c); }
    abortArtifactAsync(r: IFinishArtifact, c: IStoreContext): Promise<void> { return this.call("abortArtifact", r, c); }
    getArtifactAsync(r: IDocumentKey, c: IStoreContext): Promise<IArtifact> { return this.call("getArtifact", { namespace: r.namespace, id: r.id, ...(r.databaseId === undefined ? {} : { databaseId: r.databaseId }) }, c); }
    registerServerAsync(r: IRegisterServer, c: IStoreContext): Promise<IRegisteredServer> { return this.call("server.register", r, c); }
    getServerAsync(id: string, c: IStoreContext): Promise<IRegisteredServer> { return this.call("server.get", { id }, c); }
    listServersAsync(r: IPageRequest, c: IStoreContext): Promise<IPage<IRegisteredServer>> { return this.call("server.list", r, c); }
    registerDatabaseAsync(r: IRegisterDatabase, c: IStoreContext): Promise<IRegisteredDatabase> { return this.call("database.register", r, c); }
    getDatabaseAsync(id: string, c: IStoreContext): Promise<IRegisteredDatabase> { return this.call("database.get", { id }, c); }
    listDatabasesAsync(r: IListDatabases, c: IStoreContext): Promise<IPage<IRegisteredDatabase>> { return this.call("database.list", r, c); }
    checkCredentialsAsync(r: ICheckCredentials, c: IStoreContext): Promise<ICredentialsCheck> { return this.call("credentials.check", r, c); }
    private async response(path: string, init: RequestInit): Promise<Response> {
        if (!this.transfer) fail("operation_not_supported", "Configure the HTTP transfer endpoint");
        const response = await fetch(`${this.transfer.baseUrl.replace(/\/$/, "")}${path}`, { ...init, headers: { ...this.transfer.headers?.(), ...init.headers }, redirect: "error" });
        if (!response.ok) {
            let body: { error?: { code?: PersistenceErrorCode } } = {};
            try { body = await response.json() as typeof body; } catch { /* A proxy may return a non-JSON failure. */ }
            throw new PersistenceError(body.error?.code ?? (response.status === 403 || response.status === 401 ? "policy_denied" : "store_unavailable"), "Artifact transfer failed");
        }
        return response;
    }
    async writeArtifactAsync(r: IPersistenceTarget & { namespace: string; uploadId: string; bytes: AsyncIterable<Uint8Array> }, c: IStoreContext): Promise<void> {
        assertPersistenceTarget({ databaseId: r.databaseId });
        c.signal?.throwIfAborted();
        const iterator = r.bytes[Symbol.asyncIterator]();
        const stream = new ReadableStream<Uint8Array>({ async pull(controller) { const next = await iterator.next(); if (next.done) controller.close(); else controller.enqueue(next.value); }, async cancel() { await iterator.return?.(); } });
        await this.response(`/uploads/${segment(r.namespace)}/${segment(r.uploadId)}`, { method: "PUT", body: stream, signal: c.signal, duplex: "half" } as RequestInit);
    }
    async readArtifactAsync(r: IDocumentKey, c: IStoreContext): Promise<AsyncIterable<Uint8Array>> {
        assertPersistenceTarget({ databaseId: r.databaseId });
        const response = await this.response(`/artifacts/${segment(r.namespace)}/${segment(r.id)}`, { signal: c.signal });
        if (!response.body) fail("transfer_incomplete", "Missing artifact response body");
        const body = response.body;
        return (async function* () { const reader = body.getReader(); try { while (true) { const chunk = await reader.read(); if (chunk.done) break; yield chunk.value; } } finally { await reader.cancel(); reader.releaseLock(); } })();
    }
    /** Caller owns the connected MCP client. Context.subject is never sent over the wire. */
    async closeAsync(): Promise<void> {}
}
