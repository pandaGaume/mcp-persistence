import { ToolSupport } from "@cyanmycelium/mcp-core";
import { fail, segment } from "./validation.js";
export { ToolSupport } from "@cyanmycelium/mcp-core";
export const PERSISTENCE_OPERATIONS = ["get", "put", "list", "listRevisions", "delete", "purge.document", "purge.artifact", "beginArtifact", "commitArtifact", "abortArtifact", "getArtifact", "uploadAccess", "readArtifact", "writeArtifact", "collections.append", "collections.query", "collections.groups", "collections.status", "collections.prune"] as const;
export type PersistenceOperation = typeof PERSISTENCE_OPERATIONS[number];
export interface IPersistenceTarget { databaseId?: string }
export interface IPersistenceOperationSupport { operation: PersistenceOperation; databaseId: string; isSupport: boolean; support: ToolSupport; reason?: string }
export type PersistenceOperationSupportMap = Record<PersistenceOperation, IPersistenceOperationSupport>;
export function normalizePersistenceOperation(value: unknown): PersistenceOperation {
    if (typeof value !== "string" || !(PERSISTENCE_OPERATIONS as readonly string[]).includes(value)) fail("invalid_request", "Unknown persistence operation");
    return value as PersistenceOperation;
}
export function normalizePersistenceTarget(target: IPersistenceTarget | undefined, fallback = "default"): string {
    if (target !== undefined && (!target || typeof target !== "object" || Array.isArray(target) || Object.keys(target).some(k => k !== "databaseId"))) fail("invalid_request", "Invalid persistence target");
    return target?.databaseId === undefined || target.databaseId === "default" ? segment(fallback) : segment(target.databaseId);
}
export function assertPersistenceTarget(target: IPersistenceTarget | undefined, expected = "default"): void {
    if (normalizePersistenceTarget(target, expected) !== expected) fail("operation_not_supported", "The store does not serve this persistence target");
}
export function operationSupport(operation: PersistenceOperation, databaseId: string, support: ToolSupport, reason?: string): IPersistenceOperationSupport {
    return { operation: normalizePersistenceOperation(operation), databaseId: segment(databaseId), support, isSupport: support === ToolSupport.Full || support === ToolSupport.Partial, ...(reason ? { reason } : {}) };
}
export function operationSupportMap(databaseId: string, describe: (operation: PersistenceOperation) => ToolSupport | { support: ToolSupport; reason?: string }): PersistenceOperationSupportMap {
    return Object.fromEntries(PERSISTENCE_OPERATIONS.map(operation => { const result = describe(operation); return [operation, typeof result === "string" ? operationSupport(operation, databaseId, result) : operationSupport(operation, databaseId, result.support, result.reason)]; })) as PersistenceOperationSupportMap;
}
