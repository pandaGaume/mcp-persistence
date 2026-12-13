import { ToolSupport, type McpTool } from "@cyanmycelium/mcp-core";
import { PERSISTENCE_OPERATIONS, type PersistenceOperation } from "../contract/persistence.support.js";
import type { ICollectionCapabilities } from "../contract/collections.types.js";
import type { IPersistenceCapabilities } from "../contract/persistence.types.js";
import { PERSISTENCE_TOOLS } from "../contract/persistence.protocol.js";

type Schema = Record<string, unknown>;
const ROUTED_DOCUMENT_TOOLS = new Set(["get", "put", "list", "listRevisions", "delete"]);
export function configurationName(name: string): boolean { return /^(server\.|database\.|credentials\.)/.test(name.replace(/^persistence\./, "")); }
function node(value: unknown): Schema | undefined { return value && typeof value === "object" && !Array.isArray(value) ? value as Schema : undefined; }
function supported(level: ToolSupport): boolean { return level === ToolSupport.Full || level === ToolSupport.Partial; }

/** An instance-wide technical/configuration snapshot, never a caller authorization cache. */
export class PersistenceCatalog {
    private snapshot?: IPersistenceCapabilities;
    constructor(snapshot: IPersistenceCapabilities | undefined, readonly configurationEnabled: boolean, readonly routingEnabled: boolean, private readonly routedCollections?: ICollectionCapabilities) { this.replace(snapshot); }
    replace(snapshot: IPersistenceCapabilities | undefined): void { this.snapshot = snapshot ? structuredClone(snapshot) : undefined; }
    get databaseId(): string { return this.snapshot?.target?.databaseId ?? "default"; }
    operationSupport(operation: PersistenceOperation): ToolSupport { return this.snapshot?.operations?.[operation]?.support ?? ToolSupport.None; }
    toolSupport(tool: string): ToolSupport {
        const name = tool.replace(/^persistence\./, "");
        if (name === "capabilities" || name === "isSupport") return ToolSupport.Full;
        if (configurationName(name)) return this.configurationEnabled ? ToolSupport.Full : ToolSupport.None;
        if (this.routingEnabled && (ROUTED_DOCUMENT_TOOLS.has(name) || (name.startsWith("collections.") && this.routedCollections?.supported))) return ToolSupport.Partial;
        if (name === "purge") {
            const levels = [this.operationSupport("purge.document"), this.operationSupport("purge.artifact")];
            return levels.every(level => level === ToolSupport.Full) ? ToolSupport.Full : levels.some(supported) ? ToolSupport.Partial : ToolSupport.None;
        }
        return (PERSISTENCE_OPERATIONS as readonly string[]).includes(name) ? this.operationSupport(name as PersistenceOperation) : ToolSupport.None;
    }
    buildTools(): McpTool[] {
        const tools: McpTool[] = structuredClone(PERSISTENCE_TOOLS);
        for (const tool of tools) {
            const name = tool.name.replace(/^persistence\./, "");
            const input = node(tool.inputSchema), properties = node(input?.properties);
            const caps = this.snapshot;
            if (!properties || !caps) continue;
            // A router catalog is a structural union. The selected target's runtime
            // descriptor is authoritative; private target aliases never enter schemas.
            const routed = this.routingEnabled && ROUTED_DOCUMENT_TOOLS.has(name);
            if (!routed) {
                const limit = node(properties.limit); if (limit) limit.maximum = caps.limits.maxPageSize;
                const references = node(properties.references); if (references) references.maxItems = caps.limits.maxReferences;
                const size = node(properties.size); if (size) size.maximum = caps.limits.maxArtifactBytes;
                const target = node(properties.target);
                if (name === "purge" && Array.isArray(target?.oneOf)) target.oneOf = target.oneOf.filter(variant => {
                    const kind = node(node(variant)?.properties)?.type;
                    const type = node(kind)?.const;
                    return (type === "document" || type === "artifact") && supported(this.operationSupport(`purge.${type}`));
                });
            }
            for (const schema of [input, node(tool.outputSchema)]) {
                const definitions = node(schema?.$defs);
                const reference = node(definitions?.Reference);
                if (!routed && !supported(this.operationSupport("getArtifact")) && Array.isArray(reference?.oneOf)) {
                    reference.oneOf = reference.oneOf.filter(variant => node(node(node(variant)?.properties)?.type)?.const === "document");
                }
                const document = node(definitions?.Document), documentRefs = node(node(document?.properties)?.references);
                if (documentRefs && !routed) documentRefs.maxItems = caps.limits.maxReferences;
                const documentPage = node(definitions?.DocumentPage), pageItems = node(node(documentPage?.properties)?.items);
                if (pageItems && !routed) pageItems.maxItems = caps.limits.maxPageSize;
            }
            const nativeCollections = caps.collections;
            const routedCollections = this.routedCollections;
            const collections = routedCollections?.supported ? structuredClone(routedCollections) : nativeCollections;
            if (collections?.supported && nativeCollections?.supported && routedCollections?.supported) {
                for (const key of Object.keys(collections.limits) as (keyof typeof collections.limits)[]) collections.limits[key] = Math.max(collections.limits[key], nativeCollections.limits[key]);
            }
            if (name.startsWith("collections.") && collections?.supported) {
                const limits = collections.limits;
                for (const [property, maximum] of [["entries", limits.maxEntriesPerAppend], ["ids", limits.maxIdsPerQuery], ["filters", limits.maxFilters]] as const) {
                    const value = node(properties[property]); if (value) value.maxItems = maximum;
                }
                const limit = node(properties.limit); if (limit) limit.maximum = limits.maxPageSize;
                const inputDefinitions = node(input?.$defs), entry = node(inputDefinitions?.CollectionInput), indexes = node(node(entry?.properties)?.indexes);
                if (indexes) indexes.maxProperties = limits.maxIndexesPerEntry;
                const outputDefinitions = node(node(tool.outputSchema)?.$defs);
                for (const page of ["CollectionPage", "CollectionGroupPage"]) {
                    const items = node(node(node(outputDefinitions?.[page])?.properties)?.items); if (items) items.maxItems = limits.maxPageSize;
                }
            }
        }
        return tools;
    }
}
