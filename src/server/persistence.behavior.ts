import { McpAdapterBase, McpBehavior, McpGrammar, type IMcpRequestContext, type McpResource, type McpResourceContent, type McpResourceTemplate, type McpTool, type McpToolResult } from "@cyanmycelium/mcp-core";
import type { IAccessCheck, IAccessDecision, IAccessGuard } from "@cyanmycelium/mcp-uns";
import type { IPersistenceStore } from "../contract/persistence.store.js";
import type { IBeginArtifact, IDeleteDocument, IDocumentKey, IFinishArtifact, IListDocuments, IPageRequest, IPersistenceCapabilities, IPurge, IPutDocument, IStoreContext } from "../contract/persistence.types.js";
import { normalizePersistenceOperation, normalizePersistenceTarget, type PersistenceOperation } from "../contract/persistence.support.js";
import { PersistenceError } from "../contract/errors.js";
import { fail, segment } from "../contract/validation.js";
import { PersistenceResources } from "./declaration.js";
import { PERSISTENCE_TOOLS, PERSISTENCE_RESOURCE_TEMPLATES, PERSISTENCE_TOOL_DESCRIPTIONS as EN } from "../contract/persistence.protocol.js";
import type { IPersistenceRegistry } from "../contract/configuration.types.js";
import type { ICredentialsResolver } from "../vault/credentials.resolver.js";
import { PersistenceConfigurationService } from "./configuration.service.js";
import type { IDatabaseRouter } from "../sql/database.router.js";
import { PersistenceCatalog, configurationName } from "./persistence.catalog.js";

export interface IPersistenceBehaviorOptions { namespace: string; registry?: IPersistenceRegistry; credentials?: ICredentialsResolver; databases?: IDatabaseRouter }

/** Broker caller references are request-scoped, not stable user ids. Keys are shared per namespace. */
export const MCP_STORE_CONTEXT: IStoreContext = Object.freeze({ subject: "broker-namespace" });
export const CAPABILITIES_URI = "persistence://capabilities";
import type { ICollectionAppend, ICollectionQuery, ICollectionGroups, ICollectionPrune, ICollectionKey, ICollectionFilter } from "../contract/collections.types.js";

type Args = Record<string, unknown>;
function initialCapabilities(store: IPersistenceStore): IPersistenceCapabilities | undefined {
    try { return store.getCapabilitiesSnapshot?.(); }
    catch (error) {
        // A remote SlotStore has no snapshot until initializeAsync discovers it.
        if (error instanceof PersistenceError && error.code === "operation_not_supported") return undefined;
        throw error;
    }
}
const FR: Record<string, string> = {
    capabilities: "Lire les limites du protocole et les garanties de durabilité.",
    isSupport: "Vérifier le support technique configuré d'une opération sur la cible autorisée, sans ouvrir de connexion de données.",
    "collections.append": "Ajouter atomiquement un lot borné d'entrées immuables indexées sur un backend compatible.",
    "collections.query": "Lire une page bornée d'une collection avec un curseur de snapshot signé ou un lot d'identifiants.",
    "collections.groups": "Lire les groupes d'index, leurs comptes et bornes temporelles sans rejouer les payloads.",
    "collections.status": "Lire les garanties, la rétention, les quotas et les compteurs de la collection.",
    "collections.prune": "Supprimer administrativement une page bornée d'entrées éligibles selon la rétention.",
    get: "Lire la tête d'un document ou une révision immuable.", put: "Créer ou modifier avec expectedRevision et une clé d'idempotence.",
    list: "Lister les documents autorisés avec pagination bornée.", listRevisions: "Lister les révisions immuables d'un document autorisé.",
    delete: "Ajouter une suppression logique en conservant l'historique et les fichiers.", purge: "Purger définitivement une révision ou un artefact sans référence après rétention.",
    beginArtifact: "Réserver un transfert. Les octets passent par le point HTTP authentifié.",
    commitArtifact: "Vérifier et publier atomiquement un transfert terminé.", abortArtifact: "Annuler un transfert inactif.",
    getArtifact: "Lire les métadonnées ; les octets passent par le point HTTP authentifié.",
    uploadAccess: "Autoriser un flux de transfert et lire ses métadonnées cibles.",
    "server.register": "Déclarer un serveur avec une référence vault. databaseId sélectionne le stockage PostgreSQL ou MySQL des documents.",
    "server.get": "Lire la déclaration d'un serveur sans valeur secrète.",
    "server.list": "Lister les serveurs autorisés, dont le serveur local configuré au démarrage.",
    "database.register": "Déclarer une base sur un serveur existant avec une référence vault uniquement.",
    "database.get": "Lire la déclaration d'une base sans valeur secrète.",
    "database.list": "Lister les bases autorisées, avec filtre facultatif par serveur.",
    "credentials.check": "Vérifier une référence vault avec l'identité du service, sans retourner le secret ni se connecter à une base.",
};

class PersistenceAdapter extends McpAdapterBase {
    private readonly paths: PersistenceResources;
    private readonly configuration?: PersistenceConfigurationService;
    private readonly databases?: IDatabaseRouter;
    readonly catalog: PersistenceCatalog;
    constructor(private readonly store: IPersistenceStore, private readonly guard: IAccessGuard, options: IPersistenceBehaviorOptions) {
        super("persistence"); this.paths = new PersistenceResources(options.namespace);
        this.databases = options.databases;
        this.catalog = new PersistenceCatalog(initialCapabilities(store), !!options.registry, !!options.databases, options.databases?.getCollectionCapabilitiesSnapshot?.());
        if (options.registry) this.configuration = new PersistenceConfigurationService(options.registry, guard, options.namespace, options.credentials);
    }
    override getToolSupport(name: string) { return this.catalog.toolSupport(name); }
    async refreshCapabilitiesAsync(): Promise<void> {
        const snapshot = await this.store.getCapabilitiesAsync();
        this.catalog.replace(snapshot);
        this._forwardResourceChanged();
        this._forwardResourceContentChanged(CAPABILITIES_URI);
    }
    private target(args: Args): string { return normalizePersistenceTarget(args.databaseId === undefined ? undefined : { databaseId: segment(args.databaseId) }, this.catalog.databaseId); }
    private async targetAllowed(databaseId: string, request?: IMcpRequestContext): Promise<void> {
        if (databaseId !== "default") await this.allowed([{ capability: "persistence.read", resource: `persistence:database:${databaseId}`, resourcePath: this.paths.database(databaseId) }], request);
    }
    private async selected(databaseId: string): Promise<IPersistenceStore> {
        if (databaseId === this.catalog.databaseId) return this.store;
        if (!this.databases) fail("operation_not_supported", "No router serves this persistence target");
        return this.databases.resolveAsync(databaseId);
    }
    private async requireSupport(store: IPersistenceStore, operation: PersistenceOperation, databaseId: string): Promise<void> {
        const descriptor = await store.getSupportAsync(operation, { databaseId });
        if (!descriptor.isSupport) fail(descriptor.reason === "retention-disabled" ? "retention_blocked" : "operation_not_supported", "This operation is not enabled for the persistence target");
    }
    private check(capability: string, kind: "document" | "artifact", key: IDocumentKey): IAccessCheck {
        const resourcePath = kind === "document" ? this.paths.document(key.namespace, key.id, key.databaseId)
            : key.databaseId && key.databaseId !== "default" ? `${this.paths.database(key.databaseId)}/namespaces/${segment(key.namespace)}/artifacts/${segment(key.id)}` : this.paths.artifact(key.namespace, key.id);
        return { capability: `persistence.${capability}`, resource: `persistence:${key.databaseId ?? "default"}:${kind}:${segment(key.namespace)}/${segment(key.id)}`, resourcePath };
    }
    private async decisions(checks: IAccessCheck[], request?: IMcpRequestContext): Promise<IAccessDecision[]> {
        const decisions = await this.guard.authorizeAsync(checks, request);
        if (decisions.length !== checks.length) fail("policy_denied", "No complete authorization decision");
        return decisions;
    }
    private async allowed(checks: IAccessCheck[], request?: IMcpRequestContext): Promise<IAccessDecision[]> {
        const decisions = await this.decisions(checks, request);
        if (decisions.some(d => !d.allowed || d.constraints)) {
            for (const d of decisions) if (d.allowed) this.guard.report(d, "refused", "policy_denied");
            fail("policy_denied", "Access refused");
        }
        return decisions;
    }
    private async mutation<T>(checks: IAccessCheck[], request: IMcpRequestContext | undefined, action: () => Promise<T>): Promise<T> {
        const decisions = await this.allowed(checks, request);
        try { const result = await action(); for (const d of decisions) this.guard.report(d, "success"); return result; }
        catch (error) { for (const d of decisions) this.guard.report(d, "failure", error instanceof PersistenceError ? error.code : "store_unavailable"); throw error; }
    }
    private async upload(store: IPersistenceStore, databaseId: string, args: Args, request?: IMcpRequestContext) {
        const namespace = segment(args.namespace), uploadId = segment(args.uploadId);
        let upload;
        try { upload = await store.inspectUploadAsync(namespace, uploadId, MCP_STORE_CONTEXT, { databaseId }); }
        catch (error) {
            await this.allowed([this.check("write", "artifact", { namespace, id: "_new", databaseId })], request); throw error;
        }
        return upload;
    }
    async invoke(name: string, args: Args, request?: IMcpRequestContext): Promise<unknown> {
        if (configurationName(name)) {
            if (!this.configuration) fail("unsupported_format", "No configuration registry is installed");
            return this.configuration.invoke(name, args, request);
        }
        const databaseId = this.target(args);
        await this.targetAllowed(databaseId, request);
        const selected = () => this.selected(databaseId);
        if (name === "capabilities") return (await selected()).getCapabilitiesAsync(undefined, { databaseId });
        if (name === "isSupport") { const operation = normalizePersistenceOperation(args.operation); return (await selected()).getSupportAsync(operation, { databaseId }); }
        const namespace = segment(args.namespace);
        const context = MCP_STORE_CONTEXT;
        if (name.startsWith("collections.")) {
            const collection = segment(args.collection);
            const resourcePath = databaseId === "default" ? this.paths.collection(namespace, collection) : `${this.paths.database(databaseId)}/namespaces/${namespace}/collections/${collection}`;
            const capability = name === "collections.append" ? "persistence.write" : name === "collections.prune" ? "persistence.admin" : "persistence.read";
            const check: IAccessCheck = { capability, resource: "persistence:collection:" + namespace + "/" + collection, resourcePath };
            const invoke = async () => {
                const indexed = await selected();
                await this.requireSupport(indexed, normalizePersistenceOperation(name), databaseId);
                if (name === "collections.append") return indexed.appendEntriesAsync(args as unknown as ICollectionAppend, context);
                if (name === "collections.query") return indexed.queryEntriesAsync(args as unknown as ICollectionQuery, context);
                if (name === "collections.groups") return indexed.groupEntriesAsync(args as unknown as ICollectionGroups, context);
                if (name === "collections.status") return indexed.getCollectionStatusAsync(args as unknown as ICollectionKey & { filters?: readonly ICollectionFilter[] }, context);
                if (name === "collections.prune") return indexed.pruneEntriesAsync(args as unknown as ICollectionPrune, context);
                fail("invalid_request", "Unknown collection operation");
            };
            if (capability === "persistence.read") { await this.allowed([check], request); return invoke(); }
            return this.mutation([check], request, invoke);
        }
        // Resolve only after target authorization, then check support before data I/O.
        const forOperation = async (operation: PersistenceOperation) => {
            const store = await selected(); await this.requireSupport(store, operation, databaseId); return store;
        };
        switch (name) {
            case "list": {
                const page = await (await forOperation("list")).listAsync(args as unknown as IListDocuments, context);
                const decisions = await this.decisions(page.items.map(d => this.check("read", "document", { ...d, databaseId })), request);
                return { ...page, items: page.items.filter((_, i) => decisions[i]?.allowed && !decisions[i]?.constraints) };
            }
            case "get":
            case "listRevisions": {
                const key = { namespace, id: segment(args.id), databaseId };
                await this.allowed([this.check("read", "document", key)], request);
                return name === "get" ? (await forOperation("get")).getAsync(args as unknown as IDocumentKey & { revision?: number }, context)
                    : (await forOperation("listRevisions")).listRevisionsAsync(args as unknown as IDocumentKey & IPageRequest, context);
            }
            case "put": {
                const input = args as unknown as IPutDocument;
                if (!Array.isArray(input.references)) fail("invalid_request", "Expected references array");
                const store = await selected(), caps = await store.getCapabilitiesAsync(undefined, { databaseId });
                if (input.references.length > caps.limits.maxReferences) fail("invalid_request", "Too many references");
                const checks = [this.check("write", "document", { namespace, id: segment(args.id), databaseId })];
                for (const ref of input.references) { if (!ref || (ref.type !== "document" && ref.type !== "artifact")) fail("invalid_request", "Invalid reference"); checks.push(this.check("read", ref.type, { ...ref, databaseId })); }
                return this.mutation(checks, request, async () => {
                    await this.requireSupport(store, "put", databaseId);
                    if (input.references.some(ref => ref.type === "artifact")) await this.requireSupport(store, "getArtifact", databaseId);
                    return store.putAsync(input, context);
                });
            }
            case "delete": return this.mutation([this.check("delete", "document", { namespace, id: segment(args.id), databaseId })], request, async () => (await forOperation("delete")).deleteAsync(args as unknown as IDeleteDocument, context));
            case "purge": {
                const input = args as unknown as IPurge;
                if (!input.target || (input.target.type !== "document" && input.target.type !== "artifact")) fail("invalid_request", "Invalid purge target");
                return this.mutation([this.check("admin", input.target.type, { namespace, id: segment(input.target.id), databaseId })], request, async () => (await forOperation(`purge.${input.target.type}`)).purgeAsync(input, context));
            }
            case "beginArtifact": return this.mutation([this.check("write", "artifact", { namespace, id: "_new", databaseId })], request, async () => (await forOperation("beginArtifact")).beginArtifactAsync(args as unknown as IBeginArtifact, context));
            case "uploadAccess":
            case "commitArtifact":
            case "abortArtifact": {
                const store = await forOperation(name);
                const upload = await this.upload(store, databaseId, args, request);
                const checks = [this.check("write", "artifact", { namespace, id: upload.artifactId, databaseId })];
                if (name === "uploadAccess") return this.mutation(checks, request, async () => upload);
                return this.mutation<unknown>(checks, request, () => name === "commitArtifact"
                    ? store.commitArtifactAsync(args as unknown as IFinishArtifact, context) : store.abortArtifactAsync(args as unknown as IFinishArtifact, context));
            }
            case "getArtifact": {
                const key = { namespace, id: segment(args.id), databaseId };
                await this.allowed([this.check("read", "artifact", key)], request);
                return (await forOperation("getArtifact")).getArtifactAsync(key, context);
            }
            default: fail("invalid_request", "Unknown persistence tool");
        }
    }
    async executeToolAsync(_uri: string, tool: string, args: Args, request?: IMcpRequestContext): Promise<McpToolResult> {
        try {
            const definition = PERSISTENCE_TOOLS.find(t => t.name === tool);
            if (!definition) fail("invalid_request", "Unknown persistence tool");
            const schema = definition.inputSchema as { properties: Record<string, unknown>; required: string[] };
            if (Object.keys(args).some(k => !Object.hasOwn(schema.properties, k)) || schema.required.some(k => !Object.hasOwn(args, k))) fail("invalid_request", "Unknown or missing tool argument");
            const payload = (await this.invoke(tool.replace(/^persistence\./, ""), args, request)) ?? { ok: true };
            return { content: [{ type: "text", text: JSON.stringify(payload) }], structuredContent: payload as Record<string, unknown> };
        }
        catch (error) {
            const code = error instanceof PersistenceError ? error.code : "store_unavailable";
            const payload = { error: { code, message: error instanceof PersistenceError ? error.message : "Persistence operation failed" } };
            return { isError: true, content: [{ type: "text", text: JSON.stringify(payload) }], structuredContent: payload };
        }
    }
    async readResourceAsync(uri: string, request?: IMcpRequestContext): Promise<McpResourceContent | undefined> {
        if (uri === CAPABILITIES_URI) return { uri, mimeType: "application/json", text: JSON.stringify(await this.invoke("capabilities", {}, request)) };
        const configuration = /^persistence:\/\/(servers|databases)\/([^/]+)$/.exec(uri);
        if (configuration) return { uri, mimeType: "application/json", text: JSON.stringify(await this.invoke(configuration[1] === "servers" ? "server.get" : "database.get", { id: decodeURIComponent(configuration[2]!) }, request)) };
        const selected = /^persistence:\/\/databases\/([^/]+)\/documents\/([^/]+)\/([^/]+)(?:\/revisions\/(\d+))?$/.exec(uri);
        if (selected) return { uri, mimeType: "application/json", text: JSON.stringify(await this.invoke("get", { databaseId: decodeURIComponent(selected[1]!), namespace: decodeURIComponent(selected[2]!), id: decodeURIComponent(selected[3]!), ...(selected[4] ? { revision: Number(selected[4]) } : {}) }, request)) };
        const match = /^persistence:\/\/(documents|artifacts)\/([^/]+)\/([^/]+)(?:\/revisions\/(\d+))?$/.exec(uri);
        if (!match || (match[1] === "artifacts" && match[4])) return undefined;
        const args = { namespace: decodeURIComponent(match[2]!), id: decodeURIComponent(match[3]!), ...(match[4] ? { revision: Number(match[4]) } : {}) };
        return { uri, mimeType: "application/json", text: JSON.stringify(await this.invoke(match[1] === "documents" ? "get" : "getArtifact", args, request)) };
    }
}

export class PersistenceBehavior extends McpBehavior {
    private readonly configurationEnabled: boolean;
    private readonly persistence: PersistenceAdapter;
    private refreshing?: Promise<void>;
    private initialized = false;
    constructor(store: IPersistenceStore, guard: IAccessGuard, options: IPersistenceBehaviorOptions) {
        const adapter = new PersistenceAdapter(store, guard, options);
        super(adapter, { namespace: "persistence" });
        this.persistence = adapter;
        this.configurationEnabled = !!options.registry;
    }
    /** Load technical capabilities before publishing a provider. No caller policy is cached. */
    async initializeAsync(): Promise<void> { if (!this.initialized) await this.refreshCapabilitiesAsync(); }
    /** Refresh the instance catalog through Core's native grammar/list invalidation. */
    async refreshCapabilitiesAsync(): Promise<void> {
        this.refreshing ??= this.persistence.refreshCapabilitiesAsync().then(() => {
            this.initialized = true;
            this._invalidateGrammars();
        }).finally(() => { this.refreshing = undefined; });
        await this.refreshing;
    }
    /** Target-scoped capabilities must retain the caller context, never Core's shared root cache. */
    override async readResourceAsync(uri: string, request?: IMcpRequestContext): Promise<McpResourceContent | undefined> {
        if (uri === CAPABILITIES_URI) {
            try { return await this.persistence.readResourceAsync(uri, request); }
            // Core 1.4 reports an inaccessible resource from undefined. Throwing
            // from its resource handler would leave the request unanswered.
            catch { return undefined; }
        }
        return super.readResourceAsync(uri, request);
    }
    protected override _buildResources(): McpResource[] { return [{ uri: CAPABILITIES_URI, name: "Persistence capabilities", mimeType: "application/json", description: EN.capabilities! }]; }
    protected override _buildTemplate(): McpResourceTemplate[] {
        const templates = this.configurationEnabled ? PERSISTENCE_RESOURCE_TEMPLATES : PERSISTENCE_RESOURCE_TEMPLATES.slice(0, 3);
        const artifactMetadata = this.getTools().some(tool => tool.name === "persistence.getArtifact");
        return structuredClone(templates.filter(template => !template.uriTemplate.startsWith("persistence://artifacts/") || artifactMetadata));
    }
    protected override _buildGrammars(): Map<string, McpGrammar> {
        const tools = this.getTools();
        return new Map((["en", "fr"] as const).map(locale => {
            const descriptions = locale === "fr" ? FR : EN;
            const instructions = locale === "fr"
                ? "Le catalogue décrit cette instance et sa configuration. Utiliser capabilities et isSupport pour une cible sélectionnée ; le support technique ne donne aucune autorisation et ne garantit pas la disponibilité du serveur."
                : "The catalog describes this instance and its configuration. Use capabilities and isSupport for a selected target; technical support grants no authorization and does not guarantee server availability.";
            return [`default:${locale}`, McpGrammar.fromJSON({ server: { instructions }, tools: Object.fromEntries(tools.map(tool => {
                const properties = (tool.inputSchema as { properties?: Record<string, unknown> }).properties;
                return [tool.name, { description: descriptions[tool.name.replace(/^persistence\./, "")] ?? tool.description,
                    ...(properties?.databaseId ? { properties: { databaseId: locale === "fr" ? "Cible configurée ; ne confère aucune autorisation. Omettre pour la cible native de cette instance." : "Configured target; grants no authorization. Omit for this instance's native target." } } : {}) }];
            })) })];
        }));
    }
    protected override _buildTools(): McpTool[] {
        return this.persistence.catalog.buildTools();
    }
}
