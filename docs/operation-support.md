# Operation and target support

This working branch provides persistence.v1 revision 5 for SQL collections. Published version 0.5.0 provides revision 4. Publication is performed by the release workflow. Version 0.4.0 retains revision 3.

## One interface, explicit operation support

`SqlitePersistenceStore`, `SqlDocumentStore` and `PersistenceSlotStore` implement the same `IPersistenceStore`, including the collection methods. A method's presence is not evidence that a selected backend implements it. Unsupported operations fail explicitly, without fallback to another target or opening a SQL connection.

```ts
const support = await store.getSupportAsync("collections.append", { databaseId: "archive" });
if (support.isSupport) {
    await store.appendEntriesAsync({ ...batch, databaseId: "archive" }, context);
}

const canRead = await store.isSupport("get");
const capabilities = await store.getCapabilitiesAsync();
```

`isSupport(operation, target?, signal?)` returns a boolean. `getSupportAsync` returns `{operation,databaseId,isSupport,support,reason?}`. The operation name is a TypeScript literal union and a wire enum. Unknown operations are invalid requests. `support` reuses Core's `ToolSupport`: `full` and `partial` yield true; `planned` and `none` yield false. Partial support must be read with its reason and the target's effective limits.

The target selector is `{databaseId?:string}`. Omission and `default` select the native target of that store or provider. A bound SQL instance can report its canonical alias, such as `postgresql-main`. An explicitly different alias must be served by its configured router; it is never ignored. A registration alias is metadata, never a physical SQLite path.

`capabilities.operations` is the complete operation map for that target, and `capabilities.target` identifies its driver and canonical alias. Both additions are optional for old capability documents. New backends expose explicit support for every known operation; unknown or absent support never becomes Core's implicit `Full`.

| Operation family | SQLite | PostgreSQL / MySQL |
| --- | --- | --- |
| Document get/list/revisions/delete | Supported | Supported |
| Document put | Supported with references | Partial: document references only |
| Artifact metadata and bytes | Local store supports them | Unsupported |
| Indexed collections | Supported when enabled | Supported when enabled |
| Document/artifact purge | Conditional on configured finite retention and references | Document purge only, with finite retention; CLI/router default keeps it disabled |

The remote SDK is conservative before discovery: `collectionsEnabled` stays false until native capabilities are loaded. Its snapshots are target scoped. Without an HTTP transfer configuration, its byte-read/write operations report `none` with `transfer-not-configured`; artifact metadata operations remain independent. Caller-provided `context.subject` is never sent as identity.

## Support, authorization and availability

Support describes the implementation and operator configuration. Broker rights are evaluated separately on each call. A capability query for a named target checks access before looking up its registry metadata. It neither contacts the SQL endpoint nor resolves its Vault secret. Missing rights, unknown targets and backend outages are not silently converted into `isSupport:false`.

SQLite reports the existing `file-sync` or `file-and-directory-sync` guarantee. SQL reports `server-configured`; a successful mutation follows its transaction commit, without asserting unverified server fsync, replication, backup or high-availability settings. PostgreSQL/MySQL credentials continue to come from Vault and the operator endpoint allowlist remains authoritative.

SQL cursors now bind the selected canonical alias as well as subject and query. Aliases pointing at the same physical database still share its data and quotas; they do not form independent physical tenant boundaries.

## Native Core catalog and grammar

No Core dependency or source is changed. The behavior uses the existing Core 1.4.1 extension points:

- `getToolSupport()` hides `none`/`planned` tools from `tools/list`.
- `_buildTools()` supplies descriptors and effective schema limits for the instance through Core's native behavior API.
- `McpGrammar.fromJSON()` supplies EN/FR descriptions and instructions.
- `_invalidateGrammars()` refreshes the grammar and tool catalog and drives Core's `tools/list_changed` notification.

```ts
const behavior = new PersistenceBehavior(store, guard, { namespace: root });
await behavior.initializeAsync();
const server = new McpServerBuilder()
    .withGrammarResolver(() => "default:fr")
    .withTransport(transport)
    .register(behavior)
    .build();
await server.start();

// After an operator-owned backend capability/configuration change:
await behavior.refreshCapabilitiesAsync();
```

Initialize before publication. A directly available synchronous backend snapshot can seed the catalog for compatibility; an undiscovered remote store initially advertises only introspection until asynchronous initialization succeeds. Keep an active grammar resolver so this Core version can notify connected sessions on refresh.

The catalog is scoped to the instance, not dynamically rewritten for each caller or tool call. Core 1.4.1's grammar resolver is synchronous and lacks that request context. No custom grammar engine, private Core modification or workaround is introduced. Private target aliases never enter public schema enums. Capability resources are authorized on every read without a caller-dependent shared content cache; inaccessible resources use Core's native resource-not-found response. A routing instance advertises a structural union for document tools and explicitly configured SQL collection tools; `isSupport` and execution remain authoritative for the selected target.

Native schemas narrow page/batch/index limits and supported reference/purge variants. A hidden tool called directly through MCP receives Core's native unknown-tool refusal before adapter execution. Direct backend methods instead return `operation_not_supported`; admitted tools selecting an unsupported target receive the explicit business error after authorization. Disabled retention retains `retention_blocked`.

## Multiple instances and verification

Library assembly can publish separately bound SQLite, PostgreSQL and MySQL stores into different broker slots using the same behavior and client interface. The CLI's `MCP_PERSISTENCE_SLOT` defaults to `persistence`; use distinct slots, resource roots, data directories and transfer ports for multiple CLI instances. The CLI's existing local/default and configured SQL routing remain available; no new SQL engine or automatic data migration is introduced.

The multi-instance suite uses three separate child processes. Local tests use explicitly labelled SQL connection sentinels for metadata and negative I/O checks. Real SQL scenarios require the existing `PERSISTENCE_TEST_POSTGRES` and `PERSISTENCE_TEST_MYSQL` fixtures; they are skipped when absent. The existing CI supplies isolated PostgreSQL 17 and MySQL 8.0. The installed Broker 1.11 fixture uses one provider owner for the three scoped roots, with separate caller permissions; this does not establish a three-owner declaration test.

The current working-branch evidence covers support matrices, native catalog/schema agreement, bound aliases/default normalization, negative authorization and I/O checks, actual selected SQL rows, all three collection backends and cursor boundaries. Local Persistence validation passes 91 tests with 29 real SQL tests explicitly skipped when fixtures are absent. The isolated CI passes all 120 tests. The SQL telemetry integration additionally passes 26 end-to-end checks including cold-cache and SQL container restart. See [the executed SQL evidence](sql-collections.md#executed-sql-evidence-13-december-2026). No local shared MySQL service or broker on 3000/3001 is used.
