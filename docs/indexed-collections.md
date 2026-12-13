# Optional indexed collections

Version 0.4.0 introduced generic append-only indexed collections on SQLite. Version 0.6.0 implements the same contract on PostgreSQL and MySQL; see [SQL collections](sql-collections.md). It is an optional companion to documents and artifacts, not a telemetry schema or a metrics analytics engine. Applications own payloads, sort-key encoding, index names and tenant mapping.

## Enable and inspect

Library assembly:

```ts
const store = new SqlitePersistenceStore({
    directory: "/srv/persistence",
    collections: {
        retentionMs: 90 * 24 * 60 * 60 * 1000,
        limits: { maxCollectionEntries: 10000, maxCollectionBytes: 16777216 },
        cardinalityLimits: { serviceId: 1000, sourceKey: 1000 }
    }
});
```

On Windows, the existing explicit `allowFileSyncOnly: true` option is also required. Durability remains `file-sync`; directory-entry synchronization is not promised.

The CLI supports:

| Environment variable | Meaning |
|---|---|
| `MCP_PERSISTENCE_COLLECTIONS_ENABLED` | `1` enables collections; otherwise disabled |
| `MCP_PERSISTENCE_COLLECTIONS_RETENTION_MS` | Positive admission-age limit, or `null` for no automatic expiry |
| `MCP_PERSISTENCE_COLLECTIONS_LIMITS` | JSON object overriding collection API/storage limits |
| `MCP_PERSISTENCE_COLLECTIONS_CARDINALITY_LIMITS` | JSON object mapping index names to maximum distinct live values |

The collection retention default is `null`. It is independent of the existing minimum retention for versioned documents and artifacts. Collection settings without explicit enablement, invalid limits and unknown limit names fail startup.

Read `persistence.capabilities`. Its optional `collections` field states support, contract `persistence.collections.v1`, effective retention, quotas and cardinality limits. Collection requests accept an optional `databaseId`. Omission or `default` selects the native target of the instance. SQL collections remain disabled by default; enabling them does not enable SQL artifact storage.

## Contract

The companion interface is [IIndexedCollectionStore](../src/contract/collections.types.ts). Existing `IPersistenceStore` methods retain their document/artifact semantics.

All requests identify an ASCII `namespace` and `collection`, each following the existing resource-segment rules. Entry ids and sort keys are bounded UTF-8 strings. Sort keys use binary UTF-8 ordering on all three engines; the application must choose an appropriate encoding. For unsigned nanoseconds, a 20-digit zero-padded decimal string preserves order without converting to a JavaScript number.

An input entry is:

```ts
{
    id: string;
    sortKey: string;
    payload: Json;
    indexes: Record<string, string | number | boolean>;
}
```

Index names follow existing resource-segment rules. Index values are typed: string `"9"` differs from numeric `9`. Unsafe integer numbers are refused; encode exact 64-bit values as strings. Arbitrary SQL and query-expression strings are never accepted.

Stored metadata adds a collection-local sequence, persisted admission time `storedAtMs`, and SHA-256 `payloadHash` over the canonical JSON payload. A retained id is immutable: identical content is a duplicate; different content conflicts. After retention/pruning, this is not a permanent global deduplication registry.

| Tool | Direct method | Result |
|---|---|---|
| `persistence.collections.append` | `appendEntriesAsync` | New accepted count, duplicate count and last sequence |
| `persistence.collections.query` | `queryEntriesAsync` | Bounded entries and admission-snapshot cursor |
| `persistence.collections.groups` | `groupEntriesAsync` | Bounded distinct groups, counts and selected index samples |
| `persistence.collections.status` | `getCollectionStatusAsync` | Effective limits, durability and scoped counts |
| `persistence.collections.prune` | `pruneEntriesAsync` | Bounded administrative removal and continuation indication |

### Append and acknowledgement

Append takes `entries[]` and `idempotencyKey`. One transaction commits the entire validated batch, secondary indexes, collection counters, namespace quota checks and compact idempotence receipt. Failed quota or conflicting-id operations roll back all new entries and indexes. An accepted response follows the primary transaction COMMIT. SQLite uses its existing WAL/`synchronous=FULL` configuration; SQL reports `server-configured` and relies on the operator's server durability settings.

`accepted` counts newly inserted entries; `duplicates` counts identical retained entries. An application acknowledging an already accepted logical record may combine these counts. Reuse an identical request and idempotency key after a lost response. A timeout does not prove that the transaction failed, and no exactly-once source-delivery guarantee is made.

Limits apply to batch/entry bytes, batch rows, index count/value bytes, stored rows/bytes and configured index cardinalities. Existing namespace quotas and the existing seven-day idempotency retention still apply. The namespace idempotence limit remains 100,000 retained keys; account for this when choosing ingestion batch frequency.

### Indexed pages and batch fetch

Query accepts optional `from`/`to` bounds on sortKey, interpreted as `[from,to)`, `order: "asc" | "desc"`, and typed filters `{index,op:"eq"|"gte"|"lte",value}`, combined with AND. Queries always remain inside the requested namespace and collection.

Use `ids[]` for a bounded batch lookup, and `projection: "ids"` for metadata, indexes and payload hash without payload bytes. This supports an application cache keyed by immutable id/hash without issuing one MCP call per entry. Cache misses can be fetched together.

The signed cursor binds the query, filters, namespace, collection, projection, order, subject context and initial admission-sequence ceiling. Reuse identical arguments with the cursor. Collection cursors have a 16 KiB wire ceiling, separate from the unchanged document cursor ceiling. They expire after fifteen minutes and survive a normal provider restart because the existing persistent cursor key is reused. Later appends are excluded; expired or pruned entries can disappear. This is not a retained MVCC snapshot across deletion.

Result count and encoded response budgets are enforced. The configured entry ceiling must fit a bounded MCP response. Limits report logical content/index accounting rather than exact SQLite page/filesystem overhead.

### Discovery groups

Groups require an indexed `groupBy`, with optional filters, sort-key range, `timeIndex`, `sampleIndexes[]`, limit and cursor. Results contain `value`, entry `count`, optional `first`/`last` string time-index bounds and selected indexes from the latest representative entry.

A timeIndex must use consistently ordered strings, such as a fixed UTC timestamp representation or zero-padded nanoseconds. Numeric time aggregation is explicitly unsupported. Group queries operate inside the primary database over indexes; the application does not replay historical payloads to build its service/source catalog. Counts describe records, not metric sums, rates, histogram percentiles or agent lifecycle inference.

### Retention, status and prune

Reads and groups exclude expired admission times even before physical cleanup. Restart does not reset an entry's age. `records`/`bytes` describe live entries; `storedRecords`/`storedBytes` also include expired entries awaiting physical pruning. Physical entries continue to consume quota until pruned. Logical TTL is not physical deletion: if expired entries saturate the physical quota, new ingestion remains blocked until an administrator explicitly prunes enough entries. No periodic deletion timer is enabled in this profile.

An unfiltered status reports collection-lifetime counters. A filtered status reports only matching retained data and advertises `counterScope: "filtered-retained"`; it does not invent historical per-tenant rejection totals or reveal another tenant's lifetime counters.

Prune takes `beforeStoredAtMs`, a bounded limit and an idempotency key. With finite retention it removes only eligible expired entries; with retention disabled, an administrator can explicitly prune older entries by admission cutoff. It returns `deleted` and `hasMore`; repeat using a new operation key to continue, or the same key to replay the same receipt. No unbounded startup replay or implicit retention deletion job is introduced.

## Authorization and cache boundary

Collection resources are `<root>/namespaces/<namespace>/collections/<collection>`. Reads, groups and status require `persistence.read`; append requires `persistence.write`; prune requires `persistence.admin`. Decisions are obtained before the collection query or mutation. Mutations report their result through the existing broker guard. Caller-supplied subjects are never trusted.

A gateway using one private collection for multiple tenants must enforce its own authenticated tenant boundary before every query/cache hit and add its tenant index filter to every internal read, group and filtered status request. A descriptive payload attribute is not a tenant identity. The persistence service credential is private to that gateway.

Caches are optional accelerators. A durable acknowledgement must not depend on a cache hit or be issued before the primary SQLite commit. A cache outage falls back to primary indexed reads; a primary outage cannot be disguised as durable acceptance by caching a volatile write.

## Verification and release

Tests cover exact text/integer preservation, typed filters, immutable ids, transaction rollback, byte/row/cardinality quotas, restart and receipt replay, signed snapshot pagination, retention before physical pruning, discovery groups and real broker read/write/admin decisions.

The broader document/artifact tests remain in the suite. Indexed collections were introduced in version 0.4.0 with persistence.v1 revision 3. Version 0.5.0 provides revision 4, including operation and target support. Version 0.6.0 provides revision 5 and PostgreSQL/MySQL collection support. Publication is performed by the release workflow.

For SQL migration, shared-writer profiles and server-side clock semantics, read [SQL collections](sql-collections.md).

## SQLite schema upgrade and rollback

A data root used only with collections disabled retains the existing schema version 2. Explicit collection enablement upgrades an existing root transactionally to version 3 and preserves its documents and artifacts. Opening a version 3 root with collections disabled keeps version 3 and its data; it does not downgrade or erase the extension.

Back up the complete stopped data root before enabling the extension. The older 0.3.0 binary understands schema versions through 2 and refuses version 3. Rolling back to that binary requires restoring the compatible backup, not manually editing user_version. No automatic down-migration is provided.
