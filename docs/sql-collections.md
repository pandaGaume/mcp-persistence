# PostgreSQL and MySQL indexed collections

Version 0.6.0 implements the existing generic collection contract on PostgreSQL and MySQL. Collections remain disabled unless enabled by the operator. Artifact bytes remain local to the SQLite/file backend. No application schema, arbitrary SQL, new driver, query language or fallback store is introduced.

## Configuration and support

```ts
const store = new SqlDocumentStore(
    "postgresql", connector, Infinity, "archive",
    { retentionMs: 90 * 24 * 60 * 60 * 1000,
      cardinalityLimits: { serviceId: 1000, sourceKey: 1000 } }
);
```

The fifth argument defaults to `false`. `connector` is the existing allowlisted SQL connector with Vault credential resolution. A `PersistenceDatabaseRouter` accepts the same trusted collection profile as its fourth argument. CLI `MCP_PERSISTENCE_COLLECTIONS_*` settings now apply to local SQLite and routed SQL targets. Clients cannot choose operator quotas or retention.

`capabilities` and `isSupport` describe configured support without opening SQL or resolving a Vault secret. Both `none` when disabled and `full` when enabled remain distinct from authorization and availability. A first actual data operation initializes and validates the SQL schema. Native Core tools and schemas use this configured support; private database aliases are never inserted into public enums. A routing catalog exposes a structural union, with authorization and support checked on the actual selected target for every invocation.

## Commit, ordering and concurrency

Append commits the batch, typed indexes, sequence, counters, namespace quota checks and idempotence receipt in one transaction. The existing shared SQL row lock serializes writers from separate processes. The acknowledgement follows successful COMMIT. An uncertain connection outcome is not proof of rollback; retry the identical request and idempotency key. This does not guarantee exactly-once source delivery.

SQL status reports `server-configured`. WAL/fsync, InnoDB durability, replication, backup and high availability depend on the database deployment. A successful process/container restart test does not establish power-loss or host-loss guarantees.

Strings are compared as binary UTF-8, including case, trailing spaces and long keys. Bounded prefix indexes avoid indexing an oversized complete key; complete values still determine equality and order. Scalar types remain distinct. Exact uint64 nanoseconds and metric values stay application strings; they never pass through an unsafe JavaScript integer. Group/status responses use a consistent read transaction. No historical payload replay is needed for grouping.

Admission timestamps and logical expiry use the SQL server clock. Original telemetry timestamps remain unchanged. Collection cursors bind the canonical database alias, subject, query and admission-sequence ceiling, and use the persisted primary cursor key. They survive provider restart within their fifteen-minute lifetime. Expired or pruned rows can disappear between pages; the cursor does not retain deleted snapshots.

## Quotas, retention and shared writers

Each initialized `(namespace, collection)` persists its normalized operator profile. A writer or reader configured with a different retention/limit profile refuses that collection. Stop and coordinate all writers before changing a profile. Separate collections can have different trusted profiles. Aliases pointing at the same physical database share data and namespace quotas; they do not provide physical isolation.

Namespace quotas count document revisions, physical collection entries and idempotence receipts. Collection entries still count when expired or when a later process starts with collections disabled. Expiry is logical read filtering, not physical erasure. Administrative `collections.prune` removes a bounded eligible batch and updates indexes/counters atomically. No automatic maintenance job or legal-erasure guarantee is introduced.

## SQL schema upgrade and rollback

The existing document-only SQL schema is version 1. Explicit collection use upgrades it to version 2 and preserves documents, revisions, references, receipts and the cursor key. With collections disabled, a new binary can still open version 2 and must count its stored collection usage. Disabling the extension does not downgrade or delete data.

Back up the complete dedicated SQL database and stop older providers before enabling collections. Published 0.5.0 understands only SQL schema 1 and refuses schema 2 when opening it. This does not fence an already-running old writer: it must be stopped before upgrade. Rollback requires a compatible full backup, not manually editing the schema marker. MySQL DDL is not a transactional migration; interrupted setup must be retried before serving collection operations.

## Verification

The existing CI owns isolated PostgreSQL 17 and MySQL 8.0 services. Collection conformance tests exercise the real engines when their fixture variables are present; local runs without SQL report explicit skips. The separate SQL telemetry runner requires both SQL fixtures and compiled runtimes in CI and fails if either is missing. Its integration job runs in the private Cyan Protobuf repository so that no additional cross-repository secret or public copy of Protobuf source is needed. The public Persistence CI retains all SQL conformance tests. It covers three OTLP signals, two tenants, exact data recovery, cold Cache, refused primary writes, process restarts and the CI-owned database container restart. Results are recorded separately from the original M3 SQLite proof.

See the generated CI artifact `sql-telemetry-results` for the actual result and runtime hashes. No shared local MySQL service or broker on ports 3000/3001 is used.

## Executed SQL evidence, 13 December 2026

The [public Persistence CI](https://github.com/pandaGaume/mcp-persistence/actions/runs/49044765753) passed all 120 tests with PostgreSQL 17 and MySQL 8.0. The private Protobuf integration job passed the same 120 tests, 85 targeted Gateway tests and all 26 end-to-end checks. Gateway also passed its complete 367-test check locally.

For each engine, the real Gateway recovered eight records with identical IDs, payload hashes and exact nanoseconds after forced restart of Gateway, Persistence, Cache and the job-owned SQL container. An empty Cache produced eight primary misses; subsequent Cache outage permitted four more committed records. Confirmed primary disconnection returned HTTP 503 and its input was absent after recovery. No owned child process remained. Broker and Vault stayed alive during recovery.

Read the [full validation and unchanged machine report](https://github.com/pandaGaume/mcp-open-telemetry/blob/108424e36b750fa3af05786402048b68f9a5bab7/docs/integrations/SQL_COLLECTIONS_VALIDATION.md). The executed Persistence code is revision `5e07282e3a6704de08096699f6cc2e9aeecdc06c`; later documentation-only commits do not change that implementation. The proof covers preserved-data process/container restart, not host power loss, backup restoration or failover. This proof predates the 0.6.0 version bump; its recorded runtime labels and hashes remain unchanged.
