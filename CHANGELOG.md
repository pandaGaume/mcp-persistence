# Changelog

## 0.6.0 - 2026-12-13

- Implement opt-in PostgreSQL/MySQL indexed collections through the existing common interface and target router.
- Extend collection status with server-configured durability, persistence.v1 revision 5, and native configured collection catalogs.
- Validate SQL collection semantics and cold-cache telemetry recovery through real broker/Vault and isolated SQL CI services.

## 0.5.0 - 2026-12-13

- Unify SQLite, SQL and remote clients behind operation and target support with Core ToolSupport, explicit unsupported operations and target-bound cursors.
- Adapt each instance catalog and schema limits through native Core behavior/grammar hooks, with initialization and catalog-change notification; keep Core unchanged and omit per-request grammar rewriting.
- Add separate-process SQLite/PostgreSQL/MySQL validation using the existing isolated SQL CI services; make the CLI slot configurable.

## 0.4.0 - 2026-12-12

- Add optional generic indexed collections to the local SQLite backend, with atomic batch append, indexed query/groups, scoped status and bounded retention pruning.
- Reuse broker authorization, WAL/FULL transactions, durable idempotence receipts, namespace quotas and persistent cursor keys.
- Advertise effective collection row/byte/cardinality limits and retain exact application sort keys and typed index values.
- Publish persistence.v1 contract revision 3 and document the new companion API without changing documents, artifacts or remote SQL backends.

## 0.3.0 - 2026-11-06

- Declare servers and databases through MCP, preserving the managed local/default SQLite startup registration.
- Resolve credential references through a separate authenticated vault client on the broker; no secrets in registration metadata.
- Store documents, revisions, references and idempotency in PostgreSQL or MySQL selected with databaseId; no automatic local fallback.
- Add per-database authorization, operator SQL endpoint allowlisting, verified TLS and persistence.v1 contract revision 2.
- Add real broker/vault and SQL integration scenarios with a reusable validation workflow.

## 0.2.0 - 2026-11-06

- Add the GitHub Actions release workflow with npm OIDC trusted publishing.
- Validate the release tag against package.json before running checks and publishing.
- Publish the initial source tree, contract documentation and examples in the dedicated repository.
- Keep the MCP wire contract at persistence.v1, revision 1.

## 0.1.0 - 2026-11-06

- Initial manual npm publication: versioned documents, SQLite and file artifacts, broker-authorized MCP tools and streaming transfers.
- Include backend-independent protocol schemas and the persistence.v1 JSON manifest.
