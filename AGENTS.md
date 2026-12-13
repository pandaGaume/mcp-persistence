# mcp-persistence

Never use the U+2014 character in files or replies.

Current user-authorized work (2026-12-12): unify isSupport per operation and target and validate separate SQLite/PostgreSQL/MySQL instances. Reuse native mcp-core ToolSupport, behavior schemas and grammar invalidation. Do not modify Core, install dependencies, introduce a query language or work around its missing per-request grammar context. Keep support, authorization and availability distinct. Working branches use features/ or fix/ and commits have no cryptographic signature or added attribution.

Human authorization on 2026-12-13: implement PostgreSQL/MySQL collections and end-to-end telemetry restart validation. Locked npm ci --ignore-scripts for Gateway and compilation of pinned Protobuf/Gateway are authorized only in isolated CI. No local installation or shared local SQL service changes are authorized. Keep SQL durability server-configured and storage ACK distinct from execution result.

Read README.md and docs/brief_persistence_slot.md first. The README describes current behavior; the brief records the initial design. This is an initial implementation. Keep guarantees tied to tests and mark planned behavior clearly.

Development explicitly uses --dev and openGuard on loopback. Normal startup uses BrokerAccessGuard and must never fall back to openGuard. The broker HOWTO.md describes the transition through auth.dev to production OAuth.

Follow mcp-vault, mcp-cache and mcp-history for the store, behavior, slot client and reusable conformance pattern. Use mcp-core, mcp-broker-provider and mcp-uns; reuse broker authorization and UNS conventions. Do not introduce a transport or policy engine.

Keep application schemas, migrations and scene restoration in the consuming applications. Never turn client identifiers into physical paths. Test durability, concurrency, idempotence, crash recovery and authorization with a real broker before claiming these guarantees.
