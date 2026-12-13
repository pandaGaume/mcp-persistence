import assert from "node:assert/strict";
import { createHash, createHmac, randomBytes } from "node:crypto";
import { spawn } from "node:child_process";
import { createServer } from "node:net";
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
const here = dirname(fileURLToPath(import.meta.url));
const persistenceRoot = resolve(here, "../..");
const gatewayRoot = resolve(process.env.MCP_OTEL_GATEWAY_ROOT ?? join(persistenceRoot, "..", "mcp-open-telemetry"));
const cacheRoot = resolve(process.env.MCP_OTEL_CACHE_ROOT ?? join(persistenceRoot, "..", "mcp-cache"));
const output = resolve(process.env.MCP_OTEL_VALIDATION_DIR ?? join(persistenceRoot, ".local", "sql-telemetry"));
const required = process.argv.includes("--require-sql");
const preflightOnly = process.argv.includes("--preflight-only");
assert(process.argv.slice(2).every(arg => (arg === "--require-sql" || arg === "--preflight-only")), "Unknown validator argument");
const requireGateway = createRequire(join(gatewayRoot, "package.json"));
const requirePersistence = createRequire(join(persistenceRoot, "package.json"));
const secret = () => randomBytes(24).toString("hex");
const credentials = { sourceBlue: secret(), sourceRed: secret(), persistence: secret(), gateway: secret(), cache: secret() };
const sentinels = ["private-prompt-" + secret(), "private-body-" + secret(), "private-arguments-" + secret()];
const salt = randomBytes(32);
const pseudonym = value => createHmac("sha256", salt).update(String(value)).digest("hex").slice(0, 20);
const tenants = ["sql-blue", "sql-red"], signals = ["logs", "metrics", "traces"];
const baseNano = 1797076800000000001n, deadline = Date.now() + 180000, cacheResource = "/opentelemetry/records";
const report = { schemaVersion: 1, startedAt: new Date().toISOString(), status: "RUNNING", modelInvocations: 0, fixtureKind: "Controlled official OTLP/JSON into actual Gateway CLI, SQL Persistence provider, MemoryCacheStore and authenticated broker", ackMeaning: "OTLP reception and primary SQL transaction commit, not execution or a business outcome", versions: {}, artifactHashes: {}, engines: [], checks: [], limitations: ["Controlled functional interoperability, not throughput, production acceptance, power-loss or host-failure durability.", "The broker and Vault remain alive. The cache and all query result witnesses are volatile.", "SQL container restarts reuse the job-owned container filesystem; they do not prove backup restoration.", "Privacy evidence covers explicit fixture sentinels in returned records and logical SQL payloads, not encryption or complete PII detection.", "No native agents, LLM calls, local SQL discovery, package installation or database creation is performed by this runner."] };
let broker, vaultServer, active, modules, bundle, currentEngine, phase = "preflight", lastOperation = "preflight";
const children = [], clients = [], usedPorts = new Set(), expected = new Map();
const consoleOriginal = Object.fromEntries(["log", "info", "warn", "error"].map(name => [name, console[name]]));
const hash = value => createHash("sha256").update(value).digest("hex");
function canonical(value) { if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]"; if (value && typeof value === "object") return "{" + Object.keys(value).sort().map(key => JSON.stringify(key) + ":" + canonical(value[key])).join(",") + "}"; return JSON.stringify(value); }
const delay = ms => new Promise(done => setTimeout(done, ms));
function check(condition, name, evidence = {}) { lastOperation = name; assert(condition, name); report.checks.push({ engine: currentEngine ?? null, phase, name, status: "PASS", ...evidence }); }
function privacy(value) { const text = JSON.stringify(value); for (const sentinel of sentinels) assert(!text.includes(sentinel), "Private fixture sentinel leaked"); }
async function until(predicate, name, timeout = 15000) { lastOperation = name; const end = Math.min(deadline, Date.now() + timeout); while (Date.now() < end) { if (await predicate()) return; await delay(50); } throw new Error("Deadline: " + name); }
async function freePort() { for (;;) { const server = createServer(); await new Promise((ok, fail) => { server.once("error", fail); server.listen(0, "127.0.0.1", ok); }); const number = server.address().port; await new Promise(ok => server.close(ok)); if (![3000, 3001].includes(number) && !usedPorts.has(number)) { usedPorts.add(number); return number; } } }
function environment(extra = {}) { const result = {}; for (const key of ["PATH", "SystemRoot", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "USERPROFILE"]) if (process.env[key] !== undefined) result[key] = process.env[key]; return { ...result, ...extra }; }
function launch(role, file, args = [], extra = {}, cwd = persistenceRoot, ipc = true) {
 const child = spawn(process.execPath, [file, ...args], { cwd, env: environment(extra), windowsHide: true, stdio: ["ignore", "pipe", "pipe", ...(ipc ? ["ipc"] : [])] });
 const handle = { role, child, pid: child.pid, exited: false, ready: false, fresh: false, failure: false, outputBytes: 0, requests: new Map() };
 child.stdout.on("data", chunk => { handle.outputBytes += chunk.length; }); child.stderr.on("data", chunk => { handle.outputBytes += chunk.length; }); child.once("error", () => { handle.failure = true; });
 handle.exit = new Promise(done => child.once("exit", (code, signal) => { handle.exited = true; handle.exitCode = code; handle.signal = signal; for (const entry of handle.requests.values()) entry.fail(new Error("Owned worker exited")); handle.requests.clear(); done(); }));
 child.on("message", message => { if (message?.type === "ready") { handle.ready = true; handle.fresh = message.freshMemoryStore === true; } if (message?.type === "failed") handle.failure = true; const pending = handle.requests.get(message?.requestId); if (pending) { handle.requests.delete(message.requestId); if (message.type === "result") pending.ok(message.value); else pending.fail(new Error("Worker inspection failed")); } });
 children.push(handle); return handle;
}
async function terminate(handle) { if (!handle || handle.exited) return; handle.child.kill("SIGKILL"); let timer; try { await Promise.race([handle.exit, new Promise((_, fail) => { timer = setTimeout(() => fail(new Error("Owned child termination deadline")), 5000); })]); } finally { clearTimeout(timer); } }
let requestSequence = 0;
function inspect(handle, value) { return new Promise((ok, fail) => { const requestId = ++requestSequence; const timer = setTimeout(() => { handle.requests.delete(requestId); fail(new Error("SQL inspection deadline")); }, 10000); handle.requests.set(requestId, { ok: result => { clearTimeout(timer); ok(result); }, fail: error => { clearTimeout(timer); fail(error); } }); handle.child.send({ type: "inspect", requestId, ...value }); }); }
async function connect(slot, caller) { const client = new modules.McpClient({ name: "sql-telemetry-validation", version: "1" }, new modules.StreamableHttpTransport(broker.mcpUrl(slot), { headers: broker.bearer(caller), enableGetStream: false }), 6000); clients.push(client); active?.clients.push(client); await client.connect(); return client; }
async function tool(client, name, args) { lastOperation = name; const result = await client.callTool(name, args); assert(result.isError !== true, "MCP operation refused: " + name); assert(result.structuredContent && typeof result.structuredContent === "object", "MCP structuredContent required"); return result.structuredContent; }
async function query(signal, tenant, attributes) { const records = []; let cursor; for (let page = 0; page < 16; page++) { const reply = await tool(active.operator, "otel_query_" + signal, { tenantId: tenant, from: "0", to: "18446744073709551615", limit: 2, ...(attributes ? { attributes } : {}), ...(cursor ? { cursor } : {}) }); assert(Array.isArray(reply.items) && reply.items.length <= 2); records.push(...reply.items); assert(records.length <= 32); if (!reply.nextCursor) { assert.equal(new Set(records.map(record => record.id)).size, records.length); privacy(records); return records; } assert(reply.nextCursor !== cursor); cursor = reply.nextCursor; } throw new Error("Bounded query pagination did not end"); }
async function all(tenant, attributes) { const records = []; for (const signal of signals) records.push(...await query(signal, tenant, attributes)); return records; }
const storage = () => tool(active.operator, "otel_get_storage_status", { tenantId: tenants[0] });
function inputKey(signal, tenant, payload) { return JSON.stringify([currentEngine, tenant, signal, signal === "logs" ? payload.eventName : signal === "metrics" ? payload.sum.dataPoints[0].attributes.find(item => item.key === "cohort").value.stringValue : payload.spanId]); }
function fixture(signal, tenant, cohort, serial) {
 const time = baseNano + BigInt(serial * 100);
 const attributes = [{ key: "cohort", value: { stringValue: cohort } }, { key: "gen_ai.prompt", value: { stringValue: sentinels[0] } }];
 const resource = { attributes: [{ key: "service.name", value: { stringValue: "controlled-sql-telemetry" } }, { key: "service.instance.id", value: { stringValue: tenant } }, { key: "tenant.id", value: { stringValue: "spoofed-tenant" } }, { key: "mcp.arguments", value: { stringValue: sentinels[2] } }] };
 const scope = { name: "sql.telemetry.validation", version: "1" }; let records, payload;
 if (signal === "logs") { records = [0, 1].map(offset => ({ eventName: `sql.${cohort}.${offset}`, timeUnixNano: (time + BigInt(offset)).toString(), severityNumber: 9, attributes, body: { stringValue: sentinels[1] } })); payload = { resourceLogs: [{ resource, scopeLogs: [{ scope, logRecords: records }] }] }; }
 else if (signal === "metrics") { records = [{ name: "sql.controlled.counter", unit: "1", sum: { aggregationTemporality: 2, isMonotonic: true, dataPoints: [{ timeUnixNano: time.toString(), asInt: "9007199254740993", attributes }] } }]; payload = { resourceMetrics: [{ resource, scopeMetrics: [{ scope, metrics: records }] }] }; }
 else { records = [{ traceId: randomBytes(16).toString("hex"), spanId: randomBytes(8).toString("hex"), name: "sql.controlled.span", kind: 2, startTimeUnixNano: time.toString(), endTimeUnixNano: (time + 7n).toString(), attributes, status: { code: 2 } }]; payload = { resourceSpans: [{ resource, scopeSpans: [{ scope, spans: records }] }] }; }
 return { records, payload };
}
async function emit(tenant, cohort, serial) {
 const acknowledgements = [];
 for (const [index, signal] of signals.entries()) { const input = fixture(signal, tenant, cohort, serial + index); lastOperation = "otlp-" + signal;
  const response = await fetch(active.address + "/v1/" + signal, { method: "POST", headers: { "content-type": "application/json", authorization: "Bearer " + credentials[tenant === tenants[0] ? "sourceBlue" : "sourceRed"] }, body: JSON.stringify(input.payload), signal: AbortSignal.timeout(6000) });
  assert.equal(response.status, 200); assert.equal(response.headers.get("content-type")?.split(";")[0], "application/json"); const ack = await response.json();
  assert.equal(Number(ack.partialSuccess?.[signal === "logs" ? "rejectedLogRecords" : signal === "metrics" ? "rejectedDataPoints" : "rejectedSpans"] ?? 0), 0);
  for (const record of input.records) expected.set(inputKey(signal, tenant, record), { time: signal === "logs" ? record.timeUnixNano : signal === "metrics" ? record.sum.dataPoints[0].timeUnixNano : record.startTimeUnixNano, end: record.endTimeUnixNano });
  acknowledgements.push({ signal, httpStatus: 200, observedInputRecords: input.records.length, rejected: 0 });
 } return acknowledgements;
}
function verify(records, tenant, count) {
 assert.equal(records.length, count);
 for (const record of records) { assert.equal(record.tenantId, tenant); assert.equal(record.sourceId, currentEngine + "-" + tenant); const source = expected.get(inputKey(record.signal, tenant, record.payload)); assert(source, "Observed record must match an emitted input"); assert.equal(record.timeUnixNano, source.time); assert(BigInt(record.timeUnixNano) > 2n ** 53n);
  if (record.signal === "logs") { assert.equal(record.payload.timeUnixNano, source.time); assert.equal(record.payload.body, undefined); }
  if (record.signal === "metrics") { assert.equal(record.payload.sum.dataPoints[0].timeUnixNano, source.time); assert.equal(record.payload.sum.dataPoints[0].asInt, "9007199254740993"); assert.equal(record.payload.sum.aggregationTemporality, 2); }
  if (record.signal === "traces") { assert.equal(record.payload.startTimeUnixNano, source.time); assert.equal(record.payload.endTimeUnixNano, source.end); assert.equal(BigInt(source.end) - BigInt(source.time), 7n); }
 } privacy(records);
}
async function stopActive() { if (!active) return; for (const client of active.clients) client.disconnect(); await Promise.all([terminate(active.gateway), terminate(active.persistence), terminate(active.cache)]); await until(() => [active.slots.gateway, active.slots.persistence, active.slots.cache].every(slot => !broker.tunnel.getProviderInfo(slot)?.connected), "Owned providers disconnected"); }
async function startProcesses(profile) {
 active = { ...profile, clients: [], address: "http://127.0.0.1:" + profile.receiverPort };
 active.persistence = launch("persistence-" + currentEngine, join(here, "persistence-provider.mjs"));
 active.persistence.child.send({ type: "start", config: { driver: currentEngine, databaseId: profile.databaseId, directory: profile.directory, origin: broker.url, vaultToken: "persistence-vault", sql: { host: profile.sql.host, port: profile.sql.port, database: profile.sql.database }, slot: profile.slots.persistence, providerUrl: broker.providerUrl(profile.slots.persistence), providerSecret: credentials.persistence, root: profile.root, collections: { retentionMs: null, limits: { maxCollectionEntries: 1000, maxCollectionBytes: 16777216 }, cardinalityLimits: { serviceId: 100, sourceKey: 100 } } } });
 active.cache = launch("cache-" + currentEngine, join(here, "cache-provider.mjs")); active.cache.child.send({ type: "start", bundle, slot: profile.slots.cache, providerUrl: broker.providerUrl(profile.slots.cache), secret: credentials.cache });
 await until(() => { assert(!active.persistence.failure && !active.cache.failure, "Fixture initialization failed"); return active.persistence.ready && active.cache.ready; }, "SQL provider and fresh cache", 30000);
 active.backend = await connect(profile.slots.persistence, "operator");
 const caps = await tool(active.backend, "persistence.capabilities", { databaseId: profile.databaseId });
 assert.deepEqual(caps.target, { databaseId: profile.databaseId, driver: currentEngine }); assert.equal(caps.collections?.supported, true);
 for (const name of ["collections.append", "collections.query", "collections.groups", "collections.status"]) assert.equal(caps.operations?.[name]?.isSupport, true);
 // Metadata alone is not SQL readiness. This operation must actually query the backend.
 const status = await tool(active.backend, "persistence.collections.status", { namespace: profile.namespace, collection: "telemetry", databaseId: profile.databaseId }); assert.equal(status.durability, "server-configured");
 active.gateway = launch("gateway-" + currentEngine, join(gatewayRoot, "dist/cli.js"), ["--config", profile.configPath], { SQL_BLUE_TOKEN: credentials.sourceBlue, SQL_RED_TOKEN: credentials.sourceRed, SQL_GATEWAY_CALLER: "gateway", SQL_GATEWAY_PROVIDER: credentials.gateway }, gatewayRoot, false);
 await until(async () => { assert(!active.gateway.exited && !active.persistence.exited && !active.cache.exited, "Owned process exited before readiness"); try { const health = await fetch(active.address + "/health", { signal: AbortSignal.timeout(500) }); return health.ok && broker.tunnel.getProviderInfo(profile.slots.gateway)?.connected; } catch { return false; } }, "Gateway CLI readiness", 30000);
 active.operator = await connect(profile.slots.gateway, "operator"); active.blue = await connect(profile.slots.gateway, "blue");
 const state = await storage(); assert.equal(state.store, "persistence"); assert.equal(state.durability, "server"); assert.equal(state.metadata?.durability, "server-configured"); assert(active.cache.fresh);
}
async function docker(args) {
 assert.equal(process.env.GITHUB_ACTIONS, "true", "Container operations are confined to GitHub Actions");
 return new Promise((ok, fail) => { const child = spawn("docker", args, { stdio: ["ignore", "pipe", "pipe"], windowsHide: true }); let output = "", bytes = 0;
  const timer = setTimeout(() => { child.kill("SIGKILL"); fail(new Error("CI container operation deadline")); }, 30000);
  child.stdout.on("data", chunk => { bytes += chunk.length; if (bytes <= 16384) output += chunk.toString("utf8"); }); child.stderr.on("data", () => {});
  child.once("error", () => { clearTimeout(timer); fail(new Error("CI Docker unavailable")); }); child.once("exit", code => { clearTimeout(timer); if (code === 0 && bytes <= 16384) ok(output.trim()); else fail(new Error("CI container operation failed")); });
 });
}
async function restartSql(id) { assert(/^[a-f0-9]{64}$/.test(id ?? ""), "Exact job-owned SQL service container ID required"); const before = JSON.parse(await docker(["inspect", "--format", "{{json .State}}", id])); await docker(["restart", id]); let after; await until(async () => { after = JSON.parse(await docker(["inspect", "--format", "{{json .State}}", id])); return after.Running && after.Health?.Status === "healthy"; }, "Restarted SQL service health", 45000); assert.notEqual(after.StartedAt, before.StartedAt); return { sameContainer: true, changedStartedAt: true, healthy: true, container: pseudonym(id) }; }
async function versionOf(requireFrom, name) { let directory = join(requireFrom === requireGateway ? gatewayRoot : persistenceRoot, "node_modules", ...name.split("/")); for (let depth = 0; depth < 8; depth++) { try { const value = JSON.parse(await readFile(join(directory, "package.json"), "utf8")); if (value.name === name) return value.version; } catch {} const parent = dirname(directory); if (parent === directory) break; directory = parent; } throw new Error("Dependency version unavailable"); }
async function buildCacheFixture() {
 lastOperation = "build-real-cache-fixture";
 const { build } = await import(pathToFileURL(requireGateway.resolve("esbuild")).href);
 const cacheEntry = join(cacheRoot, "packages/mcp-cache/src/index.ts").replaceAll("\\", "/"); bundle = join(output, "cache-fixture.bundle.mjs");
 await build({ stdin: { contents: `export { MemoryCacheStore, CacheBehavior, buildCacheDeclaration } from ${JSON.stringify(cacheEntry)}; export { McpServerBuilder } from "@cyanmycelium/mcp-core"; export { DirectTransport } from "@cyanmycelium/mcp-broker-provider"; export { BrokerAccessGuard } from "@cyanmycelium/mcp-uns";`, resolveDir: persistenceRoot, sourcefile: "sql-cache-fixture-entry.mjs" }, outfile: bundle, bundle: true, format: "esm", platform: "node", target: "node22", logLevel: "silent", plugins: [{ name: "explicit-cache-peer-instances", setup(builder) { builder.onResolve({ filter: /^@cyanmycelium\/(mcp-core|mcp-broker-provider|mcp-uns)(\/.*)?$/ }, args => ({ path: args.path === "@cyanmycelium/mcp-uns" ? join(persistenceRoot, "node_modules/@cyanmycelium/mcp-uns/dist/index.js") : requirePersistence.resolve(args.path) })); } }] });
 report.artifactHashes.cacheFixtureBundle = hash(await readFile(bundle)); for (const name of ["@cyanmycelium/mcp-core", "@cyanmycelium/mcp-broker-provider", "@cyanmycelium/mcp-uns"]) report.versions["cache-peers/" + name] = await versionOf(requirePersistence, name);
}
async function setup() {
 lastOperation = "authenticated-broker-and-vault-setup";
 const core = await import(pathToFileURL(requireGateway.resolve("@cyanmycelium/mcp-core")).href), node = await import(pathToFileURL(requireGateway.resolve("@cyanmycelium/mcp-core/node")).href); modules = { ...core, ...node };
 const { startTestBroker } = await import(pathToFileURL(requireGateway.resolve("@cyanmycelium/mcp-broker/testing")).href);
 broker = await startTestBroker({
  callers: { gateway: { service: "sql-gateway" }, "persistence-vault": { service: "sql-persistence" }, blue: {}, red: {}, operator: {} },
  providers: { telemetry: { allowedResources: ["/tenants/**"] }, persistence: { allowedResources: ["/sql-telemetry/**"] }, cache: { allowedResources: [cacheResource + "/**"] }, vault: { allowedResources: ["/sql-vault/**"] } },
  policy: {
   roles: { transport: { capabilities: ["mcp.tools.list", "mcp.tools.call", "mcp.resources.read"] }, telemetry: { capabilities: ["telemetry.read"] }, operator: { capabilities: ["telemetry.read", "telemetry.operations.read", "persistence.read", "persistence.admin", "vault.read", "vault.write", "vault.share"] }, primary: { capabilities: ["persistence.read", "persistence.write"] }, cache: { capabilities: ["cache.read", "cache.write"] }, vaultReader: { capabilities: ["vault.read"] } },
   assignments: [ ...["user:blue", "user:red", "user:operator", "service:sql-gateway", "service:sql-persistence"].map(subject => ({ subject, role: "transport", resource: "/**" })), { subject: "user:blue", role: "telemetry", resource: "/tenants/" + tenants[0] }, { subject: "user:red", role: "telemetry", resource: "/tenants/" + tenants[1] }, { subject: "user:operator", role: "operator", resource: "/**" }, { subject: "service:sql-gateway", role: "primary", resource: "/sql-telemetry/**" }, { subject: "service:sql-gateway", role: "cache", resource: cacheResource + "/**" }, { subject: "service:sql-persistence", role: "vaultReader", resource: "/sql-vault/audiences/persistence" } ],
   slotResources: { vault: "/sql-vault", ...Object.fromEntries(["postgresql", "mysql"].flatMap(engine => [[`sql-${engine}`, `/sql-telemetry/${engine}/slot`], [`sql-${engine}-cache`, cacheResource + "/slot"], [`sql-${engine}-gateway`, "/tenants"]])) },
  },
  configure(builder) { builder.withProviderPrincipals([{ id: "telemetry", secret: credentials.gateway, allowedResources: ["/tenants/**"] }, { id: "persistence", secret: credentials.persistence, allowedResources: ["/sql-telemetry/**"] }, { id: "cache", secret: credentials.cache, allowedResources: [cacheResource + "/**"] }, { id: "vault", secret: credentials.vault = secret(), allowedResources: ["/sql-vault/**"] }]); },
 });
 const brokerPort = Number(new URL(broker.url).port); assert(![3000, 3001].includes(brokerPort)); usedPorts.add(brokerPort);
 // Vault uses Persistence's own module instances, then communicates over the real broker.
 const { McpServerBuilder } = await import(pathToFileURL(requirePersistence.resolve("@cyanmycelium/mcp-core")).href);
 const { DirectTransport } = await import(pathToFileURL(requirePersistence.resolve("@cyanmycelium/mcp-broker-provider")).href);
 const { BrokerAccessGuard } = await import(pathToFileURL(join(persistenceRoot, "node_modules/@cyanmycelium/mcp-uns/dist/index.js")).href);
 const { MemoryVaultStore, VaultBehavior, VaultKeyPair, VaultSlotStore, buildVaultDeclaration } = await import(pathToFileURL(join(persistenceRoot, "node_modules/@cyanmycelium/mcp-vault/dist/index.js")).href);
 const transport = new DirectTransport(broker.providerUrl("vault"), { secret: credentials.vault });
 vaultServer = new McpServerBuilder().withName("vault").withTransport(transport).register(new VaultBehavior(new MemoryVaultStore(), new BrokerAccessGuard(transport.broker), { keyPair: VaultKeyPair.generate(), namespace: "/sql-vault" })).build();
 await vaultServer.start(); assert.equal((await transport.broker.declare(buildVaultDeclaration({ version: "1", namespace: "/sql-vault" }))).accepted, true);
 return new VaultSlotStore("vault", await connect("vault", "operator"));
}
async function validateEngine(engine, sql, containerId, vault) {
 currentEngine = engine; phase = "startup";
 const alias = engine + "-main", namespace = "sql-" + randomBytes(12).toString("hex"), directory = join(output, namespace);
 await mkdir(directory, { recursive: true });
 await vault.writeAsync({ path: "persistence/" + engine, content: { kind: "keys", data: { username: sql.username, password: sql.password } } });
 await vault.shareAsync({ path: "persistence/" + engine, audiences: ["persistence"] });
 const profile = { sql, databaseId: alias, namespace, directory, root: "/sql-telemetry/" + engine, receiverPort: await freePort(), slots: { persistence: "sql-" + engine, cache: `sql-${engine}-cache`, gateway: `sql-${engine}-gateway` }, configPath: join(directory, "gateway.config.json") };
 const config = {
  receiver: { host: "127.0.0.1", port: profile.receiverPort, requestTimeoutMs: 5000 },
  sources: tenants.map((tenant, index) => ({ tenantId: tenant, sourceId: engine + "-" + tenant, tokenEnv: index === 0 ? "SQL_BLUE_TOKEN" : "SQL_RED_TOKEN" })),
  storage: { backend: "persistence", namespacePrefix: namespace, maxQueryResults: 100, persistence: { url: broker.mcpUrl(profile.slots.persistence), tokenEnv: "SQL_GATEWAY_CALLER", timeoutMs: 1000, databaseId: alias }, cache: { url: broker.mcpUrl(profile.slots.cache), tokenEnv: "SQL_GATEWAY_CALLER", timeoutMs: 500, ttlMs: 30000, maxBatch: 32, maxConcurrent: 2, maxValueBytes: 131072 } },
  broker: { url: broker.wsUrl, slotName: profile.slots.gateway, secretEnv: "SQL_GATEWAY_PROVIDER", reconnectDelayMs: 50, maxReconnectDelayMs: 100 }, events: { enabled: false },
 };
 await writeFile(profile.configPath, JSON.stringify(config, null, 2) + "\n", "utf8");
 await startProcesses(profile); check(true, "actual-sql-collection-and-gateway-ready", { target: alias, durability: "server", sqlDurability: "server-configured" });
 phase = "ack-cache-and-isolation";
 const acks = [], originals = new Map();
 for (const [index, tenant] of tenants.entries()) { acks.push({ tenant, acknowledgements: await emit(tenant, "durable", index * 10) }); const records = await all(tenant); verify(records, tenant, 4); originals.set(tenant, records); }
 check(true, "three-signals-two-authenticated-tenants", { records: 8, acknowledgements: acks });
 const beforeHit = (await storage()).cache.statistics.hits; await all(tenants[0]); const afterHit = (await storage()).cache.statistics.hits;
 check(afterHit > beforeHit, "actual-cache-hit", { hits: afterHit - beforeHit });
 const denied = await active.blue.callTool("otel_query_logs", { tenantId: tenants[1], from: "0", to: "18446744073709551615", limit: 2 });
 check(denied.isError === true && denied.structuredContent === undefined, "warm-cache-does-not-bypass-tenant-authorization");
 const sqlBefore = await inspect(active.persistence, { namespace, collection: "telemetry", sentinels });
 check(sqlBefore.records === 8 && sqlBefore.privateSentinelsAbsent, "privacy-before-logical-sql-storage", { records: sqlBefore.records });
 const page = await tool(active.operator, "otel_query_logs", { tenantId: tenants[0], from: "0", to: "18446744073709551615", limit: 1 }); assert(page.nextCursor); const oldCursor = page.nextCursor;
 const page2 = await tool(active.operator, "otel_query_logs", { tenantId: tenants[0], from: "0", to: "18446744073709551615", limit: 1, cursor: oldCursor });
 check(page.items.length === 1 && page2.items.length === 1 && page.items[0].id !== page2.items[0].id && !page2.nextCursor, "gateway-cursor-valid-before-restart");
 phase = "forced-restart";
 const old = [active.gateway.pid, active.persistence.pid, active.cache.pid]; await stopActive();
 let sqlRestart = { status: "NOT TESTED", reason: "No exact GitHub service container ID supplied" };
 if (containerId) sqlRestart = { status: "PASS", ...await restartSql(containerId) }; else assert(!required, "Required SQL container restart is missing");
 await startProcesses(profile);
 check(old.every((pid, index) => pid !== [active.gateway.pid, active.persistence.pid, active.cache.pid][index]) && active.cache.fresh, "three-processes-restarted-and-cache-cold", { distinctProcesses: 3 });
 const coldBefore = (await storage()).cache.statistics;
 for (const tenant of tenants) { const restored = await all(tenant); verify(restored, tenant, 4); assert.deepEqual(restored.map(record => [record.id, hash(canonical(record))]).sort(), originals.get(tenant).map(record => [record.id, hash(canonical(record))]).sort()); }
 const coldAfter = (await storage()).cache.statistics;
 check(coldAfter.misses > coldBefore.misses, "same-sql-records-reloaded-with-exact-ids-hashes-and-nanoseconds", { restoredRecords: 8, coldMisses: coldAfter.misses - coldBefore.misses, sqlRestart });
 const expiredCursor = await active.operator.callTool("otel_query_logs", { tenantId: tenants[0], from: "0", to: "18446744073709551615", limit: 1, cursor: oldCursor });
 check(expiredCursor.isError === true, "gateway-cursor-invalid-after-process-restart");
 phase = "cache-offline";
 const errors = (await storage()).cache.statistics.errors; await terminate(active.cache); await until(() => !broker.tunnel.getProviderInfo(profile.slots.cache)?.connected, "Cache disconnected");
 await emit(tenants[0], "cache-offline", 40); const fallback = await all(tenants[0], { cohort: "cache-offline" }); verify(fallback, tenants[0], 4);
 check((await storage()).cache.statistics.errors > errors, "cache-outage-keeps-primary-ingestion-and-reads", { records: 4 });
 phase = "primary-offline";
 await terminate(active.persistence); await until(() => !broker.tunnel.getProviderInfo(profile.slots.persistence)?.connected, "Primary disconnected");
 const unavailable = fixture("logs", tenants[0], "primary-offline", 60);
 const response = await fetch(active.address + "/v1/logs", { method: "POST", headers: { "content-type": "application/json", authorization: "Bearer " + credentials.sourceBlue }, body: JSON.stringify(unavailable.payload), signal: AbortSignal.timeout(6000) });
 check(response.status === 503, "disconnected-primary-is-never-an-optimistic-200", { httpStatus: response.status }); await response.arrayBuffer();
 await stopActive(); await startProcesses(profile);
 check((await query("logs", tenants[0], { cohort: "primary-offline" })).length === 0, "disconnected-primary-input-was-not-stored");
 const afterOutages = await inspect(active.persistence, { namespace, collection: "telemetry", sentinels });
 check(afterOutages.records === 12 && afterOutages.privateSentinelsAbsent, "sql-record-count-and-privacy-after-outages", { records: afterOutages.records });
 report.engines.push({ engine, status: "PASS", target: alias, restoredRecords: 8, totalCommittedRecords: 12, sqlContainerRestart: sqlRestart, retainedIds: [...originals.values()].flat().map(record => pseudonym(record.id)), exactNanoseconds: true, payloadHashesUnchanged: true });
 await stopActive(); active = undefined;
}
async function provenance() {
 for (const [label, root, files] of [ ["persistence", persistenceRoot, ["package.json", "dist/sql/sql.document.store.js", "dist/sql/sql.indexed.collections.js", "dist/server/persistence.behavior.js"]], ["gateway", gatewayRoot, ["package.json", "dist/cli.js", "dist/index.js"]], ["cache", cacheRoot, ["packages/mcp-cache/package.json", "packages/mcp-cache/src/memory/memory.cache.store.ts", "packages/mcp-cache/src/server/cache.behavior.ts"]] ]) {
  for (const file of files) report.artifactHashes[label + "/" + file] = hash(await readFile(join(root, file)));
  report.versions[label] = JSON.parse(await readFile(join(root, files[0]), "utf8")).version;
 }
 for (const file of await readdir(join(gatewayRoot, "dist"))) if (/^chunk.*\.js$/.test(file)) report.artifactHashes["gateway/dist/" + file] = hash(await readFile(join(gatewayRoot, "dist", file)));
 for (const file of ["validate-sql-telemetry.mjs", "persistence-provider.mjs", "cache-provider.mjs"]) report.artifactHashes["runner/" + file] = hash(await readFile(join(here, file)));
 for (const name of ["@cyanmycelium/mcp-core", "@cyanmycelium/mcp-broker-provider", "@cyanmycelium/mcp-broker"]) report.versions["gateway/" + name] = await versionOf(requireGateway, name);
 report.versions.node = process.version;
}
async function preflight() {
 await buildCacheFixture(); await setup();
 const cache = launch("cache-preflight", join(here, "cache-provider.mjs"));
 cache.child.send({ type: "start", bundle, slot: "sql-postgresql-cache", providerUrl: broker.providerUrl("sql-postgresql-cache"), secret: credentials.cache });
 await until(() => { assert(!cache.failure, "Cache fixture initialization failed"); return cache.ready; }, "Cache fixture preflight", 10000);
 const client = await connect("sql-postgresql-cache", "gateway");
 const capabilities = await tool(client, "cache.capabilities", {});
 check(capabilities.interface === "cache.v1" && cache.fresh, "real-cache-and-authenticated-broker-preflight-without-sql");
 report.status = "PREFLIGHT PASS"; report.reason = "Only the real Cache, broker and Vault fixtures ran; no SQL or Gateway ingestion proof is claimed";
}
async function main() {
 if (preflightOnly) { assert(!required, "Preflight cannot satisfy --require-sql"); await preflight(); return; }
 const configurations = [ ["postgresql", process.env.PERSISTENCE_TEST_POSTGRES, process.env.SQL_TELEMETRY_POSTGRES_CONTAINER_ID], ["mysql", process.env.PERSISTENCE_TEST_MYSQL, process.env.SQL_TELEMETRY_MYSQL_CONTAINER_ID] ];
 if (required) for (const [name, value, container] of configurations) { assert(value, "Missing required SQL fixture: " + name); assert(container, "Missing required job-owned container ID: " + name); }
 const enabled = configurations.filter(([, value]) => value);
 if (!enabled.length) { report.status = "NOT TESTED"; report.reason = "SQL fixture variables are absent; no SQL service was contacted"; return; }
 assert.equal(process.env.GITHUB_ACTIONS, "true", "Actual SQL validation is confined to the isolated GitHub job");
 await provenance(); await buildCacheFixture(); const vault = await setup();
 for (const [engine, value, container] of enabled) { assert(Date.now() < deadline, "Overall validation deadline"); const sql = JSON.parse(value); assert(typeof sql.host === "string" && typeof sql.database === "string" && Number.isInteger(sql.port) && typeof sql.username === "string" && typeof sql.password === "string", "Invalid isolated SQL fixture shape"); await validateEngine(engine, sql, container, vault); }
 report.status = "PASS";
}
function safeFailure(error) {
 if (error?.generatedMessage === true || error?.name === "SyntaxError") return "Assertion or input mismatch; raw values withheld";
 let message = String(error?.message ?? "Validation failed");
 for (const value of [...Object.values(credentials), ...sentinels, gatewayRoot, persistenceRoot, cacheRoot, output]) if (typeof value === "string" && value) message = message.replaceAll(value, "[redacted]");
 for (const key of ["PERSISTENCE_TEST_POSTGRES", "PERSISTENCE_TEST_MYSQL"]) {
  try { const config = JSON.parse(process.env[key] ?? "{}"); for (const value of [config.username, config.password]) if (value) message = message.replaceAll(value, "[redacted]"); } catch {}
 }
 return message.slice(0, 800);
}
await mkdir(output, { recursive: true });
for (const name of Object.keys(consoleOriginal)) console[name] = () => {};
try { await main(); }
catch (error) { report.status = "FAIL"; report.failure = { engine: currentEngine ?? null, phase, operation: lastOperation, name: error?.name ?? "Error", message: safeFailure(error) }; process.exitCode = 1; }
finally {
 for (const client of clients) client.disconnect();
 const outcomes = await Promise.allSettled(children.map(terminate));
 let brokerStopped = !broker, vaultStopped = !vaultServer;
 try { await vaultServer?.stop?.(); vaultStopped = true; await broker?.stop(); brokerStopped = true; } catch { report.status = "FAIL"; process.exitCode = 1; }
 report.cleanup = { childrenCreated: children.length, childrenAlive: children.filter(child => !child.exited).length, childTerminationFailures: outcomes.filter(outcome => outcome.status === "rejected").length, clientsDisconnected: clients.length, brokerStopped, vaultStopped };
 if (report.cleanup.childrenAlive || report.cleanup.childTerminationFailures) { report.status = "FAIL"; process.exitCode = 1; }
 report.finishedAt = new Date().toISOString(); report.elapsedMs = Date.parse(report.finishedAt) - Date.parse(report.startedAt);
 for (const [name, fn] of Object.entries(consoleOriginal)) console[name] = fn;
 await writeFile(join(output, "sql-telemetry-results.json"), JSON.stringify(report, null, 2) + "\n", "utf8");
 console.log(JSON.stringify({ status: report.status, engines: report.engines.map(engine => ({ engine: engine.engine, status: engine.status })), checks: report.checks.length, cleanup: report.cleanup, report: join(output, "sql-telemetry-results.json") }));
}




