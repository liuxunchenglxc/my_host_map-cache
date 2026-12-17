export {};
// Map API reverse proxy with database-only persistent LRU cache.
// Runtime: Deno 2.x. Drop-in replacement for the existing map-api server.
//
// Cache design:
// - SurrealDB is the only cache store. No in-process payload cache or LRU state.
// - A cache hit is one UPDATE by record id: update accessed_at_ms and RETURN AFTER.
// - A cache miss is one upstream request; a cacheable response is UPSERTed.
// - LRU eviction is performed by SurrealDB with an indexed ORDER BY subquery.
// - Deno only holds data needed by the current HTTP request/response. No cache
//   payloads, touch queues, hash cache, byte counters, or lookup-coalescing maps
//   are retained between requests.
// deno-lint-ignore-file no-explicit-any

declare const Deno: any;
type JsonObject = Record<string, unknown>;
type SqlStatement = { status?: string; result?: unknown; detail?: string; time?: string };
type ProviderConfig = {
  baseUrl: string;
  base: URL;
  basePath: string;
  baseHostname: string;
  headers: Record<string, string>;
  queryParams: Record<string, string>;
  defaultTtlSeconds: number;
  maxTtlSeconds: number;
  maxObjectBytes: number;
  forwardHeaders: string[];
  allowedRedirectHosts: string[];
  allowedRedirectHostSet: Set<string>;
  cacheEnabled: boolean;
};
type CachePayload = {
  status: number;
  statusText: string;
  headers: [string, string][];
  vary: [string, string | null][];
  storedAtMs: number;
  freshUntilMs: number;
  initialAgeSeconds: number;
  staleIfErrorSeconds: number;
  mustRevalidate: boolean;
  etag: string | null;
  lastModified: string | null;
};
type CacheResult = { entry: CachePayload; body: Uint8Array; sizeBytes: number };

function readPositiveInt(name: string, fallback: number): number {
  const raw = Deno.env.get(name);
  if (raw === undefined || raw.trim() === "") return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value <= 0) throw new Error(`${name} must be a positive integer`);
  return value;
}
function normalizeBasePath(value: string): string {
  let path = value.trim();
  if (!path.startsWith("/")) path = `/${path}`;
  path = path.replace(/\/+$/, "");
  return path || "/map";
}
function asStringRecord(value: unknown, label: string): Record<string, string> {
  if (value === undefined || value === null) return {};
  if (typeof value !== "object" || Array.isArray(value)) throw new Error(`${label} must be a JSON object`);
  const result: Record<string, string> = {};
  for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
    if (typeof item !== "string") throw new Error(`${label}.${key} must be a string`);
    result[key] = item;
  }
  return result;
}
function stringArray(value: unknown, fallback: string[], label: string): string[] {
  if (value === undefined || value === null) return fallback;
  if (!Array.isArray(value) || !value.every((item) => typeof item === "string")) {
    throw new Error(`${label} must be an array of strings`);
  }
  return value.map((item) => item.toLowerCase());
}
function boundedInt(value: unknown, fallback: number, label: string): number {
  if (value === undefined || value === null) return fallback;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) throw new Error(`${label} must be a non-negative integer`);
  return parsed;
}

const PORT = readPositiveInt("PORT", 8200);
const HOST = Deno.env.get("HOST") || "0.0.0.0";
const DB_URL = (Deno.env.get("DB_URL") || "http://127.0.0.1:8010").replace(/\/+$/, "");
const DB_USER = Deno.env.get("DB_USER") || "root";
const DB_PASSWORD = Deno.env.get("DB_PASSWORD") || "";
const DB_NS = Deno.env.get("DB_NS") || "map_cache";
const DB_NAME = Deno.env.get("DB_NAME") || "map_cache";
const CACHE_TABLE = "map_cache";
const CACHE_MAX_BYTES = readPositiveInt("MAP_CACHE_MAX_BYTES", 512 * 1024 * 1024);
const GLOBAL_MAX_OBJECT_BYTES = readPositiveInt("MAP_CACHE_MAX_OBJECT_BYTES", 512 * 1024);
const GLOBAL_MAX_TTL_SECONDS = readPositiveInt("MAP_CACHE_MAX_TTL_SECONDS", 30 * 24 * 60 * 60);
const STALE_ENTRY_RETENTION_MS = readPositiveInt("MAP_STALE_ENTRY_RETENTION_SECONDS", 30 * 24 * 60 * 60) * 1000;
const EVICTION_BATCH_SIZE = readPositiveInt("MAP_CACHE_EVICTION_BATCH_SIZE", 16);
const MAX_BACKGROUND_CACHE_TASKS = readPositiveInt("MAP_CACHE_BACKGROUND_CONCURRENCY", 1);
const UPSTREAM_TIMEOUT_MS = readPositiveInt("MAP_UPSTREAM_TIMEOUT_MS", 20_000);
const CLEANUP_INTERVAL_MS = readPositiveInt("MAP_CLEANUP_INTERVAL_SECONDS", 600) * 1000;
const BASE_PATH = normalizeBasePath(Deno.env.get("MAP_BASE_PATH") || "/map-api");
const ALLOW_HTTP = Deno.env.get("MAP_ALLOW_HTTP") === "true";
const PROXY_TOKEN = Deno.env.get("MAP_PROXY_TOKEN") || "";
const CORS_ORIGIN: string = Deno.env.get("MAP_CORS_ORIGIN") || "*";
const CORS_ALLOWED_ORIGINS = CORS_ORIGIN === "*"
  ? null
  : new Set(CORS_ORIGIN.split(",").map((item: string) => item.trim()).filter(Boolean));
const MAX_REDIRECTS = readPositiveInt("MAP_MAX_REDIRECTS", 3);
const encoder = new TextEncoder();
const DB_AUTH = `Basic ${base64ForBasicAuth(encoder.encode(`${DB_USER}:${DB_PASSWORD}`))}`;
const providers = await loadProviders();
const metrics = {
  hits: 0,
  misses: 0,
  bypasses: 0,
  revalidated: 0,
  staleIfError: 0,
  upstreamErrors: 0,
  cacheStored: 0,
  cacheStoreRejected: 0,
  cacheBackgroundSkipped: 0,
  cacheBackgroundErrors: 0,
};
// This counter limits temporary response-body caching work. It does not retain
// cache entries or LRU state.
let activeCacheTasks = 0;
let cleanupRunning = false;

async function loadProviders(): Promise<Map<string, ProviderConfig>> {
  const configPath = Deno.env.get("MAP_PROVIDERS")?.trim();
  if (!configPath) throw new Error("MAP_PROVIDERS is required and must point to a JSON configuration file");
  const configUrl = new URL(configPath, import.meta.url);
  let raw: string;
  try {
    raw = await Deno.readTextFile(configUrl);
  } catch (error) {
    throw new Error(`Failed to read MAP_PROVIDERS file "${configPath}" (resolved to "${configUrl.href}"): ${errorMessage(error)}`);
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error(`MAP_PROVIDERS file "${configPath}" must contain valid JSON`);
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("MAP_PROVIDERS must be a JSON object keyed by provider id");
  }
  const result = new Map<string, ProviderConfig>();
  for (const [id, rawConfig] of Object.entries(parsed as Record<string, unknown>)) {
    if (!/^[a-zA-Z0-9_-]{1,40}$/.test(id)) throw new Error(`Invalid provider id: ${id}`);
    if (!rawConfig || typeof rawConfig !== "object" || Array.isArray(rawConfig)) {
      throw new Error(`MAP_PROVIDERS.${id} must be an object`);
    }
    const config = rawConfig as Record<string, unknown>;
    if (typeof config.baseUrl !== "string") throw new Error(`MAP_PROVIDERS.${id}.baseUrl is required`);
    let base: URL;
    try {
      base = new URL(config.baseUrl);
    } catch {
      throw new Error(`MAP_PROVIDERS.${id}.baseUrl is not a valid URL`);
    }
    if (base.username || base.password || base.hash) {
      throw new Error(`MAP_PROVIDERS.${id}.baseUrl must not contain credentials or a fragment`);
    }
    if (base.protocol !== "https:" && !(ALLOW_HTTP && base.protocol === "http:")) {
      throw new Error(`MAP_PROVIDERS.${id}.baseUrl must use HTTPS (or set MAP_ALLOW_HTTP=true for HTTP)`);
    }
    const allowedRedirectHosts = stringArray(
      config.allowedRedirectHosts,
      [],
      `MAP_PROVIDERS.${id}.allowedRedirectHosts`,
    );
    result.set(id, {
      baseUrl: base.toString(),
      base,
      basePath: base.pathname.replace(/\/+$/, ""),
      baseHostname: base.hostname.toLowerCase(),
      headers: asStringRecord(config.headers, `MAP_PROVIDERS.${id}.headers`),
      queryParams: asStringRecord(config.queryParams, `MAP_PROVIDERS.${id}.queryParams`),
      defaultTtlSeconds: boundedInt(config.defaultTtlSeconds, 0, `MAP_PROVIDERS.${id}.defaultTtlSeconds`),
      maxTtlSeconds: boundedInt(config.maxTtlSeconds, GLOBAL_MAX_TTL_SECONDS, `MAP_PROVIDERS.${id}.maxTtlSeconds`),
      maxObjectBytes: boundedInt(config.maxObjectBytes, GLOBAL_MAX_OBJECT_BYTES, `MAP_PROVIDERS.${id}.maxObjectBytes`),
      forwardHeaders: stringArray(
        config.forwardHeaders,
        ["accept", "accept-language", "origin", "referer"],
        `MAP_PROVIDERS.${id}.forwardHeaders`,
      ),
      allowedRedirectHosts,
      allowedRedirectHostSet: new Set([base.hostname.toLowerCase(), ...allowedRedirectHosts]),
      cacheEnabled: config.cacheEnabled !== false,
    });
  }
  if (result.size === 0) throw new Error("MAP_PROVIDERS must contain at least one provider");
  return result;
}

function base64ForBasicAuth(bytes: Uint8Array): string {
  let binary = "";
  const chunkSize = 0x8000;
  for (let offset = 0; offset < bytes.length; offset += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(offset, Math.min(offset + chunkSize, bytes.length)));
  }
  return btoa(binary);
}
async function sha256Hex(value: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", encoder.encode(value));
  let hex = "";
  for (const byte of new Uint8Array(digest)) hex += byte.toString(16).padStart(2, "0");
  return hex;
}
function basicAuth(): string {
  return DB_AUTH;
}

// SurrealDB's CBOR RPC protocol transports Uint8Array values as native CBOR
// byte strings. This avoids JSON.stringify/JSON.parse and Base64 conversion
// for map tile bodies. The codec intentionally supports the value types used
// by this file and skips SurrealDB's custom CBOR tags while decoding results.
class CborWriter {
  private buffer = new Uint8Array(1024);
  private offset = 0;

  private ensure(extra: number): void {
    const needed = this.offset + extra;
    if (needed <= this.buffer.length) return;
    let capacity = this.buffer.length;
    while (capacity < needed) capacity = Math.max(capacity * 2, needed);
    const next = new Uint8Array(capacity);
    next.set(this.buffer.subarray(0, this.offset));
    this.buffer = next;
  }

  private byte(value: number): void {
    this.ensure(1);
    this.buffer[this.offset++] = value;
  }

  private raw(value: Uint8Array): void {
    this.ensure(value.byteLength);
    this.buffer.set(value, this.offset);
    this.offset += value.byteLength;
  }

  private head(major: number, value: number): void {
    if (!Number.isSafeInteger(value) || value < 0) throw new Error("CBOR length/integer is out of range");
    if (value < 24) {
      this.byte((major << 5) | value);
    } else if (value <= 0xff) {
      this.byte((major << 5) | 24);
      this.byte(value);
    } else if (value <= 0xffff) {
      this.byte((major << 5) | 25);
      this.ensure(2);
      new DataView(this.buffer.buffer).setUint16(this.offset, value, false);
      this.offset += 2;
    } else if (value <= 0xffffffff) {
      this.byte((major << 5) | 26);
      this.ensure(4);
      new DataView(this.buffer.buffer).setUint32(this.offset, value, false);
      this.offset += 4;
    } else {
      this.byte((major << 5) | 27);
      this.ensure(8);
      new DataView(this.buffer.buffer).setBigUint64(this.offset, BigInt(value), false);
      this.offset += 8;
    }
  }

  write(value: unknown): void {
    if (value === null || value === undefined) {
      this.byte(0xf6);
      return;
    }
    if (value === false) {
      this.byte(0xf4);
      return;
    }
    if (value === true) {
      this.byte(0xf5);
      return;
    }
    if (typeof value === "number") {
      if (Number.isSafeInteger(value)) {
        if (value >= 0) this.head(0, value);
        else this.head(1, -1 - value);
      } else {
        this.byte(0xfb);
        this.ensure(8);
        new DataView(this.buffer.buffer).setFloat64(this.offset, value, false);
        this.offset += 8;
      }
      return;
    }
    if (typeof value === "string") {
      const bytes = encoder.encode(value);
      this.head(3, bytes.byteLength);
      this.raw(bytes);
      return;
    }
    if (value instanceof Uint8Array) {
      this.head(2, value.byteLength);
      this.raw(value);
      return;
    }
    if (Array.isArray(value)) {
      this.head(4, value.length);
      for (const item of value) this.write(item);
      return;
    }
    if (typeof value === "object") {
      const entries = Object.entries(value as Record<string, unknown>);
      this.head(5, entries.length);
      for (const [key, item] of entries) {
        this.write(key);
        this.write(item);
      }
      return;
    }
    throw new Error(`Unsupported CBOR value: ${typeof value}`);
  }

  finish(): Uint8Array {
    return this.buffer.subarray(0, this.offset);
  }
}

function encodeCbor(value: unknown): Uint8Array {
  const writer = new CborWriter();
  writer.write(value);
  return writer.finish();
}

function decodeCbor(data: Uint8Array): unknown {
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  let offset = 0;

  function readLength(additional: number): number {
    if (additional < 24) return additional;
    if (additional === 24) return data[offset++];
    if (additional === 25) {
      const value = view.getUint16(offset, false);
      offset += 2;
      return value;
    }
    if (additional === 26) {
      const value = view.getUint32(offset, false);
      offset += 4;
      return value;
    }
    if (additional === 27) {
      const value = view.getBigUint64(offset, false);
      offset += 8;
      if (value > BigInt(Number.MAX_SAFE_INTEGER)) throw new Error("CBOR integer exceeds JavaScript safe range");
      return Number(value);
    }
    throw new Error("Unsupported indefinite or reserved CBOR length");
  }

  function readHalfFloat(bits: number): number {
    const sign = (bits & 0x8000) ? -1 : 1;
    const exponent = (bits >> 10) & 0x1f;
    const fraction = bits & 0x03ff;
    if (exponent === 0) return sign * Math.pow(2, -14) * (fraction / 1024);
    if (exponent === 31) return fraction === 0 ? sign * Infinity : NaN;
    return sign * Math.pow(2, exponent - 15) * (1 + fraction / 1024);
  }

  function readItem(): unknown {
    if (offset >= data.byteLength) throw new Error("Unexpected end of CBOR data");
    const first = data[offset++];
    const major = first >> 5;
    const additional = first & 0x1f;

    if (major === 7) {
      if (additional === 20) return false;
      if (additional === 21) return true;
      if (additional === 22) return null;
      if (additional === 23) return undefined;
      if (additional === 25) {
        const bits = view.getUint16(offset, false);
        offset += 2;
        return readHalfFloat(bits);
      }
      if (additional === 26) {
        const value = view.getFloat32(offset, false);
        offset += 4;
        return value;
      }
      if (additional === 27) {
        const value = view.getFloat64(offset, false);
        offset += 8;
        return value;
      }
      throw new Error(`Unsupported CBOR simple value: ${additional}`);
    }

    const length = readLength(additional);
    if (major === 0) return length;
    if (major === 1) return -1 - length;
    if (major === 2) {
      const start = offset;
      offset += length;
      if (offset > data.byteLength) throw new Error("Truncated CBOR byte string");
      // A view avoids copying the body a second time after response.arrayBuffer().
      return data.subarray(start, offset);
    }
    if (major === 3) {
      const start = offset;
      offset += length;
      if (offset > data.byteLength) throw new Error("Truncated CBOR text string");
      return new TextDecoder().decode(data.subarray(start, offset));
    }
    if (major === 4) {
      const result: unknown[] = [];
      for (let i = 0; i < length; i++) result.push(readItem());
      return result;
    }
    if (major === 5) {
      const result: Record<string, unknown> = {};
      for (let i = 0; i < length; i++) {
        const key = readItem();
        result[String(key)] = readItem();
      }
      return result;
    }
    if (major === 6) {
      // SurrealDB uses CBOR tags for record IDs, datetimes, NONE, etc. The
      // cache path only needs the underlying value, so the tag itself is skipped.
      return readItem();
    }
    throw new Error(`Unsupported CBOR major type: ${major}`);
  }

  const value = readItem();
  if (offset !== data.byteLength) throw new Error("Unexpected trailing CBOR data");
  return value;
}

async function surrealRpcQuery(
  sql: string,
  variables: Record<string, unknown> = {},
): Promise<SqlStatement[]> {
  const requestBody = encodeCbor({
    id: 1,
    method: "query",
    params: [sql, variables],
  });
  const response = await fetch(`${DB_URL}/rpc`, {
    method: "POST",
    headers: {
      "Authorization": basicAuth(),
      "Surreal-NS": DB_NS,
      "Surreal-DB": DB_NAME,
      "Accept": "application/cbor",
      "Content-Type": "application/cbor",
    },
    body: requestBody,
    signal: AbortSignal.timeout(12_000),
  });
  const responseBytes = new Uint8Array(await response.arrayBuffer());
  if (!response.ok) {
    const diagnostic = new TextDecoder().decode(responseBytes.subarray(0, 500));
    throw new Error(`SurrealDB CBOR RPC HTTP ${response.status}: ${diagnostic}`);
  }
  const envelope = decodeCbor(responseBytes);
  if (!envelope || typeof envelope !== "object") throw new Error("Unexpected SurrealDB CBOR RPC response");
  const record = envelope as Record<string, unknown>;
  if (record.error) throw new Error(`SurrealDB RPC error: ${JSON.stringify(record.error)}`);
  if (!Array.isArray(record.result)) throw new Error("Unexpected SurrealDB CBOR RPC result shape");
  const statements = record.result as SqlStatement[];
  const failed = statements.find((item) => item?.status === "ERR");
  if (failed) {
    const detail = typeof failed.detail === "string" ? failed.detail : JSON.stringify(failed.result);
    throw new Error(`SurrealQL error: ${detail || "unknown error"}`);
  }
  return statements;
}
async function surrealQuery(sql: string): Promise<SqlStatement[]> {
  const response = await fetch(`${DB_URL}/sql`, {
    method: "POST",
    headers: {
      "Authorization": basicAuth(),
      "Surreal-NS": DB_NS,
      "Surreal-DB": DB_NAME,
      "Accept": "application/json",
      "Content-Type": "text/plain; charset=utf-8",
    },
    body: sql,
    signal: AbortSignal.timeout(12_000),
  });
  const body = await response.text();
  if (!response.ok) throw new Error(`SurrealDB HTTP ${response.status}: ${body.slice(0, 500)}`);
  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch {
    throw new Error(`SurrealDB returned invalid JSON: ${body.slice(0, 300)}`);
  }
  if (!Array.isArray(parsed)) throw new Error("Unexpected SurrealDB /sql response shape");
  const statements = parsed as SqlStatement[];
  const failed = statements.find((item) => item.status === "ERR");
  if (failed) {
    const detail = typeof failed.detail === "string" ? failed.detail : JSON.stringify(failed.result);
    throw new Error(`SurrealQL error: ${detail || "unknown error"}`);
  }
  return statements;
}
function lastResult(statements: SqlStatement[]): unknown {
  return statements.length ? statements[statements.length - 1].result : undefined;
}
function resultRows(statements: SqlStatement[]): Record<string, unknown>[] {
  const result = lastResult(statements);
  return Array.isArray(result) ? result as Record<string, unknown>[] : [];
}

async function queryCacheTotals(): Promise<{ entries: number; bytes: number }> {
  const rows = resultRows(await surrealQuery(
    `SELECT count() AS entries, math::sum(size_bytes) AS bytes FROM ${CACHE_TABLE} GROUP ALL;`,
  ));
  const row = rows[0] || {};
  return {
    entries: Math.max(0, Number(row.entries) || 0),
    bytes: Math.max(0, Number(row.bytes) || 0),
  };
}

/**
 * Database-side LRU eviction.
 * The ordered subquery selects record IDs inside SurrealDB; payloads and IDs
 * are not transferred to Deno. Deno receives only the aggregate byte count.
 */
async function enforceCacheCapacity(): Promise<void> {
  let totals = await queryCacheTotals();
  let rounds = 0;
  while (totals.bytes > CACHE_MAX_BYTES) {
    if (++rounds > 100_000) throw new Error("LRU eviction exceeded the safety limit");
    await surrealQuery(
      `DELETE (SELECT VALUE id FROM ${CACHE_TABLE} ` +
      `ORDER BY accessed_at_ms ASC LIMIT ${EVICTION_BATCH_SIZE}) RETURN NONE;`,
    );
    const next = await queryCacheTotals();
    if (next.bytes >= totals.bytes) {
      // There are no evictable positive-size records left. Avoid a tight loop.
      console.error(`[map-cache] capacity remains above limit (${next.bytes} bytes); no further LRU progress`);
      return;
    }
    totals = next;
  }
}

async function cleanupOldEntries(): Promise<void> {
  const cutoff = Date.now() - STALE_ENTRY_RETENTION_MS;
  await surrealQuery(`DELETE ${CACHE_TABLE} WHERE stored_at_ms < ${cutoff};`);
  await enforceCacheCapacity();
}

async function initializeDatabase(): Promise<void> {
  if (!DB_PASSWORD) throw new Error("DB_PASSWORD is required");
  const ddl = [
    `DEFINE TABLE IF NOT EXISTS ${CACHE_TABLE} SCHEMALESS;`,
    `DEFINE FIELD IF NOT EXISTS cache_key ON TABLE ${CACHE_TABLE} TYPE string;`,
    `DEFINE FIELD IF NOT EXISTS body_bytes ON TABLE ${CACHE_TABLE} TYPE bytes;`,
    `DEFINE FIELD IF NOT EXISTS size_bytes ON TABLE ${CACHE_TABLE} TYPE int;`,
    `DEFINE FIELD IF NOT EXISTS stored_at_ms ON TABLE ${CACHE_TABLE} TYPE int;`,
    `DEFINE FIELD IF NOT EXISTS accessed_at_ms ON TABLE ${CACHE_TABLE} TYPE int;`,
    `DEFINE FIELD IF NOT EXISTS expires_at_ms ON TABLE ${CACHE_TABLE} TYPE int;`,
    `DEFINE INDEX IF NOT EXISTS map_cache_key ON TABLE ${CACHE_TABLE} FIELDS cache_key UNIQUE;`,
    `DEFINE INDEX IF NOT EXISTS map_cache_lru ON TABLE ${CACHE_TABLE} FIELDS accessed_at_ms;`,
    `DEFINE INDEX IF NOT EXISTS map_cache_expiry ON TABLE ${CACHE_TABLE} FIELDS expires_at_ms;`,
  ].join("\n");
  let lastError: unknown;
  for (let attempt = 1; attempt <= 20; attempt++) {
    try {
      await surrealQuery(ddl);
      await cleanupOldEntries();
      console.log(`[map-cache] SurrealDB ready: ${DB_NS}/${DB_NAME}`);
      return;
    } catch (error) {
      lastError = error;
      console.error(`[map-cache] waiting for SurrealDB (${attempt}/20): ${errorMessage(error)}`);
      await new Promise((resolve) => setTimeout(resolve, 1_000));
    }
  }
  throw new Error(`Unable to initialize SurrealDB: ${errorMessage(lastError)}`);
}

async function lookupCacheFromDb(key: string): Promise<CacheResult | null> {
  if (!/^[a-f0-9]{64}$/.test(key)) throw new Error("Invalid SHA-256 cache key");
  try {
    // One CBOR RPC call performs the primary-key lookup, LRU touch and direct
    // byte-string return. No JSON payload parse or Base64 body decode occurs.
    const rows = resultRows(await surrealRpcQuery(
      `UPDATE ${CACHE_TABLE}:${key} SET accessed_at_ms = ${Date.now()} RETURN AFTER;`,
    ));
    if (!rows.length) return null;
    const row = rows[0];
    if (!(row.body_bytes instanceof Uint8Array) || !Array.isArray(row.headers) || !Array.isArray(row.vary)) {
      // Old JSON/Base64-format entries are not readable by the binary schema.
      await deleteCacheEntry(key);
      return null;
    }
    const entry: CachePayload = {
      status: Number(row.status),
      statusText: typeof row.status_text === "string" ? row.status_text : "",
      headers: row.headers as [string, string][],
      vary: row.vary as [string, string | null][],
      storedAtMs: Number(row.stored_at_ms) || 0,
      freshUntilMs: Number(row.fresh_until_ms) || 0,
      initialAgeSeconds: Number(row.initial_age_seconds) || 0,
      staleIfErrorSeconds: Number(row.stale_if_error_seconds) || 0,
      mustRevalidate: row.must_revalidate === true,
      etag: typeof row.etag === "string" ? row.etag : null,
      lastModified: typeof row.last_modified === "string" ? row.last_modified : null,
    };
    if (!Number.isInteger(entry.status) || entry.status < 100 || entry.status > 599) {
      await deleteCacheEntry(key);
      return null;
    }
    return {
      entry,
      body: row.body_bytes,
      sizeBytes: Math.max(0, Number(row.size_bytes) || 0),
    };
  } catch (error) {
    console.error(`[map-cache] lookup failed: ${errorMessage(error)}`);
    return null;
  }
}
async function lookupCache(key: string): Promise<CacheResult | null> {
  return await lookupCacheFromDb(key);
}
async function deleteCacheEntry(key: string): Promise<void> {
  if (!/^[a-f0-9]{64}$/.test(key)) throw new Error("Invalid SHA-256 cache key");
  await surrealQuery(`DELETE ${CACHE_TABLE}:${key};`);
}
async function storeCacheEntry(key: string, entry: CachePayload, body: Uint8Array): Promise<boolean> {
  if (!/^[a-f0-9]{64}$/.test(key)) throw new Error("Invalid SHA-256 cache key");
  const sizeBytes = body.byteLength + 512;
  if (body.byteLength > GLOBAL_MAX_OBJECT_BYTES || sizeBytes > CACHE_MAX_BYTES) return false;

  const now = Date.now();
  await surrealRpcQuery(
    `UPSERT ${CACHE_TABLE}:${key} SET ` +
    `cache_key = $cache_key, body_bytes = $body_bytes, size_bytes = $size_bytes, ` +
    `status = $status, status_text = $status_text, headers = $headers, vary = $vary, ` +
    `stored_at_ms = $stored_at_ms, fresh_until_ms = $fresh_until_ms, ` +
    `initial_age_seconds = $initial_age_seconds, stale_if_error_seconds = $stale_if_error_seconds, ` +
    `must_revalidate = $must_revalidate, etag = $etag, last_modified = $last_modified, ` +
    `accessed_at_ms = $accessed_at_ms, expires_at_ms = $expires_at_ms RETURN NONE; ` +
    `UPDATE ${CACHE_TABLE}:${key} UNSET payload RETURN NONE;`,
    {
      cache_key: key,
      body_bytes: body,
      size_bytes: sizeBytes,
      status: entry.status,
      status_text: entry.statusText,
      headers: entry.headers,
      vary: entry.vary,
      stored_at_ms: entry.storedAtMs,
      fresh_until_ms: entry.freshUntilMs,
      initial_age_seconds: entry.initialAgeSeconds,
      stale_if_error_seconds: entry.staleIfErrorSeconds,
      must_revalidate: entry.mustRevalidate,
      etag: entry.etag,
      last_modified: entry.lastModified,
      accessed_at_ms: now,
      expires_at_ms: Math.max(0, entry.freshUntilMs),
    },
  );
  // Quota enforcement remains periodic, exactly as before.
  return true;
}
function parseCacheDirectives(value: string | null): Map<string, string | null> {
  const result = new Map<string, string | null>();
  if (!value) return result;
  const parts = value.match(/(?:[^,"]|"[^"]*")+/g) || [];
  for (const part of parts) {
    const trimmed = part.trim();
    if (!trimmed) continue;
    const equals = trimmed.indexOf("=");
    const name = (equals >= 0 ? trimmed.slice(0, equals) : trimmed).trim().toLowerCase();
    const raw = equals >= 0 ? trimmed.slice(equals + 1).trim().replace(/^"|"$/g, "") : null;
    if (name) result.set(name, raw);
  }
  return result;
}
function nonNegativeSeconds(value: string | null | undefined): number | null {
  if (value === null || value === undefined) return null;
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed >= 0 ? Math.floor(parsed) : null;
}
function computeFreshness(
  headers: Headers,
  provider: ProviderConfig,
  now: number,
): { freshUntilMs: number; initialAgeSeconds: number; staleIfErrorSeconds: number; mustRevalidate: boolean } {
  const directives = parseCacheDirectives(headers.get("cache-control"));
  const dateMs = Date.parse(headers.get("date") || "");
  const apparentAge = Number.isFinite(dateMs) ? Math.max(0, (now - dateMs) / 1000) : 0;
  const ageHeader = Number(headers.get("age") || 0);
  const initialAgeSeconds = Math.max(apparentAge, Number.isFinite(ageHeader) ? Math.max(0, ageHeader) : 0);
  const sMaxAge = nonNegativeSeconds(directives.get("s-maxage"));
  const maxAge = nonNegativeSeconds(directives.get("max-age"));
  let lifetime: number | null = sMaxAge ?? maxAge;
  if (lifetime === null) {
    const expiresMs = Date.parse(headers.get("expires") || "");
    if (Number.isFinite(expiresMs)) {
      const referenceMs = Number.isFinite(dateMs) ? dateMs : now;
      lifetime = Math.max(0, (expiresMs - referenceMs) / 1000);
    }
  }
  if (lifetime === null && provider.defaultTtlSeconds > 0) lifetime = provider.defaultTtlSeconds;
  const maxTtl = Math.min(GLOBAL_MAX_TTL_SECONDS, provider.maxTtlSeconds);
  const remaining = lifetime === null ? 0 : Math.max(0, Math.min(lifetime, maxTtl) - initialAgeSeconds);
  return {
    freshUntilMs: directives.has("no-cache") ? now : now + remaining * 1000,
    initialAgeSeconds,
    staleIfErrorSeconds: nonNegativeSeconds(directives.get("stale-if-error")) || 0,
    mustRevalidate: directives.has("must-revalidate") || directives.has("proxy-revalidate"),
  };
}
function getVaryNames(headers: Headers): string[] | null {
  const raw = headers.get("vary");
  if (!raw) return [];
  const names = raw.split(",").map((item) => item.trim().toLowerCase()).filter(Boolean);
  if (names.includes("*") || names.length > 20) return null;
  return [...new Set(names)];
}
function captureVary(headers: Headers, requestHeaders: Headers): [string, string | null][] | null {
  const names = getVaryNames(headers);
  if (!names) return null;
  const values: [string, string | null][] = [];
  for (const name of names) {
    const value = requestHeaders.get(name);
    if (value && value.length > 2048) return null;
    values.push([name, value]);
  }
  return values;
}
function varyMatches(entry: CachePayload, requestHeaders: Headers): boolean {
  for (const [name, value] of entry.vary) if (requestHeaders.get(name) !== value) return false;
  return true;
}
function isCacheableResponse(request: Request, response: Response, provider: ProviderConfig): boolean {
  if (!provider.cacheEnabled || request.method !== "GET" || response.status !== 200) return false;
  if (request.headers.has("authorization") || request.headers.has("cookie")) return false;
  if (request.headers.has("range") || response.headers.has("content-range") || response.headers.has("set-cookie")) return false;
  const directives = parseCacheDirectives(response.headers.get("cache-control"));
  if (directives.has("no-store") || directives.has("private")) return false;
  if (getVaryNames(response.headers) === null) return false;
  const freshness = computeFreshness(response.headers, provider, Date.now());
  const hasValidator = response.headers.has("etag") || response.headers.has("last-modified");
  return freshness.freshUntilMs > Date.now() || hasValidator;
}
function requestDisablesStorage(request: Request): boolean {
  const directives = parseCacheDirectives(request.headers.get("cache-control"));
  return directives.has("no-store");
}
function requestForcesRevalidation(request: Request, cached?: CachePayload | null): boolean {
  const directives = parseCacheDirectives(request.headers.get("cache-control"));
  if (directives.has("no-cache") || directives.has("no-store")) return true;
  if (request.headers.get("pragma")?.toLowerCase().includes("no-cache")) return true;
  const maxAge = nonNegativeSeconds(directives.get("max-age"));
  if (maxAge === 0) return true;
  if (maxAge !== null && cached) {
    const currentAge = cached.initialAgeSeconds + Math.max(0, (Date.now() - cached.storedAtMs) / 1000);
    if (currentAge > maxAge) return true;
  }
  const minFresh = nonNegativeSeconds(directives.get("min-fresh"));
  if (minFresh !== null && cached) {
    const remaining = (cached.freshUntilMs - Date.now()) / 1000;
    if (remaining < minFresh) return true;
  }
  return false;
}
function canServeOnlyIfCached(request: Request, cached: CachePayload | null): boolean {
  if (!cached) return false;
  const directives = parseCacheDirectives(request.headers.get("cache-control"));
  if (requestForcesRevalidation(request, cached)) return false;
  if (cached.freshUntilMs > Date.now()) return true;
  if (cached.mustRevalidate || !directives.has("max-stale")) return false;
  const allowedStale = nonNegativeSeconds(directives.get("max-stale"));
  const staleSeconds = Math.max(0, (Date.now() - cached.freshUntilMs) / 1000);
  return allowedStale === null || staleSeconds <= allowedStale;
}
function canServeStaleOnError(entry: CachePayload): boolean {
  if (entry.staleIfErrorSeconds <= 0) return false;
  const staleBySeconds = (Date.now() - entry.freshUntilMs) / 1000;
  return staleBySeconds >= 0 && staleBySeconds <= entry.staleIfErrorSeconds;
}
function responseHeadersForStorage(source: Headers): [string, string][] {
  const excluded = new Set([
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade", "content-length",
  ]);
  const tokens = source.get("connection");
  if (tokens) for (const token of tokens.split(",")) excluded.add(token.trim().toLowerCase());
  const result: [string, string][] = [];
  for (const [name, value] of source.entries()) {
    if (!excluded.has(name) && name !== "set-cookie") result.push([name, value]);
  }
  return result;
}
function makeHeaders(pairs: [string, string][]): Headers {
  const headers = new Headers();
  for (const [name, value] of pairs) {
    try { headers.append(name, value); } catch { /* Ignore malformed persisted header. */ }
  }
  headers.delete("content-length");
  return headers;
}
function hasClientConditionalMatch(request: Request, headers: Headers): boolean {
  const etag = headers.get("etag");
  const ifNoneMatch = request.headers.get("if-none-match");
  if (ifNoneMatch) {
    if (ifNoneMatch.trim() === "*") return true;
    if (etag) {
      const candidates = ifNoneMatch.split(",").map((item) => item.trim());
      if (candidates.includes(etag) || (etag.startsWith("W/") && candidates.includes(etag.slice(2)))) return true;
    }
  }
  const ifModifiedSince = request.headers.get("if-modified-since");
  const lastModified = headers.get("last-modified");
  if (ifModifiedSince && lastModified) {
    const since = Date.parse(ifModifiedSince);
    const modified = Date.parse(lastModified);
    if (Number.isFinite(since) && Number.isFinite(modified) && modified <= since) return true;
  }
  return false;
}
function applyAge(headers: Headers, entry: CachePayload, now: number): void {
  const currentAge = Math.max(0, entry.initialAgeSeconds + (now - entry.storedAtMs) / 1000);
  headers.set("age", String(Math.floor(currentAge)));
}
function addCors(headers: Headers, request: Request): void {
  const origin = request.headers.get("origin");
  let allowedOrigin = "";
  if (CORS_ORIGIN === "*") allowedOrigin = "*";
  else if (origin && CORS_ALLOWED_ORIGINS?.has(origin)) allowedOrigin = origin;
  if (allowedOrigin) headers.set("access-control-allow-origin", allowedOrigin);
  if (CORS_ORIGIN !== "*") appendVary(headers, "Origin");
  headers.set("access-control-allow-methods", "GET, HEAD, OPTIONS");
  headers.set(
    "access-control-allow-headers",
    "Accept, Authorization, Cache-Control, Content-Type, If-Modified-Since, If-None-Match, Range, X-Map-Token",
  );
  headers.set("access-control-expose-headers", "Age, Cache-Control, ETag, Last-Modified, X-Map-Cache");
  headers.set("access-control-max-age", "86400");
}
function appendVary(headers: Headers, value: string): void {
  const current = headers.get("vary");
  if (!current) headers.set("vary", value);
  else if (!current.split(",").some((part) => part.trim().toLowerCase() === value.toLowerCase())) {
    headers.set("vary", `${current}, ${value}`);
  }
}
function jsonResponse(request: Request, data: JsonObject, status = 200, extraHeaders?: HeadersInit): Response {
  const headers = new Headers(extraHeaders);
  headers.set("content-type", "application/json; charset=utf-8");
  headers.set("cache-control", "no-store");
  addCors(headers, request);
  return new Response(JSON.stringify(data), { status, headers });
}
function responseFromEntry(
  request: Request,
  entry: CachePayload,
  bodyBytes: Uint8Array,
  cacheStatus: string,
): Response {
  const headers = makeHeaders(entry.headers);
  applyAge(headers, entry, Date.now());
  headers.set("x-map-cache", cacheStatus);
  addCors(headers, request);
  if (hasClientConditionalMatch(request, headers)) return new Response(null, { status: 304, headers });
  if (request.method === "HEAD") return new Response(null, { status: entry.status, headers });

  // Stream the request-local decoded body in views. No body copy is retained
  // after this response has completed or has been cancelled.
  let bytes: Uint8Array | null = bodyBytes;
  let offset = 0;
  const body = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (!bytes || offset >= bytes.byteLength) {
        bytes = null;
        controller.close();
        return;
      }
      const end = Math.min(offset + 64 * 1024, bytes.byteLength);
      const chunk = bytes.subarray(offset, end);
      offset = end;
      if (offset >= bytes.byteLength) {
        bytes = null;
        controller.enqueue(chunk);
        controller.close();
      } else {
        controller.enqueue(chunk);
      }
    },
    cancel() {
      bytes = null;
    },
  }, { highWaterMark: 0 });
  try {
    return new Response(body, { status: entry.status, headers });
  } catch (error) {
    bytes = null;
    throw error;
  }
}
function getRequestToken(request: Request, url: URL): string | null {
  return request.headers.get("x-map-token") || url.searchParams.get("_token");
}
function constantTimeEquals(a: string, b: string): boolean {
  const left = encoder.encode(a);
  const right = encoder.encode(b);
  let diff = left.length ^ right.length;
  const length = Math.max(left.length, right.length);
  for (let i = 0; i < length; i++) diff |= (left[i] || 0) ^ (right[i] || 0);
  return diff === 0;
}
function buildUpstreamUrl(incomingUrl: URL, provider: ProviderConfig, providerPath: string): URL {
  const upstream = new URL(provider.base);
  const suffix = providerPath.replace(/^\/+/, "");
  upstream.pathname = suffix ? `${provider.basePath}/${suffix}`.replace(/\/{2,}/g, "/") : (provider.basePath || "/");
  for (const [name, value] of incomingUrl.searchParams.entries()) {
    if (name !== "_token") upstream.searchParams.append(name, value);
  }
  for (const [name, value] of Object.entries(provider.queryParams)) upstream.searchParams.set(name, value);
  upstream.hash = "";
  return upstream;
}
function makeUpstreamHeaders(request: Request, provider: ProviderConfig, cached?: CachePayload): Headers {
  const headers = new Headers();
  for (const [name, value] of Object.entries(provider.headers)) headers.set(name, value);
  for (const name of provider.forwardHeaders) {
    const value = request.headers.get(name);
    if (value) headers.set(name, value);
  }
  for (const name of ["cache-control", "pragma", "range", "if-range"]) {
    const value = request.headers.get(name);
    if (value) headers.set(name, value);
  }
  if (!headers.has("accept-encoding")) headers.set("accept-encoding", "identity");
  if (cached?.etag) headers.set("if-none-match", cached.etag);
  else if (cached?.lastModified) headers.set("if-modified-since", cached.lastModified);
  else {
    const clientEtag = request.headers.get("if-none-match");
    const clientModifiedSince = request.headers.get("if-modified-since");
    if (clientEtag) headers.set("if-none-match", clientEtag);
    if (clientModifiedSince) headers.set("if-modified-since", clientModifiedSince);
  }
  return headers;
}
async function fetchUpstream(
  target: URL,
  request: Request,
  provider: ProviderConfig,
  cached?: CachePayload,
): Promise<Response> {
  const headers = makeUpstreamHeaders(request, provider, cached);
  let current = target;
  for (let hop = 0; hop <= MAX_REDIRECTS; hop++) {
    const response = await fetch(current, {
      method: request.method,
      headers,
      redirect: "manual",
      signal: AbortSignal.timeout(UPSTREAM_TIMEOUT_MS),
    });
    if (![301, 302, 303, 307, 308].includes(response.status)) return response;
    const location = response.headers.get("location");
    if (!location) return response;
    if (hop === MAX_REDIRECTS) {
      await response.body?.cancel();
      throw new Error("Upstream exceeded the configured redirect limit");
    }
    const next = new URL(location, current);
    if (next.protocol !== "https:" && !(ALLOW_HTTP && next.protocol === "http:")) {
      await response.body?.cancel();
      throw new Error("Upstream redirect attempted to downgrade transport security");
    }
    if (!provider.allowedRedirectHostSet.has(next.hostname.toLowerCase())) {
      await response.body?.cancel();
      throw new Error(`Upstream redirect host is not allowed: ${next.hostname}`);
    }
    await response.body?.cancel();
    current = next;
  }
  throw new Error("Upstream redirect failure");
}
async function readStreamLimited(
  stream: ReadableStream<Uint8Array> | null,
  maxBytes: number,
): Promise<Uint8Array | null> {
  if (!stream) return new Uint8Array();
  const buffer = new Uint8Array(maxBytes);
  const reader = stream.getReader();
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (total + value.byteLength > maxBytes) {
        await reader.cancel("Object exceeds cache limit").catch(() => undefined);
        return null;
      }
      buffer.set(value, total);
      total += value.byteLength;
    }
  } finally {
    reader.releaseLock();
  }
  return buffer.subarray(0, total);
}
function copyResponseHeaders(source: Headers): Headers {
  const headers = new Headers();
  const excluded = new Set([
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade",
  ]);
  const connectionTokens = source.get("connection");
  if (connectionTokens) for (const token of connectionTokens.split(",")) excluded.add(token.trim().toLowerCase());
  for (const [name, value] of source.entries()) if (!excluded.has(name)) headers.append(name, value);
  return headers;
}
function cacheEntryFromResponse(
  response: Response,
  requestHeaders: Headers,
  provider: ProviderConfig,
): CachePayload | null {
  const vary = captureVary(response.headers, requestHeaders);
  if (!vary) return null;
  const now = Date.now();
  const freshness = computeFreshness(response.headers, provider, now);
  const etag = response.headers.get("etag");
  const lastModified = response.headers.get("last-modified");
  if (freshness.freshUntilMs <= now && !etag && !lastModified) return null;
  return {
    status: response.status,
    statusText: response.statusText,
    headers: responseHeadersForStorage(response.headers),
    vary,
    storedAtMs: now,
    freshUntilMs: freshness.freshUntilMs,
    initialAgeSeconds: freshness.initialAgeSeconds,
    staleIfErrorSeconds: freshness.staleIfErrorSeconds,
    mustRevalidate: freshness.mustRevalidate,
    etag,
    lastModified,
  };
}
function merge304Headers(storedPairs: [string, string][], update: Headers): Headers {
  const merged = makeHeaders(storedPairs);
  const excluded = new Set([
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade",
  ]);
  for (const [name, value] of update.entries()) if (!excluded.has(name)) merged.set(name, value);
  return merged;
}
function cacheEntryAfter304(
  oldEntry: CachePayload,
  response304: Response,
  requestHeaders: Headers,
  provider: ProviderConfig,
): CachePayload | null {
  const mergedHeaders = merge304Headers(oldEntry.headers, response304.headers);
  const directives = parseCacheDirectives(mergedHeaders.get("cache-control"));
  if (directives.has("no-store") || directives.has("private")) return null;
  const vary = captureVary(mergedHeaders, requestHeaders);
  if (!vary) return null;
  const now = Date.now();
  const freshness = computeFreshness(mergedHeaders, provider, now);
  return {
    ...oldEntry,
    headers: responseHeadersForStorage(mergedHeaders),
    vary,
    storedAtMs: now,
    freshUntilMs: freshness.freshUntilMs,
    initialAgeSeconds: freshness.initialAgeSeconds,
    staleIfErrorSeconds: freshness.staleIfErrorSeconds,
    mustRevalidate: freshness.mustRevalidate,
    etag: mergedHeaders.get("etag") || oldEntry.etag,
    lastModified: mergedHeaders.get("last-modified") || oldEntry.lastModified,
  };
}
function originProhibitsStorage(response: Response): boolean {
  const directives = parseCacheDirectives(response.headers.get("cache-control"));
  return directives.has("no-store") || directives.has("private") ||
    response.headers.has("set-cookie") || getVaryNames(response.headers) === null;
}
function cacheKeyInput(providerId: string, target: URL): string {
  return `${providerId}\n${target.toString()}`;
}
async function getCacheKey(providerId: string, target: URL): Promise<string> {
  return await sha256Hex(cacheKeyInput(providerId, target));
}

async function handleMapRequest(request: Request, url: URL, providerId: string, providerPath: string): Promise<Response> {
  const provider = providers.get(providerId);
  if (!provider) return jsonResponse(request, { error: "Unknown map provider" }, 404);
  if (request.method !== "GET" && request.method !== "HEAD") {
    return jsonResponse(request, { error: "Only GET and HEAD are supported" }, 405, { Allow: "GET, HEAD, OPTIONS" });
  }
  const token = getRequestToken(request, url);
  if (PROXY_TOKEN && (!token || !constantTimeEquals(token, PROXY_TOKEN))) {
    return jsonResponse(request, { error: "Unauthorized" }, 401);
  }
  let target: URL;
  try { target = buildUpstreamUrl(url, provider, providerPath); }
  catch { return jsonResponse(request, { error: "Invalid upstream request" }, 400); }

  const noStoreRequest = requestDisablesStorage(request);
  const canUseCache = request.method === "GET" && provider.cacheEnabled &&
    !noStoreRequest && !request.headers.has("authorization") && !request.headers.has("cookie") &&
    !request.headers.has("range");
  let key = "";
  let cached: CacheResult | null = null;
  let canCacheThisRequest = false;

  if (canUseCache) {
    key = await getCacheKey(providerId, target);
    cached = await lookupCache(key);
    if (cached && !varyMatches(cached.entry, request.headers)) cached = null;
    canCacheThisRequest = true;
  }

  const requestDirectives = parseCacheDirectives(request.headers.get("cache-control"));
  const onlyIfCached = requestDirectives.has("only-if-cached");
  const forceRevalidation = requestForcesRevalidation(request, cached?.entry);
  if (onlyIfCached) {
    if (cached && canServeOnlyIfCached(request, cached.entry)) {
      metrics.hits++;
      return responseFromEntry(
        request,
        cached.entry,
        cached.body,
        cached.entry.freshUntilMs > Date.now() ? "HIT" : "STALE",
      );
    }
    return jsonResponse(request, { error: "No suitable cached response is available" }, 504);
  }
  if (cached && cached.entry.freshUntilMs > Date.now() && !forceRevalidation) {
    metrics.hits++;
    return responseFromEntry(request, cached.entry, cached.body, "HIT");
  }
  if (cached && cached.entry.freshUntilMs <= Date.now() && !cached.entry.etag && !cached.entry.lastModified) {
    void deleteCacheEntry(key).catch((error) => {
      console.error(`[map-cache] stale entry deletion failed: ${errorMessage(error)}`);
    });
    cached = null;
  }

  if (canCacheThisRequest) metrics.misses++;
  else metrics.bypasses++;
  let upstream: Response;
  try {
    upstream = await fetchUpstream(target, request, provider, cached?.entry);
  } catch (error) {
    metrics.upstreamErrors++;
    if (cached && canServeStaleOnError(cached.entry)) {
      metrics.staleIfError++;
      return responseFromEntry(request, cached.entry, cached.body, "STALE-IF-ERROR");
    }
    console.error(`[map-cache] upstream failure (${providerId}): ${errorMessage(error)}`);
    return jsonResponse(request, { error: "Upstream request failed" }, 502);
  }

  if (upstream.status === 304 && cached) {
    metrics.revalidated++;
    const updated = cacheEntryAfter304(cached.entry, upstream, request.headers, provider);
    if (updated) {
      if (activeCacheTasks < MAX_BACKGROUND_CACHE_TASKS) {
        activeCacheTasks++;
        void storeCacheEntry(key, updated, cached.body).then((stored) => {
          if (stored) metrics.cacheStored++;
          else metrics.cacheStoreRejected++;
        }).catch((error) => {
          metrics.cacheBackgroundErrors++;
          console.error(`[map-cache] revalidated entry store failed: ${errorMessage(error)}`);
        }).finally(() => { activeCacheTasks = Math.max(0, activeCacheTasks - 1); });
      } else metrics.cacheBackgroundSkipped++;
      return responseFromEntry(request, updated, cached.body, "REVALIDATED");
    }
    void deleteCacheEntry(key).catch((error) => {
      console.error(`[map-cache] prohibited entry deletion failed: ${errorMessage(error)}`);
    });
    const oneShot = {
      ...cached.entry,
      headers: responseHeadersForStorage(merge304Headers(cached.entry.headers, upstream.headers)),
    };
    return responseFromEntry(request, oneShot, cached.body, "REVALIDATED-NOSTORE");
  }

  if (upstream.status >= 500 && cached && canServeStaleOnError(cached.entry)) {
    await upstream.body?.cancel();
    metrics.staleIfError++;
    return responseFromEntry(request, cached.entry, cached.body, "STALE-IF-ERROR");
  }
  if (cached && upstream.status === 200 && originProhibitsStorage(upstream)) {
    void deleteCacheEntry(key).catch((error) => {
      console.error(`[map-cache] origin-prohibited entry deletion failed: ${errorMessage(error)}`);
    });
  }

  const responseHeaders = copyResponseHeaders(upstream.headers);
  responseHeaders.set("x-map-cache", canCacheThisRequest ? "MISS" : "BYPASS");
  addCors(responseHeaders, request);
  if (request.method === "HEAD" || !upstream.body) {
    return new Response(null, { status: upstream.status, statusText: upstream.statusText, headers: responseHeaders });
  }
  const advertisedLength = Number(upstream.headers.get("content-length") || 0);
  const objectLimit = Math.min(GLOBAL_MAX_OBJECT_BYTES, provider.maxObjectBytes);
  if (
    !canCacheThisRequest || !isCacheableResponse(request, upstream, provider) ||
    (advertisedLength > 0 && advertisedLength > objectLimit)
  ) {
    return new Response(upstream.body, { status: upstream.status, statusText: upstream.statusText, headers: responseHeaders });
  }

  const [clientBranch, cacheBranch] = upstream.body.tee();
  if (activeCacheTasks >= MAX_BACKGROUND_CACHE_TASKS) {
    metrics.cacheBackgroundSkipped++;
    responseHeaders.set("x-map-cache", "MISS-CACHE-BUSY");
    void cacheBranch.cancel().catch(() => undefined);
    responseHeaders.delete("content-length");
    return new Response(clientBranch, { status: upstream.status, statusText: upstream.statusText, headers: responseHeaders });
  }

  activeCacheTasks++;
  responseHeaders.set("x-map-cache", "MISS-ASYNC");
  responseHeaders.delete("content-length");
  void (async () => {
    try {
      const body = await readStreamLimited(cacheBranch, objectLimit);
      if (body === null) return;
      const entry = cacheEntryFromResponse(upstream, request.headers, provider);
      if (!entry) return;
      const stored = await storeCacheEntry(key, entry, body);
      if (stored) metrics.cacheStored++;
      else metrics.cacheStoreRejected++;
    } catch (error) {
      metrics.cacheBackgroundErrors++;
      console.error(`[map-cache] background cache task failed (${providerId}): ${errorMessage(error)}`);
      void cacheBranch.cancel().catch(() => undefined);
    } finally {
      activeCacheTasks = Math.max(0, activeCacheTasks - 1);
    }
  })();
  return new Response(clientBranch, { status: upstream.status, statusText: upstream.statusText, headers: responseHeaders });
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
async function cacheStats(): Promise<{ entries: number; bytes: number }> {
  return await queryCacheTotals();
}
export async function handleRequest(request: Request): Promise<Response> {
  const url = new URL(request.url);
  const path = url.pathname;
  if (request.method === "OPTIONS" && (path === BASE_PATH || path.startsWith(`${BASE_PATH}/`))) {
    const headers = new Headers();
    addCors(headers, request);
    return new Response(null, { status: 204, headers });
  }
  if (path === `${BASE_PATH}/_health` && request.method === "GET") {
    try {
      await surrealQuery("RETURN 1;");
      return jsonResponse(request, { ok: true, database: "connected", providers: providers.size });
    } catch (error) {
      return jsonResponse(request, { ok: false, database: "unavailable", error: errorMessage(error) }, 503);
    }
  }
  if (path === `${BASE_PATH}/_stats` && request.method === "GET") {
    if (PROXY_TOKEN) {
      const token = getRequestToken(request, url);
      if (!token || !constantTimeEquals(token, PROXY_TOKEN)) return jsonResponse(request, { error: "Unauthorized" }, 401);
    }
    try {
      const stats = await cacheStats();
      const memory = Deno.memoryUsage();
      return jsonResponse(request, {
        cache: stats,
        limitBytes: CACHE_MAX_BYTES,
        memory: {
          rss: Math.round(memory.rss / 1048576),
          heapTotal: Math.round(memory.heapTotal / 1048576),
          heapUsed: Math.round(memory.heapUsed / 1048576),
          external: Math.round(memory.external / 1048576),
        },
        providers: [...providers.keys()],
        metrics: { ...metrics },
        runtime: {
          activeCacheTasks,
          maxBackgroundCacheTasks: MAX_BACKGROUND_CACHE_TASKS,
          cleanupRunning,
        },
      });
    } catch (error) {
      return jsonResponse(request, { error: "Unable to read cache statistics", detail: errorMessage(error) }, 503);
    }
  }
  if (path !== BASE_PATH && !path.startsWith(`${BASE_PATH}/`)) return jsonResponse(request, { error: "Not found" }, 404);
  const remainder = path.slice(BASE_PATH.length).replace(/^\/+/, "");
  if (!remainder) {
    return jsonResponse(request, {
      service: "map-api-cache",
      providers: [...providers.keys()],
      usage: `${BASE_PATH}/{provider}/{upstream-path}`,
      health: `${BASE_PATH}/_health`,
    });
  }
  const slash = remainder.indexOf("/");
  let providerId: string;
  try { providerId = decodeURIComponent(slash < 0 ? remainder : remainder.slice(0, slash)); }
  catch { return jsonResponse(request, { error: "Invalid provider id encoding" }, 400); }
  const providerPath = slash < 0 ? "" : remainder.slice(slash + 1);
  if (!/^[a-zA-Z0-9_-]{1,40}$/.test(providerId)) return jsonResponse(request, { error: "Invalid provider id" }, 400);
  try {
    return await handleMapRequest(request, url, providerId, providerPath);
  } catch (error) {
    console.error(`[map-cache] request handler failure (${providerId}): ${errorMessage(error)}`);
    return jsonResponse(request, { error: "Internal proxy error" }, 500);
  }
}

await initializeDatabase();
const cleanupTimer = setInterval(() => {
  if (cleanupRunning) return;
  cleanupRunning = true;
  void cleanupOldEntries().catch((error) => {
    console.error(`[map-cache] database cleanup failed: ${errorMessage(error)}`);
  }).finally(() => { cleanupRunning = false; });
}, CLEANUP_INTERVAL_MS);

export async function dispose(): Promise<void> {
  clearInterval(cleanupTimer);
  while (cleanupRunning) await new Promise((resolve) => setTimeout(resolve, 50));
}
console.log(`[map-cache] providers: ${[...providers.keys()].join(", ")}`);
console.log(`[map-cache] storage cap: ${(CACHE_MAX_BYTES / 1048576).toFixed(1)} MiB`);
console.log("[map-cache] payload transport: native BYTES over SurrealDB CBOR RPC; no JSON/Base64 body encoding");
console.log(`[map-cache] database maintenance interval: ${(CLEANUP_INTERVAL_MS / 1000).toFixed(0)}s`);
if (import.meta.main) {
  Deno.serve({ hostname: HOST, port: PORT }, handleRequest);
}
