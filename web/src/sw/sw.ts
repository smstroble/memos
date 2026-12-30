/**
 * The service worker: keeps the app itself in the browser so it starts with no network,
 * caches displayed attachment images and non-image attachments (PDFs, audio, documents)
 * under the reading-copy lifecycle, and wakes open tabs on Background Sync. It never
 * stores an API response; what the user last saw is kept by the app in IndexedDB (see
 * `web/src/lib/offline`).
 *
 * It is hand-written and has no imports, so the build emits it as one classic script at
 * `/sw.js`. `web/vite/service-worker.mts` writes the list of built files into it.
 */

/** Written in by the build: a version that changes with any precached file, and the files. */
declare const __MEMOS_SW_MANIFEST__: { version: string; precache: string[]; onDemandAssets: string[] };

// This file is type-checked with the page's DOM library, which has no service worker
// globals, so the few it uses are described here.
interface ExtendableEventLike extends Event {
  waitUntil(promise: Promise<unknown>): void;
}
interface FetchEventLike extends ExtendableEventLike {
  request: Request;
  respondWith(response: Promise<Response> | Response): void;
}
interface MessageEventLike extends ExtendableEventLike {
  data: unknown;
}
interface SyncEventLike extends ExtendableEventLike {
  tag: string;
}
interface WindowClientLike {
  id: string;
  postMessage(message: unknown): void;
}
interface WorkerScope {
  location: Location;
  skipWaiting(): Promise<void>;
  clients: {
    claim(): Promise<void>;
    matchAll(options: { includeUncontrolled?: boolean; type?: string }): Promise<WindowClientLike[]>;
  };
  addEventListener(type: "install" | "activate", listener: (event: ExtendableEventLike) => void): void;
  addEventListener(type: "fetch", listener: (event: FetchEventLike) => void): void;
  addEventListener(type: "message", listener: (event: MessageEventLike) => void): void;
  addEventListener(type: "sync", listener: (event: SyncEventLike) => void): void;
}

const worker = self as unknown as WorkerScope;
const manifest = __MEMOS_SW_MANIFEST__;

const SHELL_PREFIX = "memos-shell-";
const SHELL_CACHE = `${SHELL_PREFIX}${manifest.version}`;
/**
 * Attachment images that were shown. The page creates this cache while the reading copy is
 * on and deletes it on sign-out or when the copy is turned off; the worker only fills it
 * while it exists, so the page's switch is the single source of truth.
 */
const IMAGE_CACHE = "memos-images";
const IMAGE_MAX_BYTES = 5 * 1024 * 1024;
/** The most images kept. Beyond it the ones stored first are dropped. */
const IMAGE_MAX_ENTRIES = 400;
/**
 * Non-image attachments (PDFs, audio, documents) kept for offline reading on mobile.
 * Shares the same sign-out / toggle lifecycle as `IMAGE_CACHE`.
 */
const ATTACHMENT_CACHE = "memos-attachments";
const ATTACHMENT_MAX_BYTES = 25 * 1024 * 1024;
const ATTACHMENT_MAX_ENTRIES = 120;
/** Per-session nonce stored by the page inside each media cache to prevent cross-user write contamination. */
const MEDIA_EPOCH_KEY = "/sw.js?media-cache-epoch";
/** Active/script-capable MIME types that must never be cached under `/file/attachments/`. */
const DISALLOWED_ATTACHMENT_MIME_TYPES = new Set([
  "text/html",
  "application/xhtml+xml",
  "text/javascript",
  "application/javascript",
  "application/x-javascript",
  "text/ecmascript",
  "application/ecmascript",
  "text/xml",
  "application/xml",
  "text/xsl",
  "image/svg+xml",
  "multipart/related",
]);

function isDisallowedAttachmentMime(mime: string): boolean {
  return DISALLOWED_ATTACHMENT_MIME_TYPES.has(mime) || mime.endsWith("+xml");
}
/** Cooldown between conditional background revalidations for Range requests to the same attachment URL. */
const RANGE_REVALIDATE_COOLDOWN_MS = 60_000;
const RANGE_REVALIDATE_COOLDOWN_MAX = 200;
/** A refresh answered with one of these means the stored copy must go. */
const GONE_STATUSES = new Set([401, 403, 404, 410]);
const INDEX_URL = "/index.html";

/** Monotonic epoch incremented on `CLEAR_MEDIA_CACHES` to void in-flight attachment fetches from a prior user session. */
let mediaEpoch = 0;
const activeMediaFetches = new Set<AbortController>();
const lastRangeRevalidationAt = new Map<string, number>();
/** Bounded cache of attachment URLs known to be non-storable (video, oversized, opaque) to avoid repeated background probes. */
const NON_STORABLE_URLS_MAX = 200;
const nonStorableUrls = new Set<string>();

/** Paths the app shell must never answer: they belong to the server. */
const SERVER_PREFIXES = ["/api", "/memos.api", "/file", "/mcp", "/healthz", "/.well-known"];
const SERVER_PATHS = new Set(["/robots.txt", "/sitemap.xml", "/sw.js"]);

const isServerPath = (pathname: string) =>
  SERVER_PATHS.has(pathname) ||
  SERVER_PREFIXES.some((prefix) => pathname === prefix || pathname.startsWith(`${prefix}/`) || pathname.startsWith(`${prefix}.`));

/** Match the Go frontend's single-segment legacy profile route, allowing one trailing slash. */
const isLegacyProfilePath = (pathname: string) => /^\/u\/[^/]+\/?$/.test(pathname);

/** Match the Go frontend's SPA navigation routes, including dotted legacy profile names. */
const isSpaNavigationPath = (pathname: string) =>
  !pathname.includes("/.") && (isLegacyProfilePath(pathname) || !pathname.split("/").pop()?.includes("."));

worker.addEventListener("install", (event) => {
  event.waitUntil(installShell());
});

async function installShell() {
  const shells = (await caches.keys()).filter((name) => name.startsWith(SHELL_PREFIX));
  const oldShells = shells.filter((name) => name !== SHELL_CACHE);
  const cache = await caches.open(SHELL_CACHE);
  try {
    const missing = new Set(manifest.precache);
    const reusable = new Set([...manifest.precache, ...manifest.onDemandAssets].filter((url) => /^\/assets\/.+-[\w-]{8}\.\w+$/.test(url)));
    for (const name of oldShells) {
      const previous = await caches.open(name);
      await Promise.all(
        (await previous.keys()).map(async (request) => {
          const path = new URL(request.url).pathname;
          if (!reusable.has(path)) return;
          const response = await previous.match(request);
          if (!response) return;
          await cache.put(path, response);
          reusable.delete(path);
          missing.delete(path);
        }),
      );
    }
    // Copy a previously used renderer or language when its hash still matches. Only
    // missing precache entries (including all fixed-name files) need the network.
    await cache.addAll(Array.from(missing, (url) => new Request(url, { cache: "reload" })));
  } catch (error) {
    // A failed install should release the space it used. A rollback may target a cache
    // still in use by old clients, so only remove a cache created by this installation.
    if (!shells.includes(SHELL_CACHE)) await caches.delete(SHELL_CACHE);
    throw error;
  }
}

worker.addEventListener("activate", (event) => {
  event.waitUntil(
    (async () => {
      // A tab can keep running the previous bundle after a sibling accepts the update.
      // Remember which clients could still request each retired shell's hashed assets.
      const clients = await worker.clients.matchAll({ includeUncontrolled: true });
      const live = new Set(clients.map((client) => client.id));
      const ownersKey = "/sw.js?retired-shell-clients";
      for (const name of await caches.keys()) {
        if (!name.startsWith(SHELL_PREFIX)) continue;
        const cache = await caches.open(name);
        if (name === SHELL_CACHE) {
          await cache.delete(ownersKey); // A rollback can reactivate a retired shell.
          continue;
        }
        const saved = await cache.match(ownersKey);
        const owners: string[] = saved ? await saved.json() : [...live];
        if (!owners.some((id) => live.has(id))) await caches.delete(name);
        else if (!saved) await cache.put(ownersKey, Response.json(owners));
      }
      await worker.clients.claim();
    })(),
  );
});

worker.addEventListener("message", (event) => {
  const message = event.data as { type?: string; urls?: unknown } | null;
  if (message?.type === "SKIP_WAITING") {
    event.waitUntil(worker.skipWaiting());
  } else if (message?.type === "CACHE_URLS" && Array.isArray(message.urls)) {
    // Files the page loaded before this worker controlled it, such as its language.
    event.waitUntil(cacheShellFiles(message.urls.filter((url): url is string => typeof url === "string")));
  } else if (message?.type === "CLEAR_MEDIA_CACHES") {
    mediaEpoch++;
    nonStorableUrls.clear();
    lastRangeRevalidationAt.clear();
    for (const controller of activeMediaFetches) {
      controller.abort();
    }
    activeMediaFetches.clear();
  }
});

function isSafePathPrefix(pathname: string, prefix: string): boolean {
  if (!pathname.startsWith(prefix)) return false;
  const decoded = decodePath(pathname);
  return Boolean(decoded && decoded.startsWith(prefix) && !decoded.includes("..") && !decoded.includes("/./"));
}

async function cacheShellFiles(urls: string[]) {
  const cache = await caches.open(SHELL_CACHE);
  for (const url of urls) {
    try {
      const { origin, pathname } = new URL(url, worker.location.origin);
      if (origin !== worker.location.origin || !isSafePathPrefix(pathname, "/assets/")) continue;
      if (await cache.match(pathname)) continue;
      const response = await fetch(pathname);
      const noStore = /\bno-store\b/i.test(response.headers.get("Cache-Control") ?? "");
      if (response.status === 200 && response.type === "basic" && !response.redirected && !noStore) {
        await cache.put(pathname, response);
      }
    } catch {
      // A file that cannot be fetched now is cached the next time it is used.
    }
  }
}

function decodePath(path: string): string | undefined {
  try {
    return decodeURIComponent(path);
  } catch {
    return undefined;
  }
}

worker.addEventListener("sync", (event) => {
  if (event.tag !== "memos-outbox-sync") return;
  event.waitUntil(
    worker.clients.matchAll({ includeUncontrolled: true, type: "window" }).then((clients) => {
      for (const client of clients) {
        client.postMessage({ type: "DRAIN_OUTBOX" });
      }
    }),
  );
});

worker.addEventListener("fetch", (event) => {
  const { request } = event;
  if (request.method !== "GET") return;
  const url = new URL(request.url);
  if (url.origin !== worker.location.origin) return;

  if (request.mode === "navigate") {
    // Match the Go frontend's SPA routes, including single-segment legacy
    // profile paths with dotted usernames. Static files keep their own
    // responses, and hidden paths and server endpoints are handled by the server.
    const path = decodePath(url.pathname);
    if (path === undefined || isServerPath(path)) return;
    if (isSpaNavigationPath(path)) {
      event.respondWith(serveShell());
      return;
    }
  }
  if (url.pathname.startsWith("/assets/")) {
    if (!isSafePathPrefix(url.pathname, "/assets/") || request.headers.has("authorization")) {
      return;
    }
    event.respondWith(serveAsset(event, request, url.pathname));
    return;
  }
  if (url.pathname.startsWith("/file/attachments/")) {
    // Checking a drawing before replacing it bypasses the cache explicitly, share-link
    // URLs carry bearer share_token params whose revocation/expiry should not be cached,
    // and Authorization-header requests must not mix into the cookie-scoped media cache.
    if (
      !isSafePathPrefix(url.pathname, "/file/attachments/") ||
      request.cache === "no-store" ||
      /\bno-store\b/i.test(request.headers.get("Cache-Control") ?? "") ||
      request.headers.has("authorization") ||
      url.searchParams.has("share_token")
    ) {
      return;
    }
    if (request.headers.has("range")) {
      event.respondWith(serveRangeAttachment(event, request));
      return;
    }
    event.respondWith(serveAttachment(event, request));
    return;
  }
  if (!isServerPath(url.pathname)) {
    // The few files beside the app at the root: icons and the manifest. The page asks for
    // them with a version in the query, which is not part of what was stored.
    event.respondWith(caches.match(request, { cacheName: SHELL_CACHE, ignoreSearch: true }).then((cached) => cached ?? fetch(request)));
  }
});

/** Every page of the app is the same document; the app decides what to show. */
async function serveShell(): Promise<Response> {
  const cached = await caches.match(INDEX_URL, { cacheName: SHELL_CACHE });
  return cached ?? fetch(INDEX_URL);
}

/** Built files carry a content hash in their name, so a cached one is never stale. */
async function serveAsset(event: FetchEventLike, request: Request, pathname: string): Promise<Response> {
  const cache = await caches.open(SHELL_CACHE);
  const cached = await cache.match(pathname);
  if (cached) return cached;
  for (const name of await caches.keys()) {
    if (!name.startsWith(SHELL_PREFIX) || name === SHELL_CACHE) continue;
    const previous = await caches.match(pathname, { cacheName: name });
    if (previous) return previous;
  }
  const response = await fetch(request);
  // The worker may be stopped once the response is handed over. The write is tied to the
  // event so it finishes first; a file that cannot be stored is still served.
  const noStore = /\bno-store\b/i.test(response.headers.get("Cache-Control") ?? "");
  if (response.status === 200 && response.type === "basic" && !response.redirected && !noStore) {
    event.waitUntil(cache.put(pathname, response.clone()).catch(() => undefined));
  }
  return response;
}

interface MediaCacheHandle {
  cache: Cache;
  nonce: string;
}

async function readCacheNonce(cache: Cache): Promise<string | undefined> {
  const epochRes = await cache.match(MEDIA_EPOCH_KEY);
  const text = epochRes ? (await epochRes.text()).trim() : "";
  return text || undefined;
}

async function openCacheWithNonce(name: string): Promise<MediaCacheHandle | undefined> {
  return navigator.locks?.request(name, { mode: "shared" }, async () => {
    if (!(await caches.has(name))) return undefined;
    const cache = await caches.open(name);
    const nonce = await readCacheNonce(cache);
    // Fail closed if the cache lacks a session nonce (e.g. pre-upgrade or partial setup)
    // so an in-flight response can never write into an unverified or newly rotated cache.
    if (!nonce) return undefined;
    return { cache, nonce };
  });
}

async function fetchTrackedMedia(request: Request): Promise<Response> {
  const controller = new AbortController();
  activeMediaFetches.add(controller);
  try {
    return await fetch(request, { signal: controller.signal });
  } finally {
    activeMediaFetches.delete(controller);
  }
}

/**
 * Writes `response` to `name` only if the worker's media epoch and the cache's session nonce
 * still match under the shared lock, so a sign-out or account switch while the fetch was in
 * flight can never contaminate the next user's cache.
 */
async function putIfCacheStillEnabled(
  name: string,
  url: string,
  response: Response,
  maxEntries: number,
  isNew: boolean,
  expectedEpoch: number,
  expectedNonce: string,
): Promise<void> {
  if (!expectedNonce || expectedEpoch !== mediaEpoch || !navigator.locks) {
    cancelBody(response);
    return;
  }
  await navigator.locks.request(name, { mode: "shared" }, async () => {
    if (expectedEpoch !== mediaEpoch || !(await caches.has(name))) {
      cancelBody(response);
      return;
    }
    const cache = await caches.open(name);
    const currentNonce = await readCacheNonce(cache);
    if (currentNonce !== expectedNonce) {
      cancelBody(response);
      return;
    }
    await cache.put(url, response);
    if (isNew) await trimCache(cache, maxEntries);
  });
}

async function deleteIfCacheMatches(name: string, url: string, expectedEpoch: number, expectedNonce: string): Promise<void> {
  if (!expectedNonce || expectedEpoch !== mediaEpoch || !navigator.locks) return;
  await navigator.locks.request(name, { mode: "shared" }, async () => {
    if (expectedEpoch !== mediaEpoch || !(await caches.has(name))) return;
    const cache = await caches.open(name);
    const currentNonce = await readCacheNonce(cache);
    if (currentNonce !== expectedNonce) return;
    await cache.delete(url);
  });
}

/** Parses a single HTTP byte range (`bytes=start-end`, `bytes=start-`, or `bytes=-suffix`). */
function parseByteRange(rangeHeader: string, total: number): { start: number; end: number } | null | "invalid" {
  const trimmed = rangeHeader.trim();
  const standard = /^bytes=(\d+)-(\d*)$/.exec(trimmed);
  if (standard) {
    const start = Number(standard[1]);
    const end = standard[2] ? Math.min(Number(standard[2]), total - 1) : total - 1;
    if (start >= total || end < start) return "invalid";
    return { start, end };
  }
  const suffix = /^bytes=-(\d+)$/.exec(trimmed);
  if (suffix) {
    const length = Number(suffix[1]);
    if (length <= 0 || total === 0) return "invalid";
    const start = Math.max(0, total - length);
    return { start, end: total - 1 };
  }
  return null;
}

const inFlightRangeRevalidations = new Map<string, Promise<void>>();

function rememberNonStorable(url: string) {
  if (nonStorableUrls.size >= NON_STORABLE_URLS_MAX) {
    const oldest = nonStorableUrls.values().next().value;
    if (oldest !== undefined) nonStorableUrls.delete(oldest);
  }
  nonStorableUrls.add(url);
}

function recordRangeRevalidation(url: string) {
  if (lastRangeRevalidationAt.size >= RANGE_REVALIDATE_COOLDOWN_MAX && !lastRangeRevalidationAt.has(url)) {
    const oldest = lastRangeRevalidationAt.keys().next().value;
    if (oldest !== undefined) lastRangeRevalidationAt.delete(oldest);
  }
  lastRangeRevalidationAt.set(url, Date.now());
}

function parseContentRangeTotal(header: string | null): number | undefined {
  if (!header) return undefined;
  const match = /^bytes\s+(?:\d+-\d+|\*)\/(\d+)$/i.exec(header.trim());
  if (!match) return undefined;
  const total = Number(match[1]);
  return Number.isFinite(total) && total >= 0 ? total : undefined;
}

function cancelBody(response: Response) {
  void response.body?.cancel().catch(() => undefined);
}

/**
 * Fetches the full attachment without a `Range` header to refresh (or initially populate)
 * `ATTACHMENT_CACHE` and evict revoked/deleted entries on `GONE_STATUSES`.
 * Uses a per-URL cooldown and conditional `If-None-Match` when an ETag is cached so audio/PDF
 * seeks do not repeatedly download the entire file.
 */
function revalidateRangeAttachment(url: string, cachedEtag?: string | null): Promise<void> {
  const lastAt = lastRangeRevalidationAt.get(url);
  if (lastAt !== undefined && Date.now() - lastAt < RANGE_REVALIDATE_COOLDOWN_MS) {
    return Promise.resolve();
  }
  const existing = inFlightRangeRevalidations.get(url);
  if (existing) return existing;
  const expectedEpoch = mediaEpoch;
  const work = (async () => {
    const handle = await openCacheWithNonce(ATTACHMENT_CACHE);
    if (!handle || expectedEpoch !== mediaEpoch) return;
    try {
      const headers = new Headers();
      if (cachedEtag) headers.set("If-None-Match", cachedEtag);
      const response = await fetchTrackedMedia(new Request(url, { method: "GET", credentials: "same-origin", headers }));
      if (expectedEpoch !== mediaEpoch) {
        cancelBody(response);
        return;
      }
      if (response.status === 304) {
        cancelBody(response);
        recordRangeRevalidation(url);
        return;
      }
      if (await isStorableNonImageAttachment(response)) {
        nonStorableUrls.delete(url);
        const hadEntry = Boolean(await handle.cache.match(url));
        await putIfCacheStillEnabled(ATTACHMENT_CACHE, url, response, ATTACHMENT_MAX_ENTRIES, !hadEntry, expectedEpoch, handle.nonce);
        recordRangeRevalidation(url);
      } else {
        cancelBody(response);
        if (response.status === 200 || response.type === "opaque") {
          rememberNonStorable(url);
        }
        if (response.status === 200 || response.type === "opaque" || GONE_STATUSES.has(response.status)) {
          await deleteIfCacheMatches(ATTACHMENT_CACHE, url, expectedEpoch, handle.nonce);
        }
      }
    } catch {
      // Offline, aborted on sign-out, or disk full; keep existing cached copy if any.
    }
  })().finally(() => {
    inFlightRangeRevalidations.delete(url);
  });
  inFlightRangeRevalidations.set(url, work);
  return work;
}

/**
 * Serves a `Range` request (used by Android Chrome `<audio>` and PDF viewers) from the
 * cached full attachment using `Blob.slice` (avoiding full-file `ArrayBuffer` copies),
 * while revalidating or populating `ATTACHMENT_CACHE` in the background only for
 * eligible non-video attachments within `ATTACHMENT_MAX_BYTES`.
 */
async function serveRangeAttachment(event: FetchEventLike, request: Request): Promise<Response> {
  // Video streams stay online-only: never trigger background full-file downloads for `<video>`.
  if (request.destination === "video") return fetch(request);

  const handle = await openCacheWithNonce(ATTACHMENT_CACHE);
  const cached = handle ? await handle.cache.match(request.url) : undefined;
  if (!cached) {
    const response = await fetch(request);
    if (handle && !nonStorableUrls.has(request.url)) {
      if (response.type !== "basic" || response.redirected || (response.status !== 200 && response.status !== 206)) {
        if (response.type === "opaque" || response.redirected) rememberNonStorable(request.url);
      } else {
        const mime = parseMimeType(response);
        const declaredTotal =
          response.status === 206
            ? parseContentRangeTotal(response.headers.get("content-range"))
            : Number(response.headers.get("content-length"));
        const knownOversized = declaredTotal !== undefined && Number.isFinite(declaredTotal) && declaredTotal > ATTACHMENT_MAX_BYTES;
        if (
          !hasAttachmentPath(response) ||
          !mime ||
          mime.startsWith("image/") ||
          mime.startsWith("video/") ||
          isDisallowedAttachmentMime(mime) ||
          knownOversized
        ) {
          rememberNonStorable(request.url);
        } else {
          event.waitUntil(revalidateRangeAttachment(request.url));
        }
      }
    }
    return response;
  }
  event.waitUntil(revalidateRangeAttachment(request.url, cached.headers.get("etag")));
  const blob = await cached.blob();
  const total = blob.size;
  const parsed = parseByteRange(request.headers.get("range") ?? "", total);
  if (parsed === null) return fetch(request);
  if (parsed === "invalid") {
    return new Response(null, { status: 416, headers: { "Content-Range": `bytes */${total}` } });
  }
  const slice = blob.slice(parsed.start, parsed.end + 1);
  const headers = new Headers(cached.headers);
  headers.delete("content-encoding");
  headers.set("Content-Range", `bytes ${parsed.start}-${parsed.end}/${total}`);
  headers.set("Content-Length", String(slice.size));
  headers.set("Accept-Ranges", "bytes");
  return new Response(slice, { status: 206, statusText: "Partial Content", headers });
}

async function storeOrEvictAttachmentResponse(
  response: Response,
  url: string,
  imageHandle: MediaCacheHandle | undefined,
  fileHandle: MediaCacheHandle | undefined,
  hadImage: boolean,
  hadFile: boolean,
  expectedEpoch: number,
): Promise<void> {
  try {
    if (expectedEpoch !== mediaEpoch) {
      cancelBody(response);
      return;
    }
    if (imageHandle && (await isStorableImage(response))) {
      nonStorableUrls.delete(url);
      await putIfCacheStillEnabled(IMAGE_CACHE, url, response, IMAGE_MAX_ENTRIES, !hadImage, expectedEpoch, imageHandle.nonce);
      // Evict any stale entry in the sibling cache if the attachment's MIME type changed on replacement.
      if (fileHandle) await deleteIfCacheMatches(ATTACHMENT_CACHE, url, expectedEpoch, fileHandle.nonce);
      return;
    }
    if (fileHandle && (await isStorableNonImageAttachment(response))) {
      nonStorableUrls.delete(url);
      await putIfCacheStillEnabled(ATTACHMENT_CACHE, url, response, ATTACHMENT_MAX_ENTRIES, !hadFile, expectedEpoch, fileHandle.nonce);
      if (imageHandle) await deleteIfCacheMatches(IMAGE_CACHE, url, expectedEpoch, imageHandle.nonce);
      return;
    }
    cancelBody(response);
    if (response.status === 200 || response.type === "opaque" || GONE_STATUSES.has(response.status)) {
      // The current file is ineligible or inaccessible. Retaining the old bytes would hide the replacement.
      if (imageHandle) await deleteIfCacheMatches(IMAGE_CACHE, url, expectedEpoch, imageHandle.nonce);
      if (fileHandle) await deleteIfCacheMatches(ATTACHMENT_CACHE, url, expectedEpoch, fileHandle.nonce);
    }
  } catch {
    cancelBody(response);
  }
}

/**
 * An attachment (image, PDF, audio, or document): returns the stored copy at once and
 * refreshes in the background, because an attachment keeps its address when replaced.
 * On a cache miss, streams the network response immediately to the page without waiting
 * on size verification or cache writes.
 */
async function serveAttachment(event: FetchEventLike, request: Request): Promise<Response> {
  const expectedEpoch = mediaEpoch;
  const [imageHandle, fileHandle] = await Promise.all([openCacheWithNonce(IMAGE_CACHE), openCacheWithNonce(ATTACHMENT_CACHE)]);
  if (!imageHandle && !fileHandle) return fetch(request);
  const cachedImage = imageHandle ? await imageHandle.cache.match(request.url) : undefined;
  const cachedFile = !cachedImage && fileHandle ? await fileHandle.cache.match(request.url) : undefined;
  const cached = cachedImage ?? cachedFile;

  if (!cached) {
    const response = await fetchTrackedMedia(request);
    if (response.status === 200 && response.type === "basic" && !response.redirected) {
      const clone = response.clone();
      event.waitUntil(storeOrEvictAttachmentResponse(clone, request.url, imageHandle, fileHandle, false, false, expectedEpoch));
    } else if (response.type === "opaque" || GONE_STATUSES.has(response.status)) {
      event.waitUntil(
        (async () => {
          if (imageHandle) await deleteIfCacheMatches(IMAGE_CACHE, request.url, expectedEpoch, imageHandle.nonce);
          if (fileHandle) await deleteIfCacheMatches(ATTACHMENT_CACHE, request.url, expectedEpoch, fileHandle.nonce);
        })().catch(() => undefined),
      );
    }
    return response;
  }

  event.waitUntil(
    fetchTrackedMedia(request)
      .then((response) =>
        storeOrEvictAttachmentResponse(
          response,
          request.url,
          imageHandle,
          fileHandle,
          Boolean(cachedImage),
          Boolean(cachedFile),
          expectedEpoch,
        ),
      )
      .catch(() => undefined),
  );
  return cached;
}

/** Keeps a cache bounded. Keys come back in the order they were first stored. Never evicts the session epoch key. */
async function trimCache(cache: Cache, maxEntries: number) {
  const keys = (await cache.keys()).filter((key) => {
    const parsed = new URL(key.url);
    return `${parsed.pathname}${parsed.search}` !== MEDIA_EPOCH_KEY;
  });
  for (const key of keys.slice(0, Math.max(0, keys.length - maxEntries))) await cache.delete(key);
}

/**
 * Verifies a response fits within `maxBytes` without buffering unbounded streams.
 * Uses `Content-Length` when present; otherwise stream-counts a clone and cancels
 * as soon as the limit is exceeded.
 */
async function fitsSizeLimit(response: Response, maxBytes: number): Promise<boolean> {
  const rawLength = response.headers.get("content-length");
  if (rawLength !== null && rawLength.trim() !== "") {
    const declared = Number(rawLength);
    if (Number.isFinite(declared) && declared >= 0) return declared <= maxBytes;
  }
  const clone = response.clone();
  const body = clone.body;
  if (!body) {
    return (await clone.blob()).size <= maxBytes;
  }
  const reader = body.getReader();
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return true;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        return false;
      }
    }
  } finally {
    reader.releaseLock();
  }
}

function parseMimeType(response: Response): string {
  return (response.headers.get("content-type") ?? "").split(";")[0].trim().toLowerCase();
}

function hasAttachmentPath(response: Response): boolean {
  try {
    const finalUrl = new URL(response.url);
    return finalUrl.origin === worker.location.origin && isSafePathPrefix(finalUrl.pathname, "/file/attachments/");
  } catch {
    return false;
  }
}

function isSafeDirectAttachmentResponse(response: Response): boolean {
  if (response.status !== 200 || response.type !== "basic" || response.redirected) return false;
  return hasAttachmentPath(response);
}

/** Only a complete, same-origin, non-redirected image of a modest size (excluding SVG). */
async function isStorableImage(response: Response): Promise<boolean> {
  if (!isSafeDirectAttachmentResponse(response)) return false;
  const mime = parseMimeType(response);
  if (!mime.startsWith("image/") || isDisallowedAttachmentMime(mime)) return false;
  return fitsSizeLimit(response, IMAGE_MAX_BYTES);
}

/**
 * Complete, same-origin, non-redirected non-image attachments (PDFs, audio, text, office docs)
 * up to 25 MiB. Video streams, active web document types, and redirects stay online-only.
 */
async function isStorableNonImageAttachment(response: Response): Promise<boolean> {
  if (!isSafeDirectAttachmentResponse(response)) return false;
  const mime = parseMimeType(response);
  if (!mime || mime.startsWith("image/") || mime.startsWith("video/") || isDisallowedAttachmentMime(mime)) return false;
  return fitsSizeLimit(response, ATTACHMENT_MAX_BYTES);
}
