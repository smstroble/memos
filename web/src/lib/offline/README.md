# Offline

What lets the web app keep working when the memos server does not answer. The design, its decisions and the order it is built
in are in [`docs/design/offline-mode.md`](../../../../docs/design/offline-mode.md). This folder has no React in it; the hooks
that read it are `useReachability`, `useOutbox`, and `useLocalQuery` in `web/src/hooks/`.

| File                       | Holds                                                                                                                  |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `reachability.ts`          | Whether the server is answering, the fetch wrapper that reports it, startup timeouts, and the `/healthz` probe         |
| `db.ts`                    | The one IndexedDB database (`memos-offline` v4), and helpers that resolve only when a write is durable                 |
| `drafts.ts`                | Draft records, file bytes shared across drafts/create-outbox/mutation-outbox, and reference-checked cleanup            |
| `ids.ts`                   | Memo and attachment IDs made in the browser                                                                            |
| `outbox.ts`                | Unsent memos and comments: stored records, files, `applyMemoMaskFields`, and the in-memory view the interface reads    |
| `outbox-drain.ts`          | Sending the create outbox with revision-scoped `Idempotency-Key`, and classifying server replies                       |
| `mutation-outbox.ts`       | Coalescing offline queue for edits, archives, pins, and deletes on existing server memos (`Idempotency-Key` + LWW)     |
| `mutation-outbox-drain.ts` | Sending queued offline memo edits/deletes with Web Locks, Retry-After backoffs, attachment uploads, and NotFound probe |
| `replica.ts`               | Normalized local replica of the signed-in user's personal memo library synced incrementally via `ListMemoChanges`      |
| `local-query.ts`           | Bounded client-side CEL parser, AST validator, evaluator, multi-clause sorter, and local `UserStats` aggregator        |
| `pending-files.ts`         | Local object URLs for queued attachment bytes, so unsent memos and offline edits render immediately                    |
| `limits.ts`                | The size checks a memo passes before it is queued                                                                      |
| `reading-copy.ts`          | Account/instance snapshots (with eager cold-boot preload), stored views, replica clearing coordination, media switches |
| `register-sw.ts`           | Registering the service worker, update lifecycle, and Background Sync (`memos-outbox-sync`) registration/wakeup        |

The service worker itself is `web/src/sw/sw.ts`, emitted as `/sw.js` by `web/vite/service-worker.mts`. It keeps the app shell,
caches displayed attachment images (`memos-images`) and non-image attachments up to 25 MiB (`memos-attachments`, with `Blob.slice`
HTTP Range 206 support and background revalidation), wakes tabs on Background Sync, and never stores API responses.

## Rules

- **Judge the connection by the server's replies.** Use `getReachability()` or `useReachability()`. `navigator.onLine` is only
  trusted when it says the device is offline.
- **No answer is not a refusal.** `isTransportFailure(error)` tells the two apart. Only a refusal may sign the user out, clear
  a token, or set an unsent memo aside. One exception: a memo whose failure stays unclear (a server error) after five tries is
  set aside too, with Retry offered, so it does not hold up the ones behind it. At startup a server error is not a refusal
  either: `AuthContext` keeps the session and the app tries again.
- **Local-first cold boot.** When a session token exists on the device, `preloadSnapshots()` and `AuthContext`/`InstanceContext`
  hydrate immediately from the kept snapshots in read-only mode (`setReadingCopyUser(user, { readOnly: true })`) and revalidate in
  the background (`isRevalidating` prevents the retry timer from canceling an in-flight cold-boot check). Outbox drains, replica
  sync, SSE, and view writes stay gated until `GetCurrentUser` verifies the active session identity. On refusal or account switch,
  `queryClient`, replica, and reading copy are cleared.
- **Drafts belong to an account and editor.** The editor restores a draft before accepting input. Local files keep a stable
  ID across reloads and handoffs to either outbox. Clear their bytes only after checking drafts, `outbox`, and `mutation-outbox`
  in the same transaction (`LOCAL_WRITE_STORES`). Turning off offline reading keeps drafts. Explicit sign-out discards them after
  confirmation.
- **A new memo is written to the outbox before any network call**, online or not, and removed only after the server confirms
  it. There is no separate offline path, so a save that fails while the browser reports online is covered by the same code.
- **A create carries a client ID and revision-scoped `Idempotency-Key`.** Identical retries replay cleanly via `Idempotency-Key`;
  post-edit retries carry a new revision fingerprint so they hit `AlreadyExists` and reconcile via `resolveExisting` (`UpdateMemo`).
- **Existing personal memos edit, pin, archive, and delete offline via `mutation-outbox`.** Multiple offline edits to one memo
  coalesce into a single record carrying an `Idempotency-Key` and `client_write_time` for Last-Write-Wins (LWW) reconciliation on
  the server. Records whose `memoName` still lives in the create `outbox` edit/discard that create directly rather than racing
  ahead of `CreateMemo`. Online interactive edits omit `client_write_time` so server time is authoritative.
- **Normalized local replica + client CEL engine.** `replica.ts` mirrors the signed-in user's personal active + archived memos
  and comments via `ListMemoChanges` incremental delta pulls (with `reset_required` re-bootstrap recovery). `local-query.ts`
  evaluates validated Memos CEL filters, sorting, and `UserStats` offline, rejecting unknown functions/fields instead of returning
  empty results.
- **Only the answer to the current request settles it.** After a lost reply, `UpdateMemo` applies only outstanding local
  edits, including outgoing references and custom timestamps. A missing record can mean another tab confirmed it.
  Discarding a queued create can undo it on the server. Discarding a rejected change only removes the local record.
  Rate-limit deadlines apply across tabs.
- **A memo still in the outbox is never fetched.** Its name does not exist on the server yet. `findMemoRecord` and the detail
  query answer it from the outbox; a `NotFound` would strip it from every cached view.
- **Mutations use `networkMode: "always"`.** A write that cannot reach the server fails at once (or queues into the outbox) and
  the editor keeps the draft. Queries pause while the server is unreachable and refetch when it answers.
- **An unsent memo's files have their final names.** `getAttachmentUrl` and its siblings ask `pending-files.ts` first and
  show local bytes. Both outboxes restore pending file URLs on reload and release them after settlement.
- **The reading copy follows the query cache and replica lifecycle.** `startViewStore` restores a view when its query is created
  and writes it when a fetch succeeds. `isStoredQuery` is the allowlist. `clearReadingCopy` clears snapshots, views, replica,
  sync state, and both media caches under the unfinished-clearing barrier and broadcasts a clearing generation so in-flight replica/view writes abort.
- **Nothing is decided about the user while startup is loading.** "No user yet" is not "signed out": the media caches,
  snapshots, views, and replica are created or cleared only once the identity is known.
- **A new worker waits.** Accepting the reload sends `SKIP_WAITING`. Closing the last old tab also activates the update.
  Each install reuses unchanged hashed assets from older shells and fetches HTML and public files again.
  Previously used renderers and languages carry over while their hashes match. Other open tabs can reload when ready. Compatible reading copies survive app updates.
- **Say it from the user's side.** A memo is saved and synced, never "sent". Use the three phrases and nothing else: "Offline",
  "Saved on this device", "Couldn't sync". Read the state with `useSyncStatus` and mark a memo with `useShowsAsWaiting`, which
  keep changes passing through either outbox from flashing a mark. Red is for "couldn't sync" alone.

## Tests

Unit tests are `tests/reachability.test.ts`, `outbox.test.ts`, `outbox-drain.test.ts`, `mutation-outbox.test.ts`, `local-query.test.ts`,
`replica.test.ts`, `reading-copy.test.ts`, `memo-save-queue.test.ts`, `memo-record-pending.test.ts`, `edit-draft.test.tsx`, and
`editor-draft-files.test.ts`, on `fake-indexeddb`. Backend sync/idempotency tests live in `server/api/test/memo_sync_test.go`.
The browser suite in `tests/offline/` runs the built app with its service worker against a server on an empty data directory:
`pnpm test:offline` from `web/` (after `pnpm exec playwright install chromium`, or with `PLAYWRIGHT_CHANNEL=chrome`).
Safari, iOS Safari and Firefox are checked with the scripted walk in `tests/offline/cross-browser/`; see its README.
