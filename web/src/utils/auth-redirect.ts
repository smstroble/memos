import { clearAccessToken, hasStoredToken } from "@/auth-state";
import { releaseAllPendingFiles } from "@/lib/offline/pending-files";
import { clearReadingCopy } from "@/lib/offline/reading-copy";
import { ROUTES } from "@/router/routes";
import { buildAuthRoute, isPublicRoute } from "./redirect-safety";

// Re-export the pure helpers so existing call sites (`@/utils/auth-redirect`)
// keep working without every caller switching to the new module. The side-effectful
// `redirectOnAuthFailure` lives here; pure logic lives in `./redirect-safety`.
export {
  AUTH_AUTO_SIGN_IN_PARAM,
  AUTH_REASON_PARAM,
  AUTH_REASON_PROTECTED_MEMO,
  AUTH_REASON_SIGNUPS_CLOSED,
  AUTH_REDIRECT_PARAM,
  appendSearchParams,
  buildAuthRoute,
  getSafeRedirectPath,
  isPublicRoute,
  shouldGatePrivateInstance,
} from "./redirect-safety";

/** The longest the redirect waits for the reading copy to be cleared. */
const CLEAR_BEFORE_REDIRECT_MS = 2_000;

/**
 * Imperatively handles a confirmed authentication failure (e.g. a refresh-token
 * request returning 401 from a non-React context): always clears the revoked
 * session token and cached private data, then redirects to `/auth` unless already
 * on an auth page or on a public route (without `forceRedirect`).
 */
export function redirectOnAuthFailure(
  forceRedirect = false,
  options?: {
    redirect?: string | null;
    reason?: string | null;
  },
): void {
  const currentPath = window.location.pathname;
  const currentRedirectPath = `${window.location.pathname}${window.location.search}${window.location.hash}`;

  // Already on auth page: still purge any revoked stored session/reading copy so a
  // signed-in user parked on /auth does not retain revoked data offline, without redirecting.
  if (currentPath.startsWith(ROUTES.AUTH)) {
    if (hasStoredToken()) {
      clearAccessToken();
      releaseAllPendingFiles(true);
      void clearReadingCopy().catch(() => undefined);
    }
    return;
  }

  // The session ended. Always clear the revoked token and cached private data
  // (even on public routes like /explore or /memos/:uid) so a subsequent offline
  // reload never rehydrates the revoked user's snapshot or local replica.
  // `clearReadingCopy()` clears snapshots, views, replica stores, and media caches
  // under the durable clearing barrier and resets in-memory replica state.
  clearAccessToken();
  releaseAllPendingFiles(true);
  const cleared = clearReadingCopy().catch(() => undefined);

  // Don't navigate away from a public route (unless forced, e.g. public visibility is disallowed).
  if (!forceRedirect && isPublicRoute(currentPath)) {
    return;
  }

  const target = buildAuthRoute({
    ...options,
    redirect: options?.redirect ?? currentRedirectPath,
  });
  // Leaving the page ends any database work still under way, so the copy is cleared before
  // the page is left. A database that never answers must not hold the user here.
  const waitedEnough = new Promise<void>((resolve) => setTimeout(resolve, CLEAR_BEFORE_REDIRECT_MS));
  void Promise.race([cleared, waitedEnough]).then(() => window.location.replace(target));
}
