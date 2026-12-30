import "@github/relative-time-element";
import { QueryClientProvider } from "@tanstack/react-query";
import React, { lazy, Suspense, useCallback, useEffect, useRef } from "react";
import { createRoot } from "react-dom/client";
import { RouterProvider } from "react-router-dom";
import "./i18n";
import "./index.css";
import { Toast, Tooltip } from "@usememos/ui";
import { ErrorBoundary } from "@/components/ErrorBoundary";
import ServerUnreachable from "@/components/ServerUnreachable";
import { refreshAccessToken } from "@/connect";
import { AuthProvider, useAuth } from "@/contexts/AuthContext";
import { InstanceProvider, useInstance } from "@/contexts/InstanceContext";
import { useImageRetryOnReconnect } from "@/hooks/useImageRetryOnReconnect";
import { useLiveMemoRefresh } from "@/hooks/useLiveMemoRefresh";
import { useOutboxRuntime } from "@/hooks/useOutbox";
import { useTokenRefreshOnFocus } from "@/hooks/useTokenRefreshOnFocus";
import { getReachability, onReachable, startReachabilityMonitor } from "@/lib/offline/reachability";
import { preloadSnapshots, syncImageCache, trimViews } from "@/lib/offline/reading-copy";
import { registerServiceWorker } from "@/lib/offline/register-sw";
import { queryClient } from "@/lib/query-client";
import { toast } from "@/lib/toast";
import router from "./router";
import { applyLocaleEarly, useTranslate } from "./utils/i18n";
import { applyThemeEarly } from "./utils/theme";

const ReactQueryDevtools = import.meta.env.DEV
  ? lazy(() => import("@tanstack/react-query-devtools").then((mod) => ({ default: mod.ReactQueryDevtools })))
  : null;

// Apply theme and locale early to prevent flash
applyThemeEarly();
applyLocaleEarly();

// Open IndexedDB and pre-read account/instance snapshots before React mounts.
preloadSnapshots();

// Watch for the moments a lost connection tends to come back.
startReachabilityMonitor();

// Keep the app itself in the browser, so it starts with no network.
registerServiceWorker();

// Inner component that initializes contexts
// How long startup waits before it is tried again while the server answers but is not well.
const STARTUP_RETRY_MIN_MS = 2_000;
const STARTUP_RETRY_MAX_MS = 60_000;

function AppInitializer({ children }: { children: React.ReactNode }) {
  const { isIdentityInitialized, isServerUnreachable, isFromSnapshot, isRevalidating, initialize: initAuth, currentUser } = useAuth();
  const { isProfileInitialized, initialize: initInstance, refreshProfile, persistSnapshot } = useInstance();
  const initStartedRef = useRef(false);
  const profileIdentity = useRef<string | undefined>(undefined);
  const startupRetryAttemptRef = useRef(0);

  // Instance and identity start in parallel for better performance.
  const init = useCallback(async () => {
    await Promise.all([initInstance(), initAuth()]);
  }, [initAuth, initInstance]);

  // Initialize on mount.
  useEffect(() => {
    if (initStartedRef.current) return;
    initStartedRef.current = true;
    void init();
  }, [init]);

  // Reset the retry backoff only once startup has settled against a healthy server.
  useEffect(() => {
    if (!isServerUnreachable && !isFromSnapshot) {
      startupRetryAttemptRef.current = 0;
    }
  }, [isServerUnreachable, isFromSnapshot]);

  // Startup got no answer: the retry screen is up, or the app runs from the copy kept at
  // the last start. Wait until an active revalidation settles before arming retries so the
  // 2s retry timer never cancels an in-flight slow-network cold-boot revalidation.
  const waitingForServer = (isServerUnreachable || isFromSnapshot) && !isRevalidating;
  useEffect(() => {
    if (!waitingForServer) return;
    let stopped = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const stop = onReachable(() => void init());
    // The server may be answering and startup still not have worked: it answered with an
    // error of its own, or its answer came between the failed start and this subscription.
    // So startup is also tried on a timer, a little later each time, which keeps a server
    // in trouble from being asked in a tight loop.
    const tryLater = () => {
      const delay = Math.min(STARTUP_RETRY_MIN_MS * 2 ** startupRetryAttemptRef.current++, STARTUP_RETRY_MAX_MS);
      timer = setTimeout(async () => {
        if (getReachability() === "online") await init();
        if (!stopped) tryLater();
      }, delay);
    };
    tryLater();
    return () => {
      stopped = true;
      stop();
      clearTimeout(timer);
    };
  }, [waitingForServer, init]);

  // The image cache exists only for a verified signed-in user with the reading copy on; the
  // service worker fills it while it exists. Wait for server verification before mutating
  // shared caches or trimming views so snapshot-first cold boot cannot contaminate another user.
  const identity = currentUser?.name ?? "";
  const verified = isIdentityInitialized && !isFromSnapshot;
  useEffect(() => {
    if (!verified) return;
    void syncImageCache(identity || undefined);
    if (identity) {
      void trimViews();
      persistSnapshot();
    }
  }, [identity, verified, persistSnapshot]);

  // The profile names what a signed-in user may see (the admin, the AI features that are ready),
  // so signing in or out without a page load fetches it again.
  useEffect(() => {
    if (!isIdentityInitialized || !isProfileInitialized) return;
    if (profileIdentity.current !== undefined && profileIdentity.current !== identity) void refreshProfile();
    profileIdentity.current = identity;
  }, [identity, isIdentityInitialized, isProfileInitialized, refreshProfile]);

  // Proactively refresh token on window focus to prevent 401 errors
  // Only enabled when user is authenticated
  // Related: https://github.com/usememos/memos/issues/5589
  useTokenRefreshOnFocus(refreshAccessToken, !!currentUser);

  // Live refresh: listen for memo changes via SSE and invalidate caches once identity is verified.
  useLiveMemoRefresh(verified);

  // The outbox: local pending creates/mutations load immediately, while server drain and replica
  // sync wait until the active session identity has been verified against the server.
  useOutboxRuntime(currentUser?.name, verified);

  // Pictures that failed to load while the server was away load again once it is back.
  useImageRetryOnReconnect();

  if (isServerUnreachable) {
    return <ServerUnreachable onRetry={init} />;
  }

  // Route loading and feed requests only need the verified identity and the
  // instance profile. Display-sensitive settings continue in the background;
  // PagedMemoList keeps memo content hidden until privacy settings have settled.
  if (!isIdentityInitialized || !isProfileInitialized) {
    return null;
  }

  return <>{children}</>;
}

/** The one place toasts render, with their close buttons named in the user's language. */
function ToastViewport() {
  const t = useTranslate();
  return <Toast.Viewport closeLabel={t("common.close")} />;
}

function Main() {
  return (
    <ErrorBoundary>
      <QueryClientProvider client={queryClient}>
        <InstanceProvider>
          <AuthProvider>
            <Tooltip.Provider>
              <AppInitializer>
                <Toast.Provider toastManager={toast}>
                  <RouterProvider router={router} />
                  <ToastViewport />
                </Toast.Provider>
              </AppInitializer>
            </Tooltip.Provider>
          </AuthProvider>
        </InstanceProvider>
        {ReactQueryDevtools && (
          <Suspense fallback={null}>
            <ReactQueryDevtools initialIsOpen={false} />
          </Suspense>
        )}
      </QueryClientProvider>
    </ErrorBoundary>
  );
}

const container = document.getElementById("root");
const root = createRoot(container as HTMLElement);
root.render(<Main />);
