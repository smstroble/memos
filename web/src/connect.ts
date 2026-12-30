import { timestampDate } from "@bufbuild/protobuf/wkt";
import { Code, ConnectError, createClient, type Interceptor } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-web";
import {
  getAccessToken,
  getAccessTokenSubject,
  getAuthEpoch,
  hasStoredToken,
  isPendingAccountSwitch,
  isTokenExpired,
  REQUEST_TOKEN_EXPIRY_BUFFER_MS,
  setAccessToken,
} from "./auth-state";
import { reachabilityFetch, withTransportTimeout } from "./lib/offline/reachability";
import { AIService } from "./types/proto/api/ai_service_pb";
import { AttachmentService } from "./types/proto/api/attachment_service_pb";
import { AuthService } from "./types/proto/api/auth_service_pb";
import { IdentityProviderService } from "./types/proto/api/idp_service_pb";
import { InstanceService } from "./types/proto/api/instance_service_pb";
import { MemoService } from "./types/proto/api/memo_service_pb";
import { SpaceService } from "./types/proto/api/space_service_pb";
import { UserService } from "./types/proto/api/user_service_pb";
import { redirectOnAuthFailure } from "./utils/auth-redirect";

interface RequestWithHeader {
  header: Headers;
}

// ============================================================================
// Constants
// ============================================================================

const RETRY_HEADER = "X-Retry";
const RETRY_HEADER_VALUE = "true";

// ============================================================================
// Token Refresh State Management
// ============================================================================

const createTokenRefreshManager = () => {
  let isRefreshing = false;
  let refreshPromise: Promise<void> | null = null;

  return {
    async refresh(refreshFn: () => Promise<void>): Promise<void> {
      if (isRefreshing && refreshPromise) {
        return refreshPromise;
      }

      isRefreshing = true;
      refreshPromise = refreshFn().finally(() => {
        isRefreshing = false;
        refreshPromise = null;
      });

      return refreshPromise;
    },
  };
};

const tokenRefreshManager = createTokenRefreshManager();

// ============================================================================
// Token Refresh
// ============================================================================

// Every API call reports whether the server answered, which is how the app knows it is offline.
const fetchWithCredentials: typeof globalThis.fetch = (input, init) => {
  return reachabilityFetch(input, {
    ...init,
    credentials: "include",
  });
};

// Separate transport without auth interceptor to prevent recursion
const refreshTransport = createConnectTransport({
  baseUrl: window.location.origin,
  useBinaryFormat: true,
  fetch: fetchWithCredentials,
  interceptors: [],
});

const refreshAuthClient = createClient(AuthService, refreshTransport);

const REFRESH_TIMEOUT_MS = 10_000;

async function doRefreshAccessToken(): Promise<void> {
  const response = await withTransportTimeout(
    (signal) => refreshAuthClient.refreshToken({}, { signal }),
    REFRESH_TIMEOUT_MS,
    "Token refresh timed out",
  );

  if (!response.accessToken) {
    throw new ConnectError("Refresh token response missing access token", Code.Internal);
  }

  const expiresAt = response.accessTokenExpireTime ? timestampDate(response.accessTokenExpireTime) : undefined;
  setAccessToken(response.accessToken, expiresAt);
}

// All callers go through the manager to deduplicate concurrent refresh requests.
// This prevents race conditions between useTokenRefreshOnFocus (proactive refresh
// on tab focus) and the auth interceptor (reactive refresh on 401), which could
// otherwise send duplicate requests that conflict with server-side token rotation.
export async function refreshAccessToken(signal?: AbortSignal): Promise<void> {
  const shared = tokenRefreshManager.refresh(doRefreshAccessToken);
  if (!signal) {
    return shared;
  }
  if (signal.aborted) {
    throw signal.reason ?? new DOMException("The operation was aborted.", "AbortError");
  }
  let onAbort: (() => void) | undefined;
  const aborted = new Promise<never>((_, reject) => {
    onAbort = () => reject(signal.reason ?? new DOMException("The operation was aborted.", "AbortError"));
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    return await Promise.race([shared, aborted]);
  } finally {
    if (onAbort) signal.removeEventListener("abort", onAbort);
  }
}

// ============================================================================
// Authentication Interceptor Helpers
// ============================================================================

function setAuthorizationHeader(req: RequestWithHeader, token: string | null) {
  if (!token) return;
  req.header.set("Authorization", `Bearer ${token}`);
}

function shouldHandleUnauthenticatedRetry(error: unknown, isRetryAttempt: boolean): boolean {
  if (!(error instanceof ConnectError)) {
    return false;
  }
  if (error.code !== Code.Unauthenticated) {
    return false;
  }
  if (isRetryAttempt) {
    return false;
  }
  return true;
}

async function refreshAndGetAccessToken(): Promise<string> {
  await refreshAccessToken();
  const token = getAccessToken();
  if (!token) {
    throw new ConnectError("Token refresh succeeded but no token available", Code.Internal);
  }
  return token;
}

async function refreshAndGetAccessTokenForSubject(expectedSubject: string | undefined): Promise<string> {
  const token = await refreshAndGetAccessToken();
  const nextSubject = getAccessTokenSubject();
  // Never replay an in-flight RPC initiated by Account A using a refreshed token for Account B
  // (e.g. if another tab signed in as Account B and replaced the shared HttpOnly refresh cookie).
  if (expectedSubject && nextSubject && nextSubject !== expectedSubject) {
    throw new ConnectError("Account changed during token refresh", Code.Aborted);
  }
  return token;
}

export async function getRequestToken(): Promise<string | null> {
  let token = getAccessToken();
  const expectedSubject = getAccessTokenSubject();
  if (!token) {
    if (!hasStoredToken()) return null;
    try {
      token = await refreshAndGetAccessTokenForSubject(expectedSubject);
    } catch (error) {
      if (error instanceof ConnectError && error.code === Code.Unauthenticated) {
        redirectOnAuthFailure();
        return null;
      }
      // Do not silently downgrade an authenticated session to anonymous on transient
      // refresh failures (timeout, 5xx, 429) or account switches: anonymous GetMemo/ListMemos
      // would return NotFound or guest-only data and evict the user's private memos.
      throw error;
    }
    return token;
  }

  // Preflight refresh: avoid sending requests with expired access tokens.
  // This is especially important for public endpoints (e.g. ListMemos), where
  // an expired token could otherwise be treated as anonymous and return
  // guest-scoped data before the reactive 401 refresh path runs.
  if (isTokenExpired(REQUEST_TOKEN_EXPIRY_BUFFER_MS)) {
    try {
      token = await refreshAndGetAccessTokenForSubject(expectedSubject);
    } catch (error) {
      if (error instanceof ConnectError && error.code === Code.Unauthenticated) {
        redirectOnAuthFailure();
        return null;
      }
      if (error instanceof ConnectError && error.code === Code.Aborted) {
        throw error;
      }
      // Keep existing reactive 401 flow as fallback for non-refusal errors.
      // Protected methods still trigger refresh/redirect in the catch block below.
    }
  }

  return token;
}

// ============================================================================
// Authentication Interceptor
// ============================================================================

const AUTH_BOOTSTRAP_METHODS = new Set([
  `${AuthService.typeName}/signIn`,
  `${AuthService.typeName}/signOut`,
  `${AuthService.typeName}/refreshToken`,
  `${IdentityProviderService.typeName}/listIdentityProviders`,
]);

const authInterceptor: Interceptor = (next) => async (req) => {
  const isRetryAttempt = req.header.get(RETRY_HEADER) === RETRY_HEADER_VALUE;
  const isAuthBootstrap = AUTH_BOOTSTRAP_METHODS.has(`${req.service.typeName}/${req.method.name}`);
  if (!isAuthBootstrap && isPendingAccountSwitch()) {
    throw new ConnectError("Account changed", Code.Aborted);
  }
  const startEpoch = getAuthEpoch();
  const expectedSubject = isAuthBootstrap ? undefined : getAccessTokenSubject();
  const token = isAuthBootstrap ? getAccessToken() : await getRequestToken();
  if (!isAuthBootstrap) {
    if (isPendingAccountSwitch() || getAuthEpoch() !== startEpoch) {
      throw new ConnectError("Account changed", Code.Aborted);
    }
    const currentSubject = getAccessTokenSubject();
    if (expectedSubject && currentSubject && currentSubject !== expectedSubject) {
      throw new ConnectError("Account changed", Code.Aborted);
    }
  }
  setAuthorizationHeader(req, token);

  try {
    const response = await next(req);
    if (!isAuthBootstrap && (isPendingAccountSwitch() || getAuthEpoch() !== startEpoch)) {
      throw new ConnectError("Account changed", Code.Aborted);
    }
    return response;
  } catch (error) {
    if (!shouldHandleUnauthenticatedRetry(error, isRetryAttempt)) {
      throw error;
    }

    try {
      const newToken = await refreshAndGetAccessTokenForSubject(expectedSubject);
      if (isPendingAccountSwitch() || getAuthEpoch() !== startEpoch) {
        throw new ConnectError("Account changed", Code.Aborted);
      }
      setAuthorizationHeader(req, newToken);
      req.header.set(RETRY_HEADER, RETRY_HEADER_VALUE);
      const response = await next(req);
      if (!isAuthBootstrap && (isPendingAccountSwitch() || getAuthEpoch() !== startEpoch)) {
        throw new ConnectError("Account changed", Code.Aborted);
      }
      return response;
    } catch (refreshError) {
      // Only a refusal ends the session: the refresh, or the request repeated with the new
      // token, was answered Unauthenticated. No answer, a server error, an account switch, or
      // any other error of the repeated request does not call redirectOnAuthFailure().
      if (refreshError instanceof ConnectError && refreshError.code === Code.Unauthenticated) redirectOnAuthFailure();
      throw refreshError;
    }
  }
};

// ============================================================================
// Transport & Service Clients
// ============================================================================

const transport = createConnectTransport({
  baseUrl: window.location.origin,
  useBinaryFormat: true,
  fetch: fetchWithCredentials,
  interceptors: [authInterceptor],
});

// Core service clients
export const instanceServiceClient = createClient(InstanceService, transport);
export const authServiceClient = createClient(AuthService, transport);
export const userServiceClient = createClient(UserService, transport);

// Content service clients
export const memoServiceClient = createClient(MemoService, transport);
export const attachmentServiceClient = createClient(AttachmentService, transport);
export const aiServiceClient = createClient(AIService, transport);
export const spaceServiceClient = createClient(SpaceService, transport);

// Configuration service clients
export const identityProviderServiceClient = createClient(IdentityProviderService, transport);
