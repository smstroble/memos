// Access token storage using localStorage for persistence across tabs and sessions.
// Tokens are cleared on logout or expiry.
let accessToken: string | null = null;
let tokenExpiresAt: Date | null = null;

const TOKEN_KEY = "memos_access_token";
const EXPIRES_KEY = "memos_token_expires_at";

// BroadcastChannel lets tabs share freshly-refreshed tokens so that only one
// tab needs to hit the refresh endpoint. When another tab successfully refreshes
// we adopt the new token immediately, avoiding a redundant (and potentially
// conflicting) refresh request of our own.
const TOKEN_CHANNEL_NAME = "memos_token_sync";

// Token refresh policy:
// - REQUEST_TOKEN_EXPIRY_BUFFER_MS: used for normal API requests.
// - FOCUS_TOKEN_EXPIRY_BUFFER_MS: used on tab visibility restore to refresh earlier.
export const REQUEST_TOKEN_EXPIRY_BUFFER_MS = 30 * 1000;
export const FOCUS_TOKEN_EXPIRY_BUFFER_MS = 2 * 60 * 1000;

type TokenBroadcastMessage = { type?: "set"; token: string; expiresAt: string; subject?: string } | { type: "clear"; token?: null };

export type AccessTokenChangeEvent = { type: "clear" } | { type: "switch" };

const tokenChangeListeners = new Set<(event: AccessTokenChangeEvent) => void>();

/** Subscribes to cross-tab sign-out (`clear`) and account-switch (`switch`) token events. */
export function subscribeAccessTokenChange(listener: (event: AccessTokenChangeEvent) => void): () => void {
  tokenChangeListeners.add(listener);
  return () => {
    tokenChangeListeners.delete(listener);
  };
}

function notifyAccessTokenChange(event: AccessTokenChangeEvent) {
  for (const listener of tokenChangeListeners) listener(event);
}

function decodeTokenSubject(token: string | null | undefined): string | undefined {
  if (!token) return undefined;
  const parts = token.split(".");
  if (parts.length !== 3) return undefined;
  try {
    const base64 = parts[1].replace(/-/g, "+").replace(/_/g, "/");
    const padded = base64.padEnd(base64.length + ((4 - (base64.length % 4)) % 4), "=");
    const payload = JSON.parse(atob(padded)) as { sub?: unknown };
    return typeof payload?.sub === "string" && payload.sub.length > 0 ? payload.sub : undefined;
  } catch {
    return undefined;
  }
}

function readStoredTokenSubject(): string | undefined {
  try {
    return decodeTokenSubject(localStorage.getItem(TOKEN_KEY));
  } catch {
    return undefined;
  }
}

let lastKnownSubject: string | undefined = readStoredTokenSubject();
let lastHandledToken: string | null = null;
// Monotonic counter incremented on every clear/switch so in-flight RPCs abort cleanly
// rather than sending Account A's request under Account B's token.
let authEpoch = 0;
// Set true on cross-tab account switch until AuthContext acknowledges teardown, preventing
// unmounting Account A components from adopting Account B's localStorage token.
let pendingAccountSwitch = false;

export const getAuthEpoch = (): number => authEpoch;
export const isPendingAccountSwitch = (): boolean => pendingAccountSwitch;

/** Called by AuthContext when starting re-initialization after a cross-tab account switch. */
export const acknowledgeAccountSwitch = (): void => {
  pendingAccountSwitch = false;
  lastKnownSubject = readStoredTokenSubject();
};

function handleExternalTokenSet(token: string, expiresAtStr: string | null, announcedSubject?: string) {
  if (token === lastHandledToken) return;
  const incomingSubject = announcedSubject ?? decodeTokenSubject(token);
  const currentSubject = lastKnownSubject ?? decodeTokenSubject(accessToken);

  // If this tab belonged to a different user (or was signed out while another tab
  // signed in with a JWT), do not silently swap the token beneath stale React/offline state:
  // drop any in-memory token, pin the switch gate until AuthContext resets, and notify listeners.
  if (incomingSubject && (!currentSubject || currentSubject !== incomingSubject)) {
    lastHandledToken = token;
    accessToken = null;
    tokenExpiresAt = null;
    pendingAccountSwitch = true;
    authEpoch++;
    notifyAccessTokenChange({ type: "switch" });
    return;
  }

  // Same account refreshed in another tab (including cold boot while the stored token was
  // expired) or opaque non-JWT token in tests: adopt silently.
  if (incomingSubject) {
    lastKnownSubject = incomingSubject;
  }
  if (expiresAtStr) {
    lastHandledToken = token;
    accessToken = token;
    tokenExpiresAt = new Date(expiresAtStr);
  }
}

function handleExternalTokenClear() {
  const hadToken = accessToken !== null || lastKnownSubject !== undefined;
  accessToken = null;
  tokenExpiresAt = null;
  lastKnownSubject = undefined;
  lastHandledToken = null;
  pendingAccountSwitch = false;
  authEpoch++;
  if (hadToken || tokenChangeListeners.size > 0) {
    notifyAccessTokenChange({ type: "clear" });
  }
}

let tokenChannel: BroadcastChannel | null = null;

function getTokenChannel(): BroadcastChannel | null {
  if (tokenChannel) return tokenChannel;
  try {
    tokenChannel = new BroadcastChannel(TOKEN_CHANNEL_NAME);
    tokenChannel.onmessage = (event: MessageEvent<TokenBroadcastMessage>) => {
      const data = event.data;
      if (!data || typeof data !== "object") return;
      if (data.type === "clear" || !data.token) {
        handleExternalTokenClear();
        return;
      }
      if (data.expiresAt) {
        handleExternalTokenSet(data.token, data.expiresAt, data.subject);
      }
    };
  } catch {
    // BroadcastChannel not available (e.g. some privacy modes)
    tokenChannel = null;
  }
  return tokenChannel;
}

// Initialize cross-tab listeners at module load so sign-outs, account switches, and
// token refreshes are observed before any auth check runs in this tab.
getTokenChannel();
if (typeof window !== "undefined") {
  window.addEventListener("storage", (event: StorageEvent) => {
    if (event.key === null) {
      handleExternalTokenClear();
      return;
    }
    if (event.key !== TOKEN_KEY) return;
    if (!event.newValue) {
      handleExternalTokenClear();
      return;
    }
    let expiresAt: string | null = null;
    try {
      expiresAt = localStorage.getItem(EXPIRES_KEY);
    } catch {
      // Ignore storage read errors.
    }
    handleExternalTokenSet(event.newValue, expiresAt);
  });
}

export const getAccessToken = (): string | null => {
  if (pendingAccountSwitch) return null;
  if (!accessToken) {
    try {
      const storedToken = localStorage.getItem(TOKEN_KEY);
      const storedExpires = localStorage.getItem(EXPIRES_KEY);

      if (storedToken && storedExpires) {
        const storedSubject = decodeTokenSubject(storedToken);
        if (lastKnownSubject && storedSubject && storedSubject !== lastKnownSubject) {
          handleExternalTokenSet(storedToken, storedExpires, storedSubject);
          return null;
        }
        if (storedSubject && !lastKnownSubject) {
          lastKnownSubject = storedSubject;
        }
        const expiresAt = new Date(storedExpires);
        if (expiresAt > new Date()) {
          accessToken = storedToken;
          tokenExpiresAt = expiresAt;
        }
        // Do NOT remove expired tokens here. getRequestToken() in connect.ts calls
        // hasStoredToken() to decide whether to attempt a refresh — if we eagerly delete
        // the expired token, it returns null immediately, skipping the refresh and sending
        // the request without credentials.
        // clearAccessToken() handles proper cleanup after a confirmed auth failure or logout.
      }
    } catch (e) {
      // localStorage might not be available (e.g., in some privacy modes)
      console.warn("Failed to access localStorage:", e);
    }
  }
  return accessToken;
};

/** Side-effect-free read of the current tab's active JWT subject. */
export const getAccessTokenSubject = (): string | undefined => {
  if (pendingAccountSwitch) return lastKnownSubject;
  if (accessToken) return decodeTokenSubject(accessToken);
  const storedSubject = readStoredTokenSubject();
  if (lastKnownSubject && storedSubject && storedSubject !== lastKnownSubject) {
    return lastKnownSubject;
  }
  return storedSubject ?? lastKnownSubject;
};

export const setAccessToken = (token: string | null, expiresAt?: Date): void => {
  const previousSubject = lastKnownSubject ?? decodeTokenSubject(accessToken) ?? readStoredTokenSubject();
  const incomingSubject = decodeTokenSubject(token);
  accessToken = token;
  tokenExpiresAt = expiresAt || null;
  pendingAccountSwitch = false;

  if (token && expiresAt) {
    lastHandledToken = token;
    if (incomingSubject) lastKnownSubject = incomingSubject;
    try {
      // Write EXPIRES_KEY before TOKEN_KEY so sibling tabs reacting to the TOKEN_KEY
      // storage event immediately read the matching expiry when BroadcastChannel is unavailable.
      localStorage.setItem(EXPIRES_KEY, expiresAt.toISOString());
      localStorage.setItem(TOKEN_KEY, token);
    } catch (e) {
      // localStorage might not be available (e.g., in some privacy modes)
      console.warn("Failed to write to localStorage:", e);
    }
    // Broadcast to other tabs so same-account tabs adopt the refresh and
    // different-account tabs reset and re-initialize.
    const msg: TokenBroadcastMessage = {
      type: "set",
      token,
      expiresAt: expiresAt.toISOString(),
      subject: incomingSubject,
    };
    getTokenChannel()?.postMessage(msg);
    if (previousSubject && incomingSubject && previousSubject !== incomingSubject) {
      authEpoch++;
      notifyAccessTokenChange({ type: "switch" });
    }
  } else {
    lastKnownSubject = undefined;
    lastHandledToken = null;
    authEpoch++;
    try {
      localStorage.removeItem(TOKEN_KEY);
      localStorage.removeItem(EXPIRES_KEY);
    } catch (e) {
      console.warn("Failed to write to localStorage:", e);
    }
    getTokenChannel()?.postMessage({ type: "clear" } satisfies TokenBroadcastMessage);
    notifyAccessTokenChange({ type: "clear" });
  }
};

export const isTokenExpired = (bufferMs: number = REQUEST_TOKEN_EXPIRY_BUFFER_MS): boolean => {
  if (!tokenExpiresAt) return true;
  // Consider expired with a safety buffer before actual expiry.
  return new Date() >= new Date(tokenExpiresAt.getTime() - bufferMs);
};

// Returns true if a token exists in localStorage, even if it is expired.
// Used to decide whether to attempt GetCurrentUser on app init — if no token
// was ever stored, the user is definitively not logged in and there is nothing
// to refresh, so we can skip the network round-trip entirely.
export const hasStoredToken = (): boolean => {
  if (pendingAccountSwitch) return false;
  if (accessToken) return true;
  try {
    return !!localStorage.getItem(TOKEN_KEY);
  } catch {
    return false;
  }
};

export const clearAccessToken = (): void => {
  let hadStoredToken = false;
  try {
    hadStoredToken = localStorage.getItem(TOKEN_KEY) !== null;
  } catch {
    // Ignore storage read errors.
  }
  const hadToken = accessToken !== null || lastKnownSubject !== undefined || hadStoredToken;
  accessToken = null;
  tokenExpiresAt = null;
  lastKnownSubject = undefined;
  lastHandledToken = null;
  pendingAccountSwitch = false;
  if (hadToken) {
    authEpoch++;
  }

  try {
    localStorage.removeItem(TOKEN_KEY);
    localStorage.removeItem(EXPIRES_KEY);
    if (hadToken) {
      getTokenChannel()?.postMessage({ type: "clear" } satisfies TokenBroadcastMessage);
    }
  } catch (e) {
    console.warn("Failed to clear localStorage:", e);
  }
  if (hadToken) {
    notifyAccessTokenChange({ type: "clear" });
  }
};
