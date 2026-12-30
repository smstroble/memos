import { Code } from "@connectrpc/connect";
import { type QueryClient, useQueryClient } from "@tanstack/react-query";
import {
  createContext,
  type Dispatch,
  type ReactNode,
  type RefObject,
  type SetStateAction,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import {
  acknowledgeAccountSwitch,
  clearAccessToken,
  getAccessToken,
  getAccessTokenSubject,
  hasStoredToken,
  subscribeAccessTokenChange,
} from "@/auth-state";
import { authServiceClient, refreshAccessToken, userServiceClient } from "@/connect";
import { userKeys } from "@/hooks/useUserQueries";
import { getDevicePreferences, subscribeDevicePreferences } from "@/lib/device-preferences";
import { hasConnectCode } from "@/lib/error";
import { clearDrafts } from "@/lib/offline/drafts";
import { discardMutationOutboxForUser, setMutationOutboxUser } from "@/lib/offline/mutation-outbox";
import { discardOutboxForUser, loadOutbox, setOutboxUser } from "@/lib/offline/outbox";
import { releaseAllPendingFiles } from "@/lib/offline/pending-files";
import { isTransportFailure, withStartupTimeout } from "@/lib/offline/reachability";
import {
  clearReadingCopy,
  getStoredAccountOwner,
  loadSnapshot,
  saveSnapshot,
  setReadingCopyUser,
  updateSnapshotTags,
} from "@/lib/offline/reading-copy";
import { loadReplica } from "@/lib/offline/replica";
import { showErrorToast } from "@/lib/toast";
import type {
  User,
  UserSetting_EditorSetting,
  UserSetting_GeneralSetting,
  UserSetting_TagsSetting,
  UserSetting_WebhooksSetting,
} from "@/types/proto/api/user_service_pb";
import { translate } from "@/utils/i18n";

interface AuthState {
  currentUser: User | undefined;
  userGeneralSetting: UserSetting_GeneralSetting | undefined;
  userWebhooksSetting: UserSetting_WebhooksSetting | undefined;
  userTagsSetting: UserSetting_TagsSetting | undefined;
  /** Unset until the user first changes an editor preference. */
  userEditorSetting: UserSetting_EditorSetting | undefined;
  /** Authentication identity has settled, while user settings may still be loading. */
  isIdentityInitialized: boolean;
  /** User settings that affect memo presentation are safe to consume. */
  isUserSettingsInitialized: boolean;
  isInitialized: boolean;
  isLoading: boolean;
  /**
   * Startup got no answer from the server, so the identity is unknown: the session may be
   * perfectly good. Nothing is signed out and no token is cleared; initialize runs again
   * when the server answers.
   */
  isServerUnreachable: boolean;
  /**
   * The identity comes from the copy kept at the last successful start, because the server
   * did not answer. The app runs as that user; initialize runs again when the server
   * answers, and only then can the session turn out to have ended.
   */
  isFromSnapshot: boolean;
  /** True while background server revalidation is actively in flight for an initialized session. */
  isRevalidating: boolean;
}

/** What is kept of the account for a start with no server. Webhook settings stay out: they hold addresses and secrets. */
interface AccountSnapshot {
  currentUser: User;
  tokenSubject?: string;
  userGeneralSetting: UserSetting_GeneralSetting | undefined;
  userTagsSetting: UserSetting_TagsSetting | undefined;
  userEditorSetting: UserSetting_EditorSetting | undefined;
}

interface AuthContextValue extends AuthState {
  initialize: () => Promise<void>;
  logout: () => Promise<void>;
  refetchSettings: () => Promise<void>;
  saveTagSettings: (write: () => Promise<UserSetting_TagsSetting>) => Promise<boolean>;
  setCurrentUser: (user: User | undefined) => void;
  /** Applies an editor setting locally, ahead of or instead of a refetch. */
  setUserEditorSetting: (setting: UserSetting_EditorSetting | undefined) => void;
}

const AuthContext = createContext<AuthContextValue | null>(null);

/** Settled auth state for a request with no valid session (init finished, not loading). */
const UNAUTHENTICATED_STATE: AuthState = {
  currentUser: undefined,
  userGeneralSetting: undefined,
  userWebhooksSetting: undefined,
  userTagsSetting: undefined,
  userEditorSetting: undefined,
  isIdentityInitialized: true,
  isUserSettingsInitialized: true,
  isInitialized: true,
  isLoading: false,
  isServerUnreachable: false,
  isFromSnapshot: false,
  isRevalidating: false,
};

/**
 * The server could not say whether the session is good: it gave no answer, or it answered
 * with trouble of its own, such as a 500 or a rate limit. The session is kept and startup is
 * tried again. Any other error is treated as before, as the end of the session, so that an
 * error that will not go away cannot hold the user on a retry screen.
 */
const isServerTrouble = (error: unknown) =>
  isTransportFailure(error) ||
  hasConnectCode(error, Code.Internal, Code.Unknown, Code.Unavailable, Code.DeadlineExceeded, Code.ResourceExhausted, Code.Aborted);

/** Nothing is known yet: startup has not finished. */
const PENDING_STATE: AuthState = {
  currentUser: undefined,
  userGeneralSetting: undefined,
  userWebhooksSetting: undefined,
  userTagsSetting: undefined,
  userEditorSetting: undefined,
  isIdentityInitialized: false,
  isUserSettingsInitialized: false,
  isInitialized: false,
  isLoading: true,
  isServerUnreachable: false,
  isFromSnapshot: false,
  isRevalidating: false,
};

/** Startup stopped because the server did not answer. The identity stays unsettled. */
const UNREACHABLE_STATE: AuthState = { ...PENDING_STATE, isLoading: false, isServerUnreachable: true };

const CLEANUP_TIMEOUT_MS = 2_000;

async function fetchUserSettings(userName: string, signal?: AbortSignal) {
  const { userSettings: settings } = await userServiceClient.listUserSettings({ parent: userName }, signal ? { signal } : undefined);
  const generalSetting = settings.find((s) => s.value.case === "generalSetting");
  const webhooksSetting = settings.find((s) => s.value.case === "webhooksSetting");
  const tagsSetting = settings.find((s) => s.value.case === "tagsSetting");
  const editorSetting = settings.find((s) => s.value.case === "editorSetting");
  return {
    userGeneralSetting: generalSetting?.value.case === "generalSetting" ? generalSetting.value.value : undefined,
    userWebhooksSetting: webhooksSetting?.value.case === "webhooksSetting" ? webhooksSetting.value.value : undefined,
    userTagsSetting: tagsSetting?.value.case === "tagsSetting" ? tagsSetting.value.value : undefined,
    userEditorSetting: editorSetting?.value.case === "editorSetting" ? editorSetting.value.value : undefined,
  };
}

function snapshotMatchesToken(snapshot: { user: string; value: AccountSnapshot }): boolean {
  if (snapshot.user !== snapshot.value.currentUser.name) return false;
  const currentSubject = getAccessTokenSubject();
  return Boolean(currentSubject && snapshot.value.tokenSubject && snapshot.value.tokenSubject === currentSubject);
}

async function withCleanupTimeout(work: Promise<void>): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([
      work,
      new Promise<void>((resolve) => {
        timer = setTimeout(resolve, CLEANUP_TIMEOUT_MS);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

interface AuthRefs {
  generationRef: RefObject<number>;
  signingOutRef: RefObject<boolean>;
  initializingRef: RefObject<boolean>;
  accountRef: RefObject<AccountSnapshot | undefined>;
  activeUserRef: RefObject<string | undefined>;
}

type ResetLocalSessionFn = (options?: { clearToken?: boolean; clearStorage?: boolean; preserveActiveUser?: boolean }) => Promise<void>;

async function runAuthInitialize(params: {
  options?: { skipSnapshot?: boolean };
  refs: AuthRefs;
  queryClient: QueryClient;
  resetLocalSession: ResetLocalSessionFn;
  setState: Dispatch<SetStateAction<AuthState>>;
}): Promise<void> {
  const { options, refs, queryClient, resetLocalSession, setState } = params;
  if (refs.signingOutRef.current) return;
  const generation = ++refs.generationRef.current;
  refs.initializingRef.current = true;
  const superseded = () => generation !== refs.generationRef.current;
  const existingAccountUser = refs.accountRef.current?.currentUser.name;
  const mayHaveSession = Boolean(getAccessToken()) || hasStoredToken();

  let knownUser: string | undefined = existingAccountUser;
  const applyAccountSnapshot = (snapshot: { user: string; value: AccountSnapshot }, revalidating: boolean) => {
    knownUser = snapshot.user;
    refs.accountRef.current = snapshot.value;
    const { currentUser, tokenSubject: _subject, ...settings } = snapshot.value;
    refs.activeUserRef.current = currentUser.name;
    // Keep reading-copy writes disabled until getCurrentUser confirms this session's identity.
    setReadingCopyUser(currentUser.name, { readOnly: true });
    queryClient.setQueryData(userKeys.currentUser(), currentUser);
    queryClient.setQueryData(userKeys.detail(currentUser.name), currentUser);
    setState({
      currentUser,
      ...settings,
      userWebhooksSetting: undefined,
      isIdentityInitialized: true,
      isUserSettingsInitialized: true,
      isInitialized: true,
      isLoading: false,
      isServerUnreachable: false,
      isFromSnapshot: true,
      isRevalidating: revalidating,
    });
  };

  const clearSessionCaches = () => withCleanupTimeout(resetLocalSession({ clearToken: true, clearStorage: true }));

  const startWithoutServer = async (verified?: string) => {
    if (knownUser && (verified === undefined || knownUser === verified)) {
      setState((prev) => ({ ...prev, isRevalidating: false, isFromSnapshot: verified === undefined }));
      return;
    }
    const hasSessionToken = Boolean(getAccessToken()) || hasStoredToken();
    if ((options?.skipSnapshot || !hasSessionToken) && verified === undefined) {
      refs.accountRef.current = undefined;
      refs.activeUserRef.current = undefined;
      setState(UNREACHABLE_STATE);
      return;
    }
    const snapshot = await loadSnapshot<AccountSnapshot>("account");
    if (superseded()) return;
    if (!snapshot || !snapshotMatchesToken(snapshot) || (verified !== undefined && snapshot.user !== verified)) {
      refs.accountRef.current = undefined;
      refs.activeUserRef.current = undefined;
      setState(UNREACHABLE_STATE);
      return;
    }
    applyAccountSnapshot(snapshot, false);
  };

  try {
    // Local-first cold boot: hydrate immediately from the kept account snapshot when a
    // session token exists on this device, then revalidate against the server in the background.
    if (!options?.skipSnapshot && !existingAccountUser && mayHaveSession) {
      const snapshot = await loadSnapshot<AccountSnapshot>("account");
      if (superseded()) return;
      if (snapshot && snapshotMatchesToken(snapshot)) {
        applyAccountSnapshot(snapshot, true);
      }
    }

    if (knownUser) {
      setState((prev) => (prev.isRevalidating ? prev : { ...prev, isRevalidating: true }));
    } else {
      // `isServerUnreachable` is left as it is: while a retry runs, the retry screen stays up.
      setState((prev) => ({
        ...prev,
        isUserSettingsInitialized: false,
        isInitialized: false,
        isLoading: true,
        isRevalidating: false,
      }));
    }

    // Try to get or refresh the access token (handles PWA isolated storage with an HTTP-only refresh cookie).
    if (!getAccessToken()) {
      try {
        await withStartupTimeout((signal) => refreshAccessToken(signal));
      } catch (error) {
        if (isServerTrouble(error)) {
          await startWithoutServer();
          return;
        }
      }
      if (superseded()) return;
    }

    if (!getAccessToken()) {
      await clearSessionCaches();
      if (superseded()) return;
      setState(UNAUTHENTICATED_STATE);
      return;
    }

    let verified: string | undefined;
    try {
      const { user: currentUser } = await withStartupTimeout((signal) => authServiceClient.getCurrentUser({}, { signal }));
      if (superseded()) return;

      if (!currentUser || !getAccessToken()) {
        await clearSessionCaches();
        if (superseded()) return;
        setState(UNAUTHENTICATED_STATE);
        return;
      }

      verified = currentUser.name;
      refs.activeUserRef.current = currentUser.name;
      const storedOwner = !knownUser ? await getStoredAccountOwner() : undefined;
      if (superseded()) return;
      const priorSnapshotUser = knownUser ?? storedOwner;
      const switchedAccount = Boolean(priorSnapshotUser && priorSnapshotUser !== currentUser.name);
      if (switchedAccount) {
        await resetLocalSession({ clearStorage: true, preserveActiveUser: true });
        if (superseded()) return;
      }
      // Identity is server-verified: allow reading-copy view writes, outbox binding, and background sync.
      setReadingCopyUser(currentUser.name, { readOnly: false });
      setOutboxUser(currentUser.name);
      setMutationOutboxUser(currentUser.name);

      setState((prev) => ({
        ...prev,
        currentUser,
        isIdentityInitialized: true,
        isFromSnapshot: false,
        ...(switchedAccount
          ? {
              userGeneralSetting: undefined,
              userWebhooksSetting: undefined,
              userTagsSetting: undefined,
              userEditorSetting: undefined,
              isUserSettingsInitialized: false,
              isInitialized: false,
            }
          : {}),
      }));

      queryClient.setQueryData(userKeys.currentUser(), currentUser);
      queryClient.setQueryData(userKeys.detail(currentUser.name), currentUser);

      const settings = await withStartupTimeout((signal) => fetchUserSettings(currentUser.name, signal));
      if (superseded()) return;

      setState({
        currentUser,
        ...settings,
        isIdentityInitialized: true,
        isUserSettingsInitialized: true,
        isInitialized: true,
        isLoading: false,
        isServerUnreachable: false,
        isFromSnapshot: false,
        isRevalidating: false,
      });
      const snapshot: AccountSnapshot = {
        currentUser,
        tokenSubject: getAccessTokenSubject(),
        userGeneralSetting: settings.userGeneralSetting,
        userTagsSetting: settings.userTagsSetting,
        userEditorSetting: settings.userEditorSetting,
      };
      refs.accountRef.current = snapshot;
      void saveSnapshot("account", currentUser.name, snapshot);
    } catch (error) {
      if (superseded()) return;
      console.error("Failed to initialize auth:", error);
      if (isServerTrouble(error)) {
        await startWithoutServer(verified);
        return;
      }
      // Fail closed: whenever we drop the session token to enter UNAUTHENTICATED_STATE,
      // always purge any persisted reading copy so prior-account snapshots/caches cannot linger.
      await clearSessionCaches();
      if (superseded()) return;
      setState(UNAUTHENTICATED_STATE);
    }
  } finally {
    if (generation === refs.generationRef.current) {
      refs.initializingRef.current = false;
    }
  }
}

async function runAuthLogout(params: {
  refs: AuthRefs;
  resetLocalSession: ResetLocalSessionFn;
  setState: Dispatch<SetStateAction<AuthState>>;
}): Promise<void> {
  const { refs, resetLocalSession, setState } = params;
  const signingOutUser = refs.activeUserRef.current ?? refs.accountRef.current?.currentUser.name;
  refs.signingOutRef.current = true;
  refs.generationRef.current++;
  refs.initializingRef.current = false;
  refs.accountRef.current = undefined;
  refs.activeUserRef.current = undefined;
  try {
    await withStartupTimeout((signal) => authServiceClient.signOut({}, { signal }));
  } catch (error) {
    console.error("[AuthContext] Failed to sign out:", error);
  } finally {
    refs.generationRef.current++;
    refs.initializingRef.current = false;
    const clearReadingCopyPromise = resetLocalSession({ clearToken: true, clearStorage: true });
    setState(UNAUTHENTICATED_STATE);
    try {
      await Promise.allSettled([
        clearReadingCopyPromise,
        signingOutUser ? discardMutationOutboxForUser(signingOutUser) : undefined,
        signingOutUser ? loadOutbox().then(() => discardOutboxForUser(signingOutUser)) : undefined,
        signingOutUser ? clearDrafts(signingOutUser) : undefined,
      ]);
    } finally {
      refs.signingOutRef.current = false;
    }
  }
}

export function AuthProvider({ children }: { children: ReactNode }) {
  const queryClient = useQueryClient();
  const [state, setState] = useState<AuthState>(PENDING_STATE);
  const generationRef = useRef(0);
  const settingsRequest = useRef(0);
  const signingOutRef = useRef(false);
  const initializingRef = useRef(false);
  // Prevents AuthProvider's own clearAccessToken() call inside resetLocalSession()
  // from re-entering subscribeAccessTokenChange and self-superseding initialize().
  const suppressingTokenChangeRef = useRef(false);
  const accountRef = useRef<AccountSnapshot | undefined>(undefined);
  const activeUserRef = useRef<string | undefined>(undefined);

  useEffect(() => {
    let kept = getDevicePreferences().keepOnDevice;
    const stop = subscribeDevicePreferences(() => {
      const keep = getDevicePreferences().keepOnDevice;
      const account = accountRef.current;
      if (keep && !kept && account) void saveSnapshot("account", account.currentUser.name, account);
      kept = keep;
    });
    return () => {
      stop();
    };
  }, []);

  const resetLocalSession = useCallback(
    (options?: { clearToken?: boolean; clearStorage?: boolean; preserveActiveUser?: boolean }): Promise<void> => {
      accountRef.current = undefined;
      if (!options?.preserveActiveUser) {
        activeUserRef.current = undefined;
      }
      // Revoke active and delayed blob URLs immediately BEFORE unbinding outboxes so no
      // prior-user attachment URL lingers in browser memory.
      releaseAllPendingFiles(true);
      setReadingCopyUser(undefined);
      setOutboxUser(undefined);
      setMutationOutboxUser(undefined);
      queryClient.clear();
      if (options?.clearToken) {
        suppressingTokenChangeRef.current = true;
        clearAccessToken();
        suppressingTokenChangeRef.current = false;
      }
      void loadReplica(undefined);
      if (options?.clearStorage) {
        return clearReadingCopy().catch(() => undefined);
      }
      return Promise.resolve();
    },
    [queryClient],
  );

  const initialize = useCallback(
    (options?: { skipSnapshot?: boolean }) =>
      runAuthInitialize({
        options,
        refs: { generationRef, signingOutRef, initializingRef, accountRef, activeUserRef },
        queryClient,
        resetLocalSession,
        setState,
      }),
    [queryClient, resetLocalSession],
  );

  // Keep follower tabs synchronized when another tab signs out or switches accounts (or when
  // an imperative auth failure on a public route clears the revoked token in this tab).
  useEffect(() => {
    return subscribeAccessTokenChange((event) => {
      if (signingOutRef.current || suppressingTokenChangeRef.current) return;
      if (event.type === "clear") {
        if (!initializingRef.current && !activeUserRef.current && !accountRef.current) return;
        generationRef.current++;
        initializingRef.current = false;
        void resetLocalSession();
        setState(UNAUTHENTICATED_STATE);
        return;
      }
      // Clear only in-memory state in the follower tab so a late/throttled tab cannot race
      // with and wipe the newly signed-in account's persisted snapshots or replica;
      // initialize({ skipSnapshot: true }) verifies the new identity and clears stale disk
      // caches only if the on-disk owner still mismatches.
      const switchGen = ++generationRef.current;
      initializingRef.current = false;
      setState(PENDING_STATE);
      void resetLocalSession().then(() => {
        if (switchGen !== generationRef.current || signingOutRef.current) return;
        acknowledgeAccountSwitch();
        void initialize({ skipSnapshot: true });
      });
    });
  }, [initialize, resetLocalSession]);

  const logout = useCallback(
    () =>
      runAuthLogout({
        refs: { generationRef, signingOutRef, initializingRef, accountRef, activeUserRef },
        resetLocalSession,
        setState,
      }),
    [resetLocalSession],
  );

  const keepTags = useCallback(async (user: string, userTagsSetting: UserSetting_TagsSetting | undefined) => {
    const account = accountRef.current;
    if (account?.currentUser.name !== user) return;
    accountRef.current = { ...account, userTagsSetting };
    if (!(await updateSnapshotTags(user, userTagsSetting))) showErrorToast(translate("offline.not-available"));
  }, []);

  const refetchSettings = useCallback(async () => {
    const user = state.currentUser?.name;
    if (!user) return;
    const generation = generationRef.current;
    const request = ++settingsRequest.current;
    const account = accountRef.current;
    const settings = await fetchUserSettings(user);
    if (generation !== generationRef.current || request !== settingsRequest.current) return;
    // A tag save can finish while a theme or locale refresh is in flight. Keep both changes.
    const tagsChanged = account !== accountRef.current;
    setState((prev) =>
      prev.currentUser?.name === user
        ? { ...prev, ...settings, userTagsSetting: tagsChanged ? prev.userTagsSetting : settings.userTagsSetting }
        : prev,
    );
    if (!tagsChanged) await keepTags(user, settings.userTagsSetting);
  }, [keepTags, state.currentUser?.name]);

  const saveTagSettings = useCallback(
    async (write: () => Promise<UserSetting_TagsSetting>) => {
      const user = state.currentUser?.name;
      if (!user || signingOutRef.current || accountRef.current?.currentUser.name !== user) return false;
      const generation = generationRef.current;
      const userTagsSetting = await write();
      if (generation !== generationRef.current) return false;
      setState((prev) => (prev.currentUser?.name === user ? { ...prev, userTagsSetting } : prev));
      await keepTags(user, userTagsSetting);
      return true;
    },
    [keepTags, state.currentUser?.name],
  );

  // Sync the updated user to AuthContext and React Query cache after profile changes
  const setCurrentUser = useCallback(
    (user: User | undefined) => {
      const previousUser = queryClient.getQueryData<User>(userKeys.currentUser());
      activeUserRef.current = user?.name;
      setState((prev) => ({ ...prev, currentUser: user }));
      if (user) {
        queryClient.setQueryData(userKeys.currentUser(), user);
        queryClient.setQueryData(userKeys.detail(user.name), user);
      } else {
        queryClient.removeQueries({ queryKey: userKeys.currentUser(), exact: true });
        if (previousUser?.name) {
          queryClient.removeQueries({ queryKey: userKeys.detail(previousUser.name), exact: true });
        }
      }
    },
    [queryClient],
  );

  const setUserEditorSetting = useCallback((setting: UserSetting_EditorSetting | undefined) => {
    setState((prev) => ({ ...prev, userEditorSetting: setting }));
  }, []);

  // Memoize context value to prevent unnecessary re-renders of consumers
  const value = useMemo(
    () => ({
      ...state,
      initialize,
      logout,
      refetchSettings,
      saveTagSettings,
      setCurrentUser,
      setUserEditorSetting,
    }),
    [state, initialize, logout, refetchSettings, saveTagSettings, setCurrentUser, setUserEditorSetting],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth() {
  const context = useContext(AuthContext);
  if (!context) {
    throw new Error("useAuth must be used within AuthProvider");
  }
  return context;
}

// Convenience hook for just the current user
export function useCurrentUserFromAuth() {
  const { currentUser } = useAuth();
  return currentUser;
}
