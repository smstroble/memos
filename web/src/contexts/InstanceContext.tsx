import { create } from "@bufbuild/protobuf";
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
import { getAccessToken, getAccessTokenSubject, hasStoredToken, subscribeAccessTokenChange } from "@/auth-state";
import { instanceServiceClient } from "@/connect";
import { useAccessSetting, useUpdateInstanceSetting } from "@/hooks/useInstanceQueries";
import { getDevicePreferences, subscribeDevicePreferences } from "@/lib/device-preferences";
import { isTransportFailure, withStartupTimeout } from "@/lib/offline/reachability";
import {
  type InstanceSnapshot,
  loadSnapshot,
  saveSnapshot,
  stripCallerScopedProfile,
  subscribeReadingCopyCleared,
} from "@/lib/offline/reading-copy";
import {
  InstanceProfile,
  InstanceProfile_AIFeaturesSchema,
  InstanceProfileSchema,
  InstanceSetting,
  InstanceSetting_AccessSetting,
  InstanceSetting_AccessSettingSchema,
  InstanceSetting_AISetting,
  InstanceSetting_AISettingSchema,
  InstanceSetting_GeneralSetting,
  InstanceSetting_GeneralSettingSchema,
  InstanceSetting_Key,
  InstanceSetting_NotificationSetting,
  InstanceSetting_NotificationSettingSchema,
  InstanceSetting_StorageSetting,
  InstanceSetting_StorageSettingSchema,
} from "@/types/proto/api/instance_service_pb";
import { setManagedAttachmentInstanceUrl } from "@/utils/managed-attachment";

const instanceSettingNamePrefix = "instance/settings/";

const buildInstanceSettingName = (key: InstanceSetting_Key): string => {
  const keyName = InstanceSetting_Key[key];
  return `${instanceSettingNamePrefix}${keyName}`;
};

const GENERAL_SETTING_NAME = buildInstanceSettingName(InstanceSetting_Key.GENERAL);

function mergeInstanceSettings(existing: InstanceSetting[], incoming: InstanceSetting[]): InstanceSetting[] {
  if (existing.length === 0) return incoming;
  const byName = new Map(existing.map((s) => [s.name, s]));
  for (const setting of incoming) byName.set(setting.name, setting);
  return Array.from(byName.values());
}

function resolveSnapshotProfile(snapshot: InstanceSnapshot, mayHaveSession: boolean): InstanceProfile {
  const currentSubject = getAccessTokenSubject();
  const ownerMatches = Boolean(mayHaveSession && currentSubject && snapshot.tokenSubject && snapshot.tokenSubject === currentSubject);
  return ownerMatches ? snapshot.profile : stripCallerScopedProfile(snapshot.profile);
}

async function runFetchInstanceSettings(
  names: string[],
  generation: number,
  fetchedSettingsRef: RefObject<Set<string>>,
  settingsGenerationRef: RefObject<number>,
  generalSettingRef: RefObject<InstanceSetting | undefined>,
  setState: Dispatch<SetStateAction<InstanceState>>,
): Promise<void> {
  try {
    const response = await instanceServiceClient.batchGetInstanceSettings({ names });
    if (generation !== settingsGenerationRef.current) {
      return;
    }
    const general = response.instanceSettings.find((setting) => setting.name === GENERAL_SETTING_NAME);
    if (general) generalSettingRef.current = general;
    const fetchedNames = new Set(response.instanceSettings.map((setting) => setting.name));
    setState((prev) => ({
      ...prev,
      settings: [...prev.settings.filter((setting) => !fetchedNames.has(setting.name)), ...response.instanceSettings],
    }));
  } catch (error) {
    if (generation === settingsGenerationRef.current) {
      for (const name of names) {
        fetchedSettingsRef.current.delete(name);
      }
    }
    throw error;
  }
}

interface InstanceState {
  profile: InstanceProfile;
  settings: InstanceSetting[];
  /** Instance profile has settled, while non-routing settings may still be loading. */
  isProfileInitialized: boolean;
  isInitialized: boolean;
  isLoading: boolean;
  // True only when the profile was successfully fetched from the server.
  // Remains false if initialization failed, so consumers can distinguish
  // "no admin exists" from "failed to load profile".
  profileLoaded: boolean;
}

interface InstanceContextValue extends InstanceState {
  accessSetting: InstanceSetting_AccessSetting;
  generalSetting: InstanceSetting_GeneralSetting;
  storageSetting: InstanceSetting_StorageSetting;
  notificationSetting: InstanceSetting_NotificationSetting;
  aiSetting: InstanceSetting_AISetting;
  initialize: () => Promise<void>;
  /** Loads the profile again, for a caller whose identity changed. */
  refreshProfile: () => Promise<void>;
  /** Re-persists the cached instance snapshot once a verified user is attached. */
  persistSnapshot: () => void;
  fetchSetting: (key: InstanceSetting_Key) => Promise<void>;
  fetchSettings: (keys: InstanceSetting_Key[]) => Promise<void>;
  updateSetting: (setting: InstanceSetting) => Promise<void>;
}

const InstanceContext = createContext<InstanceContextValue | null>(null);

export function InstanceProvider({ children }: { children: ReactNode }) {
  const [state, setState] = useState<InstanceState>({
    profile: create(InstanceProfileSchema, {}),
    settings: [],
    isProfileInitialized: false,
    isInitialized: false,
    isLoading: true,
    profileLoaded: false,
  });

  const fetchedSettingsRef = useRef<Set<string>>(new Set());
  // Incremented whenever the access token changes or clears so in-flight admin/settings
  // fetches from a prior account cannot commit into the next session's state.
  const settingsGenerationRef = useRef(0);
  // Tracks the latest public GENERAL setting so refreshProfile() can rebuild and persist
  // the instance snapshot after sign-out or an account switch without a full page reload.
  const generalSettingRef = useRef<InstanceSetting | undefined>(undefined);
  // The instance as the server last gave it, for the reading copy. Turning "Offline reading"
  // on in the middle of a session keeps it from that moment, not from the next start.
  const instanceRef = useRef<InstanceSnapshot | undefined>(undefined);
  const profileGenerationRef = useRef(0);
  const profileInFlightRef = useRef(false);

  const clearCallerScopedState = useCallback(() => {
    for (const name of [...fetchedSettingsRef.current]) {
      if (name !== GENERAL_SETTING_NAME) fetchedSettingsRef.current.delete(name);
    }
    setState((prev) => ({
      ...prev,
      profile: stripCallerScopedProfile(prev.profile),
      settings: prev.settings.filter((s) => s.name === GENERAL_SETTING_NAME),
    }));
  }, []);

  // The profile differs by caller: the admin and the AI features are only sent to a signed-in
  // user, so it is loaded again when the identity changes.
  const loadProfile = useCallback(() => {
    const generation = ++profileGenerationRef.current;
    const requestSubject = getAccessTokenSubject();
    profileInFlightRef.current = true;
    return withStartupTimeout((signal) => instanceServiceClient.getInstanceProfile({}, { signal }))
      .then((profile) => {
        if (generation !== profileGenerationRef.current) return undefined;
        profileInFlightRef.current = false;
        const currentSubject = getAccessTokenSubject();
        const safeProfile = requestSubject === currentSubject ? profile : stripCallerScopedProfile(profile);
        // Managed attachment URLs are resolved against the instance URL, and the
        // parser runs outside React (card layout estimation), so it reads the
        // value from module scope rather than from this context.
        setManagedAttachmentInstanceUrl(safeProfile.instanceUrl);
        if (generalSettingRef.current && requestSubject === currentSubject) {
          const snapshot: InstanceSnapshot = {
            profile: safeProfile,
            settings: [generalSettingRef.current],
            tokenSubject: currentSubject,
          };
          instanceRef.current = snapshot;
          void saveSnapshot("instance", "", snapshot);
        }
        setState((prev) => ({
          ...prev,
          profile: safeProfile,
          isProfileInitialized: true,
          profileLoaded: true,
        }));
        return safeProfile;
      })
      .catch(async (error) => {
        if (generation !== profileGenerationRef.current) return undefined;
        profileInFlightRef.current = false;
        console.error("Failed to initialize instance profile:", error);
        // With no answer from the server, use what was kept at the last start. Strip
        // signed-in-only fields unless the active session subject matches the snapshot owner.
        const snapshot = isTransportFailure(error) ? await loadSnapshot<InstanceSnapshot>("instance") : undefined;
        if (generation !== profileGenerationRef.current) return undefined;
        if (snapshot) {
          const mayHaveSession = Boolean(getAccessToken()) || hasStoredToken();
          const profile = resolveSnapshotProfile(snapshot.value, mayHaveSession);
          setManagedAttachmentInstanceUrl(profile.instanceUrl);
          setState((prev) => ({
            ...prev,
            profile,
            settings: prev.settings.length > 0 ? prev.settings : snapshot.value.settings,
            isProfileInitialized: true,
            profileLoaded: true,
          }));
          return undefined;
        }
        setState((prev) => ({ ...prev, isProfileInitialized: true }));
        return undefined;
      });
  }, []);

  useEffect(() => {
    let kept = getDevicePreferences().keepOnDevice;
    const stopPrefs = subscribeDevicePreferences(() => {
      const keep = getDevicePreferences().keepOnDevice;
      if (keep && !kept) {
        const current = instanceRef.current;
        const currentSubject = getAccessTokenSubject();
        if (current && (!current.tokenSubject || !currentSubject || current.tokenSubject === currentSubject)) {
          void saveSnapshot("instance", "", current);
        } else {
          void loadProfile();
        }
      }
      kept = keep;
    });
    const stopCleared = subscribeReadingCopyCleared(() => {
      const previousSubject = instanceRef.current?.tokenSubject;
      const currentSubject = getAccessTokenSubject();
      instanceRef.current = undefined;
      // Same-user keepOnDevice toggles keep live React state intact; clears caused by
      // sign-out or an account switch immediately strip caller-scoped profile data.
      if (!currentSubject || (previousSubject && previousSubject !== currentSubject)) {
        clearCallerScopedState();
      }
    });
    const stopTokenChange = subscribeAccessTokenChange(() => {
      settingsGenerationRef.current++;
      const hadProfileInFlight = profileInFlightRef.current;
      profileGenerationRef.current++;
      profileInFlightRef.current = false;
      instanceRef.current = undefined;
      clearCallerScopedState();
      if (hadProfileInFlight) {
        void loadProfile();
      }
    });
    return () => {
      stopPrefs();
      stopCleared();
      stopTokenChange();
    };
  }, [clearCallerScopedState, loadProfile]);
  const { data: queriedAccessSetting } = useAccessSetting();
  const { mutateAsync: updateAccessSetting } = useUpdateInstanceSetting();

  // Memoize derived settings to prevent unnecessary recalculations
  const accessSetting = useMemo((): InstanceSetting_AccessSetting => {
    if (queriedAccessSetting) {
      return queriedAccessSetting;
    }
    return create(InstanceSetting_AccessSettingSchema, { accessMode: state.profile.accessMode });
  }, [queriedAccessSetting, state.profile.accessMode]);

  const generalSetting = useMemo((): InstanceSetting_GeneralSetting => {
    const setting = state.settings.find((s) => s.name === GENERAL_SETTING_NAME);
    if (setting?.value.case === "generalSetting") {
      return setting.value.value;
    }
    return create(InstanceSetting_GeneralSettingSchema, {});
  }, [state.settings]);

  const storageSetting = useMemo((): InstanceSetting_StorageSetting => {
    const setting = state.settings.find((s) => s.name === `${instanceSettingNamePrefix}STORAGE`);
    if (setting?.value.case === "storageSetting") {
      return setting.value.value;
    }
    return create(InstanceSetting_StorageSettingSchema, {});
  }, [state.settings]);

  const notificationSetting = useMemo((): InstanceSetting_NotificationSetting => {
    const setting = state.settings.find((s) => s.name === `${instanceSettingNamePrefix}NOTIFICATION`);
    if (setting?.value.case === "notificationSetting") {
      return setting.value.value;
    }
    return create(InstanceSetting_NotificationSettingSchema, {});
  }, [state.settings]);

  const aiSetting = useMemo((): InstanceSetting_AISetting => {
    const setting = state.settings.find((s) => s.name === `${instanceSettingNamePrefix}AI`);
    if (setting?.value.case === "aiSetting") {
      return setting.value.value;
    }
    return create(InstanceSetting_AISettingSchema, {});
  }, [state.settings]);

  const refreshProfile = useCallback(async () => {
    await loadProfile();
  }, [loadProfile]);

  const persistSnapshot = useCallback(() => {
    const current = instanceRef.current;
    if (!current) return;
    const currentSubject = getAccessTokenSubject();
    if (current.tokenSubject && currentSubject && current.tokenSubject !== currentSubject) return;
    void saveSnapshot("instance", "", current);
  }, []);

  const initialize = useCallback(async () => {
    // Local-first cold boot: hydrate instance profile and general settings immediately from
    // the kept snapshot when a session token is present, stripping caller-scoped fields
    // unless the active token subject matches the snapshot owner.
    let hydratedFromSnapshot = false;
    const mayHaveSession = Boolean(getAccessToken()) || hasStoredToken();
    if (!instanceRef.current && mayHaveSession) {
      const snapshotGeneration = profileGenerationRef.current;
      const snapshot = await loadSnapshot<InstanceSnapshot>("instance");
      if (snapshot && snapshotGeneration === profileGenerationRef.current && (Boolean(getAccessToken()) || hasStoredToken())) {
        hydratedFromSnapshot = true;
        const profile = resolveSnapshotProfile(snapshot.value, true);
        const snapshotGeneral = snapshot.value.settings.find((s) => s.name === GENERAL_SETTING_NAME);
        if (snapshotGeneral && !generalSettingRef.current) generalSettingRef.current = snapshotGeneral;
        setManagedAttachmentInstanceUrl(profile.instanceUrl);
        setState((prev) => ({
          ...prev,
          profile,
          settings: prev.settings.length > 0 ? prev.settings : snapshot.value.settings,
          isProfileInitialized: true,
          profileLoaded: true,
          isInitialized: true,
          isLoading: false,
        }));
      }
    }

    if (!hydratedFromSnapshot) {
      setState((prev) => ({ ...prev, isLoading: true }));
    }

    const requestSubject = getAccessTokenSubject();
    const profileRequest = loadProfile();

    const settingsRequest = withStartupTimeout((signal) =>
      instanceServiceClient.batchGetInstanceSettings(
        {
          names: [GENERAL_SETTING_NAME],
        },
        { signal },
      ),
    )
      .then((settingsResponse) => {
        for (const setting of settingsResponse.instanceSettings) {
          fetchedSettingsRef.current.add(setting.name);
          if (setting.name === GENERAL_SETTING_NAME) generalSettingRef.current = setting;
        }
        setState((prev) => ({ ...prev, settings: mergeInstanceSettings(prev.settings, settingsResponse.instanceSettings) }));
        return settingsResponse.instanceSettings;
      })
      .catch(async (error) => {
        console.error("Failed to initialize instance settings:", error);
        // The settings alone got no answer: use the ones kept at the last start, so the
        // instance's own title and policies do not fall back to the defaults.
        const snapshot = isTransportFailure(error) ? await loadSnapshot<InstanceSnapshot>("instance") : undefined;
        if (snapshot) {
          const snapshotGeneral = snapshot.value.settings.find((s) => s.name === GENERAL_SETTING_NAME);
          if (snapshotGeneral && !generalSettingRef.current) generalSettingRef.current = snapshotGeneral;
          setState((prev) => (prev.settings.length > 0 ? prev : { ...prev, settings: snapshot.value.settings }));
        }
        return undefined;
      });

    // Profile and settings are independent. Starting both together removes one
    // network round trip; the profile can unlock routing before settings settle.
    const [profile, settings] = await Promise.all([profileRequest, settingsRequest]);
    // Kept for a start with no server. Only the general setting is here, which every visitor may read.
    const currentSubject = getAccessTokenSubject();
    if (profile && settings && requestSubject === currentSubject) {
      const snapshot: InstanceSnapshot = { profile, settings, tokenSubject: currentSubject };
      instanceRef.current = snapshot;
      void saveSnapshot("instance", "", snapshot);
    }
    setState((prev) => ({
      ...prev,
      isInitialized: true,
      isLoading: false,
    }));
  }, [loadProfile]);

  const fetchSettings = useCallback(async (keys: InstanceSetting_Key[]) => {
    const names = keys
      .filter((key) => key !== InstanceSetting_Key.ACCESS)
      .map(buildInstanceSettingName)
      .filter((name) => !fetchedSettingsRef.current.has(name));
    if (names.length === 0) {
      return;
    }

    const generation = settingsGenerationRef.current;
    for (const name of names) {
      fetchedSettingsRef.current.add(name);
    }

    await runFetchInstanceSettings(names, generation, fetchedSettingsRef, settingsGenerationRef, generalSettingRef, setState);
  }, []);

  const fetchSetting = useCallback(async (key: InstanceSetting_Key) => {
    // ACCESS is always fetched and cached by useAccessSetting.
    if (key === InstanceSetting_Key.ACCESS) {
      return;
    }

    const name = buildInstanceSettingName(key);
    if (fetchedSettingsRef.current.has(name)) {
      return;
    }
    const generation = settingsGenerationRef.current;
    fetchedSettingsRef.current.add(name);
    try {
      const setting = await instanceServiceClient.getInstanceSetting({ name });
      if (generation !== settingsGenerationRef.current) {
        return;
      }
      if (setting.name === GENERAL_SETTING_NAME) {
        generalSettingRef.current = setting;
      }
      setState((prev) => ({
        ...prev,
        settings: [...prev.settings.filter((s) => s.name !== setting.name), setting],
      }));
    } catch (error) {
      if (generation === settingsGenerationRef.current) {
        fetchedSettingsRef.current.delete(name);
      }
      throw error;
    }
  }, []);

  const updateSetting = useCallback(
    async (setting: InstanceSetting) => {
      const generation = settingsGenerationRef.current;
      const isAccessSetting = setting.value.case === "accessSetting";
      const updatedSetting = isAccessSetting
        ? await updateAccessSetting(setting)
        : await instanceServiceClient.updateInstanceSetting({ instanceSetting: setting });
      if (generation !== settingsGenerationRef.current) {
        return;
      }
      if (updatedSetting.name === GENERAL_SETTING_NAME) {
        generalSettingRef.current = updatedSetting;
        if (instanceRef.current) {
          instanceRef.current = { ...instanceRef.current, settings: [updatedSetting] };
          void saveSnapshot("instance", "", instanceRef.current);
        }
      }
      setState((prev) => ({
        ...prev,
        profile:
          updatedSetting.value.case === "accessSetting"
            ? {
                ...prev.profile,
                accessMode: updatedSetting.value.value.accessMode,
              }
            : updatedSetting.value.case === "aiSetting"
              ? {
                  ...prev.profile,
                  // The server only stores a capability with a provider and a model, so a set one is ready.
                  aiFeatures: create(InstanceProfile_AIFeaturesSchema, {
                    transcription: !!updatedSetting.value.value.transcription,
                    tagSuggestions: !!updatedSetting.value.value.textGeneration,
                    semanticSearch: !!updatedSetting.value.value.embedding,
                  }),
                }
              : prev.profile,
        settings: isAccessSetting ? prev.settings : [...prev.settings.filter((s) => s.name !== updatedSetting.name), updatedSetting],
      }));
    },
    [updateAccessSetting],
  );

  // Memoize context value to prevent unnecessary re-renders of consumers
  const value = useMemo(
    () => ({
      ...state,
      accessSetting,
      generalSetting,
      storageSetting,
      notificationSetting,
      aiSetting,
      initialize,
      refreshProfile,
      persistSnapshot,
      fetchSetting,
      fetchSettings,
      updateSetting,
    }),
    [
      state,
      accessSetting,
      generalSetting,
      storageSetting,
      notificationSetting,
      aiSetting,
      initialize,
      refreshProfile,
      persistSnapshot,
      fetchSetting,
      fetchSettings,
      updateSetting,
    ],
  );

  return <InstanceContext.Provider value={value}>{children}</InstanceContext.Provider>;
}

export function useInstance() {
  const context = useContext(InstanceContext);
  if (!context) {
    throw new Error("useInstance must be used within InstanceProvider");
  }
  return context;
}
