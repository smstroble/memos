import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("@/auth-state", () => ({
  clearAccessToken: vi.fn(),
  hasStoredToken: vi.fn(() => false),
}));

import { clearAccessToken, hasStoredToken } from "@/auth-state";
import { redirectOnAuthFailure } from "@/utils/auth-redirect";

const mockedClearAccessToken = vi.mocked(clearAccessToken);
const mockedHasStoredToken = vi.mocked(hasStoredToken);

type NavigationStub = { replace: ReturnType<typeof vi.fn>; href: string };

function installLocation(href: string): NavigationStub {
  const url = new URL(href);
  const replace = vi.fn((next: string) => {
    // Mirror real navigation: update the mutable href on subsequent inspection.
    location.href = new URL(next, url).toString();
  });
  const location: NavigationStub = { replace, href: url.toString() };

  Object.defineProperty(window, "location", {
    configurable: true,
    value: {
      get href() {
        return location.href;
      },
      set href(value: string) {
        location.href = value;
      },
      pathname: url.pathname,
      search: url.search,
      hash: url.hash,
      origin: url.origin,
      replace,
    },
  });

  return location;
}

describe("redirectOnAuthFailure", () => {
  let originalLocation: Location;

  beforeEach(() => {
    originalLocation = window.location;
    mockedClearAccessToken.mockClear();
    mockedHasStoredToken.mockReset().mockReturnValue(false);
  });

  afterEach(() => {
    Object.defineProperty(window, "location", {
      configurable: true,
      value: originalLocation,
    });
  });

  it("does nothing when an unauthenticated user is already on an /auth page", () => {
    const nav = installLocation("http://localhost/auth?foo=bar");

    redirectOnAuthFailure();

    expect(nav.replace).not.toHaveBeenCalled();
    expect(mockedClearAccessToken).not.toHaveBeenCalled();
  });

  it("clears a revoked stored token without redirecting when parked on an /auth page", () => {
    mockedHasStoredToken.mockReturnValue(true);
    const nav = installLocation("http://localhost/auth?foo=bar");

    redirectOnAuthFailure();

    expect(nav.replace).not.toHaveBeenCalled();
    expect(mockedClearAccessToken).toHaveBeenCalledTimes(1);
  });

  it("clears the revoked token without redirecting on a public route by default", () => {
    const nav = installLocation("http://localhost/explore");

    redirectOnAuthFailure();

    expect(nav.replace).not.toHaveBeenCalled();
    expect(mockedClearAccessToken).toHaveBeenCalledTimes(1);
  });

  it("clears the token and redirects to /auth on a protected route", async () => {
    const nav = installLocation("http://localhost/home?tab=pins#latest");

    redirectOnAuthFailure();

    expect(mockedClearAccessToken).toHaveBeenCalledTimes(1);
    // The page is left once what was kept for the session has been cleared.
    await vi.waitFor(() => expect(nav.replace).toHaveBeenCalledWith("/auth?redirect=%2Fhome%3Ftab%3Dpins%23latest"));
  });

  it("honours forceRedirect even on a public route", async () => {
    const nav = installLocation("http://localhost/explore");

    redirectOnAuthFailure(true);

    expect(mockedClearAccessToken).toHaveBeenCalledTimes(1);
    // The page is left once what was kept for the session has been cleared.
    await vi.waitFor(() => expect(nav.replace).toHaveBeenCalledWith("/auth?redirect=%2Fexplore"));
  });

  it("embeds the reason parameter when provided", async () => {
    const nav = installLocation("http://localhost/home");

    redirectOnAuthFailure(false, { reason: "protected-memo" });

    // The page is left once what was kept for the session has been cleared.
    await vi.waitFor(() => expect(nav.replace).toHaveBeenCalledWith("/auth?redirect=%2Fhome&reason=protected-memo"));
  });

  it("prefers an explicitly provided redirect target over the current location", async () => {
    const nav = installLocation("http://localhost/home");

    redirectOnAuthFailure(false, { redirect: "/setting" });

    // The page is left once what was kept for the session has been cleared.
    await vi.waitFor(() => expect(nav.replace).toHaveBeenCalledWith("/auth?redirect=%2Fsetting"));
  });

  it("drops an unsafe redirect target silently", async () => {
    const nav = installLocation("http://localhost/home");

    redirectOnAuthFailure(false, { redirect: "//evil.example/phish" });

    // The page is left once what was kept for the session has been cleared.
    await vi.waitFor(() => expect(nav.replace).toHaveBeenCalledWith("/auth"));
  });
});
