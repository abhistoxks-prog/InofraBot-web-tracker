import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  ApiError,
  clearStoredApiKey,
  getHealth,
  getStoredApiKey,
  setStoredApiKey,
} from "../api";

describe("api.ts v2 hardening", () => {
  beforeEach(() => {
    window.sessionStorage.clear();
    window.localStorage.clear();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("stores API keys in sessionStorage and clears legacy localStorage", () => {
    window.localStorage.setItem("inofra_api_key", "legacy-key");
    // Reading migrates once from localStorage -> sessionStorage
    expect(getStoredApiKey()).toBe("legacy-key");
    expect(window.sessionStorage.getItem("inofra_api_key")).toBe("legacy-key");
    expect(window.localStorage.getItem("inofra_api_key")).toBeNull();

    setStoredApiKey("  fresh-key  ");
    expect(window.sessionStorage.getItem("inofra_api_key")).toBe("fresh-key");
    expect(window.localStorage.getItem("inofra_api_key")).toBeNull();

    clearStoredApiKey();
    expect(getStoredApiKey()).toBe("");
  });

  it("surfaces ApiError on non-2xx JSON responses", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(
      new Response(JSON.stringify({ detail: "Invalid key" }), {
        status: 401,
        headers: { "Content-Type": "application/json" },
      })
    );

    await expect(getHealth()).rejects.toMatchObject({
      name: "ApiError",
      status: 401,
      detail: "Invalid key",
    });
  });

  it("aborts hung requests and throws 408 ApiError on timeout", async () => {
    vi.useFakeTimers();
    vi.spyOn(globalThis, "fetch").mockImplementationOnce(
      (_input, init) =>
        new Promise((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => {
            reject(new DOMException("Aborted", "AbortError"));
          });
        })
    );

    const promise = getHealth();
    const expectation = expect(promise).rejects.toBeInstanceOf(ApiError);
    await vi.advanceTimersByTimeAsync(15_001);
    await expectation;
    vi.useRealTimers();
  });
});
