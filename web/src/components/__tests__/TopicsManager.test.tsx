import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { TopicsManager } from "../TopicsManager";

const mockTopicA = {
  id: "topic-a",
  tenant_id: "tenant-1",
  name: "AI Chips",
  prompt: "Track AI chip launches",
  keywords: ["H200"],
  must_contain: [],
  negative_keywords: [],
  complex_rule: null,
  sensitivity: "BALANCED" as const,
  status: "ACTIVE" as const,
  created_at: "2026-01-01T00:00:00Z",
};

const mockTopicB = {
  id: "topic-b",
  tenant_id: "tenant-1",
  name: "Cloud Outages",
  prompt: "Track major cloud incidents",
  keywords: ["outage"],
  must_contain: [],
  negative_keywords: [],
  complex_rule: null,
  sensitivity: "BALANCED" as const,
  status: "ACTIVE" as const,
  created_at: "2026-01-02T00:00:00Z",
};

describe("TopicsManager v2 TanStack Query caching", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("does not refetch all 5 list endpoints when selecting a different topic", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = typeof input === "string" ? input : input.toString();
      if (url === "/v1/topics") {
        return new Response(JSON.stringify({ items: [mockTopicA, mockTopicB] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }
      if (url === "/v1/topics/topic-a") {
        return new Response(JSON.stringify({ topic: mockTopicA, subscriptions: [] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }
      if (url === "/v1/topics/topic-b") {
        return new Response(JSON.stringify({ topic: mockTopicB, subscriptions: [] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }
      return new Response(JSON.stringify({ items: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    });

    const queryClient = new QueryClient({
      defaultOptions: { queries: { staleTime: 60_000, retry: false } },
    });

    render(
      <QueryClientProvider client={queryClient}>
        <TopicsManager apiKey="test-key" />
      </QueryClientProvider>
    );

    await waitFor(() => {
      expect(screen.getAllByText("Cloud Outages").length).toBeGreaterThan(0);
    });

    const listCallsBefore = fetchSpy.mock.calls.filter(([u]) => u === "/v1/topics").length;
    expect(listCallsBefore).toBe(1);

    // Click second topic in the topic list — should fetch ONLY /v1/topics/topic-b, NOT re-fetch /v1/topics
    fireEvent.click(screen.getAllByText("Cloud Outages")[0]);

    await waitFor(() => {
      expect(fetchSpy).toHaveBeenCalledWith(
        "/v1/topics/topic-b",
        expect.anything()
      );
    });

    const listCallsAfter = fetchSpy.mock.calls.filter(([u]) => u === "/v1/topics").length;
    expect(listCallsAfter).toBe(1);
  });
});
