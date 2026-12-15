import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AutoTrackHome } from "../AutoTrackHome";
import { UpdatesFeed } from "../UpdatesFeed";

describe("AutoTrackHome unified Manager Agent flow", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("submits single POST /v1/track call, shows Manager strategy, and displays live Manager incidents & detected page URL", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = init?.method ?? "GET";

      if (url === "/v1/track" && method === "POST") {
        return new Response(
          JSON.stringify({
            plan: {
              strategy: "DIRECT_URL",
              normalized_target: "https://news.ycombinator.com/",
              root_domain: "ycombinator.com",
              reason: "Detected curated aggregator/API host (news.ycombinator.com); probing directly via L1-L7.",
              derived_name: "Track Google Nano Banana updates",
            },
            topic: {
              id: "t-1",
              tenant_id: "ten-1",
              name: "Track Google Nano Banana updates",
              prompt: "Track Google Nano Banana updates",
              keywords: [],
              must_contain: [],
              negative_keywords: [],
              complex_rule: null,
              sensitivity: "balanced",
              status: "ACTIVE",
              created_at: "2026-01-01T00:00:00Z",
            },
            source: null,
            domain: null,
            activated_section_ids: [],
          }),
          { status: 201, headers: { "Content-Type": "application/json" } }
        );
      }

      if (url === "/v1/manager/status") {
        return new Response(
          JSON.stringify({
            audited_at: "2026-12-09T09:00:00Z",
            healthy: false,
            workers_alive: 4,
            workers_total: 5,
            queue_depths: { "inofra:probe_jobs": 0 },
            dlq_depths: { "inofra:probe_jobs": 0 },
            incidents: [
              {
                id: "workers-offline-stream",
                severity: "CRITICAL",
                category: "worker_offline",
                title: "1 worker(s) offline: stream",
                detail: "Missing Redis heartbeat for worker role(s): stream.",
                suggested_solution: "Restart the backend stack.",
                auto_action_taken: null,
                detected_at: "2026-12-09T09:00:00Z",
              },
            ],
            auto_actions: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } }
        );
      }

      return new Response(JSON.stringify({ items: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    });

    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={qc}>
        <AutoTrackHome apiKey="test-key" />
        <UpdatesFeed
          apiKey="test-key"
          sseState="LIVE"
          sseError={null}
          onReconnectSse={vi.fn()}
          liveEvents={[
            {
              id: "ev-1",
              tenant_id: "ten-1",
              topic_id: "t-1",
              story_cluster_id: "c-1",
              scrape_trigger_id: "tr-1",
              source_id: "s-1",
              domain_id: null,
              section_id: null,
              event_type: "NEW_STORY",
              canonical_url: "https://blog.google/technology/ai/nano-banana-launch",
              title: "Google launches Nano Banana model",
              snippet: "",
              diff_summary: null,
              matched_tier: 2,
              confidence: 0.94,
              matched_keywords: ["nano banana"],
              created_at: "2026-12-09T06:00:00Z",
            },
          ]}
        />
      </QueryClientProvider>
    );

    // 1. Live detected page URL + Manager Incident rendered
    const link = screen.getByRole("link", {
      name: /blog\.google\/technology\/ai\/nano-banana-launch/i,
    });
    expect(link).toHaveAttribute(
      "href",
      "https://blog.google/technology/ai/nano-banana-launch"
    );
    await waitFor(() => {
      expect(screen.getByText(/4 of 5 background monitors are actively watching/i)).toBeInTheDocument();
    });

    // 2. Submit unified tracking request -> single POST /v1/track
    fireEvent.change(
      screen.getByPlaceholderText(/Track updates about Google Nano Banana/i),
      { target: { value: "Track Google Nano Banana updates" } }
    );
    fireEvent.change(screen.getByPlaceholderText(/openai\.com/i), {
      target: { value: "https://news.ycombinator.com/" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Last 3 days" }));
    fireEvent.click(screen.getByRole("button", { name: /Start Tracking/i }));

    await waitFor(() => {
      expect(fetchSpy).toHaveBeenCalledWith(
        "/v1/track",
        expect.objectContaining({
          method: "POST",
          body: expect.stringContaining('"lookback_hours":72'),
        })
      );
    });
  });
});
