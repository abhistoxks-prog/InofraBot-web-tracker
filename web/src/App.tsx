import { useCallback, useEffect, useRef, useState } from "react";
import { Globe, Newspaper, Radar, Radio, Sparkles } from "lucide-react";
import { AutoTrackHome } from "./components/AutoTrackHome";
import { ConnectAgentDialog } from "./components/ConnectAgentDialog";
import { DomainMapAndProbeInspector } from "./components/DomainMapAndProbeInspector";
import { SourceHealthConsole } from "./components/SourceHealthConsole";
import { UpdatesFeed } from "./components/UpdatesFeed";
import {
  clearStoredApiKey,
  connectMatchStream,
  getHealth,
  getStoredApiKey,
  setStoredApiKey,
  type HealthResponse,
  type SseConnectionState,
  type VerifiedMatchEvent,
} from "./lib/api";

type TabId = "home" | "updates" | "system";
type SystemSubTab = "websites" | "domains";

export default function App() {
  const [activeTab, setActiveTab] = useState<TabId>("home");
  const [systemSubTab, setSystemSubTab] = useState<SystemSubTab>("websites");
  const [apiKey, setApiKey] = useState<string>(() => getStoredApiKey());

  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [healthOffline, setHealthOffline] = useState(false);

  const [sseState, setSseState] = useState<SseConnectionState>("DISCONNECTED");
  const [sseError, setSseError] = useState<string | null>(null);
  const [liveEvents, setLiveEvents] = useState<VerifiedMatchEvent[]>([]);
  const [sseGeneration, setSseGeneration] = useState(0);

  const streamRef = useRef<{ close: () => void } | null>(null);

  // Poll /health cleanly
  useEffect(() => {
    let active = true;
    const checkHealth = async () => {
      try {
        const res = await getHealth();
        if (!active) return;
        setHealth(res);
        setHealthOffline(false);
      } catch {
        if (!active) return;
        setHealthOffline(true);
      }
    };
    void checkHealth();
    const timer = window.setInterval(() => {
      void checkHealth();
    }, 15_000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, []);

  // Manage live SSE subscription (works automatically via dev proxy or optional custom key)
  useEffect(() => {
    if (streamRef.current) {
      streamRef.current.close();
      streamRef.current = null;
    }

    const handle = connectMatchStream({
      onMatch: (event) => {
        setLiveEvents((prev) => {
          if (prev.some((e) => e.id === event.id)) return prev;
          return [event, ...prev].slice(0, 200);
        });
      },
      onStateChange: (state, err) => {
        setSseState(state);
        setSseError(err ?? null);
      },
    });
    streamRef.current = handle;

    return () => {
      handle.close();
      streamRef.current = null;
    };
  }, [apiKey, sseGeneration]);

  const handleSaveApiKey = (nextKey: string) => {
    setStoredApiKey(nextKey);
    setApiKey(nextKey);
    setLiveEvents([]);
    setSseGeneration((g) => g + 1);
  };

  const handleClearApiKey = () => {
    clearStoredApiKey();
    setApiKey("");
    setLiveEvents([]);
    setSseGeneration((g) => g + 1);
  };

  const handleReconnectSse = useCallback(() => {
    setSseGeneration((g) => g + 1);
  }, []);

  return (
    <div className="min-h-screen bg-slate-50 text-zinc-900">
      {/* Clean Minimal Web-App Header */}
      <header className="sticky top-0 z-20 border-b border-zinc-200/80 bg-white/90 backdrop-blur-xl">
        <div className="mx-auto max-w-7xl px-4 py-3.5 sm:px-6">
          <div className="flex flex-wrap items-center justify-between gap-3">
            {/* Brand + Status */}
            <div className="flex items-center gap-3">
              <div className="flex h-9 w-9 items-center justify-center rounded-2xl border border-zinc-200 bg-zinc-900 text-white shadow-xs">
                <Radar className="h-4 w-4" />
              </div>
              <div className="flex flex-wrap items-center gap-2">
                <h1 className="text-base font-semibold tracking-tight text-zinc-950">
                  Inofra
                </h1>
                <span
                  className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-[11px] font-medium ${
                    healthOffline
                      ? "border-rose-200 bg-rose-50 text-rose-700"
                      : health
                        ? "border-emerald-200 bg-emerald-50 text-emerald-700"
                        : "border-zinc-200 bg-zinc-100 text-zinc-600"
                  }`}
                >
                  <span
                    className={`h-1.5 w-1.5 rounded-full ${
                      healthOffline
                        ? "bg-rose-500"
                        : health
                          ? "bg-emerald-500"
                          : "bg-zinc-400"
                    }`}
                  />
                  {healthOffline
                    ? "Offline"
                    : health
                      ? "Connected"
                      : "Connecting..."}
                </span>

                <span
                  className={`inline-flex items-center gap-1 rounded-full border px-2.5 py-0.5 text-[11px] font-medium ${
                    sseState === "LIVE"
                      ? "border-emerald-200 bg-emerald-50 text-emerald-700"
                      : sseState === "AUTH_ERROR"
                        ? "border-rose-200 bg-rose-50 text-rose-700"
                        : "border-zinc-200 bg-zinc-100 text-zinc-600"
                  }`}
                >
                  <Radio className="h-3 w-3" />
                  {sseState === "LIVE"
                    ? "Live"
                    : sseState === "AUTH_ERROR"
                      ? "Key needed"
                      : "Syncing"}
                </span>
              </div>
            </div>

            {/* Navigation + Connect Agent */}
            <div className="flex flex-wrap items-center gap-2">
              <nav className="flex items-center gap-1 rounded-full border border-zinc-200 bg-zinc-100/80 p-1">
                <button
                  type="button"
                  onClick={() => setActiveTab("home")}
                  className={`inline-flex items-center gap-1.5 rounded-full px-3.5 py-1.5 text-xs font-medium transition cursor-pointer ${
                    activeTab === "home"
                      ? "bg-zinc-900 text-white shadow-xs"
                      : "text-zinc-600 hover:text-zinc-950"
                  }`}
                >
                  <Sparkles className="h-3.5 w-3.5" />
                  <span>Auto-Track</span>
                </button>

                <button
                  type="button"
                  onClick={() => setActiveTab("updates")}
                  className={`inline-flex items-center gap-1.5 rounded-full px-3.5 py-1.5 text-xs font-medium transition cursor-pointer ${
                    activeTab === "updates"
                      ? "bg-zinc-900 text-white shadow-xs"
                      : "text-zinc-600 hover:text-zinc-950"
                  }`}
                >
                  <Newspaper className="h-3.5 w-3.5" />
                  <span>Updates</span>
                  {liveEvents.length > 0 && (
                    <span
                      className={`rounded-full px-1.5 py-0.5 text-[10px] font-semibold ${
                        activeTab === "updates"
                          ? "bg-white/20 text-white"
                          : "bg-emerald-100 text-emerald-700"
                      }`}
                    >
                      {liveEvents.length}
                    </span>
                  )}
                </button>

                <button
                  type="button"
                  onClick={() => setActiveTab("system")}
                  className={`inline-flex items-center gap-1.5 rounded-full px-3.5 py-1.5 text-xs font-medium transition cursor-pointer ${
                    activeTab === "system"
                      ? "bg-zinc-900 text-white shadow-xs"
                      : "text-zinc-600 hover:text-zinc-950"
                  }`}
                >
                  <Globe className="h-3.5 w-3.5" />
                  <span>Sources &amp; System</span>
                </button>
              </nav>

              <ConnectAgentDialog
                apiKey={apiKey}
                onSaveApiKey={handleSaveApiKey}
                onClearApiKey={handleClearApiKey}
              />
            </div>
          </div>
        </div>
      </header>

      {/* Main Content */}
      <main className="mx-auto max-w-7xl px-4 py-8 sm:px-6">
        {activeTab === "home" && (
          <AutoTrackHome
            apiKey={apiKey || "local"}
            updatesCount={liveEvents.length}
            onOpenUpdatesTab={() => setActiveTab("updates")}
            onOpenSourcesTab={() => setActiveTab("system")}
          />
        )}

        {activeTab === "updates" && (
          <UpdatesFeed
            apiKey={apiKey || "local"}
            liveEvents={liveEvents}
            sseState={sseState}
            sseError={sseError}
            onReconnectSse={handleReconnectSse}
          />
        )}

        {activeTab === "system" && (
          <div className="space-y-6">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div>
                <h2 className="text-lg font-semibold text-zinc-950">
                  Sources &amp; System
                </h2>
                <p className="text-xs text-zinc-500">
                  Manage watched websites, site discovery, and background monitors.
                </p>
              </div>
              <div className="inline-flex items-center gap-1 rounded-full border border-zinc-200 bg-white p-1">
                <button
                  type="button"
                  onClick={() => setSystemSubTab("websites")}
                  className={`rounded-full px-3.5 py-1.5 text-xs font-medium transition cursor-pointer ${
                    systemSubTab === "websites"
                      ? "bg-zinc-900 text-white"
                      : "text-zinc-600 hover:text-zinc-950"
                  }`}
                >
                  Websites &amp; Monitors
                </button>
                <button
                  type="button"
                  onClick={() => setSystemSubTab("domains")}
                  className={`rounded-full px-3.5 py-1.5 text-xs font-medium transition cursor-pointer ${
                    systemSubTab === "domains"
                      ? "bg-zinc-900 text-white"
                      : "text-zinc-600 hover:text-zinc-950"
                  }`}
                >
                  Site Explorer
                </button>
              </div>
            </div>

            {systemSubTab === "websites" ? (
              <SourceHealthConsole apiKey={apiKey || "local"} />
            ) : (
              <DomainMapAndProbeInspector apiKey={apiKey || "local"} />
            )}
          </div>
        )}
      </main>
    </div>
  );
}
