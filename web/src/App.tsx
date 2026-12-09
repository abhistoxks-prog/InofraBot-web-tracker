import { useCallback, useEffect, useRef, useState } from "react";
import {
  Activity,
  Eye,
  EyeOff,
  Globe,
  KeyRound,
  Radar,
  Radio,
  Sparkles,
  Tag,
} from "lucide-react";
import { AutoTrackHome } from "./components/AutoTrackHome";
import { DomainMapAndProbeInspector } from "./components/DomainMapAndProbeInspector";
import { QueueMonitorDialog } from "./components/QueueMonitorDialog";
import { RadarFeed } from "./components/RadarFeed";
import { SourceHealthConsole } from "./components/SourceHealthConsole";
import { TopicsManager } from "./components/TopicsManager";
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

type TabId = "home" | "radar" | "topics" | "domains" | "health";

const TABS: {
  id: TabId;
  label: string;
  icon: typeof Radar;
}[] = [
  { id: "home", label: "Auto-Track", icon: Sparkles },
  { id: "radar", label: "Radar Feed", icon: Radar },
  { id: "topics", label: "Topics & Packs", icon: Tag },
  { id: "domains", label: "Domain Map", icon: Globe },
  { id: "health", label: "Health & DLQ", icon: Activity },
];

export default function App() {
  const [activeTab, setActiveTab] = useState<TabId>("home");
  const [apiKey, setApiKey] = useState<string>(() => getStoredApiKey());
  const [apiKeyDraft, setApiKeyDraft] = useState<string>(() => getStoredApiKey());
  const [showKey, setShowKey] = useState(false);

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

  // Manage single-use ticket SSE subscription whenever apiKey or reconnect changes
  useEffect(() => {
    if (streamRef.current) {
      streamRef.current.close();
      streamRef.current = null;
    }

    if (!apiKey) {
      return;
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

  const handleSaveApiKey = (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = apiKeyDraft.trim();
    setStoredApiKey(trimmed);
    setApiKey(trimmed);
    setLiveEvents([]);
    setSseGeneration((g) => g + 1);
  };

  const handleClearApiKey = () => {
    clearStoredApiKey();
    setApiKeyDraft("");
    setApiKey("");
    setLiveEvents([]);
    setSseState("DISCONNECTED");
    setSseError(null);
  };

  const handleReconnectSse = useCallback(() => {
    setSseGeneration((g) => g + 1);
  }, []);

  return (
    <div className="min-h-screen bg-slate-50 text-zinc-900">
      {/* Clean Minimal White Header */}
      <header className="sticky top-0 z-20 border-b border-zinc-200/80 bg-white/90 backdrop-blur-xl">
        <div className="mx-auto max-w-7xl px-4 py-3.5 sm:px-6">
          <div className="flex flex-wrap items-center justify-between gap-4">
            {/* Brand + Minimal Status Pills */}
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
                      ? "API Ready"
                      : "Checking..."}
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
                  {sseState === "LIVE" ? "Live" : sseState}
                </span>

                <QueueMonitorDialog apiKey={apiKey} />
              </div>
            </div>

            {/* Rounded API Key Bar */}
            <form
              onSubmit={handleSaveApiKey}
              className="flex flex-wrap items-center gap-2"
            >
              <div className="relative flex items-center">
                <KeyRound className="pointer-events-none absolute left-3 h-3.5 w-3.5 text-zinc-400" />
                <input
                  type={showKey ? "text" : "password"}
                  aria-label="Bearer API Key"
                  value={apiKeyDraft}
                  onChange={(e) => setApiKeyDraft(e.target.value)}
                  placeholder="API Key"
                  className="w-52 rounded-full border border-zinc-200 bg-zinc-50 py-1.5 pl-8 pr-8 font-mono text-xs text-zinc-900 placeholder:text-zinc-400 focus:border-zinc-400 focus:bg-white focus:outline-none"
                />
                <button
                  type="button"
                  onClick={() => setShowKey((v) => !v)}
                  aria-label={showKey ? "Hide API key" : "Show API key"}
                  className="absolute right-2.5 text-zinc-400 hover:text-zinc-700"
                >
                  {showKey ? (
                    <EyeOff className="h-3.5 w-3.5" />
                  ) : (
                    <Eye className="h-3.5 w-3.5" />
                  )}
                </button>
              </div>
              <button
                type="submit"
                className="rounded-full bg-zinc-900 px-3.5 py-1.5 text-xs font-semibold text-white transition hover:bg-zinc-800 cursor-pointer"
              >
                Connect
              </button>
              {apiKey && (
                <button
                  type="button"
                  onClick={handleClearApiKey}
                  className="rounded-full border border-zinc-200 bg-white px-3 py-1.5 text-xs text-zinc-600 transition hover:bg-zinc-100 cursor-pointer"
                >
                  Clear
                </button>
              )}
            </form>
          </div>

          {/* Pill Navigation */}
          <nav className="mt-3.5 flex flex-wrap items-center gap-1.5">
            {TABS.map((tab) => {
              const Icon = tab.icon;
              const isActive = activeTab === tab.id;
              return (
                <button
                  key={tab.id}
                  type="button"
                  onClick={() => setActiveTab(tab.id)}
                  className={`inline-flex items-center gap-1.5 rounded-full px-3.5 py-1.5 text-xs font-medium transition cursor-pointer ${
                    isActive
                      ? "bg-zinc-900 text-white shadow-xs"
                      : "text-zinc-600 hover:bg-zinc-100 hover:text-zinc-950"
                  }`}
                >
                  <Icon className="h-3.5 w-3.5" />
                  <span>{tab.label}</span>
                  {(tab.id === "home" || tab.id === "radar") &&
                    liveEvents.length > 0 && (
                      <span
                        className={`rounded-full px-1.5 py-0.5 text-[10px] font-semibold ${
                          isActive
                            ? "bg-white/20 text-white"
                            : "bg-emerald-100 text-emerald-700"
                        }`}
                      >
                        {liveEvents.length}
                      </span>
                    )}
                </button>
              );
            })}
          </nav>
        </div>
      </header>

      {/* Main Content */}
      <main className="mx-auto max-w-7xl px-4 py-8 sm:px-6">
        {activeTab === "home" && (
          <AutoTrackHome
            apiKey={apiKey}
            liveEvents={liveEvents}
            sseState={sseState}
            sseError={sseError}
            onReconnectSse={handleReconnectSse}
          />
        )}
        {activeTab === "radar" && (
          <RadarFeed
            apiKey={apiKey}
            liveEvents={liveEvents}
            sseState={sseState}
            sseError={sseError}
            onReconnectSse={handleReconnectSse}
          />
        )}
        {activeTab === "topics" && <TopicsManager apiKey={apiKey} />}
        {activeTab === "domains" && (
          <DomainMapAndProbeInspector apiKey={apiKey} />
        )}
        {activeTab === "health" && <SourceHealthConsole apiKey={apiKey} />}
      </main>
    </div>
  );
}
