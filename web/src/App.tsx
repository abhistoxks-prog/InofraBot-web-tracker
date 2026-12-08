import { useCallback, useEffect, useRef, useState } from "react";
import {
  Activity,
  Eye,
  EyeOff,
  Globe,
  KeyRound,
  Radar,
  Radio,
  Tag,
} from "lucide-react";
import { DomainMapAndProbeInspector } from "./components/DomainMapAndProbeInspector";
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

type TabId = "radar" | "topics" | "domains" | "health";

const TABS: {
  id: TabId;
  label: string;
  icon: typeof Radar;
}[] = [
  { id: "radar", label: "Radar Feed", icon: Radar },
  { id: "topics", label: "Topics & Packs", icon: Tag },
  { id: "domains", label: "Domain Map & Probe Inspector", icon: Globe },
  { id: "health", label: "Source Health & DLQ", icon: Activity },
];

export default function App() {
  const [activeTab, setActiveTab] = useState<TabId>("radar");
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
      setSseState("DISCONNECTED");
      setSseError(null);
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
    setSseError(null);
  };

  const handleReconnectSse = useCallback(() => {
    setSseGeneration((g) => g + 1);
  }, []);

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      {/* Top Operational Radar Header */}
      <header className="radar-grid-bg border-b border-slate-800/90 bg-slate-950/95 backdrop-blur">
        <div className="mx-auto max-w-7xl px-4 py-4 sm:px-6">
          <div className="flex flex-wrap items-center justify-between gap-4">
            {/* Brand + Status Badges */}
            <div className="flex items-center gap-3">
              <div className="flex h-10 w-10 items-center justify-center rounded-xl border border-cyan-500/40 bg-cyan-500/15 shadow-inner shadow-cyan-500/10">
                <Radar className="h-5 w-5 text-cyan-400" />
              </div>
              <div>
                <div className="flex flex-wrap items-center gap-2">
                  <h1 className="text-lg font-bold tracking-tight text-slate-100">
                    INOFRA
                  </h1>
                  <span className="rounded border border-cyan-500/30 bg-cyan-500/10 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-cyan-300">
                    WEB-TRACKER RADAR
                  </span>

                  {/* Backend /health badge */}
                  <span
                    className={`inline-flex items-center gap-1.5 rounded-full border px-2 py-0.5 text-[11px] font-medium ${
                      healthOffline
                        ? "border-rose-500/40 bg-rose-500/10 text-rose-300"
                        : health
                          ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-300"
                          : "border-slate-700 bg-slate-800 text-slate-300"
                    }`}
                  >
                    <span
                      className={`h-1.5 w-1.5 rounded-full ${
                        healthOffline
                          ? "bg-rose-400"
                          : health
                            ? "bg-emerald-400"
                            : "bg-slate-400"
                      }`}
                    />
                    {healthOffline
                      ? "API Offline"
                      : health
                        ? `API OK · ${health.auth_mode}`
                        : "Checking API..."}
                  </span>

                  {/* SSE Connection Badge */}
                  <span
                    className={`inline-flex items-center gap-1 rounded-full border px-2 py-0.5 text-[11px] font-medium ${
                      sseState === "LIVE"
                        ? "border-emerald-500/40 bg-emerald-500/15 text-emerald-300"
                        : sseState === "AUTH_ERROR"
                          ? "border-rose-500/40 bg-rose-500/15 text-rose-300"
                          : sseState === "DISCONNECTED"
                            ? "border-slate-700 bg-slate-800 text-slate-400"
                            : "border-amber-500/40 bg-amber-500/15 text-amber-300"
                    }`}
                  >
                    <Radio className="h-3 w-3" />
                    SSE {sseState}
                  </span>
                </div>
                <p className="text-xs text-slate-400">
                  Semantic Domain Mapping · 7-Layer Probing · ONNX Reverse
                  Routing · Atomic Story Alerts
                </p>
              </div>
            </div>

            {/* API Key Bar (stored in localStorage `inofra_api_key`) */}
            <form
              onSubmit={handleSaveApiKey}
              className="flex flex-wrap items-center gap-2"
            >
              <div className="relative flex items-center">
                <KeyRound className="pointer-events-none absolute left-2.5 h-3.5 w-3.5 text-slate-500" />
                <input
                  type={showKey ? "text" : "password"}
                  aria-label="Bearer API Key"
                  value={apiKeyDraft}
                  onChange={(e) => setApiKeyDraft(e.target.value)}
                  placeholder="Bearer API Key (inofra_api_key)"
                  className="w-60 rounded-lg border border-slate-700 bg-slate-900 py-1.5 pl-8 pr-8 font-mono text-xs text-slate-100 placeholder:text-slate-500 focus:border-cyan-500 focus:outline-none"
                />
                <button
                  type="button"
                  onClick={() => setShowKey((v) => !v)}
                  aria-label={showKey ? "Hide API key" : "Show API key"}
                  className="absolute right-2 text-slate-400 hover:text-slate-200"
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
                className="rounded-lg bg-cyan-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-cyan-500"
              >
                Connect
              </button>
              {apiKey && (
                <button
                  type="button"
                  onClick={handleClearApiKey}
                  className="rounded-lg border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-xs text-slate-300 hover:bg-slate-800"
                >
                  Clear
                </button>
              )}
            </form>
          </div>

          {/* 4-View Navigation Tabs */}
          <nav className="mt-4 flex flex-wrap gap-2">
            {TABS.map((tab) => {
              const Icon = tab.icon;
              const isActive = activeTab === tab.id;
              return (
                <button
                  key={tab.id}
                  type="button"
                  onClick={() => setActiveTab(tab.id)}
                  className={`inline-flex items-center gap-2 rounded-lg border px-3.5 py-2 text-xs font-semibold transition ${
                    isActive
                      ? "border-cyan-500/60 bg-cyan-500/15 text-cyan-200 shadow-sm"
                      : "border-slate-800 bg-slate-900/70 text-slate-400 hover:border-slate-700 hover:text-slate-200"
                  }`}
                >
                  <Icon className="h-4 w-4" />
                  <span>{tab.label}</span>
                  {tab.id === "radar" && liveEvents.length > 0 && (
                    <span className="rounded-full bg-emerald-500/20 px-1.5 py-0.5 text-[10px] font-bold text-emerald-300">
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
      <main className="mx-auto max-w-7xl px-4 py-6 sm:px-6">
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
