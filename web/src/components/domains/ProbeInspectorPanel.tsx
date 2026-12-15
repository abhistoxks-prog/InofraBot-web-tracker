import { useEffect, useMemo, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Clock,
  Layers,
  Loader2,
  XCircle,
} from "lucide-react";
import {
  ApiError,
  getSource,
  probeSource,
  type DetectionLayer,
  type ProbeAttempt,
  type Source,
  type TrackingModeHint,
} from "../../lib/api";
import { queryKeys } from "../../lib/queries";
import { Badge, Button, Card, Input, Select } from "../ui/primitives";

export interface ProbeInspectorPanelProps {
  apiKey: string;
  sources: Source[];
}

const ALL_DETECTION_LAYERS: {
  key: DetectionLayer;
  tier: string;
  description: string;
}[] = [
  { key: "L1_WEBHOOK", tier: "L1", description: "Inbound Signed Push Webhook" },
  { key: "L1_WEBSUB", tier: "L1", description: "WebSub / PubSubHubbub" },
  { key: "L1_STREAM", tier: "L1", description: "Live SSE / WebSocket Stream" },
  { key: "L2_PUBLIC_API", tier: "L2", description: "Curated Public API Adapter" },
  { key: "L3_FEED", tier: "L3", description: "RSS / Atom / JSON Feed" },
  { key: "L4_SITEMAP", tier: "L4", description: "Streaming XML / Gzip Sitemap" },
  {
    key: "L5_HIDDEN_API",
    tier: "L5",
    description: "Replay-Verified Read-Only XHR / GraphQL",
  },
  {
    key: "L6_HTML_DIFF",
    tier: "L6",
    description: "JSON-LD / Link-Density / PAGE_DIFF",
  },
  {
    key: "L7_BROWSER",
    tier: "L7",
    description: "Headless Playwright Fallback",
  },
];

export function ProbeInspectorPanel({
  apiKey,
  sources,
}: ProbeInspectorPanelProps) {
  const queryClient = useQueryClient();

  const [probeUrl, setProbeUrl] = useState("");
  const [probeName, setProbeName] = useState("");
  const [probeModeHint, setProbeModeHint] = useState<TrackingModeHint>("AUTO");
  const [emitRecentHours, setEmitRecentHours] = useState("24");
  const [probeBusy, setProbeBusy] = useState(false);
  const [probeError, setProbeError] = useState<string | null>(null);
  const [probeJobId, setProbeJobId] = useState<string | null>(null);
  const [inspectedSource, setInspectedSource] = useState<Source | null>(null);

  // Auto-poll inspected source while PROBING
  useEffect(() => {
    if (!apiKey || !inspectedSource || inspectedSource.status !== "PROBING") {
      return;
    }
    const sourceId = inspectedSource.id;
    const timer = window.setInterval(() => {
      void getSource(sourceId)
        .then((res) => {
          setInspectedSource(res.source);
          queryClient.setQueryData<Source[]>(
            queryKeys.sources(apiKey),
            (prev) => {
              if (!prev) return [res.source];
              return prev.map((s) => (s.id === res.source.id ? res.source : s));
            }
          );
        })
        .catch(() => {
          // Ignore transient poll errors
        });
    }, 1500);
    return () => window.clearInterval(timer);
  }, [apiKey, inspectedSource, queryClient]);

  const handleProbeUrl = async (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = probeUrl.trim();
    if (!trimmed) return;
    setProbeBusy(true);
    setProbeError(null);
    setProbeJobId(null);
    try {
      const res = await probeSource({
        url: trimmed,
        name: probeName.trim() || null,
        tracking_mode_hint: probeModeHint,
        emit_recent_hours: Number.parseInt(emitRecentHours, 10) || 0,
      });
      setProbeJobId(res.job_id);
      setInspectedSource(res.source);
      queryClient.setQueryData<Source[]>(queryKeys.sources(apiKey), (prev) => {
        const without = (prev ?? []).filter((s) => s.id !== res.source.id);
        return [res.source, ...without];
      });
    } catch (err) {
      setProbeError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to probe source URL"
      );
    } finally {
      setProbeBusy(false);
    }
  };

  const attemptByLayer = useMemo(() => {
    const map = new Map<DetectionLayer, ProbeAttempt>();
    for (const att of inspectedSource?.discovered_methods_history ?? []) {
      map.set(att.layer, att);
    }
    return map;
  }, [inspectedSource]);

  return (
    <Card className="p-6 sm:p-8">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="flex items-center gap-2 text-xl font-semibold tracking-tight text-zinc-950">
            <Layers className="h-4 w-4 text-zinc-700" />
            7-Layer Capability Probe Inspector
          </h2>
          <p className="mt-1 text-sm text-zinc-600">
            Probe any exact URL asynchronously via{" "}
            <code className="rounded-full border border-zinc-200 bg-zinc-100 px-2.5 py-0.5 font-mono text-[11px] text-zinc-700">
              POST /v1/sources/probe
            </code>{" "}
            or select an existing Source to inspect its L1–L7 waterfall trace.
          </p>
        </div>
      </div>

      <form
        onSubmit={(e) => void handleProbeUrl(e)}
        className="mt-6 space-y-3"
      >
        <div className="grid gap-3 md:grid-cols-12">
          <Input
            type="url"
            required
            value={probeUrl}
            onChange={(e) => setProbeUrl(e.target.value)}
            placeholder="https://news.ycombinator.com/ or feed/page URL"
            className="py-2.5 text-sm md:col-span-6"
          />
          <Input
            type="text"
            value={probeName}
            onChange={(e) => setProbeName(e.target.value)}
            placeholder="Optional name"
            className="py-2.5 text-sm md:col-span-3"
          />
          <Select
            value={probeModeHint}
            onChange={(e) =>
              setProbeModeHint(e.target.value as TrackingModeHint)
            }
            className="w-full py-2.5 md:col-span-3"
          >
            <option value="AUTO">AUTO</option>
            <option value="FEED_DISCOVERY">FEED_DISCOVERY</option>
            <option value="PAGE_DIFF">PAGE_DIFF</option>
          </Select>
        </div>
        <div className="flex flex-wrap items-center justify-between gap-3">
          <label className="flex items-center gap-2 rounded-2xl border border-zinc-200 bg-zinc-50 px-3.5 py-2 text-xs text-zinc-600">
            <span>Lookback (hrs)</span>
            <Input
              type="number"
              min={0}
              max={168}
              value={emitRecentHours}
              onChange={(e) => setEmitRecentHours(e.target.value)}
              title="emit_recent_hours"
              placeholder="24"
              className="w-16 rounded-xl bg-white px-2 py-1 text-center"
            />
          </label>
          <Button
            type="submit"
            variant="primary"
            size="lg"
            disabled={probeBusy || !probeUrl.trim()}
            className="whitespace-nowrap px-5"
          >
            {probeBusy ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <Activity className="h-4 w-4" />
            )}
            Run Probe
          </Button>
        </div>
      </form>

      {probeError && (
        <div className="mt-4 flex items-center gap-2 rounded-2xl border border-rose-200 bg-rose-50 px-4 py-3 text-xs text-rose-700">
          <AlertTriangle className="h-4 w-4 shrink-0 text-rose-600" />
          <span>{probeError}</span>
        </div>
      )}

      {/* Existing Source selector */}
      <div className="mt-5 flex flex-wrap items-center gap-2.5">
        <label className="text-xs font-medium text-zinc-600">
          Inspect existing source:
        </label>
        <Select
          value={inspectedSource?.id ?? ""}
          onChange={(e) => {
            const found = sources.find((s) => s.id === e.target.value) ?? null;
            setInspectedSource(found);
            setProbeJobId(null);
          }}
          className="max-w-md"
        >
          <option value="">-- Select a source --</option>
          {sources.map((src) => (
            <option key={src.id} value={src.id}>
              {src.name} ({src.active_method} · {src.status})
            </option>
          ))}
        </Select>
      </div>

      {/* Waterfall Trace */}
      {inspectedSource && (
        <div className="mt-5 space-y-3 rounded-2xl border border-zinc-200 bg-zinc-50/70 p-5">
          <div className="flex flex-wrap items-center justify-between gap-3 border-b border-zinc-200 pb-4">
            <div>
              <div className="flex flex-wrap items-center gap-2">
                <span className="text-sm font-semibold text-zinc-950">
                  {inspectedSource.name}
                </span>
                <Badge tone="info" className="font-mono">
                  {inspectedSource.active_method}
                </Badge>
                <Badge tone="neutral">
                  {inspectedSource.tracking_mode}
                </Badge>
                <Badge
                  tone={
                    inspectedSource.status === "HEALTHY"
                      ? "success"
                      : inspectedSource.status === "PROBING"
                        ? "warn"
                        : "danger"
                  }
                >
                  {inspectedSource.status}
                </Badge>
              </div>
              <div className="mt-1.5 font-mono text-xs text-zinc-500">
                {inspectedSource.canonical_base_url}
                {probeJobId ? ` · job:${probeJobId.slice(0, 8)}` : ""}
              </div>
            </div>
            {inspectedSource.status === "PROBING" && (
              <Badge tone="warn" className="gap-1.5">
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
                Waiting for probe_worker...
              </Badge>
            )}
          </div>

          <div className="space-y-2">
            {ALL_DETECTION_LAYERS.map((layerDef) => {
              const attempt = attemptByLayer.get(layerDef.key);
              const isSelected = inspectedSource.active_method === layerDef.key;

              return (
                <div
                  key={layerDef.key}
                  className={`flex flex-wrap items-center justify-between gap-2 rounded-2xl border px-4 py-3 text-xs transition ${
                    isSelected
                      ? "border-emerald-200 bg-emerald-50"
                      : attempt
                        ? attempt.succeeded
                          ? "border-sky-200 bg-sky-50"
                          : "border-zinc-200 bg-white"
                        : "border-zinc-200/80 bg-zinc-50/60 opacity-65"
                  }`}
                >
                  <div className="flex items-center gap-3">
                    <Badge
                      tone="neutral"
                      className="w-8 justify-center font-mono text-[10px]"
                    >
                      {layerDef.tier}
                    </Badge>
                    {attempt ? (
                      attempt.succeeded ? (
                        <CheckCircle2 className="h-4 w-4 text-emerald-600" />
                      ) : (
                        <XCircle className="h-4 w-4 text-rose-600" />
                      )
                    ) : (
                      <Clock className="h-4 w-4 text-zinc-400" />
                    )}
                    <div>
                      <div className="flex items-center gap-2">
                        <span className="font-mono font-semibold text-zinc-950">
                          {layerDef.key}
                        </span>
                        {isSelected && (
                          <Badge tone="success" className="text-[10px]">
                            SELECTED
                          </Badge>
                        )}
                      </div>
                      <div className="text-[11px] text-zinc-600">
                        {attempt?.reason || layerDef.description}
                      </div>
                    </div>
                  </div>

                  <div className="flex items-center gap-3 font-mono text-[11px] text-zinc-600">
                    {attempt?.status_code != null && (
                      <Badge tone="neutral" className="font-mono">
                        HTTP {attempt.status_code}
                      </Badge>
                    )}
                    {attempt ? (
                      <span>{attempt.latency_ms} ms</span>
                    ) : (
                      <span className="text-zinc-400">not attempted</span>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      )}
    </Card>
  );
}
