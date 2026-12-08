import { useCallback, useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Clock,
  Globe,
  Layers,
  Loader2,
  RefreshCw,
  Search,
  Shield,
  ShieldAlert,
  Sparkles,
  XCircle,
} from "lucide-react";
import {
  ApiError,
  getDomainMap,
  getSource,
  listDomains,
  listSources,
  mapDomain,
  probeSource,
  updateDomainScope,
  type DetectionLayer,
  type Domain,
  type DomainScope,
  type DomainSectionMapItem,
  type ProbeAttempt,
  type RobotsPolicy,
  type Source,
  type TrackingModeHint,
} from "../lib/api";

interface DomainMapAndProbeInspectorProps {
  apiKey: string;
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

function mappingStatusBadge(status: Domain["mapping_status"]): string {
  switch (status) {
    case "MAPPED":
      return "border-emerald-500/40 bg-emerald-500/15 text-emerald-300";
    case "MAPPING":
      return "border-amber-500/40 bg-amber-500/15 text-amber-300";
    case "FAILED":
      return "border-rose-500/40 bg-rose-500/15 text-rose-300";
    default:
      return "border-slate-600 bg-slate-800 text-slate-300";
  }
}

export function DomainMapAndProbeInspector({
  apiKey,
}: DomainMapAndProbeInspectorProps) {
  // Part A: Semantic Domain Map state
  const [rootDomainInput, setRootDomainInput] = useState("");
  const [mappingBusy, setMappingBusy] = useState(false);
  const [domains, setDomains] = useState<Domain[]>([]);
  const [selectedDomainId, setSelectedDomainId] = useState<string>("");
  const [domainMapData, setDomainMapData] = useState<{
    domain: Domain;
    sections: DomainSectionMapItem[];
  } | null>(null);
  const [mapLoading, setMapLoading] = useState(false);
  const [mapError, setMapError] = useState<string | null>(null);
  const [sectionStateFilter, setSectionStateFilter] = useState<
    "ALL" | "ACTIVE" | "DORMANT"
  >("ALL");
  const [sectionQuery, setSectionQuery] = useState("");

  // Admin scope form
  const [scopeDraft, setScopeDraft] = useState<DomainScope>("DOMAIN_RADAR");
  const [maxDepthDraft, setMaxDepthDraft] = useState("3");
  const [maxPagesDraft, setMaxPagesDraft] = useState("500");
  const [robotsDraft, setRobotsDraft] = useState<RobotsPolicy>("RESPECT");
  const [scopeMessage, setScopeMessage] = useState<string | null>(null);
  const [scopeError, setScopeError] = useState<string | null>(null);
  const [scopeBusy, setScopeBusy] = useState(false);

  // Part B: 7-Layer Probe Inspector state
  const [probeUrl, setProbeUrl] = useState("");
  const [probeName, setProbeName] = useState("");
  const [probeModeHint, setProbeModeHint] = useState<TrackingModeHint>("AUTO");
  const [emitRecentHours, setEmitRecentHours] = useState("0");
  const [probeBusy, setProbeBusy] = useState(false);
  const [probeError, setProbeError] = useState<string | null>(null);
  const [probeJobId, setProbeJobId] = useState<string | null>(null);

  const [sources, setSources] = useState<Source[]>([]);
  const [inspectedSource, setInspectedSource] = useState<Source | null>(null);

  const loadDomainsAndSources = useCallback(async () => {
    if (!apiKey) return;
    try {
      const [domRes, srcRes] = await Promise.all([listDomains(), listSources()]);
      setDomains(domRes.items);
      setSources(srcRes.items);
      if (!selectedDomainId && domRes.items.length > 0) {
        setSelectedDomainId(domRes.items[0].id);
      }
    } catch (err) {
      setMapError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to load domains"
      );
    }
  }, [apiKey, selectedDomainId]);

  useEffect(() => {
    void loadDomainsAndSources();
  }, [loadDomainsAndSources]);

  const loadSelectedDomainMap = useCallback(
    async (domainId: string) => {
      if (!apiKey || !domainId) {
        setDomainMapData(null);
        return;
      }
      setMapLoading(true);
      setMapError(null);
      try {
        const res = await getDomainMap(domainId);
        setDomainMapData(res);
        setScopeDraft(res.domain.scope);
        setMaxDepthDraft(String(res.domain.max_depth));
        setMaxPagesDraft(String(res.domain.max_pages));
        setRobotsDraft(res.domain.robots_policy);
      } catch (err) {
        setMapError(
          err instanceof ApiError
            ? `${err.status}: ${err.detail}`
            : "Failed to load domain map"
        );
      } finally {
        setMapLoading(false);
      }
    },
    [apiKey]
  );

  useEffect(() => {
    if (selectedDomainId) {
      void loadSelectedDomainMap(selectedDomainId);
    }
  }, [selectedDomainId, loadSelectedDomainMap]);

  // Auto-poll while selected domain is UNMAPPED or MAPPING
  useEffect(() => {
    const status = domainMapData?.domain.mapping_status;
    if (!apiKey || !selectedDomainId || (status !== "MAPPING" && status !== "UNMAPPED")) {
      return;
    }
    const timer = window.setInterval(() => {
      void loadSelectedDomainMap(selectedDomainId);
    }, 2000);
    return () => window.clearInterval(timer);
  }, [apiKey, selectedDomainId, domainMapData?.domain.mapping_status, loadSelectedDomainMap]);

  // Auto-poll inspected source while PROBING
  useEffect(() => {
    if (!apiKey || !inspectedSource || inspectedSource.status !== "PROBING") {
      return;
    }
    const timer = window.setInterval(() => {
      void getSource(inspectedSource.id)
        .then((res) => {
          setInspectedSource(res.source);
          setSources((prev) =>
            prev.map((s) => (s.id === res.source.id ? res.source : s))
          );
        })
        .catch(() => {
          // Ignore transient poll errors
        });
    }, 1500);
    return () => window.clearInterval(timer);
  }, [apiKey, inspectedSource]);

  const handleMapDomain = async (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = rootDomainInput.trim();
    if (!cleaned) return;
    setMappingBusy(true);
    setMapError(null);
    try {
      const res = await mapDomain(cleaned);
      setRootDomainInput("");
      setDomains((prev) => {
        const without = prev.filter((d) => d.id !== res.domain.id);
        return [res.domain, ...without];
      });
      setSelectedDomainId(res.domain.id);
      await loadSelectedDomainMap(res.domain.id);
    } catch (err) {
      setMapError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to map domain"
      );
    } finally {
      setMappingBusy(false);
    }
  };

  const handleUpdateScope = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!domainMapData) return;
    setScopeBusy(true);
    setScopeError(null);
    setScopeMessage(null);
    try {
      const res = await updateDomainScope(domainMapData.domain.id, {
        scope: scopeDraft,
        max_depth: Number.parseInt(maxDepthDraft, 10) || 3,
        max_pages: Number.parseInt(maxPagesDraft, 10) || 500,
        robots_policy: robotsDraft,
      });
      setDomainMapData((prev) => (prev ? { ...prev, domain: res.domain } : prev));
      setDomains((prev) =>
        prev.map((d) => (d.id === res.domain.id ? res.domain : d))
      );
      setScopeMessage("Domain scope & crawl limits updated.");
    } catch (err) {
      setScopeError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to update domain scope"
      );
    } finally {
      setScopeBusy(false);
    }
  };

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
      setSources((prev) => {
        const without = prev.filter((s) => s.id !== res.source.id);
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

  const filteredSections = useMemo(() => {
    const sections = domainMapData?.sections ?? [];
    const q = sectionQuery.trim().toLowerCase();
    return sections.filter((item) => {
      if (
        sectionStateFilter !== "ALL" &&
        item.section.activation_state !== sectionStateFilter
      ) {
        return false;
      }
      if (!q) return true;
      return (
        item.section.section_title.toLowerCase().includes(q) ||
        item.section.url_prefix.toLowerCase().includes(q) ||
        item.section.category.toLowerCase().includes(q) ||
        item.section.semantic_summary.toLowerCase().includes(q)
      );
    });
  }, [domainMapData, sectionStateFilter, sectionQuery]);

  const activeSectionCount = useMemo(
    () =>
      (domainMapData?.sections ?? []).filter(
        (s) => s.section.activation_state === "ACTIVE"
      ).length,
    [domainMapData]
  );

  const attemptByLayer = useMemo(() => {
    const map = new Map<DetectionLayer, ProbeAttempt>();
    for (const att of inspectedSource?.discovered_methods_history ?? []) {
      map.set(att.layer, att);
    }
    return map;
  }, [inspectedSource]);

  if (!apiKey) {
    return (
      <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-8 text-center">
        <ShieldAlert className="mx-auto mb-3 h-10 w-10 text-amber-400" />
        <h2 className="text-lg font-semibold text-slate-100">
          API Key Required for Domain Mapping &amp; Probe Inspector
        </h2>
        <p className="mt-2 text-sm text-slate-400">
          Enter your Bearer API key in the top bar to map domains and run
          7-layer source probes.
        </p>
      </div>
    );
  }

  return (
    <div className="space-y-6">
      {/* ================================================================== */}
      {/* PART A: Semantic Domain Map                                        */}
      {/* ================================================================== */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
              <Globe className="h-4 w-4 text-cyan-400" />
              Semantic Domain Map &amp; Zero-Waste Section Grid
            </h2>
            <p className="mt-0.5 text-xs text-slate-400">
              Map a bare root domain once to discover parent sections. Only
              sections matched by active topics flip to{" "}
              <span className="text-emerald-300">ACTIVE</span>; unmatched sections
              stay <span className="text-slate-300">DORMANT</span> with zero polls.
            </p>
          </div>
          <button
            type="button"
            onClick={() => {
              void loadDomainsAndSources();
              if (selectedDomainId) void loadSelectedDomainMap(selectedDomainId);
            }}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${mapLoading ? "animate-spin" : ""}`} />
            Refresh Map
          </button>
        </div>

        {/* Bare Domain Input */}
        <form onSubmit={(e) => void handleMapDomain(e)} className="mt-4 flex flex-wrap gap-2">
          <input
            type="text"
            value={rootDomainInput}
            onChange={(e) => setRootDomainInput(e.target.value)}
            placeholder="Enter bare root domain (e.g. tsmc.com, openai.com)"
            className="min-w-[260px] flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:border-cyan-500 focus:outline-none"
          />
          <button
            type="submit"
            disabled={mappingBusy || !rootDomainInput.trim()}
            className="inline-flex items-center gap-2 rounded-lg bg-cyan-600 px-4 py-2 text-sm font-semibold text-white hover:bg-cyan-500 disabled:opacity-50"
          >
            {mappingBusy ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <Sparkles className="h-4 w-4" />
            )}
            Map Domain
          </button>
        </form>

        {mapError && (
          <div className="mt-3 flex items-center gap-2 rounded-lg border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
            <AlertTriangle className="h-4 w-4 shrink-0 text-rose-400" />
            <span>{mapError}</span>
          </div>
        )}

        {/* Domain Selector + Active Domain Overview */}
        <div className="mt-4 grid gap-4 lg:grid-cols-12">
          <div className="space-y-2 lg:col-span-4">
            <div className="text-xs font-semibold uppercase tracking-wider text-slate-400">
              Mapped Domains ({domains.length})
            </div>
            <div className="max-h-96 space-y-1.5 overflow-y-auto pr-1">
              {domains.length === 0 ? (
                <div className="rounded-lg border border-dashed border-slate-800 p-4 text-xs text-slate-500">
                  No domains visible yet. Map a bare root domain above.
                </div>
              ) : (
                domains.map((dom) => {
                  const selected = dom.id === selectedDomainId;
                  return (
                    <button
                      key={dom.id}
                      type="button"
                      onClick={() => setSelectedDomainId(dom.id)}
                      className={`w-full rounded-lg border p-3 text-left transition ${
                        selected
                          ? "border-cyan-500/60 bg-cyan-500/10"
                          : "border-slate-800 bg-slate-950/60 hover:border-slate-700"
                      }`}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-mono text-sm font-semibold text-slate-100">
                          {dom.root_domain}
                        </span>
                        <span
                          className={`rounded-full border px-2 py-0.5 text-[10px] font-semibold ${mappingStatusBadge(
                            dom.mapping_status
                          )}`}
                        >
                          {dom.mapping_status}
                        </span>
                      </div>
                      <div className="mt-1.5 flex flex-wrap items-center gap-2 text-[11px] text-slate-400">
                        <span>{dom.scope}</span>
                        <span>·</span>
                        <span>{dom.politeness_rpm} rpm</span>
                        {dom.discovered_subdomains.length > 0 && (
                          <>
                            <span>·</span>
                            <span>{dom.discovered_subdomains.length} subdomains</span>
                          </>
                        )}
                      </div>
                    </button>
                  );
                })
              )}
            </div>
          </div>

          <div className="space-y-4 lg:col-span-8">
            {domainMapData ? (
              <>
                {/* Domain Summary & Admin Scope Controls */}
                <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-4">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div>
                      <div className="flex items-center gap-2">
                        <span className="font-mono text-base font-bold text-slate-100">
                          {domainMapData.domain.root_domain}
                        </span>
                        <span
                          className={`rounded-full border px-2 py-0.5 text-[11px] font-semibold ${mappingStatusBadge(
                            domainMapData.domain.mapping_status
                          )}`}
                        >
                          {domainMapData.domain.mapping_status}
                        </span>
                      </div>
                      <div className="mt-1 text-xs text-slate-400">
                        {domainMapData.sections.length} discovered sections ·{" "}
                        <span className="text-emerald-300">
                          {activeSectionCount} ACTIVE
                        </span>{" "}
                        ·{" "}
                        <span className="text-slate-300">
                          {domainMapData.sections.length - activeSectionCount} DORMANT
                        </span>
                      </div>
                    </div>

                    {domainMapData.domain.discovered_subdomains.length > 0 && (
                      <div className="flex flex-wrap gap-1">
                        {domainMapData.domain.discovered_subdomains
                          .slice(0, 6)
                          .map((sub) => (
                            <span
                              key={sub}
                              className="rounded border border-slate-700 bg-slate-900 px-2 py-0.5 font-mono text-[11px] text-slate-300"
                            >
                              {sub}
                            </span>
                          ))}
                      </div>
                    )}
                  </div>

                  {/* Admin Scope Toggle */}
                  <form
                    onSubmit={(e) => void handleUpdateScope(e)}
                    className="mt-3 flex flex-wrap items-end gap-2 border-t border-slate-800 pt-3"
                  >
                    <div>
                      <label className="block text-[11px] font-medium text-slate-400">
                        Scope (Admin)
                      </label>
                      <select
                        value={scopeDraft}
                        onChange={(e) => setScopeDraft(e.target.value as DomainScope)}
                        className="mt-1 rounded-md border border-slate-700 bg-slate-900 px-2.5 py-1 text-xs text-slate-100"
                      >
                        <option value="DOMAIN_RADAR">DOMAIN_RADAR</option>
                        <option value="DEEP_CRAWL">DEEP_CRAWL</option>
                      </select>
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-slate-400">
                        Max Depth
                      </label>
                      <input
                        type="number"
                        min={1}
                        max={8}
                        value={maxDepthDraft}
                        onChange={(e) => setMaxDepthDraft(e.target.value)}
                        className="mt-1 w-20 rounded-md border border-slate-700 bg-slate-900 px-2 py-1 text-xs text-slate-100"
                      />
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-slate-400">
                        Max Pages
                      </label>
                      <input
                        type="number"
                        min={1}
                        max={100000}
                        value={maxPagesDraft}
                        onChange={(e) => setMaxPagesDraft(e.target.value)}
                        className="mt-1 w-24 rounded-md border border-slate-700 bg-slate-900 px-2 py-1 text-xs text-slate-100"
                      />
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-slate-400">
                        Robots Policy
                      </label>
                      <select
                        value={robotsDraft}
                        onChange={(e) =>
                          setRobotsDraft(e.target.value as RobotsPolicy)
                        }
                        className="mt-1 rounded-md border border-slate-700 bg-slate-900 px-2.5 py-1 text-xs text-slate-100"
                      >
                        <option value="RESPECT">RESPECT</option>
                        <option value="ADMIN_ALLOW_OVERRIDE">
                          ADMIN_ALLOW_OVERRIDE
                        </option>
                      </select>
                    </div>
                    <button
                      type="submit"
                      disabled={scopeBusy}
                      className="inline-flex items-center gap-1 rounded-md border border-violet-500/40 bg-violet-500/15 px-3 py-1.5 text-xs font-semibold text-violet-200 hover:bg-violet-500/25 disabled:opacity-50"
                    >
                      <Shield className="h-3.5 w-3.5" />
                      {scopeBusy ? "Updating..." : "Apply Scope"}
                    </button>
                  </form>
                  {scopeMessage && (
                    <p className="mt-2 text-xs text-emerald-300">{scopeMessage}</p>
                  )}
                  {scopeError && (
                    <p className="mt-2 text-xs text-rose-300">{scopeError}</p>
                  )}
                </div>

                {/* Section Filters */}
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-1.5">
                    {(["ALL", "ACTIVE", "DORMANT"] as const).map((state) => (
                      <button
                        key={state}
                        type="button"
                        onClick={() => setSectionStateFilter(state)}
                        className={`rounded-md px-2.5 py-1 text-xs font-medium ${
                          sectionStateFilter === state
                            ? "bg-cyan-600 text-white"
                            : "bg-slate-800 text-slate-300 hover:bg-slate-700"
                        }`}
                      >
                        {state}
                      </button>
                    ))}
                  </div>
                  <div className="relative">
                    <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-slate-500" />
                    <input
                      type="text"
                      value={sectionQuery}
                      onChange={(e) => setSectionQuery(e.target.value)}
                      placeholder="Filter sections..."
                      className="rounded-lg border border-slate-700 bg-slate-950 py-1.5 pl-8 pr-3 text-xs text-slate-200 focus:border-cyan-500 focus:outline-none"
                    />
                  </div>
                </div>

                {/* DomainSection Grid */}
                {filteredSections.length === 0 ? (
                  <div className="rounded-lg border border-dashed border-slate-800 p-6 text-center text-xs text-slate-500">
                    {domainMapData.domain.mapping_status === "MAPPING"
                      ? "Mapping in progress... polling for discovered sections."
                      : "No sections match the current filter."}
                  </div>
                ) : (
                  <div className="grid gap-3 sm:grid-cols-2">
                    {filteredSections.map(({ section, topic_count }) => {
                      const isActive = section.activation_state === "ACTIVE";
                      return (
                        <div
                          key={section.id}
                          className={`rounded-lg border p-3.5 transition ${
                            isActive
                              ? "border-emerald-500/40 bg-emerald-500/5"
                              : "border-slate-800 bg-slate-950/60"
                          }`}
                        >
                          <div className="flex items-start justify-between gap-2">
                            <h3 className="text-sm font-semibold text-slate-100">
                              {section.section_title}
                            </h3>
                            <span
                              className={`shrink-0 rounded-full border px-2 py-0.5 text-[10px] font-bold ${
                                isActive
                                  ? "border-emerald-500/50 bg-emerald-500/20 text-emerald-300"
                                  : "border-slate-700 bg-slate-800 text-slate-400"
                              }`}
                            >
                              {section.activation_state}
                            </span>
                          </div>

                          <div className="mt-1 truncate font-mono text-[11px] text-cyan-300">
                            {section.url_prefix}
                          </div>

                          <div className="mt-2 flex flex-wrap items-center gap-1.5 text-[11px]">
                            <span className="rounded border border-slate-700 bg-slate-900 px-2 py-0.5 text-slate-300">
                              {section.category}
                            </span>
                            <span className="rounded border border-slate-800 bg-slate-900 px-2 py-0.5 text-slate-400">
                              via {section.discovery_origin}
                            </span>
                            <span className="rounded border border-indigo-500/30 bg-indigo-500/10 px-2 py-0.5 font-medium text-indigo-300">
                              {topic_count} topic{topic_count === 1 ? "" : "s"}
                            </span>
                          </div>

                          {section.semantic_summary && (
                            <p className="mt-2 line-clamp-2 text-xs text-slate-400">
                              {section.semantic_summary}
                            </p>
                          )}

                          {section.sample_child_titles.length > 0 && (
                            <div className="mt-2 flex flex-wrap gap-1">
                              {section.sample_child_titles
                                .slice(0, 3)
                                .map((title, i) => (
                                  <span
                                    key={i}
                                    className="max-w-full truncate rounded bg-slate-900 px-1.5 py-0.5 text-[10px] text-slate-400"
                                  >
                                    {title}
                                  </span>
                                ))}
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                )}
              </>
            ) : (
              <div className="rounded-lg border border-dashed border-slate-800 p-8 text-center text-xs text-slate-500">
                Select a domain on the left or map a new bare root domain to
                inspect its semantic section grid.
              </div>
            )}
          </div>
        </div>
      </section>

      {/* ================================================================== */}
      {/* PART B: Live 7-Layer Probe Inspector                               */}
      {/* ================================================================== */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
              <Layers className="h-4 w-4 text-cyan-400" />
              7-Layer Capability Probe Inspector
            </h2>
            <p className="mt-0.5 text-xs text-slate-400">
              Probe any exact URL asynchronously via{" "}
              <code className="text-cyan-300">POST /v1/sources/probe</code> or
              select an existing Source to inspect its L1–L7 waterfall trace.
            </p>
          </div>
        </div>

        <form
          onSubmit={(e) => void handleProbeUrl(e)}
          className="mt-4 grid gap-2 sm:grid-cols-12"
        >
          <input
            type="url"
            required
            value={probeUrl}
            onChange={(e) => setProbeUrl(e.target.value)}
            placeholder="https://news.ycombinator.com/ or feed/page URL"
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:border-cyan-500 focus:outline-none sm:col-span-5"
          />
          <input
            type="text"
            value={probeName}
            onChange={(e) => setProbeName(e.target.value)}
            placeholder="Optional name"
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:border-cyan-500 focus:outline-none sm:col-span-2"
          />
          <select
            value={probeModeHint}
            onChange={(e) =>
              setProbeModeHint(e.target.value as TrackingModeHint)
            }
            className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-2 text-sm text-slate-100 sm:col-span-2"
          >
            <option value="AUTO">AUTO</option>
            <option value="FEED_DISCOVERY">FEED_DISCOVERY</option>
            <option value="PAGE_DIFF">PAGE_DIFF</option>
          </select>
          <input
            type="number"
            min={0}
            max={168}
            value={emitRecentHours}
            onChange={(e) => setEmitRecentHours(e.target.value)}
            title="emit_recent_hours"
            placeholder="Hours"
            className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-2 text-sm text-slate-100 sm:col-span-1"
          />
          <button
            type="submit"
            disabled={probeBusy || !probeUrl.trim()}
            className="inline-flex items-center justify-center gap-1.5 rounded-lg bg-cyan-600 px-3 py-2 text-sm font-semibold text-white hover:bg-cyan-500 disabled:opacity-50 sm:col-span-2"
          >
            {probeBusy ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <Activity className="h-4 w-4" />
            )}
            Run Probe
          </button>
        </form>

        {probeError && (
          <div className="mt-3 flex items-center gap-2 rounded-lg border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
            <AlertTriangle className="h-4 w-4 shrink-0 text-rose-400" />
            <span>{probeError}</span>
          </div>
        )}

        {/* Existing Source selector */}
        <div className="mt-4 flex flex-wrap items-center gap-2">
          <label className="text-xs text-slate-400">Inspect existing source:</label>
          <select
            value={inspectedSource?.id ?? ""}
            onChange={(e) => {
              const found = sources.find((s) => s.id === e.target.value) ?? null;
              setInspectedSource(found);
              setProbeJobId(null);
            }}
            className="max-w-md rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-200"
          >
            <option value="">-- Select a source --</option>
            {sources.map((src) => (
              <option key={src.id} value={src.id}>
                {src.name} ({src.active_method} · {src.status})
              </option>
            ))}
          </select>
        </div>

        {/* Waterfall Trace */}
        {inspectedSource && (
          <div className="mt-4 space-y-3 rounded-lg border border-slate-800 bg-slate-950/80 p-4">
            <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-3">
              <div>
                <div className="flex items-center gap-2">
                  <span className="text-sm font-semibold text-slate-100">
                    {inspectedSource.name}
                  </span>
                  <span className="rounded border border-cyan-500/40 bg-cyan-500/15 px-2 py-0.5 font-mono text-[11px] font-semibold text-cyan-300">
                    {inspectedSource.active_method}
                  </span>
                  <span className="rounded border border-slate-700 bg-slate-800 px-2 py-0.5 text-[11px] text-slate-200">
                    {inspectedSource.tracking_mode}
                  </span>
                  <span
                    className={`rounded-full border px-2 py-0.5 text-[11px] font-semibold ${
                      inspectedSource.status === "HEALTHY"
                        ? "border-emerald-500/40 bg-emerald-500/15 text-emerald-300"
                        : inspectedSource.status === "PROBING"
                          ? "border-amber-500/40 bg-amber-500/15 text-amber-300"
                          : "border-rose-500/40 bg-rose-500/15 text-rose-300"
                    }`}
                  >
                    {inspectedSource.status}
                  </span>
                </div>
                <div className="mt-1 font-mono text-xs text-slate-500">
                  {inspectedSource.canonical_base_url}
                  {probeJobId ? ` · job:${probeJobId.slice(0, 8)}` : ""}
                </div>
              </div>
              {inspectedSource.status === "PROBING" && (
                <span className="inline-flex items-center gap-1.5 text-xs text-amber-300">
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                  Waiting for probe_worker...
                </span>
              )}
            </div>

            <div className="space-y-2">
              {ALL_DETECTION_LAYERS.map((layerDef) => {
                const attempt = attemptByLayer.get(layerDef.key);
                const isSelected = inspectedSource.active_method === layerDef.key;

                return (
                  <div
                    key={layerDef.key}
                    className={`flex flex-wrap items-center justify-between gap-2 rounded-lg border px-3 py-2.5 text-xs ${
                      isSelected
                        ? "border-emerald-500/50 bg-emerald-500/10"
                        : attempt
                          ? attempt.succeeded
                            ? "border-cyan-500/30 bg-cyan-500/5"
                            : "border-slate-800 bg-slate-900/60"
                          : "border-slate-800/60 bg-slate-950/40 opacity-60"
                    }`}
                  >
                    <div className="flex items-center gap-2.5">
                      <span className="w-7 rounded bg-slate-800 px-1.5 py-0.5 text-center font-mono text-[10px] font-bold text-slate-300">
                        {layerDef.tier}
                      </span>
                      {attempt ? (
                        attempt.succeeded ? (
                          <CheckCircle2 className="h-4 w-4 text-emerald-400" />
                        ) : (
                          <XCircle className="h-4 w-4 text-rose-400" />
                        )
                      ) : (
                        <Clock className="h-4 w-4 text-slate-600" />
                      )}
                      <div>
                        <div className="flex items-center gap-2">
                          <span className="font-mono font-semibold text-slate-100">
                            {layerDef.key}
                          </span>
                          {isSelected && (
                            <span className="rounded bg-emerald-500/20 px-1.5 py-0.5 text-[10px] font-bold text-emerald-300">
                              SELECTED
                            </span>
                          )}
                        </div>
                        <div className="text-[11px] text-slate-400">
                          {attempt?.reason || layerDef.description}
                        </div>
                      </div>
                    </div>

                    <div className="flex items-center gap-3 font-mono text-[11px] text-slate-400">
                      {attempt?.status_code != null && (
                        <span className="rounded bg-slate-800 px-2 py-0.5 text-slate-200">
                          HTTP {attempt.status_code}
                        </span>
                      )}
                      {attempt ? (
                        <span>{attempt.latency_ms} ms</span>
                      ) : (
                        <span className="text-slate-600">not attempted</span>
                      )}
                    </div>
                  </div>
                );
              })}
            </div>
          </div>
        )}
      </section>
    </div>
  );
}
