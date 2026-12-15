import { useMemo, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import {
  AlertTriangle,
  Clock,
  Globe,
  Loader2,
  RefreshCw,
  Search,
  Shield,
  ShieldAlert,
  Sparkles,
} from "lucide-react";
import {
  ApiError,
  backfillDomain,
  mapDomain,
  updateDomainScope,
  type Domain,
  type DomainScope,
  type DomainSectionMapItem,
  type RobotsPolicy,
} from "../lib/api";
import {
  queryKeys,
  useDomainMapQuery,
  useDomainsQuery,
  useSourcesQuery,
} from "../lib/queries";
import { ProbeInspectorPanel } from "./domains/ProbeInspectorPanel";
import { Badge, Button, Card, Input, Select } from "./ui/primitives";

interface DomainMapAndProbeInspectorProps {
  apiKey: string;
}

const EMPTY_DOMAINS: Domain[] = [];

function mappingStatusTone(
  status: Domain["mapping_status"]
): "success" | "warn" | "danger" | "neutral" {
  switch (status) {
    case "MAPPED":
      return "success";
    case "MAPPING":
      return "warn";
    case "FAILED":
      return "danger";
    default:
      return "neutral";
  }
}

function formatQueryError(err: unknown, fallback: string): string {
  if (err instanceof ApiError) {
    return `${err.status}: ${err.detail}`;
  }
  return fallback;
}

export function DomainMapAndProbeInspector({
  apiKey,
}: DomainMapAndProbeInspectorProps) {
  const queryClient = useQueryClient();

  // Part A: Semantic Domain Map state
  const [rootDomainInput, setRootDomainInput] = useState("");
  const [domainLookbackInput, setDomainLookbackInput] = useState("24");
  const [mappingBusy, setMappingBusy] = useState(false);
  const [selectedDomainId, setSelectedDomainId] = useState<string>("");
  const [mapActionError, setMapActionError] = useState<string | null>(null);
  const [sectionStateFilter, setSectionStateFilter] = useState<
    "ALL" | "ACTIVE" | "DORMANT"
  >("ALL");
  const [sectionQuery, setSectionQuery] = useState("");

  // Admin scope form drafts — guarded by draftDomainId + isDraftDirty so
  // background 2-second status polling never clobbers user typing.
  const [draftDomainId, setDraftDomainId] = useState<string>("");
  const [isDraftDirty, setIsDraftDirty] = useState(false);
  const [scopeDraft, setScopeDraft] = useState<DomainScope>("DOMAIN_RADAR");
  const [maxDepthDraft, setMaxDepthDraft] = useState("3");
  const [maxPagesDraft, setMaxPagesDraft] = useState("500");
  const [robotsDraft, setRobotsDraft] = useState<RobotsPolicy>("RESPECT");
  const [domainLookbackDraft, setDomainLookbackDraft] = useState("24");
  const [scopeMessage, setScopeMessage] = useState<string | null>(null);
  const [scopeError, setScopeError] = useState<string | null>(null);
  const [scopeBusy, setScopeBusy] = useState(false);
  const [backfillBusy, setBackfillBusy] = useState(false);

  // TanStack Query hooks (no refetch storms on domain selection)
  const domainsQuery = useDomainsQuery(apiKey);
  const sourcesQuery = useSourcesQuery(apiKey);

  const domains = domainsQuery.data ?? EMPTY_DOMAINS;
  const sources = sourcesQuery.data ?? [];

  const effectiveDomainId = selectedDomainId || domains[0]?.id || "";

  const cachedMap = queryClient.getQueryData<{
    domain: Domain;
    sections: DomainSectionMapItem[];
  }>(queryKeys.domainMap(apiKey, effectiveDomainId || null));
  const selectedDomainSummary = domains.find((d) => d.id === effectiveDomainId);
  const activeMappingStatus =
    cachedMap?.domain.mapping_status ?? selectedDomainSummary?.mapping_status;
  const mapRefetchInterval: number | false =
    activeMappingStatus === "UNMAPPED" || activeMappingStatus === "MAPPING"
      ? 2000
      : false;

  const domainMapQuery = useDomainMapQuery(
    apiKey,
    effectiveDomainId || null,
    mapRefetchInterval
  );

  const domainMapData = domainMapQuery.data ?? null;
  const loadedDomain = domainMapData?.domain ?? null;

  // Derived display values for the admin scope form:
  // Only read from draft state when the user has actively edited the current domain.
  const usingDraft = Boolean(
    loadedDomain && isDraftDirty && draftDomainId === loadedDomain.id
  );
  const displayedScope: DomainScope = usingDraft
    ? scopeDraft
    : (loadedDomain?.scope ?? "DOMAIN_RADAR");
  const displayedMaxDepth: string = usingDraft
    ? maxDepthDraft
    : String(loadedDomain?.max_depth ?? 3);
  const displayedMaxPages: string = usingDraft
    ? maxPagesDraft
    : String(loadedDomain?.max_pages ?? 500);
  const displayedRobots: RobotsPolicy = usingDraft
    ? robotsDraft
    : (loadedDomain?.robots_policy ?? "RESPECT");
  const displayedLookback: string = usingDraft
    ? domainLookbackDraft
    : String(loadedDomain?.emit_recent_hours ?? 24);

  const patchScopeDraft = (
    updates: Partial<{
      scope: DomainScope;
      maxDepth: string;
      maxPages: string;
      robots: RobotsPolicy;
      lookback: string;
    }>
  ) => {
    if (!loadedDomain) return;
    const baseScope = usingDraft ? scopeDraft : loadedDomain.scope;
    const baseMaxDepth = usingDraft
      ? maxDepthDraft
      : String(loadedDomain.max_depth);
    const baseMaxPages = usingDraft
      ? maxPagesDraft
      : String(loadedDomain.max_pages);
    const baseRobots = usingDraft ? robotsDraft : loadedDomain.robots_policy;
    const baseLookback = usingDraft
      ? domainLookbackDraft
      : String(loadedDomain.emit_recent_hours);

    setDraftDomainId(loadedDomain.id);
    setIsDraftDirty(true);
    setScopeDraft(updates.scope ?? baseScope);
    setMaxDepthDraft(updates.maxDepth ?? baseMaxDepth);
    setMaxPagesDraft(updates.maxPages ?? baseMaxPages);
    setRobotsDraft(updates.robots ?? baseRobots);
    setDomainLookbackDraft(updates.lookback ?? baseLookback);
  };

  const handleSelectDomain = (domainId: string) => {
    setSelectedDomainId(domainId);
    setDraftDomainId(domainId);
    setIsDraftDirty(false);
    setScopeMessage(null);
    setScopeError(null);
  };

  const mapError =
    mapActionError ??
    (domainsQuery.error
      ? formatQueryError(domainsQuery.error, "Failed to load domains")
      : domainMapQuery.error
        ? formatQueryError(domainMapQuery.error, "Failed to load domain map")
        : null);

  const mapLoading = domainMapQuery.isFetching || domainsQuery.isFetching;

  const handleMapDomain = async (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = rootDomainInput.trim();
    if (!cleaned) return;
    setMappingBusy(true);
    setMapActionError(null);
    try {
      const parsedLookback = Number.parseInt(domainLookbackInput, 10);
      const lookbackHours = Number.isNaN(parsedLookback)
        ? 24
        : Math.max(0, Math.min(720, parsedLookback));
      const res = await mapDomain(cleaned, lookbackHours);
      setRootDomainInput("");
      queryClient.setQueryData<Domain[]>(queryKeys.domains(apiKey), (prev) => {
        const without = (prev ?? []).filter((d) => d.id !== res.domain.id);
        return [res.domain, ...without];
      });
      handleSelectDomain(res.domain.id);
      await queryClient.invalidateQueries({
        queryKey: queryKeys.domainMap(apiKey, res.domain.id),
      });
    } catch (err) {
      setMapActionError(formatQueryError(err, "Failed to map domain"));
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
      const parsedLookback = Number.parseInt(displayedLookback, 10);
      const lookbackHours = Number.isNaN(parsedLookback)
        ? 24
        : Math.max(0, Math.min(720, parsedLookback));
      const res = await updateDomainScope(domainMapData.domain.id, {
        scope: displayedScope,
        max_depth: Number.parseInt(displayedMaxDepth, 10) || 3,
        max_pages: Number.parseInt(displayedMaxPages, 10) || 500,
        robots_policy: displayedRobots,
        emit_recent_hours: lookbackHours,
      });
      queryClient.setQueryData<{
        domain: Domain;
        sections: DomainSectionMapItem[];
      }>(queryKeys.domainMap(apiKey, res.domain.id), (prev) =>
        prev ? { ...prev, domain: res.domain } : prev
      );
      queryClient.setQueryData<Domain[]>(queryKeys.domains(apiKey), (prev) =>
        prev ? prev.map((d) => (d.id === res.domain.id ? res.domain : d)) : prev
      );
      setDraftDomainId(res.domain.id);
      setIsDraftDirty(false);
      setScopeMessage("Domain scope, crawl limits & lookback updated.");
    } catch (err) {
      setScopeError(formatQueryError(err, "Failed to update domain scope"));
    } finally {
      setScopeBusy(false);
    }
  };

  const handleBackfillDomain = async () => {
    if (!domainMapData) return;
    setBackfillBusy(true);
    setScopeError(null);
    setScopeMessage(null);
    try {
      const parsedLookback = Number.parseInt(displayedLookback, 10);
      const lookbackHours = Number.isNaN(parsedLookback)
        ? 24
        : Math.max(0, Math.min(720, parsedLookback));
      const res = await backfillDomain(domainMapData.domain.id, lookbackHours);
      queryClient.setQueryData<{
        domain: Domain;
        sections: DomainSectionMapItem[];
      }>(queryKeys.domainMap(apiKey, res.domain.id), (prev) =>
        prev ? { ...prev, domain: res.domain } : prev
      );
      queryClient.setQueryData<Domain[]>(queryKeys.domains(apiKey), (prev) =>
        prev ? prev.map((d) => (d.id === res.domain.id ? res.domain : d)) : prev
      );
      setDraftDomainId(res.domain.id);
      setIsDraftDirty(false);
      setScopeMessage(
        `Backfill queued for past ${lookbackHours}h across ${res.affected_source_ids.length} active source(s).`
      );
    } catch (err) {
      setScopeError(formatQueryError(err, "Failed to queue domain backfill"));
    } finally {
      setBackfillBusy(false);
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

  if (!apiKey) {
    return (
      <Card className="mx-auto max-w-xl p-10 text-center">
        <ShieldAlert className="mx-auto mb-3 h-9 w-9 text-amber-500" />
        <h2 className="text-lg font-semibold text-zinc-950">
          API Key Required for Domain Mapping &amp; Probe Inspector
        </h2>
        <p className="mt-2 text-sm text-zinc-600">
          Enter your Bearer API key in the top bar to map domains and run
          7-layer source probes.
        </p>
      </Card>
    );
  }

  return (
    <div className="space-y-8">
      {/* ================================================================== */}
      {/* PART A: Semantic Domain Map                                        */}
      {/* ================================================================== */}
      <Card className="p-6 sm:p-8">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="flex items-center gap-2 text-xl font-semibold tracking-tight text-zinc-950">
              <Globe className="h-4 w-4 text-zinc-700" />
              Semantic Domain Map &amp; Zero-Waste Section Grid
            </h2>
            <p className="mt-1 text-sm text-zinc-600">
              Map a bare root domain once to discover parent sections. Only
              sections matched by active topics flip to{" "}
              <span className="font-medium text-emerald-700">ACTIVE</span>;
              unmatched sections stay{" "}
              <span className="font-medium text-zinc-700">DORMANT</span> with
              zero polls.
            </p>
          </div>
          <Button
            type="button"
            variant="secondary"
            size="md"
            onClick={() => {
              setMapActionError(null);
              void domainsQuery.refetch();
              void sourcesQuery.refetch();
              if (effectiveDomainId) void domainMapQuery.refetch();
            }}
          >
            <RefreshCw className={`h-3.5 w-3.5 ${mapLoading ? "animate-spin" : ""}`} />
            Refresh Map
          </Button>
        </div>

        {/* Bare Domain Input */}
        <form onSubmit={(e) => void handleMapDomain(e)} className="mt-6 flex flex-wrap items-center gap-3">
          <Input
            type="text"
            value={rootDomainInput}
            onChange={(e) => setRootDomainInput(e.target.value)}
            placeholder="Enter bare root domain (e.g. tsmc.com, openai.com)"
            className="min-w-0 flex-1 basis-60 px-4 py-3 text-sm"
          />
          <label className="flex items-center gap-2 rounded-2xl border border-zinc-200 bg-zinc-50 px-3.5 py-2 text-xs text-zinc-600">
            <Clock className="h-3.5 w-3.5 text-zinc-500" />
            <span>Lookback (hrs)</span>
            <Input
              type="number"
              min={0}
              max={720}
              value={domainLookbackInput}
              onChange={(e) => setDomainLookbackInput(e.target.value)}
              title="Initial lookback window in hours (0-720)"
              className="w-16 rounded-xl bg-white px-2 py-1 text-center"
            />
          </label>
          <Button
            type="submit"
            variant="primary"
            size="lg"
            disabled={mappingBusy || !rootDomainInput.trim()}
            className="py-3"
          >
            {mappingBusy ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <Sparkles className="h-4 w-4" />
            )}
            Map Domain
          </Button>
        </form>

        {mapError && (
          <div className="mt-4 flex items-center gap-2 rounded-2xl border border-rose-200 bg-rose-50 px-4 py-3 text-xs text-rose-700">
            <AlertTriangle className="h-4 w-4 shrink-0 text-rose-600" />
            <span>{mapError}</span>
          </div>
        )}

        {/* Domain Selector + Active Domain Overview */}
        <div className="mt-6 grid gap-6 lg:grid-cols-12">
          <div className="min-w-0 space-y-3 lg:col-span-4">
            <div className="text-xs font-medium uppercase tracking-wider text-zinc-500">
              Mapped Domains ({domains.length})
            </div>
            <div className="max-h-[28rem] space-y-2 overflow-y-auto pr-1">
              {domains.length === 0 ? (
                <div className="rounded-2xl border border-dashed border-zinc-200 bg-zinc-50/70 p-6 text-center text-xs text-zinc-500">
                  No domains visible yet. Map a bare root domain above.
                </div>
              ) : (
                domains.map((dom) => {
                  const selected = dom.id === effectiveDomainId;
                  return (
                    <button
                      key={dom.id}
                      type="button"
                      onClick={() => handleSelectDomain(dom.id)}
                      className={`w-full rounded-2xl border p-3.5 text-left transition ${
                        selected
                          ? "border-zinc-900 bg-zinc-50 shadow-xs"
                          : "border-zinc-200 bg-white hover:border-zinc-300 hover:bg-zinc-50/70"
                      }`}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-mono text-sm font-semibold text-zinc-950">
                          {dom.root_domain}
                        </span>
                        <Badge
                          tone={mappingStatusTone(dom.mapping_status)}
                          className="text-[10px] font-semibold"
                        >
                          {dom.mapping_status}
                        </Badge>
                      </div>
                      <div className="mt-1.5 flex flex-wrap items-center gap-2 text-[11px] text-zinc-500">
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

          <div className="min-w-0 space-y-5 lg:col-span-8">
            {domainMapData ? (
              <>
                {/* Domain Summary & Admin Scope Controls */}
                <div className="rounded-2xl border border-zinc-200 bg-zinc-50/70 p-5">
                  <div className="flex flex-wrap items-center justify-between gap-3">
                    <div>
                      <div className="flex items-center gap-2.5">
                        <span className="font-mono text-base font-semibold text-zinc-950">
                          {domainMapData.domain.root_domain}
                        </span>
                        <Badge
                          tone={mappingStatusTone(domainMapData.domain.mapping_status)}
                          className="font-semibold"
                        >
                          {domainMapData.domain.mapping_status}
                        </Badge>
                      </div>
                      <div className="mt-1.5 text-xs text-zinc-600">
                        {domainMapData.sections.length} discovered sections ·{" "}
                        <span className="font-medium text-emerald-700">
                          {activeSectionCount} ACTIVE
                        </span>{" "}
                        ·{" "}
                        <span className="text-zinc-700">
                          {domainMapData.sections.length - activeSectionCount} DORMANT
                        </span>
                      </div>
                    </div>

                    {domainMapData.domain.discovered_subdomains.length > 0 && (
                      <div className="flex flex-wrap gap-1.5">
                        {domainMapData.domain.discovered_subdomains
                          .slice(0, 6)
                          .map((sub) => (
                            <Badge key={sub} tone="neutral" className="font-mono">
                              {sub}
                            </Badge>
                          ))}
                      </div>
                    )}
                  </div>

                  {/* Admin Scope Toggle */}
                  <form
                    onSubmit={(e) => void handleUpdateScope(e)}
                    className="mt-4 flex flex-wrap items-end gap-3 border-t border-zinc-200 pt-4"
                  >
                    <div>
                      <label className="block text-[11px] font-medium text-zinc-600">
                        Scope (Admin)
                      </label>
                      <Select
                        value={displayedScope}
                        onChange={(e) =>
                          patchScopeDraft({ scope: e.target.value as DomainScope })
                        }
                        className="mt-1 py-1.5"
                      >
                        <option value="DOMAIN_RADAR">DOMAIN_RADAR</option>
                        <option value="DEEP_CRAWL">DEEP_CRAWL</option>
                      </Select>
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-zinc-600">
                        Max Depth
                      </label>
                      <Input
                        type="number"
                        min={1}
                        max={8}
                        value={displayedMaxDepth}
                        onChange={(e) =>
                          patchScopeDraft({ maxDepth: e.target.value })
                        }
                        className="mt-1 w-20 px-2.5 py-1.5"
                      />
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-zinc-600">
                        Max Pages
                      </label>
                      <Input
                        type="number"
                        min={1}
                        max={50000}
                        value={displayedMaxPages}
                        onChange={(e) =>
                          patchScopeDraft({ maxPages: e.target.value })
                        }
                        className="mt-1 w-24 px-2.5 py-1.5"
                      />
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-zinc-600">
                        Lookback (hrs)
                      </label>
                      <Input
                        type="number"
                        min={0}
                        max={720}
                        value={displayedLookback}
                        onChange={(e) =>
                          patchScopeDraft({ lookback: e.target.value })
                        }
                        className="mt-1 w-20 px-2.5 py-1.5"
                      />
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-zinc-600">
                        Robots Policy
                      </label>
                      <Select
                        value={displayedRobots}
                        onChange={(e) =>
                          patchScopeDraft({
                            robots: e.target.value as RobotsPolicy,
                          })
                        }
                        className="mt-1 py-1.5"
                      >
                        <option value="RESPECT">RESPECT</option>
                        <option value="ADMIN_ALLOW_OVERRIDE">
                          ADMIN_ALLOW_OVERRIDE
                        </option>
                      </Select>
                    </div>
                    <Button
                      type="submit"
                      variant="primary"
                      size="sm"
                      disabled={scopeBusy}
                    >
                      <Shield className="h-3.5 w-3.5" />
                      {scopeBusy ? "Updating..." : "Apply Scope"}
                    </Button>
                    <Button
                      type="button"
                      variant="secondary"
                      size="sm"
                      disabled={backfillBusy}
                      onClick={() => void handleBackfillDomain()}
                    >
                      <Clock className="h-3.5 w-3.5" />
                      {backfillBusy
                        ? "Backfilling..."
                        : `Backfill Past ${displayedLookback || "0"}h`}
                    </Button>
                  </form>
                  {scopeMessage && (
                    <p className="mt-3 text-xs text-emerald-700">{scopeMessage}</p>
                  )}
                  {scopeError && (
                    <p className="mt-3 text-xs text-rose-700">{scopeError}</p>
                  )}
                </div>

                {/* Section Filters */}
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <div className="inline-flex items-center gap-1 rounded-full border border-zinc-200 bg-zinc-100 p-1">
                    {(["ALL", "ACTIVE", "DORMANT"] as const).map((state) => (
                      <button
                        key={state}
                        type="button"
                        onClick={() => setSectionStateFilter(state)}
                        className={`rounded-full px-3 py-1 text-xs font-medium transition ${
                          sectionStateFilter === state
                            ? "bg-white text-zinc-950 shadow-sm"
                            : "text-zinc-600 hover:text-zinc-950"
                        }`}
                      >
                        {state}
                      </button>
                    ))}
                  </div>
                  <div className="relative">
                    <Search className="pointer-events-none absolute left-3 top-2 h-3.5 w-3.5 text-zinc-400" />
                    <Input
                      type="text"
                      value={sectionQuery}
                      onChange={(e) => setSectionQuery(e.target.value)}
                      placeholder="Filter sections..."
                      className="w-auto rounded-full py-1.5 pl-8 pr-3.5"
                    />
                  </div>
                </div>

                {/* DomainSection Grid */}
                {filteredSections.length === 0 ? (
                  <div className="rounded-2xl border border-dashed border-zinc-200 bg-zinc-50/70 p-8 text-center text-xs text-zinc-500">
                    {domainMapData.domain.mapping_status === "MAPPING"
                      ? "Mapping in progress... polling for discovered sections."
                      : "No sections match the current filter."}
                  </div>
                ) : (
                  <div className="grid gap-3.5 sm:grid-cols-2">
                    {filteredSections.map(({ section, topic_count }) => {
                      const isActive = section.activation_state === "ACTIVE";
                      return (
                        <div
                          key={section.id}
                          className={`rounded-2xl border p-4 transition ${
                            isActive
                              ? "border-emerald-200 bg-emerald-50/70"
                              : "border-zinc-200 bg-white"
                          }`}
                        >
                          <div className="flex items-start justify-between gap-2">
                            <h3 className="text-sm font-semibold text-zinc-950">
                              {section.section_title}
                            </h3>
                            <Badge
                              tone={isActive ? "success" : "neutral"}
                              className="shrink-0 text-[10px] font-semibold"
                            >
                              {section.activation_state}
                            </Badge>
                          </div>

                          <div className="mt-1.5 truncate font-mono text-[11px] text-sky-700">
                            {section.url_prefix}
                          </div>

                          <div className="mt-2.5 flex flex-wrap items-center gap-1.5 text-[11px]">
                            <Badge tone="neutral">{section.category}</Badge>
                            <Badge tone="neutral" className="text-zinc-600">
                              via {section.discovery_origin}
                            </Badge>
                            <Badge tone="info">
                              {topic_count} topic{topic_count === 1 ? "" : "s"}
                            </Badge>
                          </div>

                          {section.semantic_summary && (
                            <p className="mt-2.5 line-clamp-2 text-xs text-zinc-600">
                              {section.semantic_summary}
                            </p>
                          )}

                          {section.sample_child_titles.length > 0 && (
                            <div className="mt-2.5 flex flex-wrap gap-1.5">
                              {section.sample_child_titles
                                .slice(0, 3)
                                .map((title, i) => (
                                  <Badge
                                    key={i}
                                    tone="neutral"
                                    className="max-w-full truncate text-[10px] text-zinc-600"
                                  >
                                    {title}
                                  </Badge>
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
              <div className="rounded-2xl border border-dashed border-zinc-200 bg-zinc-50/70 p-10 text-center text-xs text-zinc-500">
                Select a domain on the left or map a new bare root domain to
                inspect its semantic section grid.
              </div>
            )}
          </div>
        </div>
      </Card>

      {/* ================================================================== */}
      {/* PART B: Live 7-Layer Probe Inspector                               */}
      {/* ================================================================== */}
      <ProbeInspectorPanel apiKey={apiKey} sources={sources} />
    </div>
  );
}
