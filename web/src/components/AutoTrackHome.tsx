import { useEffect, useMemo, useState } from "react";
import { useQueries, useQueryClient } from "@tanstack/react-query";
import {
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  ChevronUp,
  Globe,
  History,
  Loader2,
  Newspaper,
  Plus,
  ShieldCheck,
  SlidersHorizontal,
  Sparkles,
  X,
} from "lucide-react";
import {
  addTopicSubscription,
  ApiError,
  getTopic,
  probeSource,
  trackTarget,
  type Topic,
  type TopicSensitivity,
  type TrackingModeHint,
} from "../lib/api";
import {
  queryKeys,
  useDomainsQuery,
  useManagerStatusQuery,
  useSourcesQuery,
  useTopicsQuery,
} from "../lib/queries";
import {
  extractSiteName,
  friendlySourceStatus,
  TopicDetailModal,
} from "./TopicDetailModal";
import { Badge, Switch } from "./ui/primitives";

interface AutoTrackHomeProps {
  apiKey: string;
  updatesCount?: number;
  onOpenUpdatesTab?: () => void;
  onOpenSourcesTab?: () => void;
}

const LOOKBACK_PRESETS = [
  { label: "New only", hours: 0 },
  { label: "Last 24h", hours: 24 },
  { label: "Last 3 days", hours: 72 },
  { label: "Last 7 days", hours: 168 },
];

function splitCsv(val: string): string[] {
  return val
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

function splitSources(val: string): string[] {
  return val
    .split(/[\n,]+/)
    .map((s) => s.trim())
    .filter(Boolean);
}

function normalizeUrl(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return "";
  return /^https?:\/\//i.test(trimmed) ? trimmed : `https://${trimmed}`;
}

export function AutoTrackHome({
  apiKey,
  updatesCount = 0,
  onOpenUpdatesTab,
  onOpenSourcesTab,
}: AutoTrackHomeProps) {
  const queryClient = useQueryClient();

  // Core inputs
  const [prompt, setPrompt] = useState("");
  const [sourceInput, setSourceInput] = useState("");
  const [extraSources, setExtraSources] = useState<string[]>([]);
  const [lookbackHours, setLookbackHours] = useState<number>(24);
  const [autoDiscoverDomain, setAutoDiscoverDomain] = useState(false);

  // Collapsible optional controls
  const [showOptions, setShowOptions] = useState(false);
  const [customName, setCustomName] = useState("");
  const [keywordsText, setKeywordsText] = useState("");
  const [negativeKeywordsText, setNegativeKeywordsText] = useState("");
  const [sensitivity, setSensitivity] = useState<TopicSensitivity>("balanced");
  const [trackingMode, setTrackingMode] = useState<TrackingModeHint>("AUTO");

  // UI state
  const [launching, setLaunching] = useState(false);
  const [launchStep, setLaunchStep] = useState<string | null>(null);
  const [bannerError, setBannerError] = useState<string | null>(null);
  const [bannerSuccess, setBannerSuccess] = useState<string | null>(null);
  const [selectedTopicId, setSelectedTopicId] = useState<string | null>(null);

  const topicsQuery = useTopicsQuery(apiKey);
  const sourcesQuery = useSourcesQuery(apiKey);
  const domainsQuery = useDomainsQuery(apiKey);
  const managerQuery = useManagerStatusQuery(apiKey);

  const topics = useMemo(() => topicsQuery.data ?? [], [topicsQuery.data]);
  const sources = useMemo(() => sourcesQuery.data ?? [], [sourcesQuery.data]);
  const domains = useMemo(() => domainsQuery.data ?? [], [domainsQuery.data]);

  const selectedTopic: Topic | null = useMemo(
    () => topics.find((t) => t.id === selectedTopicId) ?? null,
    [topics, selectedTopicId]
  );

  // Fetch linked sources per topic so users see how many websites each topic watches
  const topicDetailQueries = useQueries({
    queries: topics.slice(0, 12).map((t) => ({
      queryKey: ["topicDetail", apiKey, t.id],
      queryFn: () => getTopic(t.id),
      staleTime: 15_000,
    })),
  });

  const sourceCountByTopicId = useMemo(() => {
    const map = new Map<string, number>();
    topics.slice(0, 12).forEach((t, idx) => {
      const subs = topicDetailQueries[idx]?.data?.subscriptions ?? [];
      map.set(t.id, subs.length);
    });
    return map;
  }, [topics, topicDetailQueries]);

  // Auto-poll while websites are still being checked
  const hasInFlightWork = useMemo(
    () =>
      sources.some((s) => s.status === "PROBING") ||
      domains.some((d) => d.mapping_status === "UNMAPPED" || d.mapping_status === "MAPPING"),
    [sources, domains]
  );

  useEffect(() => {
    if (!hasInFlightWork) return;
    const timer = window.setInterval(() => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) });
      void queryClient.invalidateQueries({ queryKey: queryKeys.domains(apiKey) });
    }, 3000);
    return () => window.clearInterval(timer);
  }, [apiKey, hasInFlightWork, queryClient]);

  const addSourceChip = () => {
    const entries = splitSources(sourceInput);
    if (entries.length === 0) return;
    setExtraSources((prev) => Array.from(new Set([...prev, ...entries])));
    setSourceInput("");
  };

  const removeSourceChip = (target: string) => {
    setExtraSources((prev) => prev.filter((item) => item !== target));
  };

  const handleAutoTrack = async (e: React.FormEvent) => {
    e.preventDefault();
    setBannerError(null);
    setBannerSuccess(null);

    const cleanedPrompt = prompt.trim();
    const allSources = Array.from(
      new Set([...extraSources, ...splitSources(sourceInput)])
    );

    if (!cleanedPrompt || allSources.length === 0) {
      setBannerError("Please enter what you want to watch and at least one website.");
      return;
    }

    const safeLookback = Math.max(0, Math.min(720, Math.round(Number(lookbackHours) || 0)));
    setLaunching(true);
    try {
      setLaunchStep(
        allSources.length > 1
          ? `Setting up ${allSources.length} websites...`
          : "Setting up your tracker..."
      );

      const primaryTarget = allSources[0];
      const res = await trackTarget({
        prompt: cleanedPrompt,
        target: primaryTarget,
        lookback_hours: safeLookback,
        mode: autoDiscoverDomain ? "DOMAIN_MAP" : "AUTO",
        name: customName.trim() || null,
        keywords: splitCsv(keywordsText),
        negative_keywords: splitCsv(negativeKeywordsText),
        sensitivity,
        tracking_mode_hint: trackingMode,
      });

      // Attach any additional websites to the same topic
      for (const extra of allSources.slice(1)) {
        const url = normalizeUrl(extra);
        const probed = await probeSource({
          url,
          name: extractSiteName(url),
          tracking_mode_hint: trackingMode,
          emit_recent_hours: safeLookback,
        });
        await addTopicSubscription(res.topic.id, { source_id: probed.source.id });
      }

      const siteNames = allSources.map(extractSiteName).join(", ");
      setBannerSuccess(`Now tracking "${res.topic.name}" across ${siteNames}.`);

      setPrompt("");
      setSourceInput("");
      setExtraSources([]);
      setCustomName("");
      setKeywordsText("");
      setNegativeKeywordsText("");

      await Promise.all([
        queryClient.invalidateQueries({ queryKey: queryKeys.topics(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.domains(apiKey) }),
        queryClient.invalidateQueries({ queryKey: ["homeEvents", apiKey] }),
      ]);
    } catch (err) {
      setBannerError(
        err instanceof ApiError
          ? err.detail
          : err instanceof Error
            ? err.message
            : "Could not start tracking"
      );
    } finally {
      setLaunching(false);
      setLaunchStep(null);
    }
  };

  const checkingCount = sources.filter((s) => s.status === "PROBING").length;
  const managerSnap = managerQuery.data;

  return (
    <div className="space-y-8">
      {/* 1. Main Start Tracking Card */}
      <section className="rounded-3xl border border-zinc-200/90 bg-white p-6 shadow-sm sm:p-8">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="text-xl font-semibold tracking-tight text-zinc-950">
              What do you want to track?
            </h2>
            <p className="mt-1 text-sm text-zinc-500">
              Describe what matters to you and add one or more websites. We&apos;ll watch them
              automatically and show updates here.
            </p>
          </div>
          {launching ? (
            <span className="inline-flex items-center gap-2 rounded-full border border-sky-200 bg-sky-50 px-3 py-1 text-xs font-medium text-sky-700">
              <Loader2 className="h-3.5 w-3.5 animate-spin" />
              {launchStep ?? "Setting up..."}
            </span>
          ) : (
            checkingCount > 0 && (
              <span className="inline-flex items-center gap-2 rounded-full border border-zinc-200 bg-zinc-50 px-3 py-1 text-xs text-zinc-600">
                Checking {checkingCount} website{checkingCount > 1 ? "s" : ""}...
              </span>
            )
          )}
        </div>

        <form onSubmit={handleAutoTrack} className="mt-6 space-y-4">
          <div className="grid gap-4 md:grid-cols-12">
            <div className="min-w-0 md:col-span-6">
              <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                What to watch for
              </label>
              <input
                type="text"
                value={prompt}
                onChange={(e) => setPrompt(e.target.value)}
                placeholder="e.g. Track updates about Google Nano Banana model or new releases"
                required
                className="w-full rounded-2xl border border-zinc-200 bg-zinc-50/70 px-4 py-3 text-sm text-zinc-950 placeholder:text-zinc-400 transition focus:border-zinc-400 focus:bg-white focus:outline-none"
              />
            </div>

            <div className="min-w-0 md:col-span-6">
              <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                Websites to watch (add one or multiple)
              </label>
              <div className="flex gap-2">
                <input
                  type="text"
                  value={sourceInput}
                  onChange={(e) => setSourceInput(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && sourceInput.trim() && extraSources.length > 0) {
                      e.preventDefault();
                      addSourceChip();
                    }
                  }}
                  placeholder="e.g. openai.com, news.ycombinator.com"
                  required={extraSources.length === 0}
                  className="min-w-0 flex-1 rounded-2xl border border-zinc-200 bg-zinc-50/70 px-4 py-3 text-sm text-zinc-950 placeholder:text-zinc-400 transition focus:border-zinc-400 focus:bg-white focus:outline-none"
                />
                <button
                  type="button"
                  onClick={addSourceChip}
                  disabled={!sourceInput.trim()}
                  className="inline-flex shrink-0 items-center gap-1 rounded-2xl border border-zinc-200 bg-white px-3.5 py-2.5 text-xs font-medium text-zinc-700 transition hover:bg-zinc-50 disabled:opacity-45 cursor-pointer"
                >
                  <Plus className="h-3.5 w-3.5" />
                  Add
                </button>
              </div>
              {extraSources.length > 0 && (
                <div className="mt-2 flex flex-wrap gap-1.5">
                  {extraSources.map((src) => (
                    <span
                      key={src}
                      className="inline-flex items-center gap-1.5 rounded-full border border-zinc-200 bg-zinc-100 px-3 py-1 text-xs font-medium text-zinc-800"
                    >
                      <Globe className="h-3 w-3 text-zinc-500" />
                      {extractSiteName(src)}
                      <button
                        type="button"
                        onClick={() => removeSourceChip(src)}
                        aria-label={`Remove ${src}`}
                        className="text-zinc-400 hover:text-zinc-700 cursor-pointer"
                      >
                        <X className="h-3 w-3" />
                      </button>
                    </span>
                  ))}
                </div>
              )}
            </div>
          </div>

          {/* Plain-English Website Scan Toggle */}
          <div className="flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-zinc-200 bg-zinc-50/70 px-4 py-2.5">
            <div className="flex items-center gap-3 text-xs text-zinc-600">
              <Switch
                id="auto-discover-switch"
                checked={autoDiscoverDomain}
                onCheckedChange={setAutoDiscoverDomain}
                aria-label="Scan entire website automatically"
              />
              <label htmlFor="auto-discover-switch" className="cursor-pointer">
                <span className="font-medium text-zinc-900">
                  Scan entire website automatically
                </span>{" "}
                <span className="text-zinc-500">
                  (Off watches the exact link; On explores the whole site for matching pages)
                </span>
              </label>
            </div>
          </div>

          {/* Past Detection Lookback + More Options + Primary CTA */}
          <div className="flex flex-wrap items-center justify-between gap-3 pt-1">
            <div className="flex flex-wrap items-center gap-2">
              <span className="inline-flex items-center gap-1.5 text-xs font-medium text-zinc-600">
                <History className="h-3.5 w-3.5" />
                Check recent posts:
              </span>
              <div className="inline-flex flex-wrap items-center gap-1 rounded-full border border-zinc-200 bg-zinc-50 p-1">
                {LOOKBACK_PRESETS.map((preset) => {
                  const active = lookbackHours === preset.hours;
                  return (
                    <button
                      key={preset.hours}
                      type="button"
                      onClick={() => setLookbackHours(preset.hours)}
                      className={`rounded-full px-3 py-1 text-xs font-medium transition cursor-pointer ${
                        active
                          ? "bg-zinc-900 text-white shadow-xs"
                          : "text-zinc-600 hover:text-zinc-950"
                      }`}
                    >
                      {preset.label}
                    </button>
                  );
                })}
                <div className="flex items-center gap-1 pl-2 pr-2.5">
                  <input
                    type="number"
                    min={0}
                    max={720}
                    aria-label="Custom lookback hours"
                    value={lookbackHours}
                    onChange={(e) => setLookbackHours(Math.max(0, Number(e.target.value) || 0))}
                    className="w-12 rounded-lg border border-zinc-200 bg-white px-1.5 py-0.5 text-center text-xs text-zinc-900 focus:outline-none"
                  />
                  <span className="text-[11px] text-zinc-500">hrs</span>
                </div>
              </div>
            </div>

            <div className="flex items-center gap-2.5">
              <button
                type="button"
                onClick={() => setShowOptions((v) => !v)}
                className="inline-flex items-center gap-1.5 whitespace-nowrap rounded-full border border-zinc-200 bg-white px-3.5 py-2 text-xs font-medium text-zinc-600 transition hover:border-zinc-300 hover:text-zinc-950 cursor-pointer"
              >
                <SlidersHorizontal className="h-3.5 w-3.5" />
                More options
                {showOptions ? (
                  <ChevronUp className="h-3.5 w-3.5" />
                ) : (
                  <ChevronDown className="h-3.5 w-3.5" />
                )}
              </button>

              <button
                type="submit"
                disabled={launching}
                className="inline-flex items-center gap-2 whitespace-nowrap rounded-full bg-zinc-900 px-5 py-2.5 text-xs font-semibold text-white shadow-sm transition hover:bg-zinc-800 disabled:opacity-50 cursor-pointer"
              >
                {launching ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Sparkles className="h-3.5 w-3.5" />
                )}
                Start Tracking
              </button>
            </div>
          </div>

          {/* Collapsible More Options */}
          {showOptions && (
            <div className="grid gap-3 rounded-2xl border border-zinc-200 bg-zinc-50/70 p-4 sm:grid-cols-2 lg:grid-cols-4">
              <div>
                <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                  Topic Name (optional)
                </label>
                <input
                  type="text"
                  value={customName}
                  onChange={(e) => setCustomName(e.target.value)}
                  placeholder="Auto-named from prompt"
                  className="w-full rounded-xl border border-zinc-200 bg-white px-3 py-2 text-xs text-zinc-900 placeholder:text-zinc-400 focus:border-zinc-400 focus:outline-none"
                />
              </div>

              <div>
                <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                  Keywords to include
                </label>
                <input
                  type="text"
                  value={keywordsText}
                  onChange={(e) => setKeywordsText(e.target.value)}
                  placeholder="nano banana, gemini"
                  className="w-full rounded-xl border border-zinc-200 bg-white px-3 py-2 text-xs text-zinc-900 placeholder:text-zinc-400 focus:border-zinc-400 focus:outline-none"
                />
              </div>

              <div>
                <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                  Words to ignore
                </label>
                <input
                  type="text"
                  value={negativeKeywordsText}
                  onChange={(e) => setNegativeKeywordsText(e.target.value)}
                  placeholder="rumor, job, webinar"
                  className="w-full rounded-xl border border-zinc-200 bg-white px-3 py-2 text-xs text-zinc-900 placeholder:text-zinc-400 focus:border-zinc-400 focus:outline-none"
                />
              </div>

              <div className="grid grid-cols-2 gap-2">
                <div>
                  <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                    Match strictness
                  </label>
                  <select
                    value={sensitivity}
                    onChange={(e) => setSensitivity(e.target.value as TopicSensitivity)}
                    className="w-full rounded-xl border border-zinc-200 bg-white px-2.5 py-2 text-xs text-zinc-900 focus:outline-none"
                  >
                    <option value="broad">Broad</option>
                    <option value="balanced">Balanced</option>
                    <option value="strict">Strict</option>
                  </select>
                </div>
                <div>
                  <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                    Check method
                  </label>
                  <select
                    value={trackingMode}
                    onChange={(e) => setTrackingMode(e.target.value as TrackingModeHint)}
                    className="w-full rounded-xl border border-zinc-200 bg-white px-2.5 py-2 text-xs text-zinc-900 focus:outline-none"
                  >
                    <option value="AUTO">Automatic</option>
                    <option value="FEED_DISCOVERY">News Feed</option>
                    <option value="PAGE_DIFF">Page Changes</option>
                  </select>
                </div>
              </div>
            </div>
          )}

          {bannerError && (
            <div className="rounded-2xl border border-rose-200 bg-rose-50 px-4 py-3 text-xs text-rose-700">
              {bannerError}
            </div>
          )}
          {bannerSuccess && (
            <div className="flex items-start gap-2 rounded-2xl border border-emerald-200 bg-emerald-50 px-4 py-3 text-xs text-emerald-800">
              <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0 text-emerald-600" />
              <span>{bannerSuccess}</span>
            </div>
          )}
        </form>
      </section>

      {/* 2. Two-Column Workspace: Tracked Topics + Recent Updates (left) | Watched Websites & Status (right) */}
      <div className="grid gap-6 lg:grid-cols-12">
        <section className="min-w-0 space-y-6 lg:col-span-8">
          {/* Tracked Topics (Click any topic to view/edit & add multiple websites) */}
          <div className="rounded-3xl border border-zinc-200/90 bg-white p-6 shadow-sm">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h3 className="text-base font-semibold text-zinc-950">
                  Your Tracked Topics ({topics.length})
                </h3>
                <p className="mt-0.5 text-xs text-zinc-500">
                  Click any topic to view its websites, edit settings, or add more sources.
                </p>
              </div>
            </div>

            {topics.length === 0 ? (
              <div className="mt-4 rounded-2xl border border-dashed border-zinc-200 bg-zinc-50/70 px-4 py-6 text-center text-xs text-zinc-500">
                No topics yet. Add your first topic above to start watching websites.
              </div>
            ) : (
              <div className="mt-4 grid gap-2.5 sm:grid-cols-2">
                {topics.map((t) => {
                  const siteCount = sourceCountByTopicId.get(t.id);
                  return (
                    <button
                      key={t.id}
                      type="button"
                      onClick={() => setSelectedTopicId(t.id)}
                      className="group flex items-center justify-between gap-3 rounded-2xl border border-zinc-200 bg-zinc-50/60 p-4 text-left transition hover:border-zinc-300 hover:bg-white hover:shadow-xs cursor-pointer"
                    >
                      <div className="min-w-0 flex-1">
                        <div className="flex items-center gap-2">
                          <span className="truncate text-sm font-semibold text-zinc-950">
                            {t.name}
                          </span>
                          <Badge tone={t.status === "ACTIVE" ? "success" : "neutral"}>
                            {t.status === "ACTIVE" ? "Active" : "Paused"}
                          </Badge>
                        </div>
                        <p className="mt-1 text-xs text-zinc-500">
                          {siteCount !== undefined
                            ? `${siteCount} website${siteCount === 1 ? "" : "s"} tracked`
                            : "Click to view & edit"}
                        </p>
                      </div>
                      <ChevronRight className="h-4 w-4 shrink-0 text-zinc-400 transition group-hover:translate-x-0.5 group-hover:text-zinc-700" />
                    </button>
                  );
                })}
              </div>
            )}
          </div>
        </section>

        {/* Right Sidebar: Detected Updates Link, System Status & Watched Websites */}
        <aside className="min-w-0 space-y-4 lg:col-span-4">
          {onOpenUpdatesTab && (
            <button
              type="button"
              onClick={onOpenUpdatesTab}
              className="group flex w-full items-center justify-between gap-3 rounded-3xl border border-zinc-200/90 bg-white p-5 text-left shadow-sm transition hover:border-zinc-300 cursor-pointer"
            >
              <div className="flex items-center gap-3">
                <div className="flex h-9 w-9 shrink-0 items-center justify-center rounded-2xl bg-zinc-900 text-white">
                  <Newspaper className="h-4 w-4" />
                </div>
                <div>
                  <h3 className="text-sm font-semibold text-zinc-950">Detected Updates</h3>
                  <p className="text-xs text-zinc-500">
                    {updatesCount > 0
                      ? `${updatesCount} new live match${updatesCount === 1 ? "" : "es"}`
                      : "View all matched pages & timing"}
                  </p>
                </div>
              </div>
              <ChevronRight className="h-4 w-4 shrink-0 text-zinc-400 transition group-hover:translate-x-0.5 group-hover:text-zinc-700" />
            </button>
          )}
          {/* Plain-English System Status */}
          <div className="rounded-3xl border border-zinc-200/90 bg-white p-5 shadow-sm">
            <div className="flex items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <ShieldCheck className="h-4 w-4 text-emerald-600" />
                <h3 className="text-sm font-semibold text-zinc-950">System Status</h3>
              </div>
              {managerSnap && (
                <Badge tone={managerSnap.workers_alive > 0 ? "success" : "warn"}>
                  {managerSnap.workers_alive > 0 ? "Running" : "Paused"}
                </Badge>
              )}
            </div>
            <p className="mt-2 text-xs leading-relaxed text-zinc-500">
              {managerSnap
                ? managerSnap.workers_alive > 0
                  ? `${managerSnap.workers_alive} of ${managerSnap.workers_total} background monitors are actively watching your websites.`
                  : "Background monitors are currently paused. Start the worker stack to fetch live updates."
                : "Checking background monitors..."}
            </p>
            {onOpenSourcesTab && (
              <button
                type="button"
                onClick={onOpenSourcesTab}
                className="mt-3 text-xs font-medium text-zinc-700 underline decoration-zinc-300 underline-offset-4 hover:text-zinc-950 cursor-pointer"
              >
                Manage all websites &amp; system health →
              </button>
            )}
          </div>

          {/* Watched Websites (Clean Domain Names Only) */}
          <div className="rounded-3xl border border-zinc-200/90 bg-white p-5 shadow-sm">
            <div className="flex items-center justify-between gap-2">
              <h3 className="text-sm font-semibold text-zinc-950">
                Watched Websites ({sources.length})
              </h3>
            </div>

            {sources.length === 0 ? (
              <p className="mt-3 text-xs text-zinc-500">
                Websites you add will appear here automatically.
              </p>
            ) : (
              <div className="mt-3 space-y-2">
                {sources.slice(0, 8).map((s) => {
                  const st = friendlySourceStatus(s.status);
                  const siteName = extractSiteName(s.canonical_base_url);
                  return (
                    <div
                      key={s.id}
                      className="flex items-center justify-between gap-2 rounded-2xl border border-zinc-200 bg-zinc-50/70 px-3 py-2.5"
                    >
                      <div className="min-w-0">
                        <p className="truncate text-xs font-semibold text-zinc-900">{siteName}</p>
                        <p className="truncate text-[11px] text-zinc-500">{s.canonical_base_url}</p>
                      </div>
                      <Badge tone={st.tone}>{st.label}</Badge>
                    </div>
                  );
                })}
                {sources.length > 8 && onOpenSourcesTab && (
                  <button
                    type="button"
                    onClick={onOpenSourcesTab}
                    className="w-full rounded-2xl border border-zinc-200 bg-zinc-50 py-2 text-xs font-medium text-zinc-700 hover:bg-zinc-100 cursor-pointer"
                  >
                    View all {sources.length} websites
                  </button>
                )}
              </div>
            )}
          </div>
        </aside>
      </div>

      {/* Topic Detail Modal (View sources, edit topic, add/remove multiple sources) */}
      <TopicDetailModal
        key={selectedTopic?.id ?? "none"}
        topic={selectedTopic}
        open={Boolean(selectedTopic)}
        onOpenChange={(open) => {
          if (!open) setSelectedTopicId(null);
        }}
        sources={sources}
        domains={domains}
        apiKey={apiKey}
      />
    </div>
  );
}
