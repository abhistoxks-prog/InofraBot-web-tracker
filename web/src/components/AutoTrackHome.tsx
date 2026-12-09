import { useEffect, useMemo, useState } from "react";
import { useQueries, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Clock,
  ExternalLink,
  Globe,
  History,
  Loader2,
  Pause,
  Play,
  Radio,
  RefreshCw,
  SlidersHorizontal,
  Sparkles,
  ThumbsDown,
  ThumbsUp,
  Trash2,
} from "lucide-react";
import {
  ApiError,
  backfillDomain,
  backfillSource,
  deleteTopic,
  getTopic,
  listEvents,
  submitEventFeedback,
  trackTarget,
  updateTopic,
  type SseConnectionState,
  type TopicSensitivity,
  type TopicStatus,
  type TrackingModeHint,
  type VerifiedMatchEvent,
} from "../lib/api";
import {
  queryKeys,
  useDomainsQuery,
  useSourcesQuery,
  useTopicsQuery,
} from "../lib/queries";
import { isSafeHttpUrl } from "../lib/utils";
import { ManagerAuditCard } from "./ManagerAuditCard";
import { Switch } from "./ui/primitives";

interface AutoTrackHomeProps {
  apiKey: string;
  liveEvents: VerifiedMatchEvent[];
  sseState: SseConnectionState;
  sseError: string | null;
  onReconnectSse: () => void;
}

const LOOKBACK_PRESETS = [
  { label: "Live only", hours: 0 },
  { label: "Past 24h", hours: 24 },
  { label: "Past 72h", hours: 72 },
  { label: "Past 7d", hours: 168 },
];

function splitCsv(val: string): string[] {
  return val
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

function formatRelativeTime(iso: string): string {
  const diffSec = Math.max(0, Math.floor((Date.now() - new Date(iso).getTime()) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec < 86_400) return `${Math.floor(diffSec / 3600)}h ago`;
  return `${Math.floor(diffSec / 86_400)}d ago`;
}

export function AutoTrackHome({
  apiKey,
  liveEvents,
  sseState,
  sseError,
  onReconnectSse,
}: AutoTrackHomeProps) {
  const queryClient = useQueryClient();

  // Core minimal inputs
  const [prompt, setPrompt] = useState("");
  const [sourceInput, setSourceInput] = useState("");
  const [lookbackHours, setLookbackHours] = useState<number>(24);
  const [autoDiscoverDomain, setAutoDiscoverDomain] = useState(false);

  // Collapsible optional controls
  const [showOptions, setShowOptions] = useState(false);
  const [customName, setCustomName] = useState("");
  const [keywordsText, setKeywordsText] = useState("");
  const [negativeKeywordsText, setNegativeKeywordsText] = useState("");
  const [sensitivity, setSensitivity] = useState<TopicSensitivity>("balanced");
  const [trackingMode, setTrackingMode] = useState<TrackingModeHint>("AUTO");

  // Automation progress & toast state
  const [launching, setLaunching] = useState(false);
  const [launchStep, setLaunchStep] = useState<string | null>(null);
  const [bannerError, setBannerError] = useState<string | null>(null);
  const [bannerSuccess, setBannerSuccess] = useState<string | null>(null);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [feedbackSent, setFeedbackSent] = useState<Record<string, "up" | "down">>({});
  const [filterTopicId, setFilterTopicId] = useState<string>("ALL");

  const topicsQuery = useTopicsQuery(apiKey);
  const sourcesQuery = useSourcesQuery(apiKey);
  const domainsQuery = useDomainsQuery(apiKey);

  const eventsQuery = useQuery({
    queryKey: ["homeEvents", apiKey],
    queryFn: async () => (await listEvents({ limit: 60 })).items,
    enabled: Boolean(apiKey),
  });

  const topics = useMemo(() => topicsQuery.data ?? [], [topicsQuery.data]);
  const sources = useMemo(() => sourcesQuery.data ?? [], [sourcesQuery.data]);
  const domains = useMemo(() => domainsQuery.data ?? [], [domainsQuery.data]);

  const sourceById = useMemo(
    () => new Map(sources.map((s) => [s.id, s])),
    [sources]
  );
  const domainById = useMemo(
    () => new Map(domains.map((d) => [d.id, d])),
    [domains]
  );

  // Fetch linked sources per visible topic so users always see what each topic is tracking
  const topicDetailQueries = useQueries({
    queries: topics.slice(0, 8).map((t) => ({
      queryKey: ["topicDetail", apiKey, t.id],
      queryFn: () => getTopic(t.id),
      enabled: Boolean(apiKey),
      staleTime: 15_000,
    })),
  });

  const linksByTopicId = useMemo(() => {
    const map = new Map<string, string[]>();
    topics.slice(0, 8).forEach((t, idx) => {
      const subs = topicDetailQueries[idx]?.data?.subscriptions ?? [];
      const labels: string[] = [];
      for (const link of subs) {
        if (link.source_id) {
          const src = sourceById.get(link.source_id);
          labels.push(src ? src.canonical_base_url : `source:${link.source_id.slice(0, 6)}`);
        } else if (link.domain_id) {
          const dom = domainById.get(link.domain_id);
          labels.push(dom ? `domain:${dom.root_domain}` : `domain:${link.domain_id.slice(0, 6)}`);
        } else if (link.pack_id) {
          labels.push(`pack:${link.pack_id.slice(0, 6)}`);
        }
      }
      map.set(t.id, Array.from(new Set(labels)));
    });
    return map;
  }, [topics, topicDetailQueries, sourceById, domainById]);

  // Auto-poll sources/domains while anything is still PROBING or MAPPING
  const hasInFlightWork = useMemo(
    () =>
      sources.some((s) => s.status === "PROBING") ||
      domains.some((d) => d.mapping_status === "UNMAPPED" || d.mapping_status === "MAPPING"),
    [sources, domains]
  );

  useEffect(() => {
    if (!apiKey || !hasInFlightWork) return;
    const timer = window.setInterval(() => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) });
      void queryClient.invalidateQueries({ queryKey: queryKeys.domains(apiKey) });
      void queryClient.invalidateQueries({ queryKey: ["homeEvents", apiKey] });
    }, 3000);
    return () => window.clearInterval(timer);
  }, [apiKey, hasInFlightWork, queryClient]);

  const topicNameById = useMemo(
    () => new Map(topics.map((t) => [t.id, t.name])),
    [topics]
  );

  const mergedEvents = useMemo(() => {
    const byId = new Map<string, VerifiedMatchEvent>();
    for (const ev of liveEvents) byId.set(ev.id, ev);
    for (const ev of eventsQuery.data ?? []) {
      if (!byId.has(ev.id)) byId.set(ev.id, ev);
    }
    return Array.from(byId.values())
      .filter((ev) => filterTopicId === "ALL" || ev.topic_id === filterTopicId)
      .sort((a, b) => new Date(b.created_at).getTime() - new Date(a.created_at).getTime());
  }, [liveEvents, eventsQuery.data, filterTopicId]);

  const handleAutoTrack = async (e: React.FormEvent) => {
    e.preventDefault();
    setBannerError(null);
    setBannerSuccess(null);

    const cleanedPrompt = prompt.trim();
    const cleanedSource = sourceInput.trim();
    if (!cleanedPrompt || !cleanedSource) {
      setBannerError("Enter both what you want to track and a website URL or domain.");
      return;
    }

    const safeLookback = Math.max(0, Math.min(720, Math.round(Number(lookbackHours) || 0)));
    setLaunching(true);
    try {
      setLaunchStep("Manager planning & launching...");
      const res = await trackTarget({
        prompt: cleanedPrompt,
        target: cleanedSource,
        lookback_hours: safeLookback,
        mode: autoDiscoverDomain ? "DOMAIN_MAP" : "AUTO",
        name: customName.trim() || null,
        keywords: splitCsv(keywordsText),
        negative_keywords: splitCsv(negativeKeywordsText),
        sensitivity,
        tracking_mode_hint: trackingMode,
      });

      setBannerSuccess(
        `[${res.plan.strategy}] Tracking "${res.topic.name}" on ${res.plan.root_domain} — ${res.plan.reason}`
      );

      setPrompt("");
      setSourceInput("");
      setCustomName("");
      setKeywordsText("");
      setNegativeKeywordsText("");
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: queryKeys.topics(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.domains(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.adminQueues(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.managerStatus(apiKey) }),
        queryClient.invalidateQueries({ queryKey: ["homeEvents", apiKey] }),
      ]);
    } catch (err) {
      setBannerError(
        err instanceof ApiError ? err.detail : err instanceof Error ? err.message : "Failed to start tracking"
      );
    } finally {
      setLaunching(false);
      setLaunchStep(null);
    }
  };

  const handleToggleTopic = async (topicId: string, currentStatus: TopicStatus) => {
    setBusyId(topicId);
    try {
      await updateTopic(topicId, {
        status: currentStatus === "ACTIVE" ? "PAUSED" : "ACTIVE",
      });
      await queryClient.invalidateQueries({ queryKey: queryKeys.topics(apiKey) });
    } catch (err) {
      setBannerError(err instanceof ApiError ? err.detail : "Failed to update topic");
    } finally {
      setBusyId(null);
    }
  };

  const handleDeleteTopic = async (topicId: string) => {
    setBusyId(topicId);
    try {
      await deleteTopic(topicId);
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: queryKeys.topics(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.adminQueues(apiKey) }),
      ]);
    } catch (err) {
      setBannerError(err instanceof ApiError ? err.detail : "Failed to delete topic");
    } finally {
      setBusyId(null);
    }
  };

  const handleBackfillSource = async (sourceId: string, hours: number) => {
    setBusyId(sourceId);
    setBannerError(null);
    try {
      const h = Math.max(1, hours || 24);
      await backfillSource(sourceId, h);
      setBannerSuccess(`Queued past ${h}h detection backfill.`);
      await queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) });
    } catch (err) {
      setBannerError(err instanceof ApiError ? err.detail : "Backfill failed");
    } finally {
      setBusyId(null);
    }
  };

  const handleBackfillDomain = async (domainId: string, hours: number) => {
    setBusyId(domainId);
    setBannerError(null);
    try {
      const h = Math.max(1, hours || 24);
      await backfillDomain(domainId, h);
      setBannerSuccess(`Queued past ${h}h domain backfill.`);
      await queryClient.invalidateQueries({ queryKey: queryKeys.domains(apiKey) });
    } catch (err) {
      setBannerError(err instanceof ApiError ? err.detail : "Domain backfill failed");
    } finally {
      setBusyId(null);
    }
  };

  const handleFeedback = async (eventId: string, relevant: boolean) => {
    try {
      await submitEventFeedback(eventId, {
        feedback_type: relevant ? "USEFUL" : "FALSE_ALARM",
      });
      setFeedbackSent((prev) => ({ ...prev, [eventId]: relevant ? "up" : "down" }));
    } catch {
      // Non-blocking feedback error
    }
  };

  if (!apiKey) {
    return (
      <div className="mx-auto max-w-xl rounded-3xl border border-zinc-200 bg-white p-10 text-center shadow-sm">
        <Sparkles className="mx-auto h-8 w-8 text-zinc-400" />
        <h2 className="mt-4 text-lg font-semibold text-zinc-950">Connect your API key</h2>
        <p className="mt-2 text-sm text-zinc-500">
          Paste your Bearer API key in the top bar and click Connect to start automatic tracking.
        </p>
      </div>
    );
  }

  return (
    <div className="space-y-8">
      {/* 1. Minimal 1-Step Auto-Track Card */}
      <section className="rounded-3xl border border-zinc-200/90 bg-white p-6 shadow-sm sm:p-8">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="text-xl font-semibold tracking-tight text-zinc-950">
              Start Tracking Automatically
            </h2>
            <p className="mt-1 text-sm text-zinc-500">
              Enter what to watch and where to watch it. Mapping, 7-layer probing, polling, and
              alerts run automatically.
            </p>
          </div>
          {launching ? (
            <span className="inline-flex items-center gap-2 rounded-full border border-sky-200 bg-sky-50 px-3 py-1 text-xs font-medium text-sky-700">
              <Loader2 className="h-3.5 w-3.5 animate-spin" />
              {launchStep ?? "Starting automation..."}
            </span>
          ) : (
            hasInFlightWork && (
              <span className="inline-flex items-center gap-2 rounded-full border border-zinc-200 bg-zinc-50 px-3 py-1 text-xs text-zinc-600">
                {sources.filter((s) => s.status === "PROBING").length} probing ·{" "}
                {domains.filter((d) => d.mapping_status !== "MAPPED").length} pending map
              </span>
            )
          )}
        </div>

        <form onSubmit={handleAutoTrack} className="mt-6 space-y-4">
          <div className="grid gap-4 md:grid-cols-12">
            <div className="md:col-span-7">
              <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                Topic or Prompt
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

            <div className="md:col-span-5">
              <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                Source (URL or Domain)
              </label>
              <input
                type="text"
                value={sourceInput}
                onChange={(e) => setSourceInput(e.target.value)}
                placeholder="e.g. openai.com or https://news.ycombinator.com/"
                required
                className="w-full rounded-2xl border border-zinc-200 bg-zinc-50/70 px-4 py-3 text-sm text-zinc-950 placeholder:text-zinc-400 transition focus:border-zinc-400 focus:bg-white focus:outline-none"
              />
            </div>
          </div>

          {/* Auto-Discovery Control (explicit opt-in via Radix Switch; OFF by default) */}
          <div className="flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-zinc-200 bg-zinc-50/70 px-4 py-2.5">
            <div className="flex items-center gap-3 text-xs text-zinc-600">
              <Switch
                id="auto-discover-switch"
                checked={autoDiscoverDomain}
                onCheckedChange={setAutoDiscoverDomain}
                aria-label="Auto-discover domain sections"
              />
              <label htmlFor="auto-discover-switch" className="cursor-pointer">
                <span className="font-medium text-zinc-900">
                  Auto-discover domain sections
                </span>{" "}
                <span className="text-zinc-500">
                  (OFF = Manager picks best strategy; ON = force domain sitemap &amp; section mapping)
                </span>
              </label>
            </div>
          </div>

          {/* Past Detection Lookback Timer + Optional Controls Toggle + Primary CTA */}
          <div className="flex flex-wrap items-center justify-between gap-3 pt-1">
            <div className="flex flex-wrap items-center gap-2">
              <span className="inline-flex items-center gap-1.5 text-xs font-medium text-zinc-600">
                <History className="h-3.5 w-3.5" />
                Past detection:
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
                className="inline-flex items-center gap-1.5 rounded-full border border-zinc-200 bg-white px-3.5 py-2 text-xs font-medium text-zinc-700 transition hover:border-zinc-300 hover:bg-zinc-50 cursor-pointer"
              >
                <SlidersHorizontal className="h-3.5 w-3.5" />
                Optional Controls
                {showOptions ? (
                  <ChevronUp className="h-3.5 w-3.5" />
                ) : (
                  <ChevronDown className="h-3.5 w-3.5" />
                )}
              </button>

              <button
                type="submit"
                disabled={launching}
                className="inline-flex items-center gap-2 rounded-full bg-zinc-900 px-5 py-2.5 text-xs font-semibold text-white shadow-xs transition hover:bg-zinc-800 disabled:opacity-50 cursor-pointer"
              >
                {launching ? (
                  <>
                    <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    {launchStep ?? "Starting..."}
                  </>
                ) : (
                  <>
                    <Sparkles className="h-3.5 w-3.5" />
                    Start Tracking
                  </>
                )}
              </button>
            </div>
          </div>

          {/* Collapsible Optional Controls */}
          {showOptions && (
            <div className="grid gap-3 rounded-2xl border border-zinc-200 bg-zinc-50/70 p-4 sm:grid-cols-2 lg:grid-cols-5">
              <div>
                <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                  Short Name (optional)
                </label>
                <input
                  type="text"
                  value={customName}
                  onChange={(e) => setCustomName(e.target.value)}
                  placeholder="Auto from prompt"
                  className="w-full rounded-xl border border-zinc-200 bg-white px-3 py-2 text-xs text-zinc-900 placeholder:text-zinc-400 focus:border-zinc-400 focus:outline-none"
                />
              </div>
              <div>
                <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                  Keywords (comma-sep)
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
                  Exclude Keywords
                </label>
                <input
                  type="text"
                  value={negativeKeywordsText}
                  onChange={(e) => setNegativeKeywordsText(e.target.value)}
                  placeholder="rumor, job, webinar"
                  className="w-full rounded-xl border border-zinc-200 bg-white px-3 py-2 text-xs text-zinc-900 placeholder:text-zinc-400 focus:border-zinc-400 focus:outline-none"
                />
              </div>
              <div>
                <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                  Sensitivity
                </label>
                <select
                  value={sensitivity}
                  onChange={(e) => setSensitivity(e.target.value as TopicSensitivity)}
                  className="w-full rounded-xl border border-zinc-200 bg-white px-3 py-2 text-xs text-zinc-900 focus:border-zinc-400 focus:outline-none"
                >
                  <option value="balanced">Balanced</option>
                  <option value="strict">Strict</option>
                  <option value="broad">Broad</option>
                </select>
              </div>
              <div>
                <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                  Tracking Mode
                </label>
                <select
                  value={trackingMode}
                  onChange={(e) => setTrackingMode(e.target.value as TrackingModeHint)}
                  className="w-full rounded-xl border border-zinc-200 bg-white px-3 py-2 text-xs text-zinc-900 focus:border-zinc-400 focus:outline-none"
                >
                  <option value="AUTO">Auto-detect</option>
                  <option value="FEED_DISCOVERY">Feed / Links</option>
                  <option value="PAGE_DIFF">Page Diff</option>
                </select>
              </div>
            </div>
          )}

          {bannerError && (
            <div className="rounded-2xl border border-rose-200 bg-rose-50 px-4 py-2.5 text-xs text-rose-700">
              {bannerError}
            </div>
          )}
          {bannerSuccess && (
            <div className="flex items-center gap-2 rounded-2xl border border-emerald-200 bg-emerald-50 px-4 py-2.5 text-xs text-emerald-800">
              <CheckCircle2 className="h-4 w-4 shrink-0" />
              <span>{bannerSuccess}</span>
            </div>
          )}
        </form>
      </section>

      {/* 2. Two-Column Live Workspace: Detections Feed (left) + Pipeline Status (right) */}
      <div className="grid gap-6 lg:grid-cols-12">
        {/* Live Detections Feed */}
        <section className="space-y-4 lg:col-span-8">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex items-center gap-2.5">
              <h3 className="text-base font-semibold text-zinc-950">Detected Updates</h3>
              <span className="rounded-full border border-zinc-200 bg-white px-2.5 py-0.5 text-xs font-medium text-zinc-700">
                {mergedEvents.length}
              </span>
              <span
                className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-[11px] font-medium ${
                  sseState === "LIVE"
                    ? "border-emerald-200 bg-emerald-50 text-emerald-700"
                    : "border-zinc-200 bg-zinc-100 text-zinc-600"
                }`}
              >
                <Radio className="h-3 w-3" />
                {sseState === "LIVE" ? "Live stream" : sseState}
              </span>
            </div>

            <div className="flex items-center gap-2">
              <select
                aria-label="Filter detections by topic"
                value={filterTopicId}
                onChange={(e) => setFilterTopicId(e.target.value)}
                className="rounded-full border border-zinc-200 bg-white px-3 py-1.5 text-xs text-zinc-700 focus:outline-none"
              >
                <option value="ALL">All topics</option>
                {topics.map((t) => (
                  <option key={t.id} value={t.id}>
                    {t.name}
                  </option>
                ))}
              </select>
              {sseState !== "LIVE" && (
                <button
                  type="button"
                  onClick={onReconnectSse}
                  className="rounded-full border border-zinc-200 bg-white px-3 py-1.5 text-xs text-zinc-700 hover:text-zinc-950 cursor-pointer"
                >
                  Reconnect
                </button>
              )}
              <button
                type="button"
                onClick={() => void eventsQuery.refetch()}
                aria-label="Refresh detections"
                className="rounded-full border border-zinc-200 bg-white p-1.5 text-zinc-500 hover:text-zinc-900 cursor-pointer"
              >
                <RefreshCw
                  className={`h-3.5 w-3.5 ${eventsQuery.isFetching ? "animate-spin" : ""}`}
                />
              </button>
            </div>
          </div>

          {sseError && (
            <div className="rounded-2xl border border-amber-200 bg-amber-50 px-4 py-2 text-xs text-amber-800">
              {sseError}
            </div>
          )}

          {mergedEvents.length === 0 ? (
            <div className="rounded-3xl border border-zinc-200 bg-white p-10 text-center shadow-xs">
              <p className="text-sm font-medium text-zinc-800">No detections yet</p>
              <p className="mt-1 text-xs text-zinc-500">
                New matches appear here in real time with their page URL as soon as a tracked
                source publishes or backfills.
              </p>
            </div>
          ) : (
            <div className="space-y-3">
              {mergedEvents.map((ev) => {
                const topicName = topicNameById.get(ev.topic_id) ?? "Topic";
                const fb = feedbackSent[ev.id];
                return (
                  <article
                    key={ev.id}
                    className="group rounded-2xl border border-zinc-200/90 bg-white p-4 shadow-xs transition hover:border-zinc-300 hover:shadow-sm"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="rounded-full bg-zinc-100 px-2.5 py-0.5 text-[11px] font-medium text-zinc-700">
                          {topicName}
                        </span>
                        <span className="rounded-full bg-emerald-50 px-2.5 py-0.5 text-[11px] font-medium text-emerald-700">
                          {ev.event_type.replaceAll("_", " ")}
                        </span>
                        <span className="text-[11px] text-zinc-500">
                          {Math.round(ev.confidence * 100)}% match
                        </span>
                      </div>
                      <span className="inline-flex items-center gap-1 text-[11px] text-zinc-500">
                        <Clock className="h-3 w-3" />
                        {formatRelativeTime(ev.created_at)}
                      </span>
                    </div>

                    {isSafeHttpUrl(ev.canonical_url) ? (
                      <a
                        href={ev.canonical_url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="mt-2.5 block text-sm font-semibold text-zinc-950 transition group-hover:text-sky-700"
                      >
                        {ev.title || ev.canonical_url}
                      </a>
                    ) : (
                      <span className="mt-2.5 block text-sm font-semibold text-zinc-950">
                        {ev.title || ev.canonical_url}
                      </span>
                    )}

                    <div className="mt-2 flex flex-wrap items-center justify-between gap-2">
                      {isSafeHttpUrl(ev.canonical_url) ? (
                        <a
                          href={ev.canonical_url}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-flex max-w-full items-center gap-1.5 truncate rounded-full border border-zinc-200 bg-zinc-50 px-3 py-1 font-mono text-[11px] text-sky-700 hover:border-sky-300 hover:bg-sky-50"
                        >
                          <ExternalLink className="h-3 w-3 shrink-0" />
                          <span className="truncate">{ev.canonical_url}</span>
                        </a>
                      ) : (
                        <span className="inline-flex max-w-full items-center gap-1.5 truncate rounded-full border border-zinc-200 bg-zinc-50 px-3 py-1 font-mono text-[11px] text-zinc-500">
                          <span className="truncate">{ev.canonical_url}</span>
                        </span>
                      )}

                      <div className="flex items-center gap-1">
                        <button
                          type="button"
                          onClick={() => void handleFeedback(ev.id, true)}
                          aria-label="Mark relevant"
                          className={`rounded-full p-1.5 transition cursor-pointer ${
                            fb === "up"
                              ? "bg-emerald-100 text-emerald-700"
                              : "text-zinc-400 hover:bg-zinc-100 hover:text-zinc-700"
                          }`}
                        >
                          <ThumbsUp className="h-3.5 w-3.5" />
                        </button>
                        <button
                          type="button"
                          onClick={() => void handleFeedback(ev.id, false)}
                          aria-label="Mark irrelevant"
                          className={`rounded-full p-1.5 transition cursor-pointer ${
                            fb === "down"
                              ? "bg-rose-100 text-rose-700"
                              : "text-zinc-400 hover:bg-zinc-100 hover:text-zinc-700"
                          }`}
                        >
                          <ThumbsDown className="h-3.5 w-3.5" />
                        </button>
                      </div>
                    </div>
                  </article>
                );
              })}
            </div>
          )}
        </section>

        {/* Live Pipeline Status & Quick Controls */}
        <aside className="space-y-4 lg:col-span-4">
          {/* Manager Agent Audit & Daily Digest */}
          <ManagerAuditCard apiKey={apiKey} />

          {/* Active Topics */}
          <div className="rounded-3xl border border-zinc-200/90 bg-white p-5 shadow-sm">
            <div className="flex items-center justify-between">
              <h3 className="text-sm font-semibold text-zinc-950">
                Active Topics ({topics.length})
              </h3>
            </div>
            <div className="mt-3 space-y-2">
              {topics.length === 0 ? (
                <p className="text-xs text-zinc-500">No topics yet.</p>
              ) : (
                topics.slice(0, 8).map((t) => {
                  const linked = linksByTopicId.get(t.id) ?? [];
                  return (
                    <div
                      key={t.id}
                      className="rounded-2xl border border-zinc-200 bg-zinc-50/70 px-3.5 py-2.5"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="min-w-0">
                          <p className="truncate text-xs font-medium text-zinc-950">{t.name}</p>
                          <p className="truncate text-[11px] text-zinc-500">{t.prompt}</p>
                        </div>
                        <div className="flex shrink-0 items-center gap-1">
                          <span
                            className={`rounded-full px-2 py-0.5 text-[10px] font-medium ${
                              t.status === "ACTIVE"
                                ? "bg-emerald-100 text-emerald-700"
                                : "bg-zinc-200 text-zinc-600"
                            }`}
                          >
                            {t.status}
                          </span>
                          <button
                            type="button"
                            disabled={busyId === t.id}
                            onClick={() => void handleToggleTopic(t.id, t.status)}
                            aria-label={t.status === "ACTIVE" ? "Pause topic" : "Resume topic"}
                            className="rounded-full p-1 text-zinc-500 hover:bg-zinc-200 hover:text-zinc-900 cursor-pointer"
                          >
                            {t.status === "ACTIVE" ? (
                              <Pause className="h-3 w-3" />
                            ) : (
                              <Play className="h-3 w-3" />
                            )}
                          </button>
                          <button
                            type="button"
                            disabled={busyId === t.id}
                            onClick={() => void handleDeleteTopic(t.id)}
                            aria-label="Delete topic"
                            className="rounded-full p-1 text-zinc-500 hover:bg-rose-100 hover:text-rose-700 cursor-pointer"
                          >
                            <Trash2 className="h-3 w-3" />
                          </button>
                        </div>
                      </div>
                      {linked.length > 0 && (
                        <div className="mt-2 flex flex-wrap gap-1">
                          {linked.map((lbl) => (
                            <span
                              key={lbl}
                              className="max-w-full truncate rounded-full border border-zinc-200 bg-white px-2 py-0.5 font-mono text-[10px] text-zinc-600"
                            >
                              {lbl}
                            </span>
                          ))}
                        </div>
                      )}
                    </div>
                  );
                })
              )}
            </div>
          </div>

          {/* Monitored Sources & Domains (Live Status + 1-click Backfill) */}
          <div className="rounded-3xl border border-zinc-200/90 bg-white p-5 shadow-sm">
            <h3 className="text-sm font-semibold text-zinc-950">
              Live Pipeline ({sources.length} sources · {domains.length} domains)
            </h3>
            <div className="mt-3 space-y-2">
              {sources.slice(0, 6).map((s) => (
                <div
                  key={s.id}
                  className="rounded-2xl border border-zinc-200 bg-zinc-50/70 px-3.5 py-2.5"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="truncate text-xs font-medium text-zinc-900">
                      {s.domain}
                    </span>
                    <span
                      className={`shrink-0 rounded-full px-2 py-0.5 text-[10px] font-medium ${
                        s.status === "HEALTHY"
                          ? "bg-emerald-100 text-emerald-700"
                          : s.status === "PROBING"
                            ? "bg-sky-100 text-sky-700"
                            : "bg-amber-100 text-amber-700"
                      }`}
                    >
                      {s.status} · {s.active_method.split("_")[0]}
                    </span>
                  </div>
                  <div className="mt-1.5 flex items-center justify-between gap-2">
                    <span className="truncate font-mono text-[10px] text-zinc-500">
                      {s.canonical_base_url}
                    </span>
                    <button
                      type="button"
                      disabled={busyId === s.id}
                      onClick={() => void handleBackfillSource(s.id, lookbackHours || 24)}
                      className="shrink-0 rounded-full border border-zinc-200 bg-white px-2 py-0.5 text-[10px] text-zinc-700 hover:border-zinc-300 hover:text-zinc-950 cursor-pointer"
                    >
                      Backfill {lookbackHours || 24}h
                    </button>
                  </div>
                </div>
              ))}

              {domains
                .filter((d) => d.mapping_status !== "MAPPED")
                .slice(0, 3)
                .map((d) => (
                  <div
                    key={d.id}
                    className="flex items-center justify-between gap-2 rounded-2xl border border-zinc-200 bg-zinc-50/70 px-3.5 py-2.5"
                  >
                    <span className="inline-flex items-center gap-1.5 truncate text-xs text-zinc-800">
                      <Globe className="h-3.5 w-3.5 text-zinc-400" />
                      {d.root_domain}
                    </span>
                    <div className="flex items-center gap-1.5">
                      <span className="rounded-full bg-sky-100 px-2 py-0.5 text-[10px] font-medium text-sky-700">
                        {d.mapping_status}
                      </span>
                      <button
                        type="button"
                        disabled={busyId === d.id}
                        onClick={() => void handleBackfillDomain(d.id, lookbackHours || 24)}
                        className="rounded-full border border-zinc-200 bg-white px-2 py-0.5 text-[10px] text-zinc-700 hover:text-zinc-950 cursor-pointer"
                      >
                        Backfill
                      </button>
                    </div>
                  </div>
                ))}

              {sources.length === 0 && domains.length === 0 && (
                <p className="text-xs text-zinc-500">
                  Add a topic and source above to start monitoring.
                </p>
              )}
            </div>
          </div>
        </aside>
      </div>
    </div>
  );
}
