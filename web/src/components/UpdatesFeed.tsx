import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import {
  Check,
  Clock,
  Copy,
  ExternalLink,
  Globe,
  Newspaper,
  Radio,
  RefreshCw,
  Search,
  ThumbsDown,
  ThumbsUp,
} from "lucide-react";
import {
  listEvents,
  submitEventFeedback,
  type SseConnectionState,
  type VerifiedMatchEvent,
} from "../lib/api";
import { useTopicsQuery } from "../lib/queries";
import { isSafeHttpUrl } from "../lib/utils";
import { extractSiteName } from "./TopicDetailModal";

interface UpdatesFeedProps {
  apiKey: string;
  liveEvents: VerifiedMatchEvent[];
  sseState: SseConnectionState;
  sseError: string | null;
  onReconnectSse: () => void;
}

type TimeRange = "ALL" | "24H" | "7D";

function formatRelativeTime(iso: string): string {
  const diffSec = Math.max(0, Math.floor((Date.now() - new Date(iso).getTime()) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec < 86_400) return `${Math.floor(diffSec / 3600)}h ago`;
  return `${Math.floor(diffSec / 86_400)}d ago`;
}

function formatExactTime(iso: string): string {
  try {
    return new Intl.DateTimeFormat(undefined, {
      month: "short",
      day: "numeric",
      hour: "numeric",
      minute: "2-digit",
    }).format(new Date(iso));
  } catch {
    return iso;
  }
}

export function UpdatesFeed({
  apiKey,
  liveEvents,
  sseState,
  sseError,
  onReconnectSse,
}: UpdatesFeedProps) {
  const [searchQuery, setSearchQuery] = useState("");
  const [filterTopicId, setFilterTopicId] = useState("ALL");
  const [timeRange, setTimeRange] = useState<TimeRange>("ALL");
  const [feedbackSent, setFeedbackSent] = useState<Record<string, "up" | "down">>({});
  const [copiedId, setCopiedId] = useState<string | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());

  const topicsQuery = useTopicsQuery(apiKey);
  const eventsQuery = useQuery({
    queryKey: ["updatesEvents", apiKey],
    queryFn: async () => (await listEvents({ limit: 150 })).items,
  });

  const topics = useMemo(() => topicsQuery.data ?? [], [topicsQuery.data]);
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

    const maxAgeMs =
      timeRange === "24H"
        ? 86_400_000
        : timeRange === "7D"
          ? 7 * 86_400_000
          : null;
    const q = searchQuery.trim().toLowerCase();

    return Array.from(byId.values())
      .filter((ev) => filterTopicId === "ALL" || ev.topic_id === filterTopicId)
      .filter((ev) => {
        if (maxAgeMs === null) return true;
        return nowMs - new Date(ev.created_at).getTime() <= maxAgeMs;
      })
      .filter((ev) => {
        if (!q) return true;
        const domain = extractSiteName(ev.canonical_url).toLowerCase();
        const title = (ev.title || "").toLowerCase();
        const url = ev.canonical_url.toLowerCase();
        const topic = (topicNameById.get(ev.topic_id) || "").toLowerCase();
        return (
          domain.includes(q) ||
          title.includes(q) ||
          url.includes(q) ||
          topic.includes(q)
        );
      })
      .sort((a, b) => new Date(b.created_at).getTime() - new Date(a.created_at).getTime());
  }, [liveEvents, eventsQuery.data, filterTopicId, timeRange, searchQuery, topicNameById, nowMs]);

  const activeTopicsCount = topics.filter((t) => t.status === "ACTIVE").length;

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

  const handleCopyUrl = async (eventId: string, url: string) => {
    try {
      await navigator.clipboard.writeText(url);
      setCopiedId(eventId);
      window.setTimeout(() => setCopiedId(null), 1600);
    } catch {
      // ignore clipboard errors
    }
  };

  return (
    <div className="space-y-6">
      {/* Header & Summary Strip */}
      <div className="grid gap-4 sm:grid-cols-3">
        <div className="rounded-3xl border border-zinc-200/90 bg-white p-5 shadow-xs">
          <p className="text-xs font-medium text-zinc-500">Detected Pages</p>
          <p className="mt-1 text-2xl font-semibold tracking-tight text-zinc-950">
            {mergedEvents.length}
          </p>
        </div>

        <div className="rounded-3xl border border-zinc-200/90 bg-white p-5 shadow-xs">
          <p className="text-xs font-medium text-zinc-500">Active Topics</p>
          <p className="mt-1 text-2xl font-semibold tracking-tight text-zinc-950">
            {activeTopicsCount}
          </p>
        </div>

        <div className="flex items-center justify-between rounded-3xl border border-zinc-200/90 bg-white p-5 shadow-xs">
          <div>
            <p className="text-xs font-medium text-zinc-500">Live Stream</p>
            <div className="mt-1.5 flex items-center gap-2">
              <span
                className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium ${
                  sseState === "LIVE"
                    ? "border-emerald-200 bg-emerald-50 text-emerald-700"
                    : "border-zinc-200 bg-zinc-100 text-zinc-600"
                }`}
              >
                <Radio className="h-3 w-3" />
                {sseState === "LIVE" ? "Live" : "Syncing"}
              </span>
            </div>
          </div>
          {sseState !== "LIVE" && (
            <button
              type="button"
              onClick={onReconnectSse}
              className="rounded-full border border-zinc-200 bg-white px-3 py-1.5 text-xs font-medium text-zinc-700 hover:bg-zinc-50 cursor-pointer"
            >
              Reconnect
            </button>
          )}
        </div>
      </div>

      {/* Filter & Search Bar */}
      <section className="rounded-3xl border border-zinc-200/90 bg-white p-4 shadow-xs sm:p-5">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="relative min-w-0 flex-1 basis-60">
            <Search className="pointer-events-none absolute left-3.5 top-1/2 h-4 w-4 -translate-y-1/2 text-zinc-400" />
            <input
              type="text"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              placeholder="Search by heading, website domain, or URL..."
              className="w-full rounded-full border border-zinc-200 bg-zinc-50/70 py-2 pl-10 pr-4 text-xs text-zinc-900 placeholder:text-zinc-400 focus:border-zinc-400 focus:bg-white focus:outline-none"
            />
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <select
              aria-label="Filter updates by topic"
              value={filterTopicId}
              onChange={(e) => setFilterTopicId(e.target.value)}
              className="rounded-full border border-zinc-200 bg-white px-3.5 py-2 text-xs text-zinc-700 focus:outline-none"
            >
              <option value="ALL">All topics</option>
              {topics.map((t) => (
                <option key={t.id} value={t.id}>
                  {t.name}
                </option>
              ))}
            </select>

            <div className="inline-flex items-center gap-1 rounded-full border border-zinc-200 bg-zinc-50 p-1">
              {(
                [
                  { id: "ALL", label: "All time" },
                  { id: "24H", label: "Last 24h" },
                  { id: "7D", label: "Last 7d" },
                ] as const
              ).map((opt) => (
                <button
                  key={opt.id}
                  type="button"
                  onClick={() => {
                    setNowMs(Date.now());
                    setTimeRange(opt.id);
                  }}
                  className={`rounded-full px-3 py-1 text-xs font-medium transition cursor-pointer ${
                    timeRange === opt.id
                      ? "bg-zinc-900 text-white shadow-xs"
                      : "text-zinc-600 hover:text-zinc-950"
                  }`}
                >
                  {opt.label}
                </button>
              ))}
            </div>

            <button
              type="button"
              onClick={() => {
                setNowMs(Date.now());
                void eventsQuery.refetch();
              }}
              aria-label="Refresh updates"
              className="inline-flex items-center gap-1.5 rounded-full border border-zinc-200 bg-white px-3.5 py-2 text-xs font-medium text-zinc-700 hover:bg-zinc-50 cursor-pointer"
            >
              <RefreshCw
                className={`h-3.5 w-3.5 ${eventsQuery.isFetching ? "animate-spin" : ""}`}
              />
              Refresh
            </button>
          </div>
        </div>
      </section>

      {sseError && (
        <div className="rounded-2xl border border-amber-200 bg-amber-50 px-4 py-2.5 text-xs text-amber-800">
          Live updates are reconnecting in the background...
        </div>
      )}

      {/* Detected Pages List */}
      {eventsQuery.isLoading && mergedEvents.length === 0 ? (
        <div className="rounded-3xl border border-zinc-200 bg-white p-12 text-center text-xs text-zinc-500">
          Loading detected updates...
        </div>
      ) : mergedEvents.length === 0 ? (
        <div className="rounded-3xl border border-dashed border-zinc-200 bg-white p-12 text-center">
          <Newspaper className="mx-auto h-8 w-8 text-zinc-300" />
          <p className="mt-3 text-sm font-semibold text-zinc-800">
            No detected pages yet
          </p>
          <p className="mt-1 text-xs text-zinc-500">
            Whenever a watched website publishes something matching your topics, its heading,
            domain name, timing, and page link will appear here.
          </p>
        </div>
      ) : (
        <div className="space-y-3">
          {mergedEvents.map((ev) => {
            const topicName = topicNameById.get(ev.topic_id) ?? "Tracked Topic";
            const domainName = extractSiteName(ev.canonical_url);
            const sent = feedbackSent[ev.id];
            const copied = copiedId === ev.id;

            return (
              <article
                key={ev.id}
                className="rounded-3xl border border-zinc-200/90 bg-white p-5 shadow-xs transition hover:border-zinc-300 sm:p-6"
              >
                {/* Top Row: Domain + Topic + Exact & Relative Timing */}
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="inline-flex items-center gap-1.5 rounded-full border border-zinc-200 bg-zinc-900 px-3 py-0.5 text-[11px] font-semibold text-white">
                      <Globe className="h-3 w-3" />
                      {domainName}
                    </span>
                    <span className="rounded-full border border-zinc-200 bg-zinc-50 px-2.5 py-0.5 text-[11px] font-medium text-zinc-700">
                      {topicName}
                    </span>
                  </div>

                  <div className="flex items-center gap-1.5 text-xs text-zinc-500">
                    <Clock className="h-3.5 w-3.5 text-zinc-400" />
                    <span className="font-medium text-zinc-700">
                      {formatRelativeTime(ev.created_at)}
                    </span>
                    <span className="text-zinc-300">·</span>
                    <span>{formatExactTime(ev.created_at)}</span>
                  </div>
                </div>

                {/* Detected Heading */}
                <h3 className="mt-3 text-base font-semibold leading-snug text-zinc-950 sm:text-lg">
                  {ev.title || domainName}
                </h3>

                {ev.snippet && (
                  <p className="mt-1.5 line-clamp-2 text-xs leading-relaxed text-zinc-600">
                    {ev.snippet}
                  </p>
                )}

                {/* Bottom Row: Page URL + Actions */}
                <div className="mt-4 flex flex-wrap items-center justify-between gap-3 border-t border-zinc-100 pt-3">
                  <div className="flex min-w-0 flex-1 items-center gap-2">
                    {isSafeHttpUrl(ev.canonical_url) ? (
                      <a
                        href={ev.canonical_url}
                        target="_blank"
                        rel="noreferrer"
                        className="inline-flex max-w-full items-center gap-1.5 truncate text-xs font-medium text-sky-700 hover:text-sky-800 hover:underline"
                      >
                        <ExternalLink className="h-3.5 w-3.5 shrink-0" />
                        <span className="truncate">{ev.canonical_url}</span>
                      </a>
                    ) : (
                      <span className="truncate text-xs text-zinc-400">
                        {ev.canonical_url}
                      </span>
                    )}
                  </div>

                  <div className="flex flex-wrap items-center gap-1.5">
                    <button
                      type="button"
                      onClick={() => void handleCopyUrl(ev.id, ev.canonical_url)}
                      className="inline-flex items-center gap-1 rounded-full border border-zinc-200 bg-white px-2.5 py-1 text-[11px] text-zinc-600 transition hover:text-zinc-950 cursor-pointer"
                    >
                      {copied ? (
                        <>
                          <Check className="h-3 w-3 text-emerald-600" />
                          Copied
                        </>
                      ) : (
                        <>
                          <Copy className="h-3 w-3" />
                          Copy URL
                        </>
                      )}
                    </button>

                    <button
                      type="button"
                      onClick={() => void handleFeedback(ev.id, true)}
                      className={`inline-flex items-center gap-1 rounded-full border px-2.5 py-1 text-[11px] transition cursor-pointer ${
                        sent === "up"
                          ? "border-emerald-200 bg-emerald-50 text-emerald-700"
                          : "border-zinc-200 bg-white text-zinc-500 hover:text-zinc-900"
                      }`}
                    >
                      <ThumbsUp className="h-3 w-3" />
                      Useful
                    </button>
                    <button
                      type="button"
                      onClick={() => void handleFeedback(ev.id, false)}
                      className={`inline-flex items-center gap-1 rounded-full border px-2.5 py-1 text-[11px] transition cursor-pointer ${
                        sent === "down"
                          ? "border-rose-200 bg-rose-50 text-rose-700"
                          : "border-zinc-200 bg-white text-zinc-500 hover:text-zinc-900"
                      }`}
                    >
                      <ThumbsDown className="h-3 w-3" />
                      Not relevant
                    </button>
                  </div>
                </div>
              </article>
            );
          })}
        </div>
      )}
    </div>
  );
}
