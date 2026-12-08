import { useCallback, useEffect, useMemo, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  ExternalLink,
  FileDiff,
  Radio,
  RefreshCw,
  ShieldAlert,
  Sparkles,
  ThumbsDown,
  ThumbsUp,
} from "lucide-react";
import {
  ApiError,
  listEvents,
  listTopics,
  submitEventFeedback,
  type SseConnectionState,
  type StoryEventType,
  type Topic,
  type VerifiedMatchEvent,
} from "../lib/api";

interface RadarFeedProps {
  apiKey: string;
  liveEvents: VerifiedMatchEvent[];
  sseState: SseConnectionState;
  sseError: string | null;
  onReconnectSse: () => void;
}

const EVENT_TYPE_STYLES: Record<
  StoryEventType,
  { label: string; className: string }
> = {
  NEW_STORY: {
    label: "NEW_STORY",
    className:
      "border-emerald-500/40 bg-emerald-500/15 text-emerald-300",
  },
  STORY_CORROBORATED: {
    label: "STORY_CORROBORATED",
    className:
      "border-amber-500/40 bg-amber-500/15 text-amber-300",
  },
  PAGE_CHANGED: {
    label: "PAGE_CHANGED",
    className:
      "border-sky-500/40 bg-sky-500/15 text-sky-300",
  },
};

function tierBadge(tier: number): { label: string; className: string } {
  if (tier === 1) {
    return {
      label: "Tier 1 · Keyword / Vector",
      className: "border-cyan-500/30 bg-cyan-500/10 text-cyan-300",
    };
  }
  if (tier === 2) {
    return {
      label: "Tier 2 · ONNX Reranker",
      className: "border-indigo-500/30 bg-indigo-500/10 text-indigo-300",
    };
  }
  return {
    label: `Tier ${tier} · Gemini Verifier`,
    className: "border-violet-500/30 bg-violet-500/10 text-violet-300",
  };
}

function formatTimestamp(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function DiffViewer({ diffSummary }: { diffSummary: string }) {
  const lines = diffSummary.split(/\r?\n/);
  return (
    <pre className="mt-2 max-h-64 overflow-auto rounded-lg border border-slate-800 bg-slate-950/90 p-3 font-mono text-xs leading-relaxed">
      {lines.map((line, idx) => {
        let color = "text-slate-300";
        if (line.startsWith("+") && !line.startsWith("+++")) {
          color = "bg-emerald-500/10 text-emerald-300";
        } else if (line.startsWith("-") && !line.startsWith("---")) {
          color = "bg-rose-500/10 text-rose-300";
        } else if (line.startsWith("@@")) {
          color = "text-cyan-400";
        } else if (line.startsWith("---") || line.startsWith("+++")) {
          color = "text-slate-500";
        }
        return (
          <div key={idx} className={`whitespace-pre-wrap px-1 ${color}`}>
            {line || " "}
          </div>
        );
      })}
    </pre>
  );
}

export function RadarFeed({
  apiKey,
  liveEvents,
  sseState,
  sseError,
  onReconnectSse,
}: RadarFeedProps) {
  const [topics, setTopics] = useState<Topic[]>([]);
  const [historicalEvents, setHistoricalEvents] = useState<VerifiedMatchEvent[]>([]);
  const [selectedTopicId, setSelectedTopicId] = useState<string>("");
  const [eventTypeFilter, setEventTypeFilter] = useState<StoryEventType | "ALL">("ALL");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [expandedDiffs, setExpandedDiffs] = useState<Record<string, boolean>>({});
  const [falseAlarmOpen, setFalseAlarmOpen] = useState<Record<string, boolean>>({});
  const [negKeywordDrafts, setNegKeywordDrafts] = useState<Record<string, string>>({});
  const [submittingFeedback, setSubmittingFeedback] = useState<Record<string, boolean>>({});
  const [feedbackResults, setFeedbackResults] = useState<
    Record<string, { type: "FALSE_ALARM" | "USEFUL"; keyword: string | null }>
  >({});
  const [feedbackErrors, setFeedbackErrors] = useState<Record<string, string>>({});

  const loadFeed = useCallback(async () => {
    if (!apiKey) {
      setTopics([]);
      setHistoricalEvents([]);
      return;
    }
    setLoading(true);
    setError(null);
    try {
      const [topicsRes, eventsRes] = await Promise.all([
        listTopics(),
        listEvents({
          topic_id: selectedTopicId || undefined,
          limit: 50,
          offset: 0,
        }),
      ]);
      setTopics(topicsRes.items);
      setHistoricalEvents(eventsRes.items);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : err instanceof Error
            ? err.message
            : "Failed to load radar feed"
      );
    } finally {
      setLoading(false);
    }
  }, [apiKey, selectedTopicId]);

  useEffect(() => {
    void loadFeed();
  }, [loadFeed]);

  const topicMap = useMemo(() => {
    const map = new Map<string, Topic>();
    for (const t of topics) map.set(t.id, t);
    return map;
  }, [topics]);

  const liveIdSet = useMemo(
    () => new Set(liveEvents.map((e) => e.id)),
    [liveEvents]
  );

  const mergedEvents = useMemo(() => {
    const byId = new Map<string, VerifiedMatchEvent>();
    for (const evt of liveEvents) {
      if (selectedTopicId && evt.topic_id !== selectedTopicId) continue;
      byId.set(evt.id, evt);
    }
    for (const evt of historicalEvents) {
      if (!byId.has(evt.id)) {
        byId.set(evt.id, evt);
      }
    }
    const combined = Array.from(byId.values()).sort(
      (a, b) =>
        new Date(b.created_at).getTime() - new Date(a.created_at).getTime()
    );
    if (eventTypeFilter === "ALL") return combined;
    return combined.filter((e) => e.event_type === eventTypeFilter);
  }, [liveEvents, historicalEvents, selectedTopicId, eventTypeFilter]);

  const handleFeedback = async (
    eventId: string,
    feedbackType: "FALSE_ALARM" | "USEFUL"
  ) => {
    const keyword =
      feedbackType === "FALSE_ALARM"
        ? (negKeywordDrafts[eventId] ?? "").trim() || null
        : null;
    setSubmittingFeedback((prev) => ({ ...prev, [eventId]: true }));
    setFeedbackErrors((prev) => {
      const copy = { ...prev };
      delete copy[eventId];
      return copy;
    });
    try {
      const res = await submitEventFeedback(eventId, {
        feedback_type: feedbackType,
        negative_keyword: keyword,
      });
      setFeedbackResults((prev) => ({
        ...prev,
        [eventId]: {
          type: feedbackType,
          keyword: res.feedback.added_negative_keyword,
        },
      }));
      setFalseAlarmOpen((prev) => ({ ...prev, [eventId]: false }));
      setTopics((prev) =>
        prev.map((t) => (t.id === res.topic.id ? res.topic : t))
      );
    } catch (err) {
      setFeedbackErrors((prev) => ({
        ...prev,
        [eventId]:
          err instanceof ApiError
            ? `${err.status}: ${err.detail}`
            : "Failed to submit feedback",
      }));
    } finally {
      setSubmittingFeedback((prev) => ({ ...prev, [eventId]: false }));
    }
  };

  if (!apiKey) {
    return (
      <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-8 text-center">
        <ShieldAlert className="mx-auto mb-3 h-10 w-10 text-amber-400" />
        <h2 className="text-lg font-semibold text-slate-100">
          API Key Required for Live Radar Feed
        </h2>
        <p className="mx-auto mt-2 max-w-lg text-sm text-slate-400">
          Enter your Bearer API key in the top bar to acquire a single-use SSE
          stream ticket (<code className="text-cyan-300">POST /v1/events/ticket</code>)
          and load verified match events.
        </p>
      </div>
    );
  }

  return (
    <div className="space-y-4">
      {/* Controls & SSE Stream Bar */}
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-slate-800 bg-slate-900/70 p-4">
        <div className="flex flex-wrap items-center gap-3">
          <div className="flex items-center gap-2">
            <Radio
              className={`h-4 w-4 ${
                sseState === "LIVE"
                  ? "animate-pulse text-emerald-400"
                  : sseState === "AUTH_ERROR"
                    ? "text-rose-400"
                    : "text-amber-400"
              }`}
            />
            <span className="text-sm font-medium text-slate-200">
              SSE Stream:{" "}
              <span
                className={
                  sseState === "LIVE"
                    ? "text-emerald-300"
                    : sseState === "AUTH_ERROR"
                      ? "text-rose-300"
                      : "text-amber-300"
                }
              >
                {sseState}
              </span>
            </span>
            {sseError && (
              <span className="text-xs text-rose-300">({sseError})</span>
            )}
          </div>
          {sseState !== "LIVE" && (
            <button
              type="button"
              onClick={onReconnectSse}
              className="rounded-lg border border-cyan-500/40 bg-cyan-500/10 px-2.5 py-1 text-xs font-medium text-cyan-300 hover:bg-cyan-500/20"
            >
              Reconnect SSE
            </button>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <select
            aria-label="Filter by topic"
            value={selectedTopicId}
            onChange={(e) => setSelectedTopicId(e.target.value)}
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-sm text-slate-200 focus:border-cyan-500 focus:outline-none"
          >
            <option value="">All Topics ({topics.length})</option>
            {topics.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name}
              </option>
            ))}
          </select>

          <select
            aria-label="Filter by story event type"
            value={eventTypeFilter}
            onChange={(e) =>
              setEventTypeFilter(e.target.value as StoryEventType | "ALL")
            }
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-sm text-slate-200 focus:border-cyan-500 focus:outline-none"
          >
            <option value="ALL">All Event Types</option>
            <option value="NEW_STORY">NEW_STORY</option>
            <option value="STORY_CORROBORATED">STORY_CORROBORATED</option>
            <option value="PAGE_CHANGED">PAGE_CHANGED</option>
          </select>

          <button
            type="button"
            onClick={() => void loadFeed()}
            disabled={loading}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-sm font-medium text-slate-200 hover:bg-slate-700 disabled:opacity-50"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
            Refresh
          </button>
        </div>
      </div>

      {error && (
        <div className="flex items-center gap-2 rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-sm text-rose-200">
          <AlertTriangle className="h-4 w-4 shrink-0 text-rose-400" />
          <span>{error}</span>
        </div>
      )}

      {/* Event Stream List */}
      {mergedEvents.length === 0 && !loading ? (
        <div className="rounded-xl border border-dashed border-slate-800 bg-slate-900/40 p-10 text-center">
          <Sparkles className="mx-auto mb-2 h-8 w-8 text-slate-600" />
          <p className="text-sm font-medium text-slate-300">
            No verified match events yet
          </p>
          <p className="mt-1 text-xs text-slate-500">
            Create a Topic, subscribe to a Domain or Source, and new matches will
            appear here in real time via SSE.
          </p>
        </div>
      ) : (
        <div className="space-y-3">
          {mergedEvents.map((ev) => {
            const topic = topicMap.get(ev.topic_id);
            const eventStyle = EVENT_TYPE_STYLES[ev.event_type] ?? {
              label: ev.event_type,
              className: "border-slate-600 bg-slate-800 text-slate-300",
            };
            const tier = tierBadge(ev.matched_tier);
            const isLive = liveIdSet.has(ev.id);
            const diffExpanded = Boolean(expandedDiffs[ev.id]);
            const feedbackDone = feedbackResults[ev.id];
            const isFalseAlarmOpen = Boolean(falseAlarmOpen[ev.id]);

            return (
              <article
                key={ev.id}
                className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 transition hover:border-slate-700"
              >
                <div className="flex flex-wrap items-start justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2">
                    {isLive && (
                      <span className="inline-flex items-center gap-1 rounded-full border border-emerald-400/40 bg-emerald-500/20 px-2 py-0.5 text-[11px] font-semibold text-emerald-200">
                        <span className="h-1.5 w-1.5 rounded-full bg-emerald-400" />
                        LIVE
                      </span>
                    )}
                    <span
                      className={`rounded-full border px-2.5 py-0.5 text-[11px] font-semibold tracking-wide ${eventStyle.className}`}
                    >
                      {eventStyle.label}
                    </span>
                    <span className="rounded-full border border-slate-700 bg-slate-800/80 px-2.5 py-0.5 text-[11px] font-medium text-slate-200">
                      {Math.round(ev.confidence * 100)}% conf
                    </span>
                    <span
                      className={`rounded-full border px-2.5 py-0.5 text-[11px] font-medium ${tier.className}`}
                    >
                      {tier.label}
                    </span>
                    {topic && (
                      <span className="rounded-md border border-slate-700 bg-slate-950 px-2 py-0.5 text-xs font-medium text-cyan-300">
                        {topic.name}
                      </span>
                    )}
                  </div>
                  <time className="font-mono text-xs text-slate-400">
                    {formatTimestamp(ev.created_at)}
                  </time>
                </div>

                <div className="mt-2.5">
                  <a
                    href={ev.canonical_url}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="inline-flex items-center gap-1.5 text-base font-semibold text-slate-100 hover:text-cyan-300"
                  >
                    <span>{ev.title || ev.canonical_url}</span>
                    <ExternalLink className="h-3.5 w-3.5 shrink-0 text-slate-400" />
                  </a>
                  <div className="mt-0.5 truncate font-mono text-xs text-slate-500">
                    {ev.canonical_url}
                  </div>
                  {ev.snippet && (
                    <p className="mt-2 text-sm leading-relaxed text-slate-300">
                      {ev.snippet}
                    </p>
                  )}
                </div>

                {/* Matched Keywords & Cluster Metadata */}
                <div className="mt-3 flex flex-wrap items-center gap-2 text-xs">
                  {ev.matched_keywords.map((kw) => (
                    <span
                      key={kw}
                      className="rounded border border-cyan-500/30 bg-cyan-500/10 px-2 py-0.5 font-mono text-[11px] text-cyan-200"
                    >
                      #{kw}
                    </span>
                  ))}
                  <span className="font-mono text-[11px] text-slate-500">
                    cluster:{ev.story_cluster_id.slice(0, 8)}
                  </span>
                  <span className="font-mono text-[11px] text-slate-500">
                    trigger:{ev.scrape_trigger_id.slice(0, 8)}
                  </span>
                </div>

                {/* Expandable diff_summary viewer */}
                {ev.diff_summary && (
                  <div className="mt-3">
                    <button
                      type="button"
                      onClick={() =>
                        setExpandedDiffs((prev) => ({
                          ...prev,
                          [ev.id]: !diffExpanded,
                        }))
                      }
                      className="inline-flex items-center gap-1.5 rounded-lg border border-sky-500/30 bg-sky-500/10 px-2.5 py-1 text-xs font-medium text-sky-300 hover:bg-sky-500/20"
                    >
                      <FileDiff className="h-3.5 w-3.5" />
                      {diffExpanded ? (
                        <>
                          <ChevronDown className="h-3.5 w-3.5" />
                          Hide Page Diff
                        </>
                      ) : (
                        <>
                          <ChevronRight className="h-3.5 w-3.5" />
                          Inspect diff_summary
                        </>
                      )}
                    </button>
                    {diffExpanded && <DiffViewer diffSummary={ev.diff_summary} />}
                  </div>
                )}

                {/* Alert Feedback Controls */}
                <div className="mt-3 border-t border-slate-800/80 pt-3">
                  {feedbackDone ? (
                    <div className="flex items-center gap-2 text-xs text-emerald-300">
                      <CheckCircle2 className="h-4 w-4" />
                      <span>
                        Recorded feedback: <strong>{feedbackDone.type}</strong>
                        {feedbackDone.keyword && (
                          <>
                            {" "}
                            · Added negative keyword{" "}
                            <code className="rounded bg-slate-800 px-1.5 py-0.5 text-amber-300">
                              {feedbackDone.keyword}
                            </code>
                          </>
                        )}
                      </span>
                    </div>
                  ) : (
                    <div className="space-y-2">
                      <div className="flex flex-wrap items-center gap-2">
                        <button
                          type="button"
                          disabled={submittingFeedback[ev.id]}
                          onClick={() => void handleFeedback(ev.id, "USEFUL")}
                          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800/80 px-2.5 py-1 text-xs font-medium text-slate-200 hover:border-emerald-500/40 hover:text-emerald-300 disabled:opacity-50"
                        >
                          <ThumbsUp className="h-3.5 w-3.5" />
                          Mark Useful
                        </button>
                        <button
                          type="button"
                          disabled={submittingFeedback[ev.id]}
                          onClick={() =>
                            setFalseAlarmOpen((prev) => ({
                              ...prev,
                              [ev.id]: !isFalseAlarmOpen,
                            }))
                          }
                          className="inline-flex items-center gap-1.5 rounded-lg border border-rose-500/30 bg-rose-500/10 px-2.5 py-1 text-xs font-medium text-rose-300 hover:bg-rose-500/20 disabled:opacity-50"
                        >
                          <ThumbsDown className="h-3.5 w-3.5" />
                          Mark False Alarm
                        </button>
                      </div>

                      {isFalseAlarmOpen && (
                        <div className="flex flex-wrap items-center gap-2 rounded-lg border border-slate-800 bg-slate-950/80 p-2.5">
                          <input
                            type="text"
                            value={negKeywordDrafts[ev.id] ?? ""}
                            onChange={(e) =>
                              setNegKeywordDrafts((prev) => ({
                                ...prev,
                                [ev.id]: e.target.value,
                              }))
                            }
                            placeholder="Optional: Add Negative Keyword (e.g. hiring, webinar)"
                            className="min-w-[240px] flex-1 rounded-md border border-slate-700 bg-slate-900 px-2.5 py-1 text-xs text-slate-100 placeholder:text-slate-500 focus:border-rose-500 focus:outline-none"
                          />
                          <button
                            type="button"
                            disabled={submittingFeedback[ev.id]}
                            onClick={() => void handleFeedback(ev.id, "FALSE_ALARM")}
                            className="rounded-md bg-rose-600 px-3 py-1 text-xs font-semibold text-white hover:bg-rose-500 disabled:opacity-50"
                          >
                            {submittingFeedback[ev.id]
                              ? "Saving..."
                              : "Confirm False Alarm"}
                          </button>
                        </div>
                      )}

                      {feedbackErrors[ev.id] && (
                        <p className="text-xs text-rose-400">
                          {feedbackErrors[ev.id]}
                        </p>
                      )}
                    </div>
                  )}
                </div>
              </article>
            );
          })}
        </div>
      )}
    </div>
  );
}
