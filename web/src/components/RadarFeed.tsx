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
import { Badge, Button, Card, Input, Select } from "./ui/primitives";

interface RadarFeedProps {
  apiKey: string;
  liveEvents: VerifiedMatchEvent[];
  sseState: SseConnectionState;
  sseError: string | null;
  onReconnectSse: () => void;
}

type BadgeTone = "neutral" | "success" | "info" | "warn" | "danger";

const EVENT_TYPE_BADGE: Record<
  StoryEventType,
  { label: string; tone: BadgeTone }
> = {
  NEW_STORY: {
    label: "NEW_STORY",
    tone: "success",
  },
  STORY_CORROBORATED: {
    label: "STORY_CORROBORATED",
    tone: "warn",
  },
  PAGE_CHANGED: {
    label: "PAGE_CHANGED",
    tone: "info",
  },
};

function tierBadge(tier: number): { label: string; tone: BadgeTone } {
  if (tier === 1) {
    return {
      label: "Tier 1 · Keyword / Vector",
      tone: "info",
    };
  }
  if (tier === 2) {
    return {
      label: "Tier 2 · ONNX Reranker",
      tone: "neutral",
    };
  }
  return {
    label: `Tier ${tier} · Gemini Verifier`,
    tone: "neutral",
  };
}

function isSafeHttpUrl(raw: string): boolean {
  try {
    const parsed = new URL(raw);
    return parsed.protocol === "http:" || parsed.protocol === "https:";
  } catch {
    return false;
  }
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
    <pre className="mt-3 max-h-64 overflow-auto rounded-2xl border border-zinc-200 bg-zinc-50 p-4 font-mono text-xs leading-relaxed">
      {lines.map((line, idx) => {
        let color = "text-zinc-700";
        if (line.startsWith("+") && !line.startsWith("+++")) {
          color = "bg-emerald-50 text-emerald-700";
        } else if (line.startsWith("-") && !line.startsWith("---")) {
          color = "bg-rose-50 text-rose-700";
        } else if (line.startsWith("@@")) {
          color = "text-sky-700";
        } else if (line.startsWith("---") || line.startsWith("+++")) {
          color = "text-zinc-500";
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
      <Card className="mx-auto max-w-xl p-10 text-center">
        <ShieldAlert className="mx-auto h-8 w-8 text-amber-600" />
        <h2 className="mt-4 text-lg font-semibold text-zinc-950">
          API Key Required for Live Radar Feed
        </h2>
        <p className="mx-auto mt-2 max-w-lg text-sm text-zinc-600">
          Enter your Bearer API key in the top bar to acquire a single-use SSE
          stream ticket (
          <code className="rounded-full border border-zinc-200 bg-zinc-50 px-2 py-0.5 font-mono text-xs text-zinc-900">
            POST /v1/events/ticket
          </code>
          ) and load verified match events.
        </p>
      </Card>
    );
  }

  return (
    <div className="space-y-6">
      {/* Controls & SSE Stream Bar */}
      <Card className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2.5">
          <Badge
            tone={
              sseState === "LIVE"
                ? "success"
                : sseState === "AUTH_ERROR"
                  ? "danger"
                  : "warn"
            }
            className="gap-2 px-3 py-1 text-xs"
          >
            <Radio
              className={`h-3.5 w-3.5 ${
                sseState === "LIVE" ? "animate-pulse" : ""
              }`}
            />
            SSE Stream: {sseState}
          </Badge>
          {sseError && (
            <span className="text-xs text-rose-700">({sseError})</span>
          )}
          {sseState !== "LIVE" && (
            <Button
              type="button"
              variant="secondary"
              size="sm"
              onClick={onReconnectSse}
            >
              Reconnect SSE
            </Button>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <Select
            aria-label="Filter by topic"
            value={selectedTopicId}
            onChange={(e) => setSelectedTopicId(e.target.value)}
            className="rounded-full"
          >
            <option value="">All Topics ({topics.length})</option>
            {topics.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name}
              </option>
            ))}
          </Select>

          <Select
            aria-label="Filter by story event type"
            value={eventTypeFilter}
            onChange={(e) =>
              setEventTypeFilter(e.target.value as StoryEventType | "ALL")
            }
            className="rounded-full"
          >
            <option value="ALL">All Event Types</option>
            <option value="NEW_STORY">NEW_STORY</option>
            <option value="STORY_CORROBORATED">STORY_CORROBORATED</option>
            <option value="PAGE_CHANGED">PAGE_CHANGED</option>
          </Select>

          <Button
            type="button"
            variant="secondary"
            size="md"
            onClick={() => void loadFeed()}
            disabled={loading}
          >
            <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
            Refresh
          </Button>
        </div>
      </Card>

      {error && (
        <div className="flex items-center gap-2.5 rounded-2xl border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-700">
          <AlertTriangle className="h-4 w-4 shrink-0 text-rose-600" />
          <span>{error}</span>
        </div>
      )}

      {/* Event Stream List */}
      {mergedEvents.length === 0 && !loading ? (
        <Card className="bg-zinc-50/70 p-12 text-center">
          <Sparkles className="mx-auto mb-3 h-8 w-8 text-zinc-400" />
          <p className="text-sm font-medium text-zinc-900">
            No verified match events yet
          </p>
          <p className="mt-1.5 text-xs text-zinc-500">
            Create a Topic, subscribe to a Domain or Source, and new matches will
            appear here in real time via SSE.
          </p>
        </Card>
      ) : (
        <div className="space-y-4">
          {mergedEvents.map((ev) => {
            const topic = topicMap.get(ev.topic_id);
            const eventBadge = EVENT_TYPE_BADGE[ev.event_type] ?? {
              label: ev.event_type,
              tone: "neutral" as BadgeTone,
            };
            const tier = tierBadge(ev.matched_tier);
            const isLive = liveIdSet.has(ev.id);
            const diffExpanded = Boolean(expandedDiffs[ev.id]);
            const feedbackDone = feedbackResults[ev.id];
            const isFalseAlarmOpen = Boolean(falseAlarmOpen[ev.id]);

            return (
              <article
                key={ev.id}
                className="group rounded-3xl border border-zinc-200/90 bg-white p-6 shadow-sm transition hover:border-zinc-300 hover:shadow-md"
              >
                <div className="flex flex-wrap items-start justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2">
                    {isLive && (
                      <Badge tone="success" className="gap-1.5 font-semibold">
                        <span className="h-1.5 w-1.5 rounded-full bg-emerald-500" />
                        LIVE
                      </Badge>
                    )}
                    <Badge tone={eventBadge.tone} className="tracking-wide">
                      {eventBadge.label}
                    </Badge>
                    <Badge tone="neutral">
                      {Math.round(ev.confidence * 100)}% conf
                    </Badge>
                    <Badge tone={tier.tone}>
                      {tier.label}
                    </Badge>
                    {topic && (
                      <Badge tone="neutral">
                        {topic.name}
                      </Badge>
                    )}
                  </div>
                  <time className="font-mono text-xs text-zinc-500">
                    {formatTimestamp(ev.created_at)}
                  </time>
                </div>

                <div className="mt-3.5">
                  {isSafeHttpUrl(ev.canonical_url) ? (
                    <a
                      href={ev.canonical_url}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex items-center gap-1.5 text-base font-semibold text-zinc-950 transition hover:text-sky-700"
                    >
                      <span>{ev.title || ev.canonical_url}</span>
                      <ExternalLink className="h-3.5 w-3.5 shrink-0 text-zinc-400 transition group-hover:text-sky-700" />
                    </a>
                  ) : (
                    <span className="inline-flex items-center gap-1.5 text-base font-semibold text-zinc-950">
                      <span>{ev.title || ev.canonical_url}</span>
                    </span>
                  )}
                  <div className="mt-1 truncate font-mono text-xs text-zinc-500">
                    {ev.canonical_url}
                  </div>
                  {ev.snippet && (
                    <p className="mt-2.5 text-sm leading-relaxed text-zinc-600">
                      {ev.snippet}
                    </p>
                  )}
                </div>

                {/* Matched Keywords & Cluster Metadata */}
                <div className="mt-3.5 flex flex-wrap items-center gap-2 text-xs">
                  {ev.matched_keywords.map((kw, idx) => (
                    <Badge
                      key={`${kw}-${idx}`}
                      tone="neutral"
                      className="font-mono"
                    >
                      #{kw}
                    </Badge>
                  ))}
                  <span className="font-mono text-[11px] text-zinc-500">
                    cluster:{ev.story_cluster_id.slice(0, 8)}
                  </span>
                  <span className="font-mono text-[11px] text-zinc-500">
                    trigger:{ev.scrape_trigger_id.slice(0, 8)}
                  </span>
                </div>

                {/* Expandable diff_summary viewer */}
                {ev.diff_summary && (
                  <div className="mt-3.5">
                    <Button
                      type="button"
                      variant="secondary"
                      size="sm"
                      onClick={() =>
                        setExpandedDiffs((prev) => ({
                          ...prev,
                          [ev.id]: !diffExpanded,
                        }))
                      }
                      className="border-sky-200 bg-sky-50 text-sky-700 hover:bg-sky-100"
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
                    </Button>
                    {diffExpanded && <DiffViewer diffSummary={ev.diff_summary} />}
                  </div>
                )}

                {/* Alert Feedback Controls */}
                <div className="mt-4 border-t border-zinc-200 pt-3.5">
                  {feedbackDone ? (
                    <div className="flex items-center gap-2 text-xs text-emerald-700">
                      <CheckCircle2 className="h-4 w-4 shrink-0" />
                      <span>
                        Recorded feedback: <strong>{feedbackDone.type}</strong>
                        {feedbackDone.keyword && (
                          <>
                            {" "}
                            · Added negative keyword{" "}
                            <code className="rounded-full border border-zinc-200 bg-zinc-50 px-2 py-0.5 font-mono text-amber-700">
                              {feedbackDone.keyword}
                            </code>
                          </>
                        )}
                      </span>
                    </div>
                  ) : (
                    <div className="space-y-2.5">
                      <div className="flex flex-wrap items-center gap-2">
                        <Button
                          type="button"
                          variant="secondary"
                          size="sm"
                          disabled={submittingFeedback[ev.id]}
                          onClick={() => void handleFeedback(ev.id, "USEFUL")}
                          className="hover:border-emerald-300 hover:text-emerald-700"
                        >
                          <ThumbsUp className="h-3.5 w-3.5" />
                          Mark Useful
                        </Button>
                        <Button
                          type="button"
                          variant="danger"
                          size="sm"
                          disabled={submittingFeedback[ev.id]}
                          onClick={() =>
                            setFalseAlarmOpen((prev) => ({
                              ...prev,
                              [ev.id]: !isFalseAlarmOpen,
                            }))
                          }
                        >
                          <ThumbsDown className="h-3.5 w-3.5" />
                          Mark False Alarm
                        </Button>
                      </div>

                      {isFalseAlarmOpen && (
                        <div className="flex flex-wrap items-center gap-2 rounded-2xl border border-zinc-200 bg-zinc-50/70 p-2.5">
                          <Input
                            type="text"
                            value={negKeywordDrafts[ev.id] ?? ""}
                            onChange={(e) =>
                              setNegKeywordDrafts((prev) => ({
                                ...prev,
                                [ev.id]: e.target.value,
                              }))
                            }
                            placeholder="Optional: Add Negative Keyword (e.g. hiring, webinar)"
                            className="min-w-[240px] flex-1 rounded-full focus:border-rose-400"
                          />
                          <Button
                            type="button"
                            variant="danger"
                            size="sm"
                            disabled={submittingFeedback[ev.id]}
                            onClick={() => void handleFeedback(ev.id, "FALSE_ALARM")}
                          >
                            {submittingFeedback[ev.id]
                              ? "Saving..."
                              : "Confirm False Alarm"}
                          </Button>
                        </div>
                      )}

                      {feedbackErrors[ev.id] && (
                        <p className="text-xs text-rose-600">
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
