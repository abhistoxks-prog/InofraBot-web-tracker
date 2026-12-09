import { useMemo, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  AlertTriangle,
  Bell,
  CheckCircle2,
  Edit3,
  Link2,
  Pause,
  Play,
  Plus,
  RefreshCw,
  ShieldAlert,
  Tag,
  Trash2,
} from "lucide-react";
import {
  addTopicSubscription,
  ApiError,
  createTopic,
  deleteTopic,
  getTopic,
  removeTopicSubscription,
  updateTopic,
  type Domain,
  type Source,
  type SourcePack,
  type Topic,
  type TopicSensitivity,
  type TopicSourceLink,
  type TrackingModeHint,
  type WebhookPublicView,
} from "../lib/api";
import {
  queryKeys,
  useDomainsQuery,
  usePacksQuery,
  useSourcesQuery,
  useTopicsQuery,
  useWebhooksQuery,
} from "../lib/queries";
import { SourcePacksPanel } from "./topics/SourcePacksPanel";
import { WebhooksPanel } from "./topics/WebhooksPanel";
import {
  Badge,
  Button,
  Card,
  Input,
  Select,
  Textarea,
} from "./ui/primitives";

interface TopicsManagerProps {
  apiKey: string;
}

const EMPTY_TOPICS: Topic[] = [];
const EMPTY_SOURCES: Source[] = [];
const EMPTY_DOMAINS: Domain[] = [];
const EMPTY_PACKS: SourcePack[] = [];
const EMPTY_WEBHOOKS: WebhookPublicView[] = [];
const EMPTY_LINKS: TopicSourceLink[] = [];

function parseCsvList(raw: string): string[] {
  return raw
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

function formatCsvList(items: string[]): string {
  return items.join(", ");
}

export function TopicsManager({ apiKey }: TopicsManagerProps) {
  const queryClient = useQueryClient();

  const topicsQuery = useTopicsQuery(apiKey);
  const sourcesQuery = useSourcesQuery(apiKey);
  const domainsQuery = useDomainsQuery(apiKey);
  const packsQuery = usePacksQuery(apiKey);
  const webhooksQuery = useWebhooksQuery(apiKey);

  const topics = topicsQuery.data ?? EMPTY_TOPICS;
  const sources = sourcesQuery.data ?? EMPTY_SOURCES;
  const domains = domainsQuery.data ?? EMPTY_DOMAINS;
  const packs = packsQuery.data ?? EMPTY_PACKS;
  const webhooks = webhooksQuery.data ?? EMPTY_WEBHOOKS;

  const [selectedTopicId, setSelectedTopicId] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  // Create / Edit Topic Form
  const [editingTopicId, setEditingTopicId] = useState<string | null>(null);
  const [topicName, setTopicName] = useState("");
  const [topicPrompt, setTopicPrompt] = useState("");
  const [topicKeywords, setTopicKeywords] = useState("");
  const [topicMustContain, setTopicMustContain] = useState("");
  const [topicNegativeKeywords, setTopicNegativeKeywords] = useState("");
  const [topicComplexRule, setTopicComplexRule] = useState("");
  const [topicSensitivity, setTopicSensitivity] =
    useState<TopicSensitivity>("balanced");
  const [topicBusy, setTopicBusy] = useState(false);

  // Subscribe form
  const [subTargetType, setSubTargetType] = useState<
    "url" | "domain_id" | "source_id" | "pack_id"
  >("url");
  const [subUrl, setSubUrl] = useState("");
  const [subModeHint, setSubModeHint] = useState<TrackingModeHint>("AUTO");
  const [subTargetId, setSubTargetId] = useState("");
  const [subBusy, setSubBusy] = useState(false);

  const effectiveSelectedTopicId = useMemo(() => {
    if (selectedTopicId && topics.some((t) => t.id === selectedTopicId)) {
      return selectedTopicId;
    }
    return topics[0]?.id ?? "";
  }, [topics, selectedTopicId]);

  const topicDetailQuery = useQuery({
    queryKey: ["topicDetail", apiKey, effectiveSelectedTopicId] as const,
    queryFn: () => getTopic(effectiveSelectedTopicId),
    enabled: Boolean(apiKey && effectiveSelectedTopicId),
  });

  const selectedTopicLinks =
    topicDetailQuery.data?.subscriptions ?? EMPTY_LINKS;

  const selectedTopic = useMemo(
    () => topics.find((t) => t.id === effectiveSelectedTopicId) ?? null,
    [topics, effectiveSelectedTopicId]
  );

  const isRefreshing =
    topicsQuery.isFetching ||
    sourcesQuery.isFetching ||
    domainsQuery.isFetching ||
    packsQuery.isFetching ||
    webhooksQuery.isFetching;

  const queryError =
    topicsQuery.error ??
    sourcesQuery.error ??
    domainsQuery.error ??
    packsQuery.error ??
    webhooksQuery.error;

  const displayError =
    error ??
    (queryError
      ? queryError instanceof ApiError
        ? `${queryError.status}: ${queryError.detail}`
        : "Failed to load topics & packs data"
      : null);

  const handleRefreshAll = async () => {
    setError(null);
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: queryKeys.topics(apiKey) }),
      queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) }),
      queryClient.invalidateQueries({ queryKey: queryKeys.domains(apiKey) }),
      queryClient.invalidateQueries({ queryKey: queryKeys.packs(apiKey) }),
      queryClient.invalidateQueries({ queryKey: queryKeys.webhooks(apiKey) }),
      effectiveSelectedTopicId
        ? queryClient.invalidateQueries({
            queryKey: ["topicDetail", apiKey, effectiveSelectedTopicId],
          })
        : Promise.resolve(),
    ]);
  };

  const resetTopicForm = () => {
    setEditingTopicId(null);
    setTopicName("");
    setTopicPrompt("");
    setTopicKeywords("");
    setTopicMustContain("");
    setTopicNegativeKeywords("");
    setTopicComplexRule("");
    setTopicSensitivity("balanced");
  };

  const startEditTopic = (topic: Topic) => {
    setEditingTopicId(topic.id);
    setTopicName(topic.name);
    setTopicPrompt(topic.prompt);
    setTopicKeywords(formatCsvList(topic.keywords));
    setTopicMustContain(formatCsvList(topic.must_contain));
    setTopicNegativeKeywords(formatCsvList(topic.negative_keywords));
    setTopicComplexRule(topic.complex_rule ?? "");
    setTopicSensitivity(topic.sensitivity);
  };

  const handleSaveTopic = async (e: React.FormEvent) => {
    e.preventDefault();
    setTopicBusy(true);
    setError(null);
    setNotice(null);
    const payload = {
      name: topicName.trim(),
      prompt: topicPrompt.trim(),
      keywords: parseCsvList(topicKeywords),
      must_contain: parseCsvList(topicMustContain),
      negative_keywords: parseCsvList(topicNegativeKeywords),
      complex_rule: topicComplexRule.trim() || null,
      sensitivity: topicSensitivity,
    };

    try {
      if (editingTopicId) {
        const res = await updateTopic(editingTopicId, payload);
        await queryClient.invalidateQueries({
          queryKey: queryKeys.topics(apiKey),
        });
        setNotice(`Updated topic "${res.topic.name}".`);
        resetTopicForm();
      } else {
        const res = await createTopic(payload);
        setSelectedTopicId(res.topic.id);
        await queryClient.invalidateQueries({
          queryKey: queryKeys.topics(apiKey),
        });
        setNotice(`Created topic "${res.topic.name}" and embedded in Qdrant.`);
        resetTopicForm();
      }
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to save topic"
      );
    } finally {
      setTopicBusy(false);
    }
  };

  const handleToggleTopicStatus = async (topic: Topic) => {
    const nextStatus = topic.status === "ACTIVE" ? "PAUSED" : "ACTIVE";
    setError(null);
    try {
      const res = await updateTopic(topic.id, { status: nextStatus });
      await queryClient.invalidateQueries({
        queryKey: queryKeys.topics(apiKey),
      });
      setNotice(`Topic "${res.topic.name}" is now ${res.topic.status}.`);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to toggle topic status"
      );
    }
  };

  const handleDeleteTopic = async (topic: Topic) => {
    setError(null);
    try {
      await deleteTopic(topic.id);
      if (selectedTopicId === topic.id) {
        setSelectedTopicId(null);
      }
      if (editingTopicId === topic.id) resetTopicForm();
      queryClient.removeQueries({
        queryKey: ["topicDetail", apiKey, topic.id],
      });
      await queryClient.invalidateQueries({
        queryKey: queryKeys.topics(apiKey),
      });
      setNotice(`Deleted topic "${topic.name}".`);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to delete topic"
      );
    }
  };

  const handleSubscribe = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!effectiveSelectedTopicId) return;
    setSubBusy(true);
    setError(null);
    setNotice(null);

    try {
      const body =
        subTargetType === "url"
          ? { url: subUrl.trim(), tracking_mode_hint: subModeHint }
          : subTargetType === "domain_id"
            ? { domain_id: subTargetId }
            : subTargetType === "source_id"
              ? { source_id: subTargetId, tracking_mode_hint: subModeHint }
              : { pack_id: subTargetId };

      const res = await addTopicSubscription(effectiveSelectedTopicId, body);
      setSubUrl("");
      setSubTargetId("");
      await Promise.all([
        queryClient.invalidateQueries({
          queryKey: ["topicDetail", apiKey, effectiveSelectedTopicId],
        }),
        queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.domains(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.topics(apiKey) }),
      ]);
      setNotice(
        `Subscribed! Created ${res.links.length} link(s)` +
          (res.activated_section_ids.length > 0
            ? ` and activated ${res.activated_section_ids.length} domain section(s).`
            : ".")
      );
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to create subscription"
      );
    } finally {
      setSubBusy(false);
    }
  };

  const handleUnsubscribe = async (linkId: string) => {
    if (!effectiveSelectedTopicId) return;
    setError(null);
    try {
      await removeTopicSubscription(effectiveSelectedTopicId, linkId);
      await queryClient.invalidateQueries({
        queryKey: ["topicDetail", apiKey, effectiveSelectedTopicId],
      });
      setNotice("Removed subscription link.");
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to remove subscription"
      );
    }
  };

  const sourceMap = useMemo(
    () => new Map(sources.map((s) => [s.id, s])),
    [sources]
  );
  const domainMap = useMemo(
    () => new Map(domains.map((d) => [d.id, d])),
    [domains]
  );
  const packMap = useMemo(
    () => new Map(packs.map((p) => [p.id, p])),
    [packs]
  );

  if (!apiKey) {
    return (
      <Card className="mx-auto max-w-xl p-10 text-center">
        <ShieldAlert className="mx-auto mb-3 h-8 w-8 text-zinc-400" />
        <h2 className="text-lg font-semibold tracking-tight text-zinc-950">
          API Key Required for Topics &amp; Packs Manager
        </h2>
        <p className="mt-2 text-sm text-zinc-600">
          Enter your Bearer API key in the top bar to manage topics,
          many-to-many subscriptions, packs, and webhooks.
        </p>
      </Card>
    );
  }

  return (
    <div className="space-y-8">
      {displayError && (
        <div className="flex items-center gap-2.5 rounded-2xl border border-rose-200 bg-rose-50 px-4 py-3 text-xs text-rose-700">
          <AlertTriangle className="h-4 w-4 shrink-0 text-rose-600" />
          <span>{displayError}</span>
        </div>
      )}

      {notice && (
        <div className="flex items-center gap-2.5 rounded-2xl border border-emerald-200 bg-emerald-50 px-4 py-3 text-xs text-emerald-700">
          <CheckCircle2 className="h-4 w-4 shrink-0 text-emerald-600" />
          <span>{notice}</span>
        </div>
      )}

      {/* ================================================================== */}
      {/* 1. Topics CRUD + Subscriptions                                     */}
      {/* ================================================================== */}
      <div className="grid gap-6 lg:grid-cols-12">
        {/* Create/Edit Topic Form */}
        <Card className="lg:col-span-5">
          <div className="flex items-center justify-between gap-3">
            <h2 className="flex items-center gap-2.5 text-base font-semibold tracking-tight text-zinc-950">
              <Tag className="h-4 w-4 text-zinc-500" />
              {editingTopicId ? "Edit Topic" : "Create Semantic Topic"}
            </h2>
            {editingTopicId && (
              <Button
                type="button"
                variant="secondary"
                size="sm"
                onClick={resetTopicForm}
              >
                Cancel Edit
              </Button>
            )}
          </div>

          <form onSubmit={(e) => void handleSaveTopic(e)} className="mt-5 space-y-4">
            <div>
              <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                Topic Name
              </label>
              <Input
                type="text"
                required
                value={topicName}
                onChange={(e) => setTopicName(e.target.value)}
                placeholder="e.g. TSMC supply chain"
                className="px-4 py-2.5 text-sm"
              />
            </div>

            <div>
              <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                Semantic Prompt
              </label>
              <Textarea
                required
                rows={2}
                value={topicPrompt}
                onChange={(e) => setTopicPrompt(e.target.value)}
                placeholder="Track semiconductor fab expansions, CoWoS packaging bottlenecks, and TSMC supplier announcements."
                className="px-4 py-2.5 text-sm"
              />
            </div>

            <div className="grid gap-3 sm:grid-cols-2">
              <div>
                <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                  Keywords (comma-separated)
                </label>
                <Input
                  type="text"
                  value={topicKeywords}
                  onChange={(e) => setTopicKeywords(e.target.value)}
                  placeholder="TSMC, CoWoS, Arizona fab"
                />
              </div>
              <div>
                <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                  Must Contain (comma-separated)
                </label>
                <Input
                  type="text"
                  value={topicMustContain}
                  onChange={(e) => setTopicMustContain(e.target.value)}
                  placeholder="optional required terms"
                />
              </div>
            </div>

            <div className="grid gap-3 sm:grid-cols-2">
              <div>
                <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                  Negative Keywords
                </label>
                <Input
                  type="text"
                  value={topicNegativeKeywords}
                  onChange={(e) => setTopicNegativeKeywords(e.target.value)}
                  placeholder="internship, webinar, stock tip"
                />
              </div>
              <div>
                <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                  Sensitivity
                </label>
                <Select
                  value={topicSensitivity}
                  onChange={(e) =>
                    setTopicSensitivity(e.target.value as TopicSensitivity)
                  }
                  className="w-full"
                >
                  <option value="strict">strict</option>
                  <option value="balanced">balanced</option>
                  <option value="broad">broad</option>
                </Select>
              </div>
            </div>

            <div>
              <label className="mb-1.5 block text-xs font-medium text-zinc-600">
                Complex Rule (Optional Tier-3 Gemini Verifier)
              </label>
              <Input
                type="text"
                value={topicComplexRule}
                onChange={(e) => setTopicComplexRule(e.target.value)}
                placeholder="Requires GEMINI_API_KEY configured on server (returns 422 if unset)"
              />
            </div>

            <Button
              type="submit"
              variant="primary"
              size="lg"
              disabled={topicBusy}
              className="w-full"
            >
              <Plus className="h-4 w-4" />
              {topicBusy
                ? "Saving..."
                : editingTopicId
                  ? "Update Topic"
                  : "Create Topic"}
            </Button>
          </form>
        </Card>

        {/* Topic List & Subscriptions */}
        <Card className="space-y-5 lg:col-span-7">
          <div className="flex items-center justify-between gap-3">
            <div className="flex items-center gap-2.5">
              <h2 className="flex items-center gap-2.5 text-base font-semibold tracking-tight text-zinc-950">
                <Bell className="h-4 w-4 text-zinc-500" />
                Your Topics
              </h2>
              <Badge tone="neutral">{topics.length}</Badge>
            </div>
            <Button
              type="button"
              variant="secondary"
              size="sm"
              onClick={() => void handleRefreshAll()}
            >
              <RefreshCw
                className={`h-3.5 w-3.5 ${isRefreshing ? "animate-spin" : ""}`}
              />
              Refresh
            </Button>
          </div>

          {topics.length === 0 ? (
            <div className="rounded-2xl border border-dashed border-zinc-200 bg-zinc-50/70 p-8 text-center text-xs text-zinc-500">
              No topics created yet.
            </div>
          ) : (
            <div className="max-h-80 space-y-2.5 overflow-y-auto pr-1">
              {topics.map((t) => {
                const isSelected = t.id === effectiveSelectedTopicId;
                return (
                  <div
                    key={t.id}
                    onClick={() => setSelectedTopicId(t.id)}
                    className={`cursor-pointer rounded-2xl border p-4 transition ${
                      isSelected
                        ? "border-zinc-900 bg-zinc-50/70 shadow-xs"
                        : "border-zinc-200 bg-white hover:border-zinc-300 hover:bg-zinc-50/70"
                    }`}
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="text-sm font-semibold text-zinc-950">
                          {t.name}
                        </span>
                        <Badge
                          tone={t.status === "ACTIVE" ? "success" : "warn"}
                          className="text-[10px]"
                        >
                          {t.status}
                        </Badge>
                        <Badge tone="neutral" className="text-[10px]">
                          {t.sensitivity}
                        </Badge>
                      </div>

                      <div
                        className="flex items-center gap-1"
                        onClick={(e) => e.stopPropagation()}
                      >
                        <Button
                          type="button"
                          variant="secondary"
                          size="icon"
                          title={
                            t.status === "ACTIVE"
                              ? "Pause Topic"
                              : "Resume Topic"
                          }
                          onClick={() => void handleToggleTopicStatus(t)}
                          className="h-7 w-7"
                        >
                          {t.status === "ACTIVE" ? (
                            <Pause className="h-3.5 w-3.5" />
                          ) : (
                            <Play className="h-3.5 w-3.5" />
                          )}
                        </Button>
                        <Button
                          type="button"
                          variant="secondary"
                          size="icon"
                          title="Edit Topic"
                          onClick={() => startEditTopic(t)}
                          className="h-7 w-7"
                        >
                          <Edit3 className="h-3.5 w-3.5" />
                        </Button>
                        <Button
                          type="button"
                          variant="secondary"
                          size="icon"
                          title="Delete Topic"
                          onClick={() => void handleDeleteTopic(t)}
                          className="h-7 w-7 hover:border-rose-200 hover:bg-rose-50 hover:text-rose-700"
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </Button>
                      </div>
                    </div>

                    <p className="mt-1.5 line-clamp-2 text-xs text-zinc-600">
                      {t.prompt}
                    </p>
                    {(t.keywords.length > 0 || t.negative_keywords.length > 0) && (
                      <div className="mt-2.5 flex flex-wrap gap-1.5">
                        {t.keywords.map((kw, idx) => (
                          <Badge
                            key={`kw-${idx}-${kw}`}
                            tone="neutral"
                            className="font-mono text-[11px]"
                          >
                            +{kw}
                          </Badge>
                        ))}
                        {t.negative_keywords.map((nk, idx) => (
                          <Badge
                            key={`nk-${idx}-${nk}`}
                            tone="danger"
                            className="font-mono text-[11px]"
                          >
                            -{nk}
                          </Badge>
                        ))}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )}

          {/* Selected Topic Subscriptions */}
          {selectedTopic && (
            <div className="border-t border-zinc-200 pt-5">
              <div className="flex items-center gap-2">
                <h3 className="flex items-center gap-2 text-sm font-semibold text-zinc-950">
                  <Link2 className="h-4 w-4 text-zinc-500" />
                  Subscriptions for &ldquo;{selectedTopic.name}&rdquo;
                </h3>
                <Badge tone="neutral">{selectedTopicLinks.length}</Badge>
              </div>

              <form
                onSubmit={(e) => void handleSubscribe(e)}
                className="mt-3 grid gap-2.5 sm:grid-cols-12"
              >
                <Select
                  value={subTargetType}
                  onChange={(e) => {
                    setSubTargetType(
                      e.target.value as
                        | "url"
                        | "domain_id"
                        | "source_id"
                        | "pack_id"
                    );
                    setSubTargetId("");
                  }}
                  className="sm:col-span-3"
                >
                  <option value="url">Direct URL</option>
                  <option value="domain_id">Bare Domain</option>
                  <option value="source_id">Existing Source</option>
                  <option value="pack_id">Source Pack</option>
                </Select>

                {subTargetType === "url" ? (
                  <Input
                    type="url"
                    required
                    value={subUrl}
                    onChange={(e) => setSubUrl(e.target.value)}
                    placeholder="https://news.ycombinator.com/"
                    className="sm:col-span-5"
                  />
                ) : (
                  <Select
                    required
                    value={subTargetId}
                    onChange={(e) => setSubTargetId(e.target.value)}
                    className="sm:col-span-5"
                  >
                    <option value="">-- Choose target --</option>
                    {subTargetType === "domain_id" &&
                      domains.map((d) => (
                        <option key={d.id} value={d.id}>
                          {d.root_domain} ({d.mapping_status})
                        </option>
                      ))}
                    {subTargetType === "source_id" &&
                      sources.map((s) => (
                        <option key={s.id} value={s.id}>
                          {s.name} ({s.active_method})
                        </option>
                      ))}
                    {subTargetType === "pack_id" &&
                      packs.map((p) => (
                        <option key={p.id} value={p.id}>
                          {p.name} {p.is_global ? "[Global]" : "[Private]"}
                        </option>
                      ))}
                  </Select>
                )}

                <Select
                  value={subModeHint}
                  onChange={(e) =>
                    setSubModeHint(e.target.value as TrackingModeHint)
                  }
                  disabled={
                    subTargetType === "domain_id" || subTargetType === "pack_id"
                  }
                  className="disabled:opacity-40 sm:col-span-2"
                >
                  <option value="AUTO">AUTO</option>
                  <option value="FEED_DISCOVERY">FEED_DISCOVERY</option>
                  <option value="PAGE_DIFF">PAGE_DIFF</option>
                </Select>

                <Button
                  type="submit"
                  variant="primary"
                  disabled={subBusy}
                  className="sm:col-span-2"
                >
                  {subBusy ? "Linking..." : "Subscribe"}
                </Button>
              </form>

              <div className="mt-3.5 space-y-2">
                {selectedTopicLinks.length === 0 ? (
                  <p className="text-xs text-zinc-500">
                    No subscriptions yet for this topic.
                  </p>
                ) : (
                  selectedTopicLinks.map((link) => {
                    const src = link.source_id
                      ? sourceMap.get(link.source_id)
                      : undefined;
                    const dom = link.domain_id
                      ? domainMap.get(link.domain_id)
                      : undefined;
                    const pk = link.pack_id
                      ? packMap.get(link.pack_id)
                      : undefined;
                    return (
                      <div
                        key={link.id}
                        className="flex items-center justify-between gap-3 rounded-2xl border border-zinc-200 bg-zinc-50/70 px-4 py-2.5 text-xs"
                      >
                        <div className="flex flex-wrap items-center gap-2">
                          {src && (
                            <span className="font-medium text-zinc-900">
                              Source: {src.name} (
                              <span className="font-mono text-sky-700">
                                {src.canonical_base_url}
                              </span>
                              )
                            </span>
                          )}
                          {dom && (
                            <span className="font-medium text-zinc-900">
                              Domain:{" "}
                              <span className="font-mono text-emerald-700">
                                {dom.root_domain}
                              </span>
                              {link.section_id && (
                                <span className="ml-1 text-zinc-500">
                                  (section {link.section_id.slice(0, 8)})
                                </span>
                              )}
                            </span>
                          )}
                          {pk && (
                            <span className="font-medium text-indigo-700">
                              Pack: {pk.name}
                            </span>
                          )}
                          {!src && !dom && !pk && (
                            <span className="font-mono text-zinc-500">
                              link {link.id.slice(0, 8)}
                            </span>
                          )}
                        </div>
                        <Button
                          type="button"
                          variant="ghost"
                          size="icon"
                          onClick={() => void handleUnsubscribe(link.id)}
                          className="h-7 w-7 text-zinc-400 hover:bg-rose-50 hover:text-rose-700"
                          title="Unsubscribe"
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </Button>
                      </div>
                    );
                  })
                )}
              </div>
            </div>
          )}
        </Card>
      </div>

      {/* ================================================================== */}
      {/* 2. Source Packs & Outbound Webhooks                                */}
      {/* ================================================================== */}
      <div className="grid gap-6 lg:grid-cols-2">
        <SourcePacksPanel
          apiKey={apiKey}
          packs={packs}
          sources={sources}
          domains={domains}
          sourceMap={sourceMap}
          domainMap={domainMap}
          onError={setError}
          onNotice={setNotice}
        />

        <WebhooksPanel
          apiKey={apiKey}
          webhooks={webhooks}
          topics={topics}
          onError={setError}
          onNotice={setNotice}
        />
      </div>
    </div>
  );
}
