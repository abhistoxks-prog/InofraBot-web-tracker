import { useCallback, useEffect, useMemo, useState } from "react";
import {
  AlertTriangle,
  Bell,
  CheckCircle2,
  Edit3,
  Link2,
  Package,
  Pause,
  Play,
  Plus,
  RefreshCw,
  ShieldAlert,
  Tag,
  Trash2,
  Webhook,
} from "lucide-react";
import {
  addTopicSubscription,
  ApiError,
  createPack,
  createTopic,
  createWebhook,
  deletePack,
  deleteTopic,
  deleteWebhook,
  getPack,
  getTopic,
  listDomains,
  listPacks,
  listSources,
  listTopics,
  listWebhooks,
  removeTopicSubscription,
  updateTopic,
  type Domain,
  type Source,
  type SourcePack,
  type SourcePackItem,
  type StoryEventType,
  type Topic,
  type TopicSensitivity,
  type TopicSourceLink,
  type TrackingModeHint,
  type WebhookPublicView,
} from "../lib/api";

interface TopicsManagerProps {
  apiKey: string;
}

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
  const [topics, setTopics] = useState<Topic[]>([]);
  const [sources, setSources] = useState<Source[]>([]);
  const [domains, setDomains] = useState<Domain[]>([]);
  const [packs, setPacks] = useState<SourcePack[]>([]);
  const [webhooks, setWebhooks] = useState<WebhookPublicView[]>([]);

  const [selectedTopicId, setSelectedTopicId] = useState<string>("");
  const [selectedTopicLinks, setSelectedTopicLinks] = useState<TopicSourceLink[]>([]);
  const [selectedPackId, setSelectedPackId] = useState<string>("");
  const [selectedPackItems, setSelectedPackItems] = useState<SourcePackItem[]>([]);

  const [loading, setLoading] = useState(false);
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

  // Source Pack form
  const [packName, setPackName] = useState("");
  const [packDescription, setPackDescription] = useState("");
  const [packIsGlobal, setPackIsGlobal] = useState(false);
  const [packSourceIds, setPackSourceIds] = useState<string[]>([]);
  const [packDomainIds, setPackDomainIds] = useState<string[]>([]);
  const [packBusy, setPackBusy] = useState(false);

  // Webhook form
  const [whTargetUrl, setWhTargetUrl] = useState("");
  const [whSecret, setWhSecret] = useState("");
  const [whEvents, setWhEvents] = useState<StoryEventType[]>([
    "NEW_STORY",
    "STORY_CORROBORATED",
    "PAGE_CHANGED",
  ]);
  const [whTopicIds, setWhTopicIds] = useState<string[]>([]);
  const [whBusy, setWhBusy] = useState(false);

  const loadAll = useCallback(async () => {
    if (!apiKey) return;
    setLoading(true);
    setError(null);
    try {
      const [tRes, sRes, dRes, pRes, wRes] = await Promise.all([
        listTopics(),
        listSources(),
        listDomains(),
        listPacks(),
        listWebhooks(),
      ]);
      setTopics(tRes.items);
      setSources(sRes.items);
      setDomains(dRes.items);
      setPacks(pRes.items);
      setWebhooks(wRes.items);
      if (!selectedTopicId && tRes.items.length > 0) {
        setSelectedTopicId(tRes.items[0].id);
      }
      if (!selectedPackId && pRes.items.length > 0) {
        setSelectedPackId(pRes.items[0].id);
      }
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to load topics & packs data"
      );
    } finally {
      setLoading(false);
    }
  }, [apiKey, selectedTopicId, selectedPackId]);

  useEffect(() => {
    void loadAll();
  }, [loadAll]);

  const loadTopicDetails = useCallback(
    async (topicId: string) => {
      if (!apiKey || !topicId) {
        setSelectedTopicLinks([]);
        return;
      }
      try {
        const res = await getTopic(topicId);
        setSelectedTopicLinks(res.subscriptions);
      } catch {
        setSelectedTopicLinks([]);
      }
    },
    [apiKey]
  );

  useEffect(() => {
    if (selectedTopicId) {
      void loadTopicDetails(selectedTopicId);
    }
  }, [selectedTopicId, loadTopicDetails]);

  useEffect(() => {
    if (!apiKey || !selectedPackId) {
      setSelectedPackItems([]);
      return;
    }
    void getPack(selectedPackId)
      .then((res) => setSelectedPackItems(res.items))
      .catch(() => setSelectedPackItems([]));
  }, [apiKey, selectedPackId]);

  const selectedTopic = useMemo(
    () => topics.find((t) => t.id === selectedTopicId) ?? null,
    [topics, selectedTopicId]
  );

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
        setTopics((prev) =>
          prev.map((t) => (t.id === res.topic.id ? res.topic : t))
        );
        setNotice(`Updated topic "${res.topic.name}".`);
        resetTopicForm();
      } else {
        const res = await createTopic(payload);
        setTopics((prev) => [res.topic, ...prev]);
        setSelectedTopicId(res.topic.id);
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
      setTopics((prev) =>
        prev.map((t) => (t.id === res.topic.id ? res.topic : t))
      );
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
      setTopics((prev) => prev.filter((t) => t.id !== topic.id));
      if (selectedTopicId === topic.id) {
        setSelectedTopicId("");
        setSelectedTopicLinks([]);
      }
      if (editingTopicId === topic.id) resetTopicForm();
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
    if (!selectedTopicId) return;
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

      const res = await addTopicSubscription(selectedTopicId, body);
      setSubUrl("");
      setSubTargetId("");
      await loadTopicDetails(selectedTopicId);
      setNotice(
        `Subscribed! Created ${res.links.length} link(s)` +
          (res.activated_section_ids.length > 0
            ? ` and activated ${res.activated_section_ids.length} domain section(s).`
            : ".")
      );
      await loadAll();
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
    if (!selectedTopicId) return;
    setError(null);
    try {
      await removeTopicSubscription(selectedTopicId, linkId);
      setSelectedTopicLinks((prev) => prev.filter((l) => l.id !== linkId));
      setNotice("Removed subscription link.");
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to remove subscription"
      );
    }
  };

  const handleCreatePack = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!packName.trim()) return;
    setPackBusy(true);
    setError(null);
    setNotice(null);
    try {
      const res = await createPack({
        name: packName.trim(),
        description: packDescription.trim(),
        is_global: packIsGlobal,
        source_ids: packSourceIds,
        domain_ids: packDomainIds,
      });
      setPacks((prev) => [res.pack, ...prev]);
      setSelectedPackId(res.pack.id);
      setSelectedPackItems(res.items);
      setPackName("");
      setPackDescription("");
      setPackIsGlobal(false);
      setPackSourceIds([]);
      setPackDomainIds([]);
      setNotice(`Created Source Pack "${res.pack.name}".`);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to create pack"
      );
    } finally {
      setPackBusy(false);
    }
  };

  const handleDeletePack = async (packId: string) => {
    setError(null);
    try {
      await deletePack(packId);
      setPacks((prev) => prev.filter((p) => p.id !== packId));
      if (selectedPackId === packId) {
        setSelectedPackId("");
        setSelectedPackItems([]);
      }
      setNotice("Deleted Source Pack.");
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to delete pack"
      );
    }
  };

  const handleCreateWebhook = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!whTargetUrl.trim() || !whSecret.trim()) return;
    setWhBusy(true);
    setError(null);
    setNotice(null);
    try {
      const res = await createWebhook({
        target_url: whTargetUrl.trim(),
        secret: whSecret,
        event_types: whEvents,
        topic_ids: whTopicIds,
      });
      setWebhooks((prev) => [res.webhook, ...prev]);
      setWhTargetUrl("");
      setWhSecret("");
      setWhTopicIds([]);
      setNotice(`Registered signed webhook to ${res.webhook.target_url}.`);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to create webhook"
      );
    } finally {
      setWhBusy(false);
    }
  };

  const handleDeleteWebhook = async (webhookId: string) => {
    setError(null);
    try {
      await deleteWebhook(webhookId);
      setWebhooks((prev) => prev.filter((w) => w.id !== webhookId));
      setNotice("Deleted webhook subscription.");
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to delete webhook"
      );
    }
  };

  const toggleIdSelection = (list: string[], id: string): string[] =>
    list.includes(id) ? list.filter((x) => x !== id) : [...list, id];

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
      <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-8 text-center">
        <ShieldAlert className="mx-auto mb-3 h-10 w-10 text-amber-400" />
        <h2 className="text-lg font-semibold text-slate-100">
          API Key Required for Topics &amp; Packs Manager
        </h2>
        <p className="mt-2 text-sm text-slate-400">
          Enter your Bearer API key in the top bar to manage topics,
          many-to-many subscriptions, packs, and webhooks.
        </p>
      </div>
    );
  }

  return (
    <div className="space-y-6">
      {error && (
        <div className="flex items-center gap-2 rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-sm text-rose-200">
          <AlertTriangle className="h-4 w-4 shrink-0 text-rose-400" />
          <span>{error}</span>
        </div>
      )}

      {notice && (
        <div className="flex items-center gap-2 rounded-xl border border-emerald-500/40 bg-emerald-500/10 p-3 text-sm text-emerald-200">
          <CheckCircle2 className="h-4 w-4 shrink-0 text-emerald-400" />
          <span>{notice}</span>
        </div>
      )}

      {/* ================================================================== */}
      {/* 1. Topics CRUD + Subscriptions                                     */}
      {/* ================================================================== */}
      <div className="grid gap-6 lg:grid-cols-12">
        {/* Create/Edit Topic Form */}
        <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5 lg:col-span-5">
          <div className="flex items-center justify-between">
            <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
              <Tag className="h-4 w-4 text-cyan-400" />
              {editingTopicId ? "Edit Topic" : "Create Semantic Topic"}
            </h2>
            {editingTopicId && (
              <button
                type="button"
                onClick={resetTopicForm}
                className="text-xs text-slate-400 hover:text-slate-200"
              >
                Cancel Edit
              </button>
            )}
          </div>

          <form onSubmit={(e) => void handleSaveTopic(e)} className="mt-4 space-y-3">
            <div>
              <label className="block text-xs font-medium text-slate-300">
                Topic Name
              </label>
              <input
                type="text"
                required
                value={topicName}
                onChange={(e) => setTopicName(e.target.value)}
                placeholder="e.g. TSMC supply chain"
                className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 focus:border-cyan-500 focus:outline-none"
              />
            </div>

            <div>
              <label className="block text-xs font-medium text-slate-300">
                Semantic Prompt
              </label>
              <textarea
                required
                rows={2}
                value={topicPrompt}
                onChange={(e) => setTopicPrompt(e.target.value)}
                placeholder="Track semiconductor fab expansions, CoWoS packaging bottlenecks, and TSMC supplier announcements."
                className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 focus:border-cyan-500 focus:outline-none"
              />
            </div>

            <div className="grid gap-3 sm:grid-cols-2">
              <div>
                <label className="block text-xs font-medium text-slate-300">
                  Keywords (comma-separated)
                </label>
                <input
                  type="text"
                  value={topicKeywords}
                  onChange={(e) => setTopicKeywords(e.target.value)}
                  placeholder="TSMC, CoWoS, Arizona fab"
                  className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100 focus:border-cyan-500 focus:outline-none"
                />
              </div>
              <div>
                <label className="block text-xs font-medium text-slate-300">
                  Must Contain (comma-separated)
                </label>
                <input
                  type="text"
                  value={topicMustContain}
                  onChange={(e) => setTopicMustContain(e.target.value)}
                  placeholder="optional required terms"
                  className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100 focus:border-cyan-500 focus:outline-none"
                />
              </div>
            </div>

            <div className="grid gap-3 sm:grid-cols-2">
              <div>
                <label className="block text-xs font-medium text-slate-300">
                  Negative Keywords
                </label>
                <input
                  type="text"
                  value={topicNegativeKeywords}
                  onChange={(e) => setTopicNegativeKeywords(e.target.value)}
                  placeholder="internship, webinar, stock tip"
                  className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100 focus:border-cyan-500 focus:outline-none"
                />
              </div>
              <div>
                <label className="block text-xs font-medium text-slate-300">
                  Sensitivity
                </label>
                <select
                  value={topicSensitivity}
                  onChange={(e) =>
                    setTopicSensitivity(e.target.value as TopicSensitivity)
                  }
                  className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
                >
                  <option value="strict">strict</option>
                  <option value="balanced">balanced</option>
                  <option value="broad">broad</option>
                </select>
              </div>
            </div>

            <div>
              <label className="block text-xs font-medium text-slate-300">
                Complex Rule (Optional Tier-3 Gemini Verifier)
              </label>
              <input
                type="text"
                value={topicComplexRule}
                onChange={(e) => setTopicComplexRule(e.target.value)}
                placeholder="Requires GEMINI_API_KEY configured on server (returns 422 if unset)"
                className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100 focus:border-cyan-500 focus:outline-none"
              />
            </div>

            <button
              type="submit"
              disabled={topicBusy}
              className="inline-flex w-full items-center justify-center gap-2 rounded-lg bg-cyan-600 px-4 py-2 text-sm font-semibold text-white hover:bg-cyan-500 disabled:opacity-50"
            >
              <Plus className="h-4 w-4" />
              {topicBusy
                ? "Saving..."
                : editingTopicId
                  ? "Update Topic"
                  : "Create Topic"}
            </button>
          </form>
        </section>

        {/* Topic List & Subscriptions */}
        <section className="space-y-4 rounded-xl border border-slate-800 bg-slate-900/70 p-5 lg:col-span-7">
          <div className="flex items-center justify-between">
            <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
              <Bell className="h-4 w-4 text-cyan-400" />
              Your Topics ({topics.length})
            </h2>
            <button
              type="button"
              onClick={() => void loadAll()}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs text-slate-200 hover:bg-slate-700"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
              Refresh
            </button>
          </div>

          {topics.length === 0 ? (
            <div className="rounded-lg border border-dashed border-slate-800 p-6 text-center text-xs text-slate-500">
              No topics created yet.
            </div>
          ) : (
            <div className="max-h-72 space-y-2 overflow-y-auto pr-1">
              {topics.map((t) => {
                const isSelected = t.id === selectedTopicId;
                return (
                  <div
                    key={t.id}
                    onClick={() => setSelectedTopicId(t.id)}
                    className={`cursor-pointer rounded-lg border p-3 transition ${
                      isSelected
                        ? "border-cyan-500/60 bg-cyan-500/10"
                        : "border-slate-800 bg-slate-950/60 hover:border-slate-700"
                    }`}
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex items-center gap-2">
                        <span className="text-sm font-semibold text-slate-100">
                          {t.name}
                        </span>
                        <span
                          className={`rounded-full border px-2 py-0.5 text-[10px] font-bold ${
                            t.status === "ACTIVE"
                              ? "border-emerald-500/40 bg-emerald-500/15 text-emerald-300"
                              : "border-amber-500/40 bg-amber-500/15 text-amber-300"
                          }`}
                        >
                          {t.status}
                        </span>
                        <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-300">
                          {t.sensitivity}
                        </span>
                      </div>

                      <div
                        className="flex items-center gap-1"
                        onClick={(e) => e.stopPropagation()}
                      >
                        <button
                          type="button"
                          title={t.status === "ACTIVE" ? "Pause Topic" : "Resume Topic"}
                          onClick={() => void handleToggleTopicStatus(t)}
                          className="rounded border border-slate-700 bg-slate-900 p-1 text-slate-300 hover:text-cyan-300"
                        >
                          {t.status === "ACTIVE" ? (
                            <Pause className="h-3.5 w-3.5" />
                          ) : (
                            <Play className="h-3.5 w-3.5" />
                          )}
                        </button>
                        <button
                          type="button"
                          title="Edit Topic"
                          onClick={() => startEditTopic(t)}
                          className="rounded border border-slate-700 bg-slate-900 p-1 text-slate-300 hover:text-cyan-300"
                        >
                          <Edit3 className="h-3.5 w-3.5" />
                        </button>
                        <button
                          type="button"
                          title="Delete Topic"
                          onClick={() => void handleDeleteTopic(t)}
                          className="rounded border border-slate-700 bg-slate-900 p-1 text-slate-300 hover:text-rose-400"
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </button>
                      </div>
                    </div>

                    <p className="mt-1 line-clamp-2 text-xs text-slate-400">
                      {t.prompt}
                    </p>
                    <div className="mt-2 flex flex-wrap gap-1.5 text-[11px]">
                      {t.keywords.map((kw) => (
                        <span
                          key={kw}
                          className="rounded bg-cyan-500/10 px-1.5 py-0.5 font-mono text-cyan-300"
                        >
                          +{kw}
                        </span>
                      ))}
                      {t.negative_keywords.map((nk) => (
                        <span
                          key={nk}
                          className="rounded bg-rose-500/10 px-1.5 py-0.5 font-mono text-rose-300"
                        >
                          -{nk}
                        </span>
                      ))}
                    </div>
                  </div>
                );
              })}
            </div>
          )}

          {/* Selected Topic Subscriptions */}
          {selectedTopic && (
            <div className="border-t border-slate-800 pt-4">
              <h3 className="flex items-center gap-2 text-sm font-semibold text-slate-100">
                <Link2 className="h-4 w-4 text-cyan-400" />
                Subscriptions for &ldquo;{selectedTopic.name}&rdquo; (
                {selectedTopicLinks.length})
              </h3>

              <form
                onSubmit={(e) => void handleSubscribe(e)}
                className="mt-3 grid gap-2 sm:grid-cols-12"
              >
                <select
                  value={subTargetType}
                  onChange={(e) => {
                    setSubTargetType(
                      e.target.value as "url" | "domain_id" | "source_id" | "pack_id"
                    );
                    setSubTargetId("");
                  }}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 sm:col-span-3"
                >
                  <option value="url">Direct URL</option>
                  <option value="domain_id">Bare Domain</option>
                  <option value="source_id">Existing Source</option>
                  <option value="pack_id">Source Pack</option>
                </select>

                {subTargetType === "url" ? (
                  <input
                    type="url"
                    required
                    value={subUrl}
                    onChange={(e) => setSubUrl(e.target.value)}
                    placeholder="https://news.ycombinator.com/"
                    className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100 sm:col-span-5"
                  />
                ) : (
                  <select
                    required
                    value={subTargetId}
                    onChange={(e) => setSubTargetId(e.target.value)}
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 sm:col-span-5"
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
                  </select>
                )}

                <select
                  value={subModeHint}
                  onChange={(e) =>
                    setSubModeHint(e.target.value as TrackingModeHint)
                  }
                  disabled={
                    subTargetType === "domain_id" || subTargetType === "pack_id"
                  }
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2 py-1.5 text-xs text-slate-100 disabled:opacity-40 sm:col-span-2"
                >
                  <option value="AUTO">AUTO</option>
                  <option value="FEED_DISCOVERY">FEED_DISCOVERY</option>
                  <option value="PAGE_DIFF">PAGE_DIFF</option>
                </select>

                <button
                  type="submit"
                  disabled={subBusy}
                  className="rounded-lg bg-cyan-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-cyan-500 disabled:opacity-50 sm:col-span-2"
                >
                  {subBusy ? "Linking..." : "Subscribe"}
                </button>
              </form>

              <div className="mt-3 space-y-1.5">
                {selectedTopicLinks.length === 0 ? (
                  <p className="text-xs text-slate-500">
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
                        className="flex items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2 text-xs"
                      >
                        <div className="flex flex-wrap items-center gap-2">
                          {src && (
                            <span className="font-medium text-slate-200">
                              Source: {src.name} (
                              <span className="font-mono text-cyan-300">
                                {src.canonical_base_url}
                              </span>
                              )
                            </span>
                          )}
                          {dom && (
                            <span className="font-medium text-slate-200">
                              Domain:{" "}
                              <span className="font-mono text-emerald-300">
                                {dom.root_domain}
                              </span>
                              {link.section_id && (
                                <span className="ml-1 text-slate-400">
                                  (section {link.section_id.slice(0, 8)})
                                </span>
                              )}
                            </span>
                          )}
                          {pk && (
                            <span className="font-medium text-indigo-300">
                              Pack: {pk.name}
                            </span>
                          )}
                          {!src && !dom && !pk && (
                            <span className="font-mono text-slate-400">
                              link {link.id.slice(0, 8)}
                            </span>
                          )}
                        </div>
                        <button
                          type="button"
                          onClick={() => void handleUnsubscribe(link.id)}
                          className="text-slate-400 hover:text-rose-400"
                          title="Unsubscribe"
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </button>
                      </div>
                    );
                  })
                )}
              </div>
            </div>
          )}
        </section>
      </div>

      {/* ================================================================== */}
      {/* 2. Source Packs & Outbound Webhooks                                */}
      {/* ================================================================== */}
      <div className="grid gap-6 lg:grid-cols-2">
        {/* Source Packs */}
        <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
            <Package className="h-4 w-4 text-cyan-400" />
            Reusable Source Packs ({packs.length})
          </h2>

          <form onSubmit={(e) => void handleCreatePack(e)} className="mt-4 space-y-3">
            <div className="grid gap-2 sm:grid-cols-2">
              <input
                type="text"
                required
                value={packName}
                onChange={(e) => setPackName(e.target.value)}
                placeholder="Pack name (e.g. Semiconductor Radar)"
                className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
              />
              <input
                type="text"
                value={packDescription}
                onChange={(e) => setPackDescription(e.target.value)}
                placeholder="Description"
                className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
              />
            </div>

            <div className="grid gap-3 sm:grid-cols-2">
              <div>
                <div className="text-[11px] font-medium text-slate-400">
                  Include Sources ({packSourceIds.length})
                </div>
                <div className="mt-1 max-h-24 space-y-1 overflow-y-auto rounded border border-slate-800 bg-slate-950 p-2">
                  {sources.map((s) => (
                    <label
                      key={s.id}
                      className="flex items-center gap-2 text-xs text-slate-300"
                    >
                      <input
                        type="checkbox"
                        checked={packSourceIds.includes(s.id)}
                        onChange={() =>
                          setPackSourceIds((prev) => toggleIdSelection(prev, s.id))
                        }
                      />
                      <span className="truncate">{s.name}</span>
                    </label>
                  ))}
                  {sources.length === 0 && (
                    <span className="text-[11px] text-slate-500">
                      No sources available
                    </span>
                  )}
                </div>
              </div>

              <div>
                <div className="text-[11px] font-medium text-slate-400">
                  Include Domains ({packDomainIds.length})
                </div>
                <div className="mt-1 max-h-24 space-y-1 overflow-y-auto rounded border border-slate-800 bg-slate-950 p-2">
                  {domains.map((d) => (
                    <label
                      key={d.id}
                      className="flex items-center gap-2 text-xs text-slate-300"
                    >
                      <input
                        type="checkbox"
                        checked={packDomainIds.includes(d.id)}
                        onChange={() =>
                          setPackDomainIds((prev) => toggleIdSelection(prev, d.id))
                        }
                      />
                      <span className="truncate font-mono">{d.root_domain}</span>
                    </label>
                  ))}
                  {domains.length === 0 && (
                    <span className="text-[11px] text-slate-500">
                      No domains available
                    </span>
                  )}
                </div>
              </div>
            </div>

            <div className="flex items-center justify-between">
              <label className="flex items-center gap-2 text-xs text-slate-300">
                <input
                  type="checkbox"
                  checked={packIsGlobal}
                  onChange={(e) => setPackIsGlobal(e.target.checked)}
                />
                Global Pack (admin-only)
              </label>
              <button
                type="submit"
                disabled={packBusy}
                className="rounded-lg bg-cyan-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-cyan-500 disabled:opacity-50"
              >
                {packBusy ? "Creating..." : "Create Pack"}
              </button>
            </div>
          </form>

          <div className="mt-4 space-y-2">
            {packs.map((pack) => (
              <div
                key={pack.id}
                onClick={() => setSelectedPackId(pack.id)}
                className={`cursor-pointer rounded-lg border p-3 text-xs ${
                  selectedPackId === pack.id
                    ? "border-cyan-500/50 bg-cyan-500/10"
                    : "border-slate-800 bg-slate-950/60"
                }`}
              >
                <div className="flex items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <span className="font-semibold text-slate-100">
                      {pack.name}
                    </span>
                    <span className="rounded border border-slate-700 bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-300">
                      {pack.is_global ? "GLOBAL" : "PRIVATE"}
                    </span>
                  </div>
                  <button
                    type="button"
                    onClick={(e) => {
                      e.stopPropagation();
                      void handleDeletePack(pack.id);
                    }}
                    className="text-slate-400 hover:text-rose-400"
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </button>
                </div>
                {pack.description && (
                  <p className="mt-1 text-slate-400">{pack.description}</p>
                )}
                {selectedPackId === pack.id && selectedPackItems.length > 0 && (
                  <div className="mt-2 flex flex-wrap gap-1">
                    {selectedPackItems.map((item) => (
                      <span
                        key={item.id}
                        className="rounded bg-slate-900 px-1.5 py-0.5 font-mono text-[10px] text-cyan-300"
                      >
                        {item.domain_id
                          ? domainMap.get(item.domain_id)?.root_domain ??
                            item.domain_id.slice(0, 8)
                          : sourceMap.get(item.source_id ?? "")?.name ??
                            (item.source_id ?? "").slice(0, 8)}
                      </span>
                    ))}
                  </div>
                )}
              </div>
            ))}
          </div>
        </section>

        {/* Outbound Webhooks */}
        <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
            <Webhook className="h-4 w-4 text-cyan-400" />
            Signed Outbound Webhooks ({webhooks.length})
          </h2>

          <form
            onSubmit={(e) => void handleCreateWebhook(e)}
            className="mt-4 space-y-3"
          >
            <input
              type="url"
              required
              value={whTargetUrl}
              onChange={(e) => setWhTargetUrl(e.target.value)}
              placeholder="https://example.com/webhooks/inofra"
              className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
            />
            <input
              type="password"
              required
              value={whSecret}
              onChange={(e) => setWhSecret(e.target.value)}
              placeholder="HMAC-SHA256 signing secret (encrypted via MultiFernet)"
              className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
            />

            <div className="flex flex-wrap gap-3 text-xs text-slate-300">
              {(
                ["NEW_STORY", "STORY_CORROBORATED", "PAGE_CHANGED"] as const
              ).map((evt) => (
                <label key={evt} className="flex items-center gap-1.5">
                  <input
                    type="checkbox"
                    checked={whEvents.includes(evt)}
                    onChange={() =>
                      setWhEvents((prev) =>
                        prev.includes(evt)
                          ? prev.filter((x) => x !== evt)
                          : [...prev, evt]
                      )
                    }
                  />
                  <span>{evt}</span>
                </label>
              ))}
            </div>

            {topics.length > 0 && (
              <div>
                <div className="text-[11px] font-medium text-slate-400">
                  Scope to specific topics (leave unchecked for all topics):
                </div>
                <div className="mt-1 flex max-h-20 flex-wrap gap-2 overflow-y-auto rounded border border-slate-800 bg-slate-950 p-2">
                  {topics.map((t) => (
                    <label
                      key={t.id}
                      className="flex items-center gap-1.5 text-xs text-slate-300"
                    >
                      <input
                        type="checkbox"
                        checked={whTopicIds.includes(t.id)}
                        onChange={() =>
                          setWhTopicIds((prev) => toggleIdSelection(prev, t.id))
                        }
                      />
                      <span>{t.name}</span>
                    </label>
                  ))}
                </div>
              </div>
            )}

            <button
              type="submit"
              disabled={whBusy || whEvents.length === 0}
              className="rounded-lg bg-cyan-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-cyan-500 disabled:opacity-50"
            >
              {whBusy ? "Registering..." : "Register Webhook"}
            </button>
          </form>

          <div className="mt-4 space-y-2">
            {webhooks.map((wh) => (
              <div
                key={wh.id}
                className="rounded-lg border border-slate-800 bg-slate-950/60 p-3 text-xs"
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="truncate font-mono font-semibold text-slate-100">
                    {wh.target_url}
                  </span>
                  <div className="flex items-center gap-2">
                    <span
                      className={`rounded-full border px-2 py-0.5 text-[10px] font-bold ${
                        wh.status === "ACTIVE"
                          ? "border-emerald-500/40 bg-emerald-500/15 text-emerald-300"
                          : "border-rose-500/40 bg-rose-500/15 text-rose-300"
                      }`}
                    >
                      {wh.status}
                    </span>
                    <button
                      type="button"
                      onClick={() => void handleDeleteWebhook(wh.id)}
                      className="text-slate-400 hover:text-rose-400"
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </div>
                </div>
                <div className="mt-1.5 flex flex-wrap gap-1.5 text-[11px] text-slate-400">
                  {wh.event_types.map((et) => (
                    <span
                      key={et}
                      className="rounded bg-slate-800 px-1.5 py-0.5 text-slate-300"
                    >
                      {et}
                    </span>
                  ))}
                  {wh.consecutive_failures > 0 && (
                    <span className="text-rose-300">
                      failures: {wh.consecutive_failures}
                    </span>
                  )}
                </div>
              </div>
            ))}
          </div>
        </section>
      </div>
    </div>
  );
}
