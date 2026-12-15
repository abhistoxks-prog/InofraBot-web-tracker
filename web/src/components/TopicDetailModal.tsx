import { useState } from "react";
import * as Dialog from "@radix-ui/react-dialog";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  CheckCircle2,
  ExternalLink,
  Globe,
  Loader2,
  Plus,
  Trash2,
  X,
} from "lucide-react";
import {
  addTopicSubscription,
  ApiError,
  deleteTopic,
  getTopic,
  probeSource,
  removeTopicSubscription,
  updateTopic,
  type Domain,
  type Source,
  type Topic,
  type TopicSensitivity,
  type TopicStatus,
} from "../lib/api";
import { queryKeys } from "../lib/queries";
import { Badge, Button, Input, Select, Textarea } from "./ui/primitives";

interface TopicDetailModalProps {
  topic: Topic | null;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  sources: Source[];
  domains: Domain[];
  apiKey: string;
}

export function extractSiteName(urlOrHost: string): string {
  try {
    const withProto = urlOrHost.includes("://") ? urlOrHost : `https://${urlOrHost}`;
    const host = new URL(withProto).hostname.replace(/^www\./, "");
    return host || urlOrHost;
  } catch {
    return urlOrHost;
  }
}

export function friendlySourceStatus(status: Source["status"]): {
  label: string;
  tone: "success" | "info" | "warn" | "danger" | "neutral";
} {
  switch (status) {
    case "HEALTHY":
      return { label: "Watching", tone: "success" };
    case "PROBING":
      return { label: "Checking site", tone: "info" };
    case "DEGRADED":
      return { label: "Slow response", tone: "warn" };
    case "RESTRICTED":
      return { label: "Blocked", tone: "danger" };
    case "DORMANT":
    default:
      return { label: "Paused", tone: "neutral" };
  }
}

function parseSourceEntries(raw: string): string[] {
  return raw
    .split(/[\n,]+/)
    .map((s) => s.trim())
    .filter(Boolean);
}

function normalizeUrl(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return "";
  return /^https?:\/\//i.test(trimmed) ? trimmed : `https://${trimmed}`;
}

export function TopicDetailModal({
  topic,
  open,
  onOpenChange,
  sources,
  domains,
  apiKey,
}: TopicDetailModalProps) {
  const queryClient = useQueryClient();

  const [name, setName] = useState(topic?.name ?? "");
  const [prompt, setPrompt] = useState(topic?.prompt ?? "");
  const [keywordsText, setKeywordsText] = useState(topic?.keywords.join(", ") ?? "");
  const [negativeText, setNegativeText] = useState(topic?.negative_keywords.join(", ") ?? "");
  const [sensitivity, setSensitivity] = useState<TopicSensitivity>(
    topic?.sensitivity ?? "balanced"
  );
  const [status, setStatus] = useState<TopicStatus>(topic?.status ?? "ACTIVE");

  const [newSourceInput, setNewSourceInput] = useState("");
  const [saving, setSaving] = useState(false);
  const [addingSources, setAddingSources] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const detailQuery = useQuery({
    queryKey: ["topicDetail", apiKey, topic?.id ?? null],
    queryFn: () => getTopic(topic!.id),
    enabled: Boolean(open && topic?.id),
  });

  if (!topic) return null;

  const sourceMap = new Map(sources.map((s) => [s.id, s]));
  const domainMap = new Map(domains.map((d) => [d.id, d]));
  const subscriptions = detailQuery.data?.subscriptions ?? [];

  const handleSaveTopic = async (e: React.FormEvent) => {
    e.preventDefault();
    setSaving(true);
    setError(null);
    setNotice(null);
    try {
      await updateTopic(topic.id, {
        name: name.trim(),
        prompt: prompt.trim(),
        keywords: keywordsText
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean),
        negative_keywords: negativeText
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean),
        sensitivity,
        status,
      });
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: queryKeys.topics(apiKey) }),
        queryClient.invalidateQueries({ queryKey: ["topicDetail", apiKey, topic.id] }),
      ]);
      setNotice("Topic updated.");
    } catch (err) {
      setError(err instanceof ApiError ? err.detail : "Could not save changes.");
    } finally {
      setSaving(false);
    }
  };

  const handleAddSources = async (e: React.FormEvent) => {
    e.preventDefault();
    const entries = parseSourceEntries(newSourceInput);
    if (entries.length === 0) return;

    setAddingSources(true);
    setError(null);
    setNotice(null);
    try {
      let addedCount = 0;
      for (const entry of entries) {
        const url = normalizeUrl(entry);
        const siteName = extractSiteName(url);
        const probed = await probeSource({
          url,
          name: siteName,
          tracking_mode_hint: "AUTO",
          emit_recent_hours: 24,
        });
        await addTopicSubscription(topic.id, { source_id: probed.source.id });
        addedCount += 1;
      }
      setNewSourceInput("");
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ["topicDetail", apiKey, topic.id] }),
        queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) }),
      ]);
      setNotice(`Added ${addedCount} website${addedCount > 1 ? "s" : ""} to this topic.`);
    } catch (err) {
      setError(err instanceof ApiError ? err.detail : "Could not add website.");
    } finally {
      setAddingSources(false);
    }
  };

  const handleRemoveSubscription = async (linkId: string) => {
    setError(null);
    setNotice(null);
    try {
      await removeTopicSubscription(topic.id, linkId);
      await queryClient.invalidateQueries({ queryKey: ["topicDetail", apiKey, topic.id] });
      setNotice("Website removed from this topic.");
    } catch (err) {
      setError(err instanceof ApiError ? err.detail : "Could not remove website.");
    }
  };

  const handleDeleteTopic = async () => {
    setDeleting(true);
    setError(null);
    try {
      await deleteTopic(topic.id);
      await queryClient.invalidateQueries({ queryKey: queryKeys.topics(apiKey) });
      onOpenChange(false);
    } catch (err) {
      setError(err instanceof ApiError ? err.detail : "Could not delete topic.");
    } finally {
      setDeleting(false);
    }
  };

  return (
    <Dialog.Root open={open} onOpenChange={onOpenChange}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-40 bg-zinc-950/35 backdrop-blur-xs" />
        <Dialog.Content className="fixed left-1/2 top-1/2 z-50 max-h-[88vh] w-[94vw] max-w-2xl -translate-x-1/2 -translate-y-1/2 overflow-y-auto rounded-3xl border border-zinc-200 bg-white p-6 shadow-2xl sm:p-7">
          <div className="flex items-start justify-between gap-4 border-b border-zinc-200 pb-4">
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-2">
                <Dialog.Title className="truncate text-lg font-semibold text-zinc-950">
                  {topic.name}
                </Dialog.Title>
                <Badge tone={status === "ACTIVE" ? "success" : "neutral"}>
                  {status === "ACTIVE" ? "Active" : "Paused"}
                </Badge>
              </div>
              <Dialog.Description className="mt-1 text-xs text-zinc-500">
                Edit what you want to track and add or remove websites for this topic.
              </Dialog.Description>
            </div>
            <Dialog.Close asChild>
              <Button variant="ghost" size="icon" aria-label="Close topic details">
                <X className="h-4 w-4" />
              </Button>
            </Dialog.Close>
          </div>

          {error && (
            <div className="mt-4 rounded-2xl border border-rose-200 bg-rose-50 px-4 py-2.5 text-xs text-rose-700">
              {error}
            </div>
          )}
          {notice && (
            <div className="mt-4 flex items-center gap-2 rounded-2xl border border-emerald-200 bg-emerald-50 px-4 py-2.5 text-xs text-emerald-700">
              <CheckCircle2 className="h-3.5 w-3.5 shrink-0" />
              <span>{notice}</span>
            </div>
          )}

          {/* 1. Watched Websites on this Topic */}
          <div className="mt-5 space-y-3">
            <div className="flex items-center justify-between">
              <h3 className="text-sm font-semibold text-zinc-950">
                Watched Websites ({subscriptions.length})
              </h3>
            </div>

            {detailQuery.isLoading ? (
              <p className="text-xs text-zinc-500">Loading websites...</p>
            ) : subscriptions.length === 0 ? (
              <p className="rounded-2xl border border-dashed border-zinc-200 bg-zinc-50/70 px-4 py-4 text-xs text-zinc-500">
                No websites linked yet. Add one or more below to start getting updates.
              </p>
            ) : (
              <div className="space-y-2">
                {subscriptions.map((sub) => {
                  const src = sub.source_id ? sourceMap.get(sub.source_id) : undefined;
                  const dom = sub.domain_id ? domainMap.get(sub.domain_id) : undefined;
                  const siteLabel = src
                    ? extractSiteName(src.canonical_base_url)
                    : dom
                      ? dom.root_domain
                      : sub.pack_id
                        ? "Website collection"
                        : "Website";
                  const siteUrl =
                    src?.canonical_base_url ?? (dom ? `https://${dom.root_domain}` : null);
                  const st = src ? friendlySourceStatus(src.status) : null;

                  return (
                    <div
                      key={sub.id}
                      className="flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-zinc-200 bg-zinc-50/60 px-3.5 py-2.5"
                    >
                      <div className="min-w-0 flex-1">
                        <div className="flex flex-wrap items-center gap-2">
                          <Globe className="h-3.5 w-3.5 shrink-0 text-zinc-500" />
                          <span className="truncate text-xs font-semibold text-zinc-900">
                            {siteLabel}
                          </span>
                          {st && <Badge tone={st.tone}>{st.label}</Badge>}
                        </div>
                        {siteUrl && (
                          <a
                            href={siteUrl}
                            target="_blank"
                            rel="noreferrer"
                            className="mt-0.5 inline-flex max-w-full items-center gap-1 truncate text-[11px] text-zinc-500 hover:text-zinc-900"
                          >
                            <span className="truncate">{siteUrl}</span>
                            <ExternalLink className="h-2.5 w-2.5 shrink-0" />
                          </a>
                        )}
                      </div>
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        onClick={() => void handleRemoveSubscription(sub.id)}
                        className="text-rose-600 hover:bg-rose-50 hover:text-rose-700"
                      >
                        Remove
                      </Button>
                    </div>
                  );
                })}
              </div>
            )}

            {/* Add one or multiple sources to this topic */}
            <form onSubmit={(e) => void handleAddSources(e)} className="flex flex-wrap gap-2 pt-1">
              <Input
                type="text"
                value={newSourceInput}
                onChange={(e) => setNewSourceInput(e.target.value)}
                placeholder="Add websites (e.g. openai.com, anthropic.com)"
                className="min-w-0 flex-1 basis-56"
              />
              <Button
                type="submit"
                variant="secondary"
                size="md"
                disabled={addingSources || !newSourceInput.trim()}
                className="whitespace-nowrap"
              >
                {addingSources ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Plus className="h-3.5 w-3.5" />
                )}
                Add Websites
              </Button>
            </form>
          </div>

          {/* 2. Edit Topic Details */}
          <form
            onSubmit={(e) => void handleSaveTopic(e)}
            className="mt-6 space-y-4 border-t border-zinc-200 pt-5"
          >
            <h3 className="text-sm font-semibold text-zinc-950">Topic Settings</h3>

            <div className="grid gap-3 sm:grid-cols-2">
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-600">
                  Topic Name
                </label>
                <Input
                  type="text"
                  required
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                />
              </div>
              <div className="grid grid-cols-2 gap-2">
                <div>
                  <label className="mb-1 block text-xs font-medium text-zinc-600">
                    Status
                  </label>
                  <Select
                    value={status}
                    onChange={(e) => setStatus(e.target.value as "ACTIVE" | "PAUSED")}
                    className="w-full"
                  >
                    <option value="ACTIVE">Active</option>
                    <option value="PAUSED">Paused</option>
                  </Select>
                </div>
                <div>
                  <label className="mb-1 block text-xs font-medium text-zinc-600">
                    Match Strictness
                  </label>
                  <Select
                    value={sensitivity}
                    onChange={(e) => setSensitivity(e.target.value as TopicSensitivity)}
                    className="w-full"
                  >
                    <option value="broad">Broad</option>
                    <option value="balanced">Balanced</option>
                    <option value="strict">Strict</option>
                  </Select>
                </div>
              </div>
            </div>

            <div>
              <label className="mb-1 block text-xs font-medium text-zinc-600">
                What to watch for
              </label>
              <Textarea
                rows={2}
                required
                value={prompt}
                onChange={(e) => setPrompt(e.target.value)}
              />
            </div>

            <div className="grid gap-3 sm:grid-cols-2">
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-600">
                  Keywords to include (optional)
                </label>
                <Input
                  type="text"
                  value={keywordsText}
                  onChange={(e) => setKeywordsText(e.target.value)}
                  placeholder="e.g. GPT-5, pricing, launch"
                />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium text-zinc-600">
                  Words to ignore (optional)
                </label>
                <Input
                  type="text"
                  value={negativeText}
                  onChange={(e) => setNegativeText(e.target.value)}
                  placeholder="e.g. hiring, webinar"
                />
              </div>
            </div>

            <div className="flex flex-wrap items-center justify-between gap-3 pt-2">
              <Button
                type="button"
                variant="danger"
                size="md"
                disabled={deleting}
                onClick={() => void handleDeleteTopic()}
              >
                <Trash2 className="h-3.5 w-3.5" />
                {deleting ? "Deleting..." : "Delete Topic"}
              </Button>
              <Button type="submit" variant="primary" size="md" disabled={saving}>
                {saving ? "Saving..." : "Save Changes"}
              </Button>
            </div>
          </form>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
