import { useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { Trash2, Webhook } from "lucide-react";
import {
  ApiError,
  createWebhook,
  deleteWebhook,
  type StoryEventType,
  type Topic,
  type WebhookPublicView,
} from "../../lib/api";
import { queryKeys } from "../../lib/queries";
import { Badge, Button, Card, Input } from "../ui/primitives";

interface WebhooksPanelProps {
  apiKey: string;
  webhooks: WebhookPublicView[];
  topics: Topic[];
  onError: (message: string | null) => void;
  onNotice: (message: string | null) => void;
}

function toggleIdSelection(list: string[], id: string): string[] {
  return list.includes(id) ? list.filter((x) => x !== id) : [...list, id];
}

export function WebhooksPanel({
  apiKey,
  webhooks,
  topics,
  onError,
  onNotice,
}: WebhooksPanelProps) {
  const queryClient = useQueryClient();

  const [whTargetUrl, setWhTargetUrl] = useState("");
  const [whSecret, setWhSecret] = useState("");
  const [whEvents, setWhEvents] = useState<StoryEventType[]>([
    "NEW_STORY",
    "STORY_CORROBORATED",
    "PAGE_CHANGED",
  ]);
  const [whTopicIds, setWhTopicIds] = useState<string[]>([]);
  const [whBusy, setWhBusy] = useState(false);

  const handleCreateWebhook = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!whTargetUrl.trim() || !whSecret.trim()) return;
    setWhBusy(true);
    onError(null);
    onNotice(null);
    try {
      const res = await createWebhook({
        target_url: whTargetUrl.trim(),
        secret: whSecret,
        event_types: whEvents,
        topic_ids: whTopicIds,
      });
      await queryClient.invalidateQueries({
        queryKey: queryKeys.webhooks(apiKey),
      });
      setWhTargetUrl("");
      setWhSecret("");
      setWhTopicIds([]);
      onNotice(`Registered signed webhook to ${res.webhook.target_url}.`);
    } catch (err) {
      onError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to create webhook"
      );
    } finally {
      setWhBusy(false);
    }
  };

  const handleDeleteWebhook = async (webhookId: string) => {
    onError(null);
    try {
      await deleteWebhook(webhookId);
      await queryClient.invalidateQueries({
        queryKey: queryKeys.webhooks(apiKey),
      });
      onNotice("Deleted webhook subscription.");
    } catch (err) {
      onError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to delete webhook"
      );
    }
  };

  return (
    <Card className="space-y-5">
      <div className="flex items-center justify-between gap-3">
        <h2 className="flex items-center gap-2.5 text-base font-semibold tracking-tight text-zinc-950">
          <Webhook className="h-4 w-4 text-zinc-500" />
          Signed Outbound Webhooks
        </h2>
        <Badge tone="neutral">{webhooks.length}</Badge>
      </div>

      <form
        onSubmit={(e) => void handleCreateWebhook(e)}
        className="space-y-3.5"
      >
        <Input
          type="url"
          required
          value={whTargetUrl}
          onChange={(e) => setWhTargetUrl(e.target.value)}
          placeholder="https://example.com/webhooks/inofra"
        />
        <Input
          type="password"
          required
          value={whSecret}
          onChange={(e) => setWhSecret(e.target.value)}
          placeholder="HMAC-SHA256 signing secret (encrypted via MultiFernet)"
        />

        <div className="flex flex-wrap gap-2 text-xs text-zinc-700">
          {(["NEW_STORY", "STORY_CORROBORATED", "PAGE_CHANGED"] as const).map(
            (evt) => (
              <label
                key={evt}
                className="flex cursor-pointer items-center gap-1.5 rounded-full border border-zinc-200 bg-zinc-50/70 px-3 py-1 transition hover:border-zinc-300 hover:text-zinc-950"
              >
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
                  className="accent-zinc-900"
                />
                <span className="font-mono text-[11px]">{evt}</span>
              </label>
            )
          )}
        </div>

        {topics.length > 0 && (
          <div>
            <div className="mb-1.5 text-[11px] font-medium text-zinc-600">
              Scope to specific topics (leave unchecked for all topics):
            </div>
            <div className="flex max-h-24 flex-wrap gap-2 overflow-y-auto rounded-2xl border border-zinc-200 bg-zinc-50/70 p-3">
              {topics.map((t) => (
                <label
                  key={t.id}
                  className="flex cursor-pointer items-center gap-1.5 rounded-full border border-zinc-200 bg-white px-2.5 py-1 text-xs text-zinc-700 transition hover:border-zinc-300 hover:text-zinc-950"
                >
                  <input
                    type="checkbox"
                    checked={whTopicIds.includes(t.id)}
                    onChange={() =>
                      setWhTopicIds((prev) => toggleIdSelection(prev, t.id))
                    }
                    className="accent-zinc-900"
                  />
                  <span>{t.name}</span>
                </label>
              ))}
            </div>
          </div>
        )}

        <div className="pt-1">
          <Button
            type="submit"
            variant="primary"
            disabled={whBusy || whEvents.length === 0}
          >
            {whBusy ? "Registering..." : "Register Webhook"}
          </Button>
        </div>
      </form>

      <div className="space-y-2.5 border-t border-zinc-200 pt-4">
        {webhooks.length === 0 ? (
          <div className="rounded-2xl border border-dashed border-zinc-200 bg-zinc-50/70 p-6 text-center text-xs text-zinc-500">
            No outbound webhooks registered yet.
          </div>
        ) : (
          webhooks.map((wh) => (
            <div
              key={wh.id}
              className="rounded-2xl border border-zinc-200 bg-zinc-50/70 p-4 text-xs"
            >
              <div className="flex items-center justify-between gap-2">
                <span className="truncate font-mono font-semibold text-zinc-950">
                  {wh.target_url}
                </span>
                <div className="flex shrink-0 items-center gap-2">
                  <Badge
                    tone={wh.status === "ACTIVE" ? "success" : "danger"}
                    className="text-[10px]"
                  >
                    {wh.status}
                  </Badge>
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon"
                    aria-label={`Delete webhook ${wh.target_url}`}
                    onClick={() => void handleDeleteWebhook(wh.id)}
                    className="h-7 w-7 text-zinc-400 hover:bg-rose-50 hover:text-rose-700"
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </Button>
                </div>
              </div>
              <div className="mt-2 flex flex-wrap gap-1.5">
                {wh.event_types.map((et, idx) => (
                  <Badge
                    key={`${et}-${idx}`}
                    tone="neutral"
                    className="font-mono text-[10px]"
                  >
                    {et}
                  </Badge>
                ))}
                {wh.consecutive_failures > 0 && (
                  <Badge tone="danger" className="text-[10px]">
                    failures: {wh.consecutive_failures}
                  </Badge>
                )}
              </div>
            </div>
          ))
        )}
      </div>
    </Card>
  );
}
