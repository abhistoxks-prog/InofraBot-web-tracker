import { useState } from "react";
import * as Dialog from "@radix-ui/react-dialog";
import { useQueryClient } from "@tanstack/react-query";
import { Layers, RefreshCw, Trash2, X } from "lucide-react";
import { ApiError, purgeAdminQueue } from "../lib/api";
import { queryKeys, useAdminQueuesQuery } from "../lib/queries";
import { Badge, Button } from "./ui/primitives";

interface QueueMonitorDialogProps {
  apiKey: string;
}

export function QueueMonitorDialog({ apiKey }: QueueMonitorDialogProps) {
  const queryClient = useQueryClient();
  const [open, setOpen] = useState(false);
  const [purgingStream, setPurgingStream] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const queuesQuery = useAdminQueuesQuery(apiKey);
  const queues = queuesQuery.data ?? [];
  const totalJobs = queues.reduce((acc, q) => acc + q.length, 0);

  const handlePurge = async (stream: string, messageIds?: string[]) => {
    setPurgingStream(stream);
    setError(null);
    try {
      await purgeAdminQueue(
        stream,
        messageIds ? { message_ids: messageIds } : undefined
      );
      await queryClient.invalidateQueries({
        queryKey: queryKeys.adminQueues(apiKey),
      });
    } catch (err) {
      setError(err instanceof ApiError ? err.detail : "Failed to purge queue");
    } finally {
      setPurgingStream(null);
    }
  };

  if (!apiKey) return null;

  return (
    <Dialog.Root open={open} onOpenChange={setOpen}>
      <Dialog.Trigger asChild>
        <button
          type="button"
          className="inline-flex items-center gap-1.5 rounded-full border border-zinc-200 bg-white px-3 py-1 text-[11px] font-medium text-zinc-700 transition hover:border-zinc-300 hover:bg-zinc-50 hover:text-zinc-950 cursor-pointer"
        >
          <Layers className="h-3 w-3 text-sky-600" />
          <span>Queue</span>
          <span
            className={`rounded-full px-1.5 py-0.2 text-[10px] font-semibold ${
              totalJobs > 0
                ? "bg-amber-100 text-amber-700"
                : "bg-zinc-100 text-zinc-600"
            }`}
          >
            {totalJobs}
          </span>
        </button>
      </Dialog.Trigger>

      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-40 bg-zinc-950/35 backdrop-blur-xs" />
        <Dialog.Content className="fixed left-1/2 top-1/2 z-50 max-h-[85vh] w-[92vw] max-w-4xl -translate-x-1/2 -translate-y-1/2 overflow-y-auto rounded-3xl border border-zinc-200 bg-white p-6 shadow-2xl">
          <div className="flex flex-wrap items-center justify-between gap-3 border-b border-zinc-200 pb-4">
            <div>
              <Dialog.Title className="flex items-center gap-2 text-base font-semibold text-zinc-950">
                <Layers className="h-4 w-4 text-sky-600" />
                Live Redis Streams Queue
              </Dialog.Title>
              <Dialog.Description className="mt-1 text-xs text-zinc-500">
                Inspect active jobs waiting in each worker queue and remove or clear them anytime.
              </Dialog.Description>
            </div>

            <div className="flex items-center gap-2">
              <Button
                variant="secondary"
                size="sm"
                onClick={() => void queuesQuery.refetch()}
              >
                <RefreshCw
                  className={`h-3.5 w-3.5 ${queuesQuery.isFetching ? "animate-spin" : ""}`}
                />
                Refresh
              </Button>
              <Dialog.Close asChild>
                <Button variant="ghost" size="icon" aria-label="Close queue monitor">
                  <X className="h-4 w-4" />
                </Button>
              </Dialog.Close>
            </div>
          </div>

          {error && (
            <div className="mt-4 rounded-2xl border border-rose-200 bg-rose-50 px-4 py-2.5 text-xs text-rose-700">
              {error}
            </div>
          )}

          {queuesQuery.isError ? (
            <div className="mt-4 rounded-2xl border border-amber-200 bg-amber-50 px-4 py-3 text-xs text-amber-800">
              Admin API key required to inspect Redis Streams queues.
            </div>
          ) : (
            <div className="mt-5 grid gap-4 md:grid-cols-2">
              {queues.map((q) => (
                <div
                  key={q.stream}
                  className="rounded-2xl border border-zinc-200 bg-zinc-50/70 p-4"
                >
                  <div className="flex items-center justify-between gap-2">
                    <div>
                      <p className="font-mono text-xs font-semibold text-zinc-900">
                        {q.stream}
                      </p>
                      <Badge tone={q.length > 0 ? "warn" : "neutral"} className="mt-1">
                        {q.length} queued
                      </Badge>
                    </div>
                    <Button
                      variant="danger"
                      size="sm"
                      disabled={q.length === 0 || purgingStream === q.stream}
                      onClick={() => void handlePurge(q.stream)}
                    >
                      <Trash2 className="h-3 w-3" />
                      {purgingStream === q.stream ? "Clearing..." : "Clear"}
                    </Button>
                  </div>

                  {q.messages.length > 0 && (
                    <div className="mt-3 max-h-48 space-y-2 overflow-y-auto pr-1">
                      {q.messages.map((msg) => (
                        <div
                          key={msg.message_id}
                          className="rounded-xl border border-zinc-200 bg-white p-2.5 text-[11px]"
                        >
                          <div className="flex items-center justify-between gap-2">
                            <span className="font-mono text-sky-700">
                              {msg.message_id}
                            </span>
                            <button
                              type="button"
                              onClick={() => void handlePurge(q.stream, [msg.message_id])}
                              className="text-[11px] font-medium text-rose-600 hover:underline cursor-pointer"
                            >
                              Remove
                            </button>
                          </div>
                          <pre className="mt-1.5 overflow-x-auto font-mono text-[10px] text-zinc-600">
                            {JSON.stringify(msg.payload, null, 2)}
                          </pre>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              ))}
            </div>
          )}
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
