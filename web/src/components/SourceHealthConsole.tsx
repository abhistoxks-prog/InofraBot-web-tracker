import { useCallback, useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  KeyRound,
  Plus,
  RefreshCw,
  RotateCcw,
  ServerCrash,
  Shield,
  ShieldAlert,
} from "lucide-react";
import {
  adminUpdateSource,
  ApiError,
  createSource,
  getAdminDlq,
  listSources,
  replayAdminDlq,
  reprobeSource,
  type DlqStreamName,
  type L1Mode,
  type Source,
  type SourceStatus,
  type StreamMessage,
  type TrackingModeHint,
} from "../lib/api";

interface SourceHealthConsoleProps {
  apiKey: string;
}

const DLQ_STREAMS: DlqStreamName[] = [
  "inofra:probe_jobs",
  "inofra:raw_sightings",
  "inofra:scrape_triggers",
  "inofra:match_events",
];

function sourceStatusBadge(status: SourceStatus): string {
  switch (status) {
    case "HEALTHY":
      return "border-emerald-500/40 bg-emerald-500/15 text-emerald-300";
    case "PROBING":
      return "border-amber-500/40 bg-amber-500/15 text-amber-300";
    case "DORMANT":
      return "border-slate-600 bg-slate-800 text-slate-300";
    case "DEGRADED":
      return "border-orange-500/40 bg-orange-500/15 text-orange-300";
    case "RESTRICTED":
      return "border-rose-500/40 bg-rose-500/15 text-rose-300";
  }
}

export function SourceHealthConsole({ apiKey }: SourceHealthConsoleProps) {
  const [sources, setSources] = useState<Source[]>([]);
  const [statusFilter, setStatusFilter] = useState<SourceStatus | "ALL">("ALL");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  // Create Source (including L1 Push / WebSub / Stream)
  const [newUrl, setNewUrl] = useState("");
  const [newName, setNewName] = useState("");
  const [newHint, setNewHint] = useState<TrackingModeHint>("AUTO");
  const [newL1Mode, setNewL1Mode] = useState<L1Mode>("NONE");
  const [createBusy, setCreateBusy] = useState(false);
  const [ingestSecretOnce, setIngestSecretOnce] = useState<string | null>(null);

  // Admin inline controls per source
  const [pollDrafts, setPollDrafts] = useState<Record<string, string>>({});
  const [statusDrafts, setStatusDrafts] = useState<Record<string, SourceStatus>>({});
  const [adminBusyId, setAdminBusyId] = useState<string | null>(null);

  // Admin DLQ
  const [dlqStreams, setDlqStreams] = useState<Record<string, StreamMessage[]>>({});
  const [dlqError, setDlqError] = useState<string | null>(null);
  const [dlqLoading, setDlqLoading] = useState(false);
  const [replayingStream, setReplayingStream] = useState<string | null>(null);

  const loadSourcesAndDlq = useCallback(async () => {
    if (!apiKey) return;
    setLoading(true);
    setError(null);
    setDlqLoading(true);
    setDlqError(null);
    try {
      const srcRes = await listSources();
      setSources(srcRes.items);
      const nextPolls: Record<string, string> = {};
      const nextStatuses: Record<string, SourceStatus> = {};
      for (const s of srcRes.items) {
        nextPolls[s.id] = String(s.poll_interval_sec);
        nextStatuses[s.id] = s.status;
      }
      setPollDrafts(nextPolls);
      setStatusDrafts(nextStatuses);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to load sources"
      );
    } finally {
      setLoading(false);
    }

    try {
      const dlqRes = await getAdminDlq();
      setDlqStreams(dlqRes.streams);
    } catch (err) {
      if (err instanceof ApiError && err.status === 403) {
        setDlqError("Admin privileges required to inspect or replay DLQ streams.");
      } else {
        setDlqError(
          err instanceof ApiError
            ? `${err.status}: ${err.detail}`
            : "Failed to load DLQ"
        );
      }
      setDlqStreams({});
    } finally {
      setDlqLoading(false);
    }
  }, [apiKey]);

  useEffect(() => {
    void loadSourcesAndDlq();
  }, [loadSourcesAndDlq]);

  const handleCreateSource = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newUrl.trim() || !newName.trim()) return;
    setCreateBusy(true);
    setError(null);
    setNotice(null);
    setIngestSecretOnce(null);
    try {
      const res = await createSource({
        url: newUrl.trim(),
        name: newName.trim(),
        tracking_mode_hint: newHint,
        l1_mode: newL1Mode,
      });
      setSources((prev) => [res.source, ...prev]);
      setPollDrafts((prev) => ({
        ...prev,
        [res.source.id]: String(res.source.poll_interval_sec),
      }));
      setStatusDrafts((prev) => ({
        ...prev,
        [res.source.id]: res.source.status,
      }));
      setNewUrl("");
      setNewName("");
      if (res.ingest_secret_once) {
        setIngestSecretOnce(res.ingest_secret_once);
      }
      setNotice(
        `Registered source "${res.source.name}" (${res.source.active_method} · ${res.source.status}).`
      );
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to create source"
      );
    } finally {
      setCreateBusy(false);
    }
  };

  const handleReprobe = async (sourceId: string) => {
    setAdminBusyId(sourceId);
    setError(null);
    setNotice(null);
    try {
      const res = await reprobeSource(sourceId);
      setNotice(`Enqueued REPROBE_SOURCE job ${res.job_id.slice(0, 8)}.`);
      await loadSourcesAndDlq();
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Re-probe failed"
      );
    } finally {
      setAdminBusyId(null);
    }
  };

  const handleAdminPatch = async (sourceId: string) => {
    setAdminBusyId(sourceId);
    setError(null);
    setNotice(null);
    try {
      const res = await adminUpdateSource(sourceId, {
        status: statusDrafts[sourceId] ?? null,
        poll_interval_sec:
          Number.parseInt(pollDrafts[sourceId] ?? "", 10) || null,
      });
      setSources((prev) =>
        prev.map((s) => (s.id === res.source.id ? res.source : s))
      );
      setNotice(`Updated admin settings for "${res.source.name}".`);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Admin source update failed"
      );
    } finally {
      setAdminBusyId(null);
    }
  };

  const handleReplayDlq = async (
    stream: string,
    messageIds?: string[]
  ) => {
    setReplayingStream(stream);
    setDlqError(null);
    setNotice(null);
    try {
      const res = await replayAdminDlq(stream, {
        message_ids: messageIds ?? null,
        count: 50,
      });
      setNotice(
        `Replayed ${res.replayed_count} message(s) back to ${res.stream}.`
      );
      const updated = await getAdminDlq();
      setDlqStreams(updated.streams);
    } catch (err) {
      setDlqError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "DLQ replay failed"
      );
    } finally {
      setReplayingStream(null);
    }
  };

  const filteredSources = useMemo(() => {
    if (statusFilter === "ALL") return sources;
    return sources.filter((s) => s.status === statusFilter);
  }, [sources, statusFilter]);

  if (!apiKey) {
    return (
      <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-8 text-center">
        <ShieldAlert className="mx-auto mb-3 h-10 w-10 text-amber-400" />
        <h2 className="text-lg font-semibold text-slate-100">
          API Key Required for Source Health &amp; DLQ Console
        </h2>
        <p className="mt-2 text-sm text-slate-400">
          Enter your Bearer API key in the top bar to inspect source polling
          telemetry and admin DLQ streams.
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

      {ingestSecretOnce && (
        <div className="rounded-xl border border-amber-500/50 bg-amber-500/10 p-4 text-xs text-amber-200">
          <div className="flex items-center gap-2 font-semibold">
            <KeyRound className="h-4 w-4 text-amber-400" />
            One-Time L1 Ingest HMAC Secret (copy now — never shown again):
          </div>
          <code className="mt-2 block break-all rounded bg-slate-950 p-2 font-mono text-amber-300">
            {ingestSecretOnce}
          </code>
        </div>
      )}

      {/* Register Source (Standard or L1 Push/WebSub/Stream) */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
        <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
          <Plus className="h-4 w-4 text-cyan-400" />
          Register Watch Source (L1 Push / WebSub / Stream or Auto-Probe)
        </h2>
        <form
          onSubmit={(e) => void handleCreateSource(e)}
          className="mt-3 grid gap-2 sm:grid-cols-12"
        >
          <input
            type="text"
            required
            value={newName}
            onChange={(e) => setNewName(e.target.value)}
            placeholder="Source Name"
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100 sm:col-span-3"
          />
          <input
            type="url"
            required
            value={newUrl}
            onChange={(e) => setNewUrl(e.target.value)}
            placeholder="https://... or wss://..."
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100 sm:col-span-4"
          />
          <select
            value={newL1Mode}
            onChange={(e) => setNewL1Mode(e.target.value as L1Mode)}
            className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 sm:col-span-2"
          >
            <option value="NONE">Auto-Probe (NONE)</option>
            <option value="WEBHOOK">L1 WEBHOOK</option>
            <option value="WEBSUB">L1 WEBSUB</option>
            <option value="STREAM">L1 STREAM (SSE/WS)</option>
          </select>
          <select
            value={newHint}
            onChange={(e) => setNewHint(e.target.value as TrackingModeHint)}
            className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 sm:col-span-2"
          >
            <option value="AUTO">AUTO</option>
            <option value="FEED_DISCOVERY">FEED_DISCOVERY</option>
            <option value="PAGE_DIFF">PAGE_DIFF</option>
          </select>
          <button
            type="submit"
            disabled={createBusy}
            className="rounded-lg bg-cyan-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-cyan-500 disabled:opacity-50 sm:col-span-1"
          >
            {createBusy ? "..." : "Add"}
          </button>
        </form>
      </section>

      {/* Source Health Table */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
              <Activity className="h-4 w-4 text-cyan-400" />
              Source Health Telemetry ({sources.length})
            </h2>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            {(
              [
                "ALL",
                "HEALTHY",
                "PROBING",
                "DORMANT",
                "DEGRADED",
                "RESTRICTED",
              ] as const
            ).map((st) => (
              <button
                key={st}
                type="button"
                onClick={() => setStatusFilter(st)}
                className={`rounded-md px-2 py-1 text-[11px] font-medium ${
                  statusFilter === st
                    ? "bg-cyan-600 text-white"
                    : "bg-slate-800 text-slate-300 hover:bg-slate-700"
                }`}
              >
                {st}
              </button>
            ))}
            <button
              type="button"
              onClick={() => void loadSourcesAndDlq()}
              className="inline-flex items-center gap-1 rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs text-slate-200 hover:bg-slate-700"
            >
              <RefreshCw
                className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`}
              />
              Refresh
            </button>
          </div>
        </div>

        <div className="mt-4 overflow-x-auto">
          <table className="w-full border-collapse text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-400">
                <th className="py-2 pr-3">Source</th>
                <th className="py-2 pr-3">Status</th>
                <th className="py-2 pr-3">Method / Mode</th>
                <th className="py-2 pr-3">Interval / 304</th>
                <th className="py-2 pr-3">Baselined</th>
                <th className="py-2">Admin Controls</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {filteredSources.length === 0 ? (
                <tr>
                  <td colSpan={6} className="py-6 text-center text-slate-500">
                    No sources match this filter.
                  </td>
                </tr>
              ) : (
                filteredSources.map((src) => (
                  <tr key={src.id} className="align-top hover:bg-slate-950/50">
                    <td className="py-3 pr-3">
                      <div className="font-semibold text-slate-100">
                        {src.name}
                      </div>
                      <div className="max-w-xs truncate font-mono text-[11px] text-slate-400">
                        {src.canonical_base_url}
                      </div>
                      <div className="mt-0.5 text-[11px] text-slate-500">
                        failures: {src.consecutive_failures} · heat:{" "}
                        {src.heat_score.toFixed(2)}
                      </div>
                    </td>
                    <td className="py-3 pr-3">
                      <span
                        className={`inline-block rounded-full border px-2 py-0.5 text-[10px] font-bold ${sourceStatusBadge(
                          src.status
                        )}`}
                      >
                        {src.status}
                      </span>
                    </td>
                    <td className="py-3 pr-3">
                      <div className="font-mono text-cyan-300">
                        {src.active_method}
                      </div>
                      <div className="text-[11px] text-slate-400">
                        {src.tracking_mode}
                      </div>
                    </td>
                    <td className="py-3 pr-3 font-mono text-slate-300">
                      <div>{src.poll_interval_sec}s</div>
                      <div className="text-[11px] text-slate-500">
                        304: {Math.round(src.cache_304_ratio * 100)}%
                      </div>
                    </td>
                    <td className="py-3 pr-3 text-[11px] text-slate-400">
                      {src.baselined_at ? (
                        <span className="text-emerald-300">
                          {new Date(src.baselined_at).toLocaleString()}
                        </span>
                      ) : (
                        <span className="text-amber-300">Pending Poll #1</span>
                      )}
                    </td>
                    <td className="py-3">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <select
                          aria-label={`Admin status for ${src.name}`}
                          value={statusDrafts[src.id] ?? src.status}
                          onChange={(e) =>
                            setStatusDrafts((prev) => ({
                              ...prev,
                              [src.id]: e.target.value as SourceStatus,
                            }))
                          }
                          className="rounded border border-slate-700 bg-slate-950 px-1.5 py-1 text-[11px] text-slate-200"
                        >
                          <option value="HEALTHY">HEALTHY</option>
                          <option value="PROBING">PROBING</option>
                          <option value="DORMANT">DORMANT</option>
                          <option value="DEGRADED">DEGRADED</option>
                          <option value="RESTRICTED">RESTRICTED</option>
                        </select>
                        <input
                          type="number"
                          min={10}
                          value={pollDrafts[src.id] ?? String(src.poll_interval_sec)}
                          onChange={(e) =>
                            setPollDrafts((prev) => ({
                              ...prev,
                              [src.id]: e.target.value,
                            }))
                          }
                          className="w-16 rounded border border-slate-700 bg-slate-950 px-1.5 py-1 font-mono text-[11px] text-slate-200"
                        />
                        <button
                          type="button"
                          disabled={adminBusyId === src.id}
                          onClick={() => void handleAdminPatch(src.id)}
                          className="inline-flex items-center gap-1 rounded border border-violet-500/40 bg-violet-500/15 px-2 py-1 text-[11px] font-medium text-violet-200 hover:bg-violet-500/25 disabled:opacity-50"
                        >
                          <Shield className="h-3 w-3" />
                          Save
                        </button>
                        <button
                          type="button"
                          disabled={adminBusyId === src.id}
                          onClick={() => void handleReprobe(src.id)}
                          className="inline-flex items-center gap-1 rounded border border-cyan-500/40 bg-cyan-500/15 px-2 py-1 text-[11px] font-medium text-cyan-200 hover:bg-cyan-500/25 disabled:opacity-50"
                        >
                          <RotateCcw className="h-3 w-3" />
                          Reprobe
                        </button>
                      </div>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>

      {/* Admin DLQ Console */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
              <ServerCrash className="h-4 w-4 text-rose-400" />
              Admin Dead-Letter Queue (DLQ) &amp; Replay Console
            </h2>
            <p className="mt-0.5 text-xs text-slate-400">
              Inspect stalled messages moved to <code>.dlq</code> after max
              retries and replay them into primary Redis Streams.
            </p>
          </div>
          {dlqLoading && (
            <span className="text-xs text-slate-400">Loading DLQ...</span>
          )}
        </div>

        {dlqError ? (
          <div className="mt-3 rounded-lg border border-amber-500/40 bg-amber-500/10 p-3 text-xs text-amber-200">
            {dlqError}
          </div>
        ) : (
          <div className="mt-4 grid gap-4 md:grid-cols-2">
            {DLQ_STREAMS.map((stream) => {
              const messages =
                dlqStreams[`${stream}.dlq`] ?? dlqStreams[stream] ?? [];
              return (
                <div
                  key={stream}
                  className="rounded-lg border border-slate-800 bg-slate-950/70 p-4"
                >
                  <div className="flex items-center justify-between gap-2">
                    <div>
                      <div className="font-mono text-xs font-semibold text-slate-100">
                        {stream}.dlq
                      </div>
                      <div className="text-[11px] text-slate-400">
                        {messages.length} dead-lettered message(s)
                      </div>
                    </div>
                    <button
                      type="button"
                      disabled={
                        messages.length === 0 || replayingStream === stream
                      }
                      onClick={() => void handleReplayDlq(stream)}
                      className="inline-flex items-center gap-1 rounded-md border border-cyan-500/40 bg-cyan-500/15 px-2.5 py-1 text-xs font-semibold text-cyan-200 hover:bg-cyan-500/25 disabled:opacity-40"
                    >
                      <RotateCcw className="h-3.5 w-3.5" />
                      {replayingStream === stream ? "Replaying..." : "Replay All"}
                    </button>
                  </div>

                  {messages.length > 0 && (
                    <div className="mt-3 max-h-48 space-y-2 overflow-y-auto">
                      {messages.map((msg) => (
                        <div
                          key={msg.message_id}
                          className="rounded border border-slate-800 bg-slate-900/80 p-2 text-[11px]"
                        >
                          <div className="flex items-center justify-between gap-2">
                            <span className="font-mono text-rose-300">
                              {msg.message_id}
                            </span>
                            <button
                              type="button"
                              onClick={() =>
                                void handleReplayDlq(stream, [msg.message_id])
                              }
                              className="text-cyan-300 hover:underline"
                            >
                              Replay
                            </button>
                          </div>
                          <pre className="mt-1 overflow-x-auto font-mono text-[10px] text-slate-400">
                            {JSON.stringify(msg.payload, null, 2)}
                          </pre>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        )}
      </section>
    </div>
  );
}
