import { useMemo, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Clock,
  Cpu,
  KeyRound,
  Layers,
  Plus,
  RefreshCw,
  RotateCcw,
  ServerCrash,
  Shield,
  ShieldAlert,
  Trash2,
} from "lucide-react";
import {
  adminUpdateSource,
  ApiError,
  backfillSource,
  createSource,
  deleteSource,
  purgeAdminQueue,
  replayAdminDlq,
  reprobeSource,
  type DlqStreamName,
  type L1Mode,
  type Source,
  type SourceStatus,
  type TrackingModeHint,
  type WorkerHeartbeatView,
} from "../lib/api";
import {
  queryKeys,
  useAdminDlqQuery,
  useAdminQueuesQuery,
  useAdminWorkersQuery,
  useSourcesQuery,
} from "../lib/queries";
import { Badge, Button, Card, Input, Select } from "./ui/primitives";

interface SourceHealthConsoleProps {
  apiKey: string;
}

const DLQ_STREAMS: DlqStreamName[] = [
  "inofra:probe_jobs",
  "inofra:raw_sightings",
  "inofra:scrape_triggers",
  "inofra:match_events",
];

const WORKER_ROLES = [
  "probe",
  "poller",
  "matcher",
  "stream",
  "delivery",
] as const;

const EMPTY_SOURCES: Source[] = [];

function sourceStatusTone(
  status: SourceStatus
): "success" | "warn" | "neutral" | "danger" {
  switch (status) {
    case "HEALTHY":
      return "success";
    case "PROBING":
    case "DEGRADED":
      return "warn";
    case "RESTRICTED":
      return "danger";
    case "DORMANT":
    default:
      return "neutral";
  }
}

function formatApiError(err: unknown, fallback: string): string {
  if (err instanceof ApiError) {
    return `${err.status}: ${err.detail}`;
  }
  return fallback;
}

function formatHeartbeatTime(iso: string | null): string {
  if (!iso) return "—";
  const dt = new Date(iso);
  if (Number.isNaN(dt.getTime())) return iso;
  return dt.toLocaleTimeString();
}

export function SourceHealthConsole({ apiKey }: SourceHealthConsoleProps) {
  const queryClient = useQueryClient();

  const [statusFilter, setStatusFilter] = useState<SourceStatus | "ALL">("ALL");
  const [visibleCount, setVisibleCount] = useState(15);
  const [actionError, setActionError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  // Create Source (including L1 Push / WebSub / Stream)
  const [newUrl, setNewUrl] = useState("");
  const [newName, setNewName] = useState("");
  const [newHint, setNewHint] = useState<TrackingModeHint>("AUTO");
  const [newL1Mode, setNewL1Mode] = useState<L1Mode>("NONE");
  const [newLookbackHours, setNewLookbackHours] = useState("24");
  const [createBusy, setCreateBusy] = useState(false);
  const [ingestSecretOnce, setIngestSecretOnce] = useState<string | null>(null);

  // Admin inline controls per source (only stores unsaved edits so refetches never clobber)
  const [pollDrafts, setPollDrafts] = useState<Record<string, string>>({});
  const [lookbackDrafts, setLookbackDrafts] = useState<Record<string, string>>({});
  const [statusDrafts, setStatusDrafts] = useState<Record<string, SourceStatus>>({});
  const [adminBusyId, setAdminBusyId] = useState<string | null>(null);

  // Admin DLQ & Queue Jobs state
  const [dlqActionError, setDlqActionError] = useState<string | null>(null);
  const [replayingStream, setReplayingStream] = useState<string | null>(null);
  const [purgingStream, setPurgingStream] = useState<string | null>(null);

  // TanStack Query hooks
  const sourcesQuery = useSourcesQuery(apiKey);
  const dlqQuery = useAdminDlqQuery(apiKey);
  const queuesQuery = useAdminQueuesQuery(apiKey);
  const workersQuery = useAdminWorkersQuery(apiKey);

  const sources = sourcesQuery.data ?? EMPTY_SOURCES;
  const dlqStreams = dlqQuery.data?.streams ?? {};

  const error =
    actionError ??
    (sourcesQuery.error
      ? formatApiError(sourcesQuery.error, "Failed to load sources")
      : null);

  const dlqError =
    dlqActionError ??
    (dlqQuery.error
      ? dlqQuery.error instanceof ApiError && dlqQuery.error.status === 403
        ? "Admin privileges required to inspect or replay DLQ streams."
        : formatApiError(dlqQuery.error, "Failed to load DLQ")
      : null);

  const workersIsForbidden =
    workersQuery.error instanceof ApiError && workersQuery.error.status === 403;
  const workersError =
    workersQuery.error && !workersIsForbidden
      ? formatApiError(workersQuery.error, "Failed to load worker heartbeats")
      : null;

  const workerRows = useMemo(() => {
    const byRole = new Map<string, WorkerHeartbeatView>();
    for (const w of workersQuery.data ?? []) {
      byRole.set(w.role, w);
    }
    return WORKER_ROLES.map((role) => {
      const existing = byRole.get(role);
      return (
        existing ?? {
          role,
          alive: false,
          consumer: null,
          pid: null,
          updated_at: null,
        }
      );
    });
  }, [workersQuery.data]);

  const aliveWorkerCount = useMemo(
    () => workerRows.filter((w) => w.alive).length,
    [workerRows]
  );

  const clearSourceDrafts = (sourceId: string) => {
    setPollDrafts((prev) => {
      if (!(sourceId in prev)) return prev;
      const next = { ...prev };
      delete next[sourceId];
      return next;
    });
    setLookbackDrafts((prev) => {
      if (!(sourceId in prev)) return prev;
      const next = { ...prev };
      delete next[sourceId];
      return next;
    });
    setStatusDrafts((prev) => {
      if (!(sourceId in prev)) return prev;
      const next = { ...prev };
      delete next[sourceId];
      return next;
    });
  };

  const handleRefreshAll = () => {
    setActionError(null);
    setDlqActionError(null);
    void sourcesQuery.refetch();
    void dlqQuery.refetch();
    void queuesQuery.refetch();
    void workersQuery.refetch();
  };

  const handleDeleteSource = async (sourceId: string) => {
    setAdminBusyId(sourceId);
    setActionError(null);
    setNotice(null);
    try {
      await deleteSource(sourceId);
      setNotice("Deleted source and purged its pending queue jobs.");
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.adminQueues(apiKey) }),
      ]);
    } catch (err) {
      setActionError(formatApiError(err, "Delete source failed"));
    } finally {
      setAdminBusyId(null);
    }
  };

  const handlePurgeQueue = async (stream: string, messageIds?: string[]) => {
    setPurgingStream(stream);
    setDlqActionError(null);
    setNotice(null);
    try {
      const res = await purgeAdminQueue(
        stream,
        messageIds ? { message_ids: messageIds } : undefined
      );
      setNotice(`Purged ${res.purged_count} job(s) from ${stream}.`);
      await queryClient.invalidateQueries({ queryKey: queryKeys.adminQueues(apiKey) });
    } catch (err) {
      setDlqActionError(formatApiError(err, "Queue purge failed"));
    } finally {
      setPurgingStream(null);
    }
  };

  const handleCreateSource = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newUrl.trim() || !newName.trim()) return;
    setCreateBusy(true);
    setActionError(null);
    setNotice(null);
    setIngestSecretOnce(null);
    try {
      const parsedLookback = Number.parseInt(newLookbackHours, 10);
      const lookbackHours = Number.isNaN(parsedLookback)
        ? 24
        : Math.max(0, Math.min(720, parsedLookback));
      const res = await createSource({
        url: newUrl.trim(),
        name: newName.trim(),
        tracking_mode_hint: newHint,
        emit_recent_hours: lookbackHours,
        l1_mode: newL1Mode,
      });
      queryClient.setQueryData<Source[]>(queryKeys.sources(apiKey), (prev) => {
        const without = (prev ?? []).filter((s) => s.id !== res.source.id);
        return [res.source, ...without];
      });
      setNewUrl("");
      setNewName("");
      if (res.ingest_secret_once) {
        setIngestSecretOnce(res.ingest_secret_once);
      }
      setNotice(
        `Registered source "${res.source.name}" (${res.source.active_method} · ${res.source.status}).`
      );
    } catch (err) {
      setActionError(formatApiError(err, "Failed to create source"));
    } finally {
      setCreateBusy(false);
    }
  };

  const handleReprobe = async (sourceId: string) => {
    setAdminBusyId(sourceId);
    setActionError(null);
    setNotice(null);
    try {
      const res = await reprobeSource(sourceId);
      setNotice(`Enqueued REPROBE_SOURCE job ${res.job_id.slice(0, 8)}.`);
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: queryKeys.sources(apiKey) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.adminDlq(apiKey) }),
      ]);
    } catch (err) {
      setActionError(formatApiError(err, "Re-probe failed"));
    } finally {
      setAdminBusyId(null);
    }
  };

  const handleAdminPatch = async (sourceId: string) => {
    setAdminBusyId(sourceId);
    setActionError(null);
    setNotice(null);
    const current = sources.find((s) => s.id === sourceId);
    try {
      const lookbackRaw =
        lookbackDrafts[sourceId] ??
        (current ? String(current.emit_recent_hours) : "");
      const parsedLookback = Number.parseInt(lookbackRaw, 10);
      const pollRaw =
        pollDrafts[sourceId] ??
        (current ? String(current.poll_interval_sec) : "");
      const res = await adminUpdateSource(sourceId, {
        status: statusDrafts[sourceId] ?? current?.status ?? null,
        poll_interval_sec: Number.parseInt(pollRaw, 10) || null,
        emit_recent_hours: Number.isNaN(parsedLookback)
          ? null
          : Math.max(0, Math.min(720, parsedLookback)),
      });
      queryClient.setQueryData<Source[]>(queryKeys.sources(apiKey), (prev) =>
        prev ? prev.map((s) => (s.id === res.source.id ? res.source : s)) : prev
      );
      clearSourceDrafts(sourceId);
      setNotice(`Updated admin settings for "${res.source.name}".`);
    } catch (err) {
      setActionError(formatApiError(err, "Admin source update failed"));
    } finally {
      setAdminBusyId(null);
    }
  };

  const handleBackfillSource = async (sourceId: string) => {
    setAdminBusyId(sourceId);
    setActionError(null);
    setNotice(null);
    const current = sources.find((s) => s.id === sourceId);
    try {
      const lookbackRaw =
        lookbackDrafts[sourceId] ??
        (current ? String(current.emit_recent_hours) : "");
      const parsedLookback = Number.parseInt(lookbackRaw, 10);
      const lookbackHours = Number.isNaN(parsedLookback)
        ? 24
        : Math.max(0, Math.min(720, parsedLookback));
      const res = await backfillSource(sourceId, lookbackHours);
      queryClient.setQueryData<Source[]>(queryKeys.sources(apiKey), (prev) =>
        prev ? prev.map((s) => (s.id === res.source.id ? res.source : s)) : prev
      );
      clearSourceDrafts(sourceId);
      setNotice(
        `Backfill queued for "${res.source.name}" (past ${lookbackHours}h).`
      );
    } catch (err) {
      setActionError(formatApiError(err, "Backfill failed"));
    } finally {
      setAdminBusyId(null);
    }
  };

  const handleReplayDlq = async (stream: string, messageIds?: string[]) => {
    setReplayingStream(stream);
    setDlqActionError(null);
    setNotice(null);
    try {
      const res = await replayAdminDlq(stream, {
        message_ids: messageIds ?? null,
        count: 50,
      });
      setNotice(
        `Replayed ${res.replayed_count} message(s) back to ${res.stream}.`
      );
      await queryClient.invalidateQueries({
        queryKey: queryKeys.adminDlq(apiKey),
      });
    } catch (err) {
      setDlqActionError(formatApiError(err, "DLQ replay failed"));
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
      <Card className="mx-auto max-w-xl p-10 text-center">
        <ShieldAlert className="mx-auto mb-3 h-9 w-9 text-amber-500" />
        <h2 className="text-lg font-semibold text-zinc-950">
          API Key Required for Source Health &amp; DLQ Console
        </h2>
        <p className="mt-2 text-sm text-zinc-600">
          Enter your Bearer API key in the top bar to inspect source polling
          telemetry and admin DLQ streams.
        </p>
      </Card>
    );
  }

  return (
    <div className="space-y-8">
      {error && (
        <div className="flex items-center gap-2 rounded-2xl border border-rose-200 bg-rose-50 px-4 py-3 text-xs text-rose-700">
          <AlertTriangle className="h-4 w-4 shrink-0 text-rose-600" />
          <span>{error}</span>
        </div>
      )}

      {notice && (
        <div className="flex items-center gap-2 rounded-2xl border border-emerald-200 bg-emerald-50 px-4 py-3 text-xs text-emerald-700">
          <CheckCircle2 className="h-4 w-4 shrink-0 text-emerald-600" />
          <span>{notice}</span>
        </div>
      )}

      {ingestSecretOnce && (
        <div className="rounded-2xl border border-amber-200 bg-amber-50 p-4 text-xs text-amber-800">
          <div className="flex items-center gap-2 font-semibold">
            <KeyRound className="h-4 w-4 text-amber-600" />
            One-Time L1 Ingest HMAC Secret (copy now — never shown again):
          </div>
          <code className="mt-2.5 block break-all rounded-2xl border border-amber-200 bg-white p-3 font-mono text-amber-900">
            {ingestSecretOnce}
          </code>
        </div>
      )}

      {/* Live Worker Heartbeats */}
      <Card className="p-6 sm:p-8">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2.5">
            <Cpu className="h-4 w-4 text-zinc-700" />
            <h2 className="text-xl font-semibold tracking-tight text-zinc-950">
              Live Worker Heartbeats
            </h2>
            {!workersIsForbidden && !workersError && (
              <Badge
                tone={aliveWorkerCount > 0 ? "success" : "neutral"}
                className="font-mono"
              >
                {aliveWorkerCount}/{WORKER_ROLES.length} alive
              </Badge>
            )}
          </div>
          {workersQuery.isFetching && (
            <span className="text-xs text-zinc-500">Syncing...</span>
          )}
        </div>

        {workersIsForbidden ? (
          <p className="mt-3 text-sm text-zinc-600">
            Admin privileges required to inspect live worker heartbeats.
          </p>
        ) : workersError ? (
          <div className="mt-3 rounded-2xl border border-rose-200 bg-rose-50 px-4 py-3 text-xs text-rose-700">
            {workersError}
          </div>
        ) : (
          <div className="mt-5 grid gap-3 sm:grid-cols-2 lg:grid-cols-5">
            {workerRows.map((worker) => (
              <div
                key={worker.role}
                className={`rounded-2xl border p-3.5 text-xs transition ${
                  worker.alive
                    ? "border-emerald-200 bg-emerald-50/70"
                    : "border-zinc-200 bg-zinc-50/70"
                }`}
              >
                <div className="flex items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <span
                      className={`h-2 w-2 rounded-full ${
                        worker.alive
                          ? "bg-emerald-500"
                          : "bg-zinc-300"
                      }`}
                    />
                    <span className="font-mono font-semibold text-zinc-950">
                      {worker.role}
                    </span>
                  </div>
                  <Badge
                    tone={worker.alive ? "success" : "neutral"}
                    className="font-mono text-[10px]"
                  >
                    {worker.alive ? "ALIVE" : "OFFLINE"}
                  </Badge>
                </div>
                <div
                  className="mt-2 truncate font-mono text-[11px] text-zinc-600"
                  title={
                    worker.consumer
                      ? `${worker.consumer}${worker.pid != null ? ` (PID ${worker.pid})` : ""}`
                      : undefined
                  }
                >
                  {worker.pid != null ? `PID ${worker.pid}` : "No PID"}
                  {worker.consumer ? ` · ${worker.consumer}` : ""}
                </div>
                <div
                  className="mt-0.5 font-mono text-[11px] text-zinc-500"
                  title={worker.updated_at ?? undefined}
                >
                  Last: {formatHeartbeatTime(worker.updated_at)}
                </div>
              </div>
            ))}
          </div>
        )}
      </Card>

      {/* Register Source (Standard or L1 Push/WebSub/Stream) */}
      <Card className="p-6 sm:p-8">
        <h2 className="flex items-center gap-2 text-xl font-semibold tracking-tight text-zinc-950">
          <Plus className="h-4 w-4 text-zinc-700" />
          Register Watch Source (L1 Push / WebSub / Stream or Auto-Probe)
        </h2>
        <form
          onSubmit={(e) => void handleCreateSource(e)}
          className="mt-5 grid gap-3 md:grid-cols-12"
        >
          <Input
            type="text"
            required
            value={newName}
            onChange={(e) => setNewName(e.target.value)}
            placeholder="Source Name"
            className="py-2.5 md:col-span-4"
          />
          <Input
            type="url"
            required
            value={newUrl}
            onChange={(e) => setNewUrl(e.target.value)}
            placeholder="https://... or wss://..."
            className="py-2.5 md:col-span-5"
          />
          <label className="flex items-center justify-between gap-2 rounded-2xl border border-zinc-200 bg-zinc-50 px-3.5 py-1.5 text-xs text-zinc-600 md:col-span-3">
            <span className="whitespace-nowrap">Lookback (hrs)</span>
            <Input
              type="number"
              min={0}
              max={720}
              value={newLookbackHours}
              onChange={(e) => setNewLookbackHours(e.target.value)}
              title="Initial lookback hours (0-720)"
              placeholder="24"
              className="w-16 rounded-xl bg-white px-2 py-1 text-center"
            />
          </label>
          <Select
            value={newL1Mode}
            onChange={(e) => setNewL1Mode(e.target.value as L1Mode)}
            className="w-full py-2.5 md:col-span-4"
          >
            <option value="NONE">Auto-Probe (NONE)</option>
            <option value="WEBHOOK">L1 WEBHOOK</option>
            <option value="WEBSUB">L1 WEBSUB</option>
            <option value="STREAM">L1 STREAM (SSE/WS)</option>
          </Select>
          <Select
            value={newHint}
            onChange={(e) => setNewHint(e.target.value as TrackingModeHint)}
            className="w-full py-2.5 md:col-span-4"
          >
            <option value="AUTO">AUTO</option>
            <option value="FEED_DISCOVERY">FEED_DISCOVERY</option>
            <option value="PAGE_DIFF">PAGE_DIFF</option>
          </Select>
          <Button
            type="submit"
            variant="primary"
            size="lg"
            disabled={createBusy}
            className="whitespace-nowrap md:col-span-4"
          >
            {createBusy ? "..." : "Add"}
          </Button>
        </form>
      </Card>

      {/* Source Health Telemetry */}
      <Card className="p-6 sm:p-8">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="flex items-center gap-2 text-xl font-semibold tracking-tight text-zinc-950">
              <Activity className="h-4 w-4 text-zinc-700" />
              Source Health Telemetry ({sources.length})
            </h2>
          </div>
          <div className="flex flex-wrap items-center gap-2.5">
            <div className="inline-flex max-w-full flex-wrap items-center gap-1 rounded-2xl border border-zinc-200 bg-zinc-100 p-1 sm:rounded-full">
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
                  onClick={() => {
                    setStatusFilter(st);
                    setVisibleCount(15);
                  }}
                  className={`rounded-full px-3 py-1 text-[11px] font-medium transition ${
                    statusFilter === st
                      ? "bg-white text-zinc-950 shadow-sm"
                      : "text-zinc-600 hover:text-zinc-950"
                  }`}
                >
                  {st}
                </button>
              ))}
            </div>
            <Button
              type="button"
              variant="secondary"
              size="md"
              onClick={handleRefreshAll}
            >
              <RefreshCw
                className={`h-3.5 w-3.5 ${sourcesQuery.isFetching ? "animate-spin" : ""}`}
              />
              Refresh
            </Button>
          </div>
        </div>

        <div className="mt-6 space-y-3.5">
          {filteredSources.length === 0 ? (
            <div className="rounded-2xl border border-dashed border-zinc-200 bg-zinc-50/70 p-10 text-center text-xs text-zinc-500">
              No sources match this filter.
            </div>
          ) : (
            <>
              {filteredSources.slice(0, visibleCount).map((src) => (
              <div
                key={src.id}
                className="rounded-2xl border border-zinc-200 bg-zinc-50/70 p-4 transition hover:border-zinc-300 sm:p-5"
              >
                <div className="flex flex-wrap items-start justify-between gap-4">
                  <div className="min-w-0 flex-1 space-y-1.5">
                    <div className="flex flex-wrap items-center gap-2">
                      <span className="text-sm font-semibold text-zinc-950">
                        {src.name}
                      </span>
                      <Badge
                        tone={sourceStatusTone(src.status)}
                        className="text-[10px] font-semibold"
                      >
                        {src.status}
                      </Badge>
                      <Badge tone="info" className="font-mono text-[10px]">
                        {src.active_method}
                      </Badge>
                      <Badge tone="neutral" className="text-[10px]">
                        {src.tracking_mode}
                      </Badge>
                    </div>
                    <div className="truncate font-mono text-xs text-zinc-500">
                      {src.canonical_base_url}
                    </div>
                  </div>

                  <div className="flex flex-wrap items-center gap-2 text-[11px] text-zinc-600">
                    <Badge tone="neutral" className="font-mono">
                      Poll {src.poll_interval_sec}s
                    </Badge>
                    <Badge tone="neutral" className="font-mono">
                      304: {Math.round(src.cache_304_ratio * 100)}%
                    </Badge>
                    <Badge
                      tone={src.consecutive_failures > 0 ? "warn" : "neutral"}
                      className="font-mono"
                    >
                      Failures: {src.consecutive_failures}
                    </Badge>
                    <Badge tone="neutral" className="font-mono">
                      Heat: {src.heat_score.toFixed(2)}
                    </Badge>
                    <Badge
                      tone={src.baselined_at ? "success" : "warn"}
                      className="text-[10px]"
                    >
                      {src.baselined_at
                        ? `Baselined ${new Date(src.baselined_at).toLocaleString()}`
                        : "Pending Poll #1"}
                    </Badge>
                  </div>
                </div>

                <div className="mt-4 flex flex-wrap items-end justify-between gap-4 border-t border-zinc-200 pt-3.5">
                  <div className="flex flex-wrap items-end gap-3">
                    <div>
                      <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                        Status
                      </label>
                      <Select
                        aria-label={`Admin status for ${src.name}`}
                        value={statusDrafts[src.id] ?? src.status}
                        onChange={(e) =>
                          setStatusDrafts((prev) => ({
                            ...prev,
                            [src.id]: e.target.value as SourceStatus,
                          }))
                        }
                        className="py-1.5"
                      >
                        <option value="HEALTHY">HEALTHY</option>
                        <option value="PROBING">PROBING</option>
                        <option value="DORMANT">DORMANT</option>
                        <option value="DEGRADED">DEGRADED</option>
                        <option value="RESTRICTED">RESTRICTED</option>
                      </Select>
                    </div>
                    <div>
                      <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                        Poll (sec)
                      </label>
                      <Input
                        type="number"
                        min={10}
                        title="Poll interval (seconds)"
                        value={pollDrafts[src.id] ?? String(src.poll_interval_sec)}
                        onChange={(e) =>
                          setPollDrafts((prev) => ({
                            ...prev,
                            [src.id]: e.target.value,
                          }))
                        }
                        className="w-24 py-1.5 font-mono"
                      />
                    </div>
                    <div>
                      <label className="mb-1 block text-[11px] font-medium text-zinc-600">
                        Lookback (hrs)
                      </label>
                      <Input
                        type="number"
                        min={0}
                        max={720}
                        title="Lookback window (hours)"
                        aria-label={`Lookback hours for ${src.name}`}
                        value={lookbackDrafts[src.id] ?? String(src.emit_recent_hours)}
                        onChange={(e) =>
                          setLookbackDrafts((prev) => ({
                            ...prev,
                            [src.id]: e.target.value,
                          }))
                        }
                        className="w-24 py-1.5 font-mono"
                      />
                    </div>
                  </div>

                  <div className="flex flex-wrap items-center gap-2">
                    <Button
                      type="button"
                      variant="primary"
                      size="sm"
                      disabled={adminBusyId === src.id}
                      onClick={() => void handleAdminPatch(src.id)}
                    >
                      <Shield className="h-3.5 w-3.5" />
                      Save
                    </Button>
                    <Button
                      type="button"
                      variant="secondary"
                      size="sm"
                      disabled={adminBusyId === src.id}
                      onClick={() => void handleBackfillSource(src.id)}
                      title="Re-scan and emit items published within the lookback hours"
                    >
                      <Clock className="h-3.5 w-3.5" />
                      Backfill
                    </Button>
                    <Button
                      type="button"
                      variant="secondary"
                      size="sm"
                      disabled={adminBusyId === src.id}
                      onClick={() => void handleReprobe(src.id)}
                    >
                      <RotateCcw className="h-3.5 w-3.5" />
                      Reprobe
                    </Button>
                    <Button
                      type="button"
                      variant="danger"
                      size="sm"
                      disabled={adminBusyId === src.id}
                      onClick={() => void handleDeleteSource(src.id)}
                      aria-label={`Delete source ${src.name}`}
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                      Delete
                    </Button>
                  </div>
                </div>
              </div>
              ))}
              {filteredSources.length > visibleCount && (
                <div className="flex justify-center pt-2">
                  <Button
                    type="button"
                    variant="secondary"
                    size="md"
                    onClick={() => setVisibleCount((c) => c + 20)}
                  >
                    Show more ({visibleCount} of {filteredSources.length})
                  </Button>
                </div>
              )}
            </>
          )}
        </div>
      </Card>

      {/* Live Queue Jobs Console */}
      <Card className="p-6 sm:p-8">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="flex items-center gap-2 text-xl font-semibold tracking-tight text-zinc-950">
              <Layers className="h-4 w-4 text-zinc-700" />
              Live Queue Jobs (Redis Streams)
            </h2>
            <p className="mt-1 text-sm text-zinc-600">
              Inspect pending probe/poll/match jobs in Redis Streams and purge individual jobs or clear a queue.
            </p>
          </div>
          {queuesQuery.isFetching && (
            <span className="text-xs text-zinc-500">Refreshing queues...</span>
          )}
        </div>

        <div className="mt-5 grid gap-4 md:grid-cols-2">
          {(queuesQuery.data ?? []).map((q) => (
            <div
              key={q.stream}
              className="min-w-0 rounded-2xl border border-zinc-200 bg-zinc-50/70 p-4"
            >
              <div className="flex items-center justify-between gap-2">
                <div>
                  <div className="font-mono text-xs font-semibold text-zinc-950">
                    {q.stream}
                  </div>
                  <div className="mt-0.5 text-[11px] text-zinc-600">
                    {q.length} message(s) in stream
                  </div>
                </div>
                <Button
                  type="button"
                  variant="danger"
                  size="sm"
                  disabled={q.length === 0 || purgingStream === q.stream}
                  onClick={() => void handlePurgeQueue(q.stream)}
                >
                  <Trash2 className="h-3.5 w-3.5" />
                  {purgingStream === q.stream ? "Purging..." : "Clear Queue"}
                </Button>
              </div>

              {q.messages.length > 0 && (
                <div className="mt-3 max-h-48 space-y-2 overflow-y-auto pr-1">
                  {q.messages.map((msg) => (
                    <div
                      key={msg.message_id}
                      className="rounded-2xl border border-zinc-200 bg-white p-3 text-[11px]"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-mono text-sky-700">{msg.message_id}</span>
                        <Button
                          type="button"
                          variant="ghost"
                          size="sm"
                          onClick={() => void handlePurgeQueue(q.stream, [msg.message_id])}
                          className="h-auto px-2 py-0.5 text-[11px] text-rose-600 hover:text-rose-700"
                        >
                          Remove
                        </Button>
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
      </Card>

      {/* Admin DLQ Console */}
      <Card className="p-6 sm:p-8">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="flex items-center gap-2 text-xl font-semibold tracking-tight text-zinc-950">
              <ServerCrash className="h-4 w-4 text-rose-600" />
              Admin Dead-Letter Queue (DLQ) &amp; Replay Console
            </h2>
            <p className="mt-1 text-sm text-zinc-600">
              Inspect stalled messages moved to{" "}
              <code className="rounded-full border border-zinc-200 bg-zinc-100 px-2 py-0.5 font-mono text-[11px] text-zinc-700">
                .dlq
              </code>{" "}
              after max retries and replay them into primary Redis Streams.
            </p>
          </div>
          {dlqQuery.isFetching && (
            <span className="text-xs text-zinc-500">Loading DLQ...</span>
          )}
        </div>

        {dlqError ? (
          <div className="mt-4 rounded-2xl border border-amber-200 bg-amber-50 px-4 py-3 text-xs text-amber-700">
            {dlqError}
          </div>
        ) : (
          <div className="mt-5 grid gap-4 md:grid-cols-2">
            {DLQ_STREAMS.map((stream) => {
              const messages =
                dlqStreams[`${stream}.dlq`] ?? dlqStreams[stream] ?? [];
              return (
                <div
                  key={stream}
                  className="min-w-0 rounded-2xl border border-zinc-200 bg-zinc-50/70 p-4"
                >
                  <div className="flex items-center justify-between gap-2">
                    <div>
                      <div className="font-mono text-xs font-semibold text-zinc-950">
                        {stream}.dlq
                      </div>
                      <div className="mt-0.5 text-[11px] text-zinc-600">
                        {messages.length} dead-lettered message(s)
                      </div>
                    </div>
                    <Button
                      type="button"
                      variant="secondary"
                      size="sm"
                      disabled={
                        messages.length === 0 || replayingStream === stream
                      }
                      onClick={() => void handleReplayDlq(stream)}
                    >
                      <RotateCcw className="h-3.5 w-3.5" />
                      {replayingStream === stream ? "Replaying..." : "Replay All"}
                    </Button>
                  </div>

                  {messages.length > 0 && (
                    <div className="mt-3 max-h-48 space-y-2 overflow-y-auto pr-1">
                      {messages.map((msg) => (
                        <div
                          key={msg.message_id}
                          className="rounded-2xl border border-zinc-200 bg-white p-3 text-[11px]"
                        >
                          <div className="flex items-center justify-between gap-2">
                            <span className="font-mono text-rose-700">
                              {msg.message_id}
                            </span>
                            <Button
                              type="button"
                              variant="ghost"
                              size="sm"
                              onClick={() =>
                                void handleReplayDlq(stream, [msg.message_id])
                              }
                              className="h-auto px-2 py-0.5 text-[11px] text-sky-700 hover:text-sky-800"
                            >
                              Replay
                            </Button>
                          </div>
                          <pre className="mt-1.5 overflow-x-auto font-mono text-[10px] text-zinc-600">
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
      </Card>
    </div>
  );
}
