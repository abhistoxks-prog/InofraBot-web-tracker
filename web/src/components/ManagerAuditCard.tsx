import { useState } from "react";
import * as Dialog from "@radix-ui/react-dialog";
import { useQueryClient } from "@tanstack/react-query";
import {
  AlertTriangle,
  CheckCircle2,
  FileText,
  RefreshCw,
  ShieldCheck,
  X,
} from "lucide-react";
import {
  ApiError,
  getManagerReport,
  runManagerAudit,
  type DailyDigestReport,
} from "../lib/api";
import { queryKeys, useManagerStatusQuery } from "../lib/queries";
import { Badge, Button } from "./ui/primitives";

interface ManagerAuditCardProps {
  apiKey: string;
}

export function ManagerAuditCard({ apiKey }: ManagerAuditCardProps) {
  const queryClient = useQueryClient();
  const statusQuery = useManagerStatusQuery(apiKey);
  const [auditing, setAuditing] = useState(false);
  const [reportOpen, setReportOpen] = useState(false);
  const [reportLoading, setReportLoading] = useState(false);
  const [report, setReport] = useState<DailyDigestReport | null>(null);
  const [error, setError] = useState<string | null>(null);

  const snapshot = statusQuery.data;

  const handleRunAudit = async () => {
    setAuditing(true);
    setError(null);
    try {
      const fresh = await runManagerAudit(true);
      queryClient.setQueryData(queryKeys.managerStatus(apiKey), fresh);
    } catch (err) {
      setError(err instanceof ApiError ? err.detail : "Audit failed");
    } finally {
      setAuditing(false);
    }
  };

  const handleOpenReport = async () => {
    setReportOpen(true);
    setReportLoading(true);
    setError(null);
    try {
      setReport(await getManagerReport());
    } catch (err) {
      setError(err instanceof ApiError ? err.detail : "Failed to load daily report");
    } finally {
      setReportLoading(false);
    }
  };

  if (statusQuery.isError) return null;

  return (
    <div className="rounded-3xl border border-zinc-200/90 bg-white p-5 shadow-sm">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <ShieldCheck className="h-4 w-4 text-emerald-600" />
          <h3 className="text-sm font-semibold text-zinc-950">Manager Agent</h3>
        </div>
        {snapshot && (
          <Badge tone={snapshot.healthy ? "success" : "warn"}>
            {snapshot.healthy
              ? `Healthy · ${snapshot.workers_alive}/${snapshot.workers_total}`
              : `${snapshot.incidents.length} incident(s)`}
          </Badge>
        )}
      </div>

      <p className="mt-1.5 text-[11px] text-zinc-500">
        Non-destructive supervisor · Zero LLM quota burn · Never deletes data or purges queues.
      </p>

      <div className="mt-3 flex flex-wrap gap-2">
        <Button
          type="button"
          variant="secondary"
          size="sm"
          disabled={auditing}
          onClick={() => void handleRunAudit()}
        >
          <RefreshCw className={`h-3 w-3 ${auditing ? "animate-spin" : ""}`} />
          {auditing ? "Auditing..." : "Audit Now"}
        </Button>

        <Dialog.Root open={reportOpen} onOpenChange={setReportOpen}>
          <Dialog.Trigger asChild>
            <Button
              type="button"
              variant="secondary"
              size="sm"
              onClick={() => void handleOpenReport()}
            >
              <FileText className="h-3 w-3" />
              Daily Report
            </Button>
          </Dialog.Trigger>
          <Dialog.Portal>
            <Dialog.Overlay className="fixed inset-0 z-40 bg-zinc-950/35 backdrop-blur-xs" />
            <Dialog.Content className="fixed left-1/2 top-1/2 z-50 max-h-[85vh] w-[92vw] max-w-2xl -translate-x-1/2 -translate-y-1/2 overflow-y-auto rounded-3xl border border-zinc-200 bg-white p-6 shadow-2xl">
              <div className="flex items-center justify-between border-b border-zinc-200 pb-4">
                <div>
                  <Dialog.Title className="text-base font-semibold text-zinc-950">
                    Daily System Digest (24h)
                  </Dialog.Title>
                  <Dialog.Description className="mt-0.5 text-xs text-zinc-500">
                    Automated tracking, detection, and health summary.
                  </Dialog.Description>
                </div>
                <Dialog.Close asChild>
                  <Button variant="ghost" size="icon" aria-label="Close daily report">
                    <X className="h-4 w-4" />
                  </Button>
                </Dialog.Close>
              </div>

              {reportLoading ? (
                <p className="py-8 text-center text-xs text-zinc-500">Generating report...</p>
              ) : report ? (
                <div className="mt-4 space-y-4">
                  <p className="rounded-2xl border border-zinc-200 bg-zinc-50 p-4 text-xs leading-relaxed text-zinc-700">
                    {report.summary}
                  </p>
                  <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
                    <div className="rounded-2xl border border-zinc-200 bg-zinc-50/70 p-3">
                      <p className="text-[11px] text-zinc-500">Active Topics</p>
                      <p className="mt-1 text-lg font-semibold text-zinc-950">
                        {report.active_topics}
                      </p>
                    </div>
                    <div className="rounded-2xl border border-zinc-200 bg-zinc-50/70 p-3">
                      <p className="text-[11px] text-zinc-500">Detections (24h)</p>
                      <p className="mt-1 text-lg font-semibold text-emerald-600">
                        {report.detections_last_24h}
                      </p>
                    </div>
                    <div className="rounded-2xl border border-zinc-200 bg-zinc-50/70 p-3">
                      <p className="text-[11px] text-zinc-500">Healthy Sources</p>
                      <p className="mt-1 text-lg font-semibold text-zinc-950">
                        {report.healthy_sources}/{report.total_sources}
                      </p>
                    </div>
                    <div className="rounded-2xl border border-zinc-200 bg-zinc-50/70 p-3">
                      <p className="text-[11px] text-zinc-500">Open Incidents</p>
                      <p className="mt-1 text-lg font-semibold text-amber-600">
                        {report.open_incidents}
                      </p>
                    </div>
                  </div>
                </div>
              ) : null}
            </Dialog.Content>
          </Dialog.Portal>
        </Dialog.Root>
      </div>

      {error && (
        <div className="mt-3 rounded-2xl border border-rose-200 bg-rose-50 px-3 py-2 text-[11px] text-rose-700">
          {error}
        </div>
      )}

      {snapshot && snapshot.incidents.length > 0 ? (
        <div className="mt-3 space-y-2">
          {snapshot.incidents.slice(0, 4).map((inc) => (
            <div
              key={inc.id}
              className="rounded-2xl border border-amber-200 bg-amber-50/70 p-3 text-[11px]"
            >
              <div className="flex items-start gap-2">
                <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0 text-amber-600" />
                <div className="min-w-0">
                  <p className="font-medium text-amber-950">{inc.title}</p>
                  <p className="mt-0.5 text-zinc-600">{inc.suggested_solution}</p>
                  {inc.auto_action_taken && (
                    <p className="mt-1 text-emerald-700">Auto-fix: {inc.auto_action_taken}</p>
                  )}
                </div>
              </div>
            </div>
          ))}
        </div>
      ) : snapshot ? (
        <div className="mt-3 flex items-center gap-2 rounded-2xl border border-emerald-200 bg-emerald-50/70 px-3 py-2 text-[11px] text-emerald-800">
          <CheckCircle2 className="h-3.5 w-3.5 shrink-0" />
          <span>All workers and queues look healthy.</span>
        </div>
      ) : null}
    </div>
  );
}
