import { useMemo, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Package, Trash2 } from "lucide-react";
import {
  ApiError,
  createPack,
  deletePack,
  getPack,
  type Domain,
  type Source,
  type SourcePack,
  type SourcePackItem,
} from "../../lib/api";
import { queryKeys } from "../../lib/queries";
import { Badge, Button, Card, Input } from "../ui/primitives";

interface SourcePacksPanelProps {
  apiKey: string;
  packs: SourcePack[];
  sources: Source[];
  domains: Domain[];
  sourceMap: Map<string, Source>;
  domainMap: Map<string, Domain>;
  onError: (message: string | null) => void;
  onNotice: (message: string | null) => void;
}

const EMPTY_PACK_ITEMS: SourcePackItem[] = [];

function toggleIdSelection(list: string[], id: string): string[] {
  return list.includes(id) ? list.filter((x) => x !== id) : [...list, id];
}

export function SourcePacksPanel({
  apiKey,
  packs,
  sources,
  domains,
  sourceMap,
  domainMap,
  onError,
  onNotice,
}: SourcePacksPanelProps) {
  const queryClient = useQueryClient();

  const [selectedPackId, setSelectedPackId] = useState<string | null>(null);
  const [packName, setPackName] = useState("");
  const [packDescription, setPackDescription] = useState("");
  const [packIsGlobal, setPackIsGlobal] = useState(false);
  const [packSourceIds, setPackSourceIds] = useState<string[]>([]);
  const [packDomainIds, setPackDomainIds] = useState<string[]>([]);
  const [packBusy, setPackBusy] = useState(false);

  const effectiveSelectedPackId = useMemo(() => {
    if (selectedPackId && packs.some((p) => p.id === selectedPackId)) {
      return selectedPackId;
    }
    return packs[0]?.id ?? "";
  }, [packs, selectedPackId]);

  const packDetailQuery = useQuery({
    queryKey: ["packDetail", apiKey, effectiveSelectedPackId] as const,
    queryFn: () => getPack(effectiveSelectedPackId),
    enabled: Boolean(apiKey && effectiveSelectedPackId),
  });

  const selectedPackItems = packDetailQuery.data?.items ?? EMPTY_PACK_ITEMS;

  const handleCreatePack = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!packName.trim()) return;
    setPackBusy(true);
    onError(null);
    onNotice(null);
    try {
      const res = await createPack({
        name: packName.trim(),
        description: packDescription.trim(),
        is_global: packIsGlobal,
        source_ids: packSourceIds,
        domain_ids: packDomainIds,
      });
      setSelectedPackId(res.pack.id);
      queryClient.setQueryData(["packDetail", apiKey, res.pack.id], res);
      await queryClient.invalidateQueries({
        queryKey: queryKeys.packs(apiKey),
      });
      setPackName("");
      setPackDescription("");
      setPackIsGlobal(false);
      setPackSourceIds([]);
      setPackDomainIds([]);
      onNotice(`Created Source Pack "${res.pack.name}".`);
    } catch (err) {
      onError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to create pack"
      );
    } finally {
      setPackBusy(false);
    }
  };

  const handleDeletePack = async (packId: string) => {
    onError(null);
    try {
      await deletePack(packId);
      if (selectedPackId === packId) {
        setSelectedPackId(null);
      }
      queryClient.removeQueries({
        queryKey: ["packDetail", apiKey, packId],
      });
      await queryClient.invalidateQueries({
        queryKey: queryKeys.packs(apiKey),
      });
      onNotice("Deleted Source Pack.");
    } catch (err) {
      onError(
        err instanceof ApiError
          ? `${err.status}: ${err.detail}`
          : "Failed to delete pack"
      );
    }
  };

  return (
    <Card className="space-y-5">
      <div className="flex items-center justify-between gap-3">
        <h2 className="flex items-center gap-2.5 text-base font-semibold tracking-tight text-zinc-950">
          <Package className="h-4 w-4 text-zinc-500" />
          Reusable Source Packs
        </h2>
        <Badge tone="neutral">{packs.length}</Badge>
      </div>

      <form onSubmit={(e) => void handleCreatePack(e)} className="space-y-3.5">
        <div className="grid gap-2.5 sm:grid-cols-2">
          <Input
            type="text"
            required
            value={packName}
            onChange={(e) => setPackName(e.target.value)}
            placeholder="Pack name (e.g. Semiconductor Radar)"
          />
          <Input
            type="text"
            value={packDescription}
            onChange={(e) => setPackDescription(e.target.value)}
            placeholder="Description"
          />
        </div>

        <div className="grid gap-3 sm:grid-cols-2">
          <div>
            <div className="mb-1.5 text-[11px] font-medium text-zinc-600">
              Include Sources ({packSourceIds.length})
            </div>
            <div className="max-h-28 space-y-1.5 overflow-y-auto rounded-2xl border border-zinc-200 bg-zinc-50/70 p-3">
              {sources.map((s) => (
                <label
                  key={s.id}
                  className="flex cursor-pointer items-center gap-2 text-xs text-zinc-700 transition hover:text-zinc-950"
                >
                  <input
                    type="checkbox"
                    checked={packSourceIds.includes(s.id)}
                    onChange={() =>
                      setPackSourceIds((prev) => toggleIdSelection(prev, s.id))
                    }
                    className="accent-zinc-900"
                  />
                  <span className="truncate">{s.name}</span>
                </label>
              ))}
              {sources.length === 0 && (
                <span className="text-[11px] text-zinc-500">
                  No sources available
                </span>
              )}
            </div>
          </div>

          <div>
            <div className="mb-1.5 text-[11px] font-medium text-zinc-600">
              Include Domains ({packDomainIds.length})
            </div>
            <div className="max-h-28 space-y-1.5 overflow-y-auto rounded-2xl border border-zinc-200 bg-zinc-50/70 p-3">
              {domains.map((d) => (
                <label
                  key={d.id}
                  className="flex cursor-pointer items-center gap-2 text-xs text-zinc-700 transition hover:text-zinc-950"
                >
                  <input
                    type="checkbox"
                    checked={packDomainIds.includes(d.id)}
                    onChange={() =>
                      setPackDomainIds((prev) => toggleIdSelection(prev, d.id))
                    }
                    className="accent-zinc-900"
                  />
                  <span className="truncate font-mono">{d.root_domain}</span>
                </label>
              ))}
              {domains.length === 0 && (
                <span className="text-[11px] text-zinc-500">
                  No domains available
                </span>
              )}
            </div>
          </div>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-3 pt-1">
          <label className="flex cursor-pointer items-center gap-2 text-xs text-zinc-700">
            <input
              type="checkbox"
              checked={packIsGlobal}
              onChange={(e) => setPackIsGlobal(e.target.checked)}
              className="accent-zinc-900"
            />
            Global Pack (admin-only)
          </label>
          <Button type="submit" variant="primary" disabled={packBusy}>
            {packBusy ? "Creating..." : "Create Pack"}
          </Button>
        </div>
      </form>

      <div className="space-y-2.5 border-t border-zinc-200 pt-4">
        {packs.length === 0 ? (
          <div className="rounded-2xl border border-dashed border-zinc-200 bg-zinc-50/70 p-6 text-center text-xs text-zinc-500">
            No source packs created yet. Bundle sources or domains above for one-click topic subscriptions.
          </div>
        ) : (
          packs.map((pack) => (
            <div
              key={pack.id}
              onClick={() => setSelectedPackId(pack.id)}
              className={`cursor-pointer rounded-2xl border p-4 text-xs transition ${
                effectiveSelectedPackId === pack.id
                  ? "border-zinc-900 bg-zinc-50/70 shadow-xs"
                  : "border-zinc-200 bg-white hover:border-zinc-300 hover:bg-zinc-50/70"
              }`}
            >
              <div className="flex items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="text-sm font-semibold text-zinc-950">
                    {pack.name}
                  </span>
                  <Badge tone={pack.is_global ? "info" : "neutral"} className="text-[10px]">
                    {pack.is_global ? "GLOBAL" : "PRIVATE"}
                  </Badge>
                </div>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon"
                  aria-label={`Delete pack ${pack.name}`}
                  onClick={(e) => {
                    e.stopPropagation();
                    void handleDeletePack(pack.id);
                  }}
                  className="h-7 w-7 text-zinc-400 hover:bg-rose-50 hover:text-rose-700"
                >
                  <Trash2 className="h-3.5 w-3.5" />
                </Button>
              </div>
              {pack.description && (
                <p className="mt-1.5 text-zinc-600">{pack.description}</p>
              )}
              {effectiveSelectedPackId === pack.id &&
                selectedPackItems.length > 0 && (
                  <div className="mt-2.5 flex flex-wrap gap-1.5">
                    {selectedPackItems.map((item) => (
                      <Badge
                        key={item.id}
                        tone="neutral"
                        className="font-mono text-[10px]"
                      >
                        {item.domain_id
                          ? domainMap.get(item.domain_id)?.root_domain ??
                            item.domain_id.slice(0, 8)
                          : sourceMap.get(item.source_id ?? "")?.name ??
                            (item.source_id ?? "").slice(0, 8)}
                      </Badge>
                    ))}
                  </div>
                )}
            </div>
          ))
        )}
      </div>
    </Card>
  );
}
