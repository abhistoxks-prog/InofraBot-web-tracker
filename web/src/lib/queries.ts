import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  getAdminDlq,
  getAdminQueues,
  getAdminWorkers,
  getDomainMap,
  getManagerStatus,
  listDomains,
  listPacks,
  listSources,
  listTopics,
  listWebhooks,
} from "./api";

export const queryKeys = {
  topics: (apiKey: string) => ["topics", apiKey] as const,
  sources: (apiKey: string) => ["sources", apiKey] as const,
  domains: (apiKey: string) => ["domains", apiKey] as const,
  domainMap: (apiKey: string, domainId: string | null) =>
    ["domainMap", apiKey, domainId] as const,
  packs: (apiKey: string) => ["packs", apiKey] as const,
  webhooks: (apiKey: string) => ["webhooks", apiKey] as const,
  adminDlq: (apiKey: string) => ["adminDlq", apiKey] as const,
  adminQueues: (apiKey: string) => ["adminQueues", apiKey] as const,
  adminWorkers: (apiKey: string) => ["adminWorkers", apiKey] as const,
  managerStatus: (apiKey: string) => ["managerStatus", apiKey] as const,
};

export function useTopicsQuery(apiKey: string) {
  return useQuery({
    queryKey: queryKeys.topics(apiKey),
    queryFn: async () => (await listTopics()).items,
    enabled: Boolean(apiKey),
  });
}

export function useSourcesQuery(apiKey: string) {
  return useQuery({
    queryKey: queryKeys.sources(apiKey),
    queryFn: async () => (await listSources()).items,
    enabled: Boolean(apiKey),
  });
}

export function useDomainsQuery(apiKey: string) {
  return useQuery({
    queryKey: queryKeys.domains(apiKey),
    queryFn: async () => (await listDomains()).items,
    enabled: Boolean(apiKey),
  });
}

export function useDomainMapQuery(
  apiKey: string,
  domainId: string | null,
  refetchInterval: number | false = false
) {
  return useQuery({
    queryKey: queryKeys.domainMap(apiKey, domainId),
    queryFn: () => getDomainMap(domainId!),
    enabled: Boolean(apiKey && domainId),
    refetchInterval,
  });
}

export function usePacksQuery(apiKey: string) {
  return useQuery({
    queryKey: queryKeys.packs(apiKey),
    queryFn: async () => (await listPacks()).items,
    enabled: Boolean(apiKey),
  });
}

export function useWebhooksQuery(apiKey: string) {
  return useQuery({
    queryKey: queryKeys.webhooks(apiKey),
    queryFn: async () => (await listWebhooks()).items,
    enabled: Boolean(apiKey),
  });
}

export function useAdminDlqQuery(apiKey: string) {
  return useQuery({
    queryKey: queryKeys.adminDlq(apiKey),
    queryFn: () => getAdminDlq(),
    enabled: Boolean(apiKey),
    retry: false,
  });
}

export function useAdminWorkersQuery(apiKey: string) {
  return useQuery({
    queryKey: queryKeys.adminWorkers(apiKey),
    queryFn: async () => (await getAdminWorkers()).workers,
    enabled: Boolean(apiKey),
    refetchInterval: 15_000,
    retry: false,
  });
}

export function useAdminQueuesQuery(apiKey: string) {
  return useQuery({
    queryKey: queryKeys.adminQueues(apiKey),
    queryFn: async () => (await getAdminQueues()).queues,
    enabled: Boolean(apiKey),
    refetchInterval: 10_000,
    retry: false,
  });
}

export function useManagerStatusQuery(apiKey: string) {
  return useQuery({
    queryKey: queryKeys.managerStatus(apiKey),
    queryFn: () => getManagerStatus(),
    enabled: Boolean(apiKey),
    refetchInterval: 30_000,
    retry: false,
  });
}

export function useInvalidateTrackerData() {
  const qc = useQueryClient();
  return () => {
    void qc.invalidateQueries();
  };
}
