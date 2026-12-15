import { useState } from "react";
import * as Dialog from "@radix-ui/react-dialog";
import { Bot, Check, Copy, KeyRound, X } from "lucide-react";
import { Button, Input } from "./ui/primitives";

interface ConnectAgentDialogProps {
  apiKey: string;
  onSaveApiKey: (key: string) => void;
  onClearApiKey: () => void;
}

export function ConnectAgentDialog({
  apiKey,
  onSaveApiKey,
  onClearApiKey,
}: ConnectAgentDialogProps) {
  const [open, setOpen] = useState(false);
  const [keyDraft, setKeyDraft] = useState(apiKey);
  const [copied, setCopied] = useState<"curl" | "python" | null>(null);

  const apiBase =
    typeof window !== "undefined" ? window.location.origin : "http://localhost:8000";

  const displayKey = apiKey || "<YOUR_API_KEY>";

  const curlSnippet = `curl -X POST ${apiBase}/v1/track \\
  -H "Authorization: Bearer ${displayKey}" \\
  -H "Content-Type: application/json" \\
  -d '{"prompt": "New AI model releases", "target": "openai.com"}'`;

  const pythonSnippet = `from sdk.python import InofraClient

client = InofraClient(base_url="${apiBase}", api_key="${displayKey}")
client.track(prompt="New AI model releases", target="openai.com")`;

  const handleCopy = async (kind: "curl" | "python", text: string) => {
    try {
      await navigator.clipboard.writeText(text);
      setCopied(kind);
      window.setTimeout(() => setCopied(null), 1800);
    } catch {
      // ignore clipboard errors
    }
  };

  const handleSave = (e: React.FormEvent) => {
    e.preventDefault();
    onSaveApiKey(keyDraft.trim());
    setOpen(false);
  };

  return (
    <Dialog.Root
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (next) setKeyDraft(apiKey);
      }}
    >
      <Dialog.Trigger asChild>
        <Button type="button" variant="secondary" size="sm">
          <Bot className="h-3.5 w-3.5 text-zinc-700" />
          <span>Connect Agent</span>
        </Button>
      </Dialog.Trigger>

      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-40 bg-zinc-950/35 backdrop-blur-xs" />
        <Dialog.Content className="fixed left-1/2 top-1/2 z-50 max-h-[88vh] w-[92vw] max-w-xl -translate-x-1/2 -translate-y-1/2 overflow-y-auto rounded-3xl border border-zinc-200 bg-white p-6 shadow-2xl">
          <div className="flex items-start justify-between gap-4 border-b border-zinc-200 pb-4">
            <div className="flex items-start gap-3">
              <div className="flex h-10 w-10 shrink-0 items-center justify-center rounded-2xl bg-zinc-900 text-white">
                <Bot className="h-5 w-5" />
              </div>
              <div>
                <Dialog.Title className="text-base font-semibold text-zinc-950">
                  Connect Your AI Agent or Script
                </Dialog.Title>
                <Dialog.Description className="mt-0.5 text-xs text-zinc-500">
                  Let external AI agents, automations, or Python scripts create trackers and read
                  live updates.
                </Dialog.Description>
              </div>
            </div>
            <Dialog.Close asChild>
              <Button variant="ghost" size="icon" aria-label="Close">
                <X className="h-4 w-4" />
              </Button>
            </Dialog.Close>
          </div>

          <div className="mt-5 space-y-5">
            {/* Quick Start Snippets */}
            <div className="space-y-3">
              <div className="flex items-center justify-between">
                <span className="text-xs font-semibold text-zinc-900">
                  1. Python SDK (Recommended for Agents)
                </span>
                <button
                  type="button"
                  onClick={() => void handleCopy("python", pythonSnippet)}
                  className="inline-flex items-center gap-1 rounded-full border border-zinc-200 bg-zinc-50 px-2.5 py-1 text-[11px] font-medium text-zinc-700 hover:bg-zinc-100 cursor-pointer"
                >
                  {copied === "python" ? (
                    <>
                      <Check className="h-3 w-3 text-emerald-600" />
                      Copied
                    </>
                  ) : (
                    <>
                      <Copy className="h-3 w-3" />
                      Copy
                    </>
                  )}
                </button>
              </div>
              <pre className="overflow-x-auto rounded-2xl border border-zinc-200 bg-zinc-950 p-3.5 font-mono text-[11px] leading-relaxed text-zinc-100">
                {pythonSnippet}
              </pre>
            </div>

            <div className="space-y-2">
              <div className="flex items-center justify-between">
                <span className="text-xs font-semibold text-zinc-900">
                  2. REST API Endpoint
                </span>
                <button
                  type="button"
                  onClick={() => void handleCopy("curl", curlSnippet)}
                  className="inline-flex items-center gap-1 rounded-full border border-zinc-200 bg-zinc-50 px-2.5 py-1 text-[11px] font-medium text-zinc-700 hover:bg-zinc-100 cursor-pointer"
                >
                  {copied === "curl" ? (
                    <>
                      <Check className="h-3 w-3 text-emerald-600" />
                      Copied
                    </>
                  ) : (
                    <>
                      <Copy className="h-3 w-3" />
                      Copy
                    </>
                  )}
                </button>
              </div>
              <pre className="overflow-x-auto rounded-2xl border border-zinc-200 bg-zinc-50 p-3.5 font-mono text-[11px] leading-relaxed text-zinc-800">
                {curlSnippet}
              </pre>
            </div>

            {/* Optional Custom Workspace Key */}
            <form
              onSubmit={handleSave}
              className="space-y-3 rounded-2xl border border-zinc-200 bg-zinc-50/70 p-4"
            >
              <div className="flex items-center gap-2 text-xs font-semibold text-zinc-900">
                <KeyRound className="h-3.5 w-3.5 text-zinc-600" />
                <span>Optional: Custom Workspace Key</span>
              </div>
              <p className="text-[11px] text-zinc-500">
                Local dev connects automatically with no password needed. Only set a key here if
                you are connecting to a remote server.
              </p>
              <div className="flex flex-wrap items-center gap-2">
                <Input
                  type="password"
                  value={keyDraft}
                  onChange={(e) => setKeyDraft(e.target.value)}
                  placeholder="Optional remote API key"
                  className="min-w-0 flex-1"
                />
                <Button type="submit" variant="primary" size="md">
                  Save Key
                </Button>
                {apiKey && (
                  <Button
                    type="button"
                    variant="secondary"
                    size="md"
                    onClick={() => {
                      onClearApiKey();
                      setKeyDraft("");
                    }}
                  >
                    Use Local Auto
                  </Button>
                )}
              </div>
            </form>
          </div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
