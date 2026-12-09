#!/usr/bin/env python3
"""PreToolUse security gate for Tool Architect Pro workspaces.

Blocks silent access to secrets (.env, private keys, SSH/AWS credentials)
and blocks or forces confirmation on destructive shell commands.
"""

import json
import re
import sys

DENY_CMD_PATTERNS = [
    (r"\bcurl\b.*\|\s*(sh|bash|zsh)\b", "Piping curl directly into a shell is blocked."),
    (r"\bwget\b.*\|\s*(sh|bash|zsh)\b", "Piping wget directly into a shell is blocked."),
    (r"\b(irm|Invoke-RestMethod|iwr|Invoke-WebRequest)\b.*\|\s*(iex|Invoke-Expression)\b", "Piping remote script into Invoke-Expression is blocked."),
    (r"\brm\s+-rf\s+(/|~|\$HOME|\*)\b", "Recursive root/home deletion is blocked."),
    (r"\b(cat|type|Get-Content|head|tail|more|less)\b[^\n]*(\.env(\.[a-z]+)?|\.pem|\.key|id_rsa|id_ed25519)\b", "Reading secret files via shell is blocked."),
    (r"\b(DROP\s+DATABASE|TRUNCATE\s+TABLE)\b", "Destructive SQL command is blocked by security policy."),
]

FORCE_ASK_CMD_PATTERNS = [
    (r"\bgit\s+push\b[^\n]*(--force|-f)\b", "Force-pushing git history requires explicit confirmation."),
    (r"\bgit\s+reset\s+--hard\b", "Hard git reset can discard uncommitted work."),
    (r"\b(DROP\s+TABLE|DELETE\s+FROM)\b", "Potentially destructive SQL requires explicit confirmation."),
    (r"\b(npm\s+publish|twine\s+upload|docker\s+push|terraform\s+apply|gcloud\s+.*\s+delete)\b", "Publishing or mutating live infrastructure requires confirmation."),
]

SENSITIVE_PATH_PATTERNS = [
    r"(^|[\\/])\.env($|\.(?!example$|template$|sample$)[a-z0-9_.-]+$)",
    r"\.(pem|key|p12|pfx|keystore)$",
    r"(^|[\\/])(id_rsa|id_ed25519|credentials\.json|service[-_]?account.*\.json)$",
    r"[\\/]\.(ssh|aws|gnupg)[\\/]",
]


def respond(decision: str, reason: str = "") -> None:
    payload = {"decision": decision}
    if reason:
        payload["reason"] = reason
    sys.stdout.write(json.dumps(payload))
    sys.exit(0)


def main() -> None:
    raw = sys.stdin.read().strip()
    if not raw:
        respond("ask")

    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        respond("ask", "Could not parse hook input; prompting user.")

    tool_call = data.get("toolCall") or {}
    tool_name = tool_call.get("name", "")
    args = tool_call.get("args") or {}

    if tool_name == "run_command":
        cmd = str(args.get("CommandLine") or "")
        for pattern, msg in DENY_CMD_PATTERNS:
            if re.search(pattern, cmd, re.IGNORECASE):
                respond("deny", msg)
        for pattern, msg in FORCE_ASK_CMD_PATTERNS:
            if re.search(pattern, cmd, re.IGNORECASE):
                respond("force_ask", msg)

    if tool_name in {"read_file", "write_file", "edit_file"}:
        path = str(args.get("Path") or "")
        for pattern in SENSITIVE_PATH_PATTERNS:
            if re.search(pattern, path, re.IGNORECASE):
                respond(
                    "deny",
                    f"Blocked {tool_name} on sensitive file path '{path}'. Inspect or edit secrets manually.",
                )

    respond("ask")


if __name__ == "__main__":
    main()
