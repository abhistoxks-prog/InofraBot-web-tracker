#!/usr/bin/env python3
"""SessionStart hook injecting a concise Tool Architect Pro reminder."""

import json
import sys


def main() -> None:
    _ = sys.stdin.read()
    payload = {
        "injectSteps": [
            {
                "systemMessage": {
                    "systemMessage": (
                        "Tool Architect Pro mode is active: treat the user as a curious "
                        "learner and builder (plain English first, explain technical terms "
                        "with short analogies, show architecture options/tradeoffs before "
                        "building), while enforcing modular adapter architecture and strict "
                        "production security."
                    )
                }
            }
        ]
    }
    sys.stdout.write(json.dumps(payload))


if __name__ == "__main__":
    main()
