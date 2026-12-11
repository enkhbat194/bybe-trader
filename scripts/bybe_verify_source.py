# SPDX-License-Identifier: GPL-3.0-or-later
"""Assert critical shipped module bytes match the checked-out commit."""
import hashlib
import json
from pathlib import Path
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[1]
CRITICAL = [
    "packages/agents/octobot_agents/agent/channels/ai_agent.py",
    "packages/agents/octobot_agents/agent/channels/bybe_read_only_cache.py",
    "octobot/bybe_runtime_validation.py",
    "packages/tentacles/Trading/Mode/ai_trading_mode/ai_index_trading.py",
    "packages/tentacles/Trading/Mode/ai_trading_mode/bybe_safety.py",
    "packages/tentacles/Evaluator/Strategies/ai_strategies_evaluator/ai_strategies.py",
    "packages/tentacles/Agent/sub_agents/distribution_agent/distribution_agent.py",
    "packages/tentacles/Agent/sub_agents/technical_analysis_agent/technical_analysis_agent.py",
    "packages/tentacles/Agent/sub_agents/summarization_agent/summarization_agent.py",
    "packages/tentacles/Agent/teams/simple_ai_evaluator_agents_team/simple_ai_evaluator_agents_team.py",
    "packages/tentacles/Services/Services_bases/gpt_service/gpt.py",
    "packages/tentacles/Services/Services_bases/gpt_service/nvidia_governor.py",
    "packages/tentacles/Services/Services_feeds/coindesk_service_feed/coindesk_feed.py",
]

def sha(data): return hashlib.sha256(data).hexdigest()

def verify(wheel, tentacles):
    output = {}
    with zipfile.ZipFile(wheel) as w, zipfile.ZipFile(tentacles) as t:
        for source in CRITICAL:
            if source.startswith("packages/tentacles/"):
                archive = t
                suffix = source.removeprefix("packages/tentacles/")
            elif source.startswith("packages/agents/"):
                archive = w
                suffix = source.removeprefix("packages/agents/")
            else:
                archive = w
                suffix = source
            names = [n for n in archive.namelist() if n == suffix or n.endswith("/" + suffix)]
            if len(names) != 1:
                raise SystemExit(f"Missing or ambiguous shipped module: {source} ({names})")
            expected = sha((ROOT / source).read_bytes())
            actual = sha(archive.read(names[0]))
            if expected != actual:
                raise SystemExit(f"Source mismatch: {source}")
            output[source] = actual
    print(json.dumps(output, indent=2, sort_keys=True))
    print("BYBE_CRITICAL_SOURCE_LOCK_PASS", file=sys.stderr)

if __name__ == "__main__":
    verify(*sys.argv[1:])
