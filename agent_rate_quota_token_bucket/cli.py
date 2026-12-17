"""CLI entrypoint for agent-rate-quota-token-bucket."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import HierarchicalQuotaEngine, QuotaConfigError, QuotaPolicy, UsageRequest


def _demo_trace() -> List[Dict[str, Any]]:
    engine = HierarchicalQuotaEngine(
        session_policy=QuotaPolicy(
            tokens_capacity=2000.0,
            tokens_refill_per_sec=100.0,
            max_tokens_per_request=2000.0,
            tool_calls_capacity=5.0,
            tool_calls_refill_per_sec=0.5,
            max_tool_calls_per_request=5.0,
            usd_capacity=1.0,
            usd_refill_per_sec=0.01,
            max_usd_per_request=1.0,
            breaker_trip_failures=2,
            breaker_cooldown_sec=30.0,
        )
    )
    events = [
        (10.0, UsageRequest("acme", "ml-team", "s-01", tokens=1200, tool_calls=2, usd_cost=0.40)),
        (11.0, UsageRequest("acme", "ml-team", "s-01", tokens=1200, tool_calls=2, usd_cost=0.40)),
        (12.0, UsageRequest("acme", "ml-team", "s-01", tokens=1200, tool_calls=2, usd_cost=0.40)),
        (45.0, UsageRequest("acme", "ml-team", "s-01", tokens=500, tool_calls=1, usd_cost=0.10)),
    ]
    return [
        {"now_ts": ts, "decision": engine.consume(req, now_ts=ts).to_dict()}
        for ts, req in events
    ]


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="agent-rate-quota-token-bucket",
        description="Simulate hierarchical multi-tenant token, tool-call, and USD token buckets.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in quota depletion and circuit-breaker demo")
    parser.add_argument("--input", type=str, help="Path to JSON file containing usage request events")
    args = parser.parse_args(argv)

    if args.demo:
        print(json.dumps({"demo": True, "trace": _demo_trace()}, indent=2))
        return 0

    if not args.input:
        parser.error("Provide --input <events.json> or --demo")

    try:
        data = json.loads(Path(args.input).read_text(encoding="utf-8"))
        events = data.get("events", data) if isinstance(data, dict) else data
        if not isinstance(events, list) or not events:
            raise QuotaConfigError("Input JSON must provide a non-empty list of usage events")
        engine = HierarchicalQuotaEngine()
        results = []
        all_allowed = True
        for ev in events:
            req = UsageRequest(
                org_id=ev["org_id"],
                tenant_id=ev["tenant_id"],
                session_id=ev["session_id"],
                tokens=float(ev.get("tokens", 0.0)),
                tool_calls=float(ev.get("tool_calls", 0.0)),
                usd_cost=float(ev.get("usd_cost", 0.0)),
            )
            dec = engine.consume(req, now_ts=float(ev.get("now_ts", 0.0)))
            if not dec.allowed:
                all_allowed = False
            results.append(dec.to_dict())
    except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError, QuotaConfigError) as exc:
        print(json.dumps({"error": str(exc)}, indent=2), file=sys.stderr)
        return 1

    print(json.dumps({"results": results}, indent=2))
    return 0 if all_allowed else 1


if __name__ == "__main__":
    raise SystemExit(main())
