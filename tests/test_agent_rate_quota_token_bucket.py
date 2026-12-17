"""Unit tests for agent-rate-quota-token-bucket."""
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from agent_rate_quota_token_bucket import (
    HierarchicalQuotaEngine,
    QuotaConfigError,
    QuotaPolicy,
    UsageRequest,
)
from agent_rate_quota_token_bucket.cli import main as cli_main


class TestAgentRateQuotaTokenBucket(unittest.TestCase):
    def test_atomic_consumption_and_refill(self) -> None:
        engine = HierarchicalQuotaEngine(
            session_policy=QuotaPolicy(
                tokens_capacity=1000.0,
                tokens_refill_per_sec=100.0,
                max_tokens_per_request=1000.0,
                tool_calls_capacity=10.0,
                tool_calls_refill_per_sec=1.0,
                usd_capacity=5.0,
                usd_refill_per_sec=0.1,
            )
        )
        d1 = engine.consume(UsageRequest("o", "t", "s", tokens=800, tool_calls=2, usd_cost=0.5), now_ts=0.0)
        self.assertTrue(d1.allowed)
        d2 = engine.consume(UsageRequest("o", "t", "s", tokens=300), now_ts=0.0)
        self.assertFalse(d2.allowed)
        self.assertEqual(d2.bottleneck_dimension, "tokens")
        self.assertAlmostEqual(d2.retry_after_sec, 1.0, places=3)

        # After 2 seconds at 100 tok/s, 200+200=400 tokens available
        d3 = engine.consume(UsageRequest("o", "t", "s", tokens=300), now_ts=2.0)
        self.assertTrue(d3.allowed)

    def test_atomic_rollback_preserves_parent_org_quota_on_session_reject(self) -> None:
        engine = HierarchicalQuotaEngine(
            org_policy=QuotaPolicy(tokens_capacity=5000.0, max_tokens_per_request=5000.0),
            tenant_policy=QuotaPolicy(tokens_capacity=5000.0, max_tokens_per_request=5000.0),
            session_policy=QuotaPolicy(tokens_capacity=500.0, max_tokens_per_request=5000.0),
        )
        dec = engine.consume(UsageRequest("org1", "t1", "s1", tokens=1000, tool_calls=5, usd_cost=1.0), now_ts=10.0)
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.bottleneck_scope, "session:org1/t1/s1")
        org_snap = dec.snapshots[0]
        self.assertEqual(org_snap.tokens_remaining, 5000.0)
        self.assertEqual(org_snap.tool_calls_remaining, 60.0)

    def test_circuit_breaker_trips_cools_down_and_recovers(self) -> None:
        engine = HierarchicalQuotaEngine(
            session_policy=QuotaPolicy(
                tokens_capacity=100.0,
                tokens_refill_per_sec=10.0,
                max_tokens_per_request=200.0,
                breaker_trip_failures=2,
                breaker_cooldown_sec=20.0,
            )
        )
        r1 = engine.consume(UsageRequest("o", "t", "s", tokens=150), now_ts=0.0)
        self.assertFalse(r1.allowed)
        self.assertEqual(r1.breaker_state, "CLOSED")

        r2 = engine.consume(UsageRequest("o", "t", "s", tokens=150), now_ts=0.0)
        self.assertFalse(r2.allowed)
        self.assertEqual(r2.breaker_state, "OPEN")

        # During cooldown, even small requests are blocked by OPEN breaker
        r3 = engine.consume(UsageRequest("o", "t", "s", tokens=10), now_ts=5.0)
        self.assertFalse(r3.allowed)
        self.assertEqual(r3.bottleneck_dimension, "circuit_breaker")

        # After cooldown (now=20.0), HALF_OPEN probe succeeds and closes breaker
        r4 = engine.consume(UsageRequest("o", "t", "s", tokens=50), now_ts=20.0)
        self.assertTrue(r4.allowed)
        self.assertEqual(r4.breaker_state, "CLOSED")

    def test_burst_cap_and_usd_spend_cap_enforced(self) -> None:
        engine = HierarchicalQuotaEngine(
            session_policy=QuotaPolicy(
                tokens_capacity=50000.0,
                max_tokens_per_request=4000.0,
                usd_capacity=1.0,
                max_usd_per_request=0.5,
            )
        )
        burst = engine.consume(UsageRequest("o", "t", "s", tokens=5000), now_ts=1.0)
        self.assertFalse(burst.allowed)
        self.assertEqual(burst.bottleneck_dimension, "burst_tokens")

        usd_burst = engine.consume(UsageRequest("o", "t", "s", usd_cost=0.8), now_ts=2.0)
        self.assertFalse(usd_burst.allowed)
        self.assertEqual(usd_burst.bottleneck_dimension, "burst_usd")

    def test_tenant_isolation_keeps_sibling_budget_intact(self) -> None:
        engine = HierarchicalQuotaEngine()
        noisy = engine.consume(UsageRequest("o", "noisy", "s1", tokens=24000), now_ts=1.0)
        self.assertTrue(noisy.allowed)
        clean = engine.consume(UsageRequest("o", "clean", "s1", tokens=1000), now_ts=1.0)
        self.assertTrue(clean.allowed)
        self.assertEqual(clean.snapshots[2].tokens_remaining, 23000.0)

    def test_invalid_inputs_raise_config_error(self) -> None:
        with self.assertRaises(QuotaConfigError):
            QuotaPolicy(tokens_capacity=-1.0).validate()
        engine = HierarchicalQuotaEngine()
        with self.assertRaises(QuotaConfigError):
            engine.consume(UsageRequest("", "t", "s", tokens=10), now_ts=0.0)

    def test_cli_demo_and_input_file(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["--demo"])
        self.assertEqual(code, 0)
        out = json.loads(buf.getvalue())
        self.assertTrue(out["demo"])
        self.assertTrue(out["trace"][0]["decision"]["allowed"])
        self.assertFalse(out["trace"][2]["decision"]["allowed"])

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "events.json"
            p.write_text(
                json.dumps({"events": [{"org_id": "o1", "tenant_id": "t1", "session_id": "s1", "tokens": 100, "now_ts": 1.0}]}),
                encoding="utf-8",
            )
            buf2 = io.StringIO()
            with redirect_stdout(buf2):
                code2 = cli_main(["--input", str(p)])
            self.assertEqual(code2, 0)
            self.assertTrue(json.loads(buf2.getvalue())["results"][0]["allowed"])
