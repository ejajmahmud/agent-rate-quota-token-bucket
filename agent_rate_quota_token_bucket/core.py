"""Core hierarchical multi-dimensional token bucket and circuit breaker engine."""
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple


class QuotaConfigError(ValueError):
    """Raised when quota policies or usage requests contain invalid values."""


@dataclass(frozen=True)
class QuotaPolicy:
    """Rate, burst, USD spend, and circuit-breaker limits for one hierarchy level."""

    tokens_capacity: float = 100000.0
    tokens_refill_per_sec: float = 2000.0
    max_tokens_per_request: float = 32000.0

    tool_calls_capacity: float = 60.0
    tool_calls_refill_per_sec: float = 1.0
    max_tool_calls_per_request: float = 20.0

    usd_capacity: float = 10.0
    usd_refill_per_sec: float = 0.01
    max_usd_per_request: float = 2.5

    breaker_trip_failures: int = 3
    breaker_cooldown_sec: float = 30.0

    def validate(self) -> None:
        numeric_fields = (
            self.tokens_capacity,
            self.tokens_refill_per_sec,
            self.max_tokens_per_request,
            self.tool_calls_capacity,
            self.tool_calls_refill_per_sec,
            self.max_tool_calls_per_request,
            self.usd_capacity,
            self.usd_refill_per_sec,
            self.max_usd_per_request,
            self.breaker_cooldown_sec,
        )
        if any(v < 0 for v in numeric_fields) or self.breaker_trip_failures < 1:
            raise QuotaConfigError("Quota policy capacities, rates, and thresholds must be non-negative")


@dataclass(frozen=True)
class UsageRequest:
    """Multi-dimensional resource consumption request for an agent step."""

    org_id: str
    tenant_id: str
    session_id: str
    tokens: float = 0.0
    tool_calls: float = 0.0
    usd_cost: float = 0.0


@dataclass(frozen=True)
class ScopeStateSnapshot:
    """Point-in-time bucket balances and breaker status for a single scope."""

    scope_key: str
    tokens_remaining: float
    tool_calls_remaining: float
    usd_remaining: float
    breaker_state: str
    consecutive_rejections: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "scope_key": self.scope_key,
            "tokens_remaining": round(self.tokens_remaining, 4),
            "tool_calls_remaining": round(self.tool_calls_remaining, 4),
            "usd_remaining": round(self.usd_remaining, 6),
            "breaker_state": self.breaker_state,
            "consecutive_rejections": self.consecutive_rejections,
        }


@dataclass(frozen=True)
class QuotaDecision:
    """Atomic admission decision across org, tenant, and session tiers."""

    allowed: bool
    reason: str
    bottleneck_scope: Optional[str]
    bottleneck_dimension: Optional[str]
    retry_after_sec: float
    breaker_state: str
    snapshots: Tuple[ScopeStateSnapshot, ...]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "allowed": self.allowed,
            "reason": self.reason,
            "bottleneck_scope": self.bottleneck_scope,
            "bottleneck_dimension": self.bottleneck_dimension,
            "retry_after_sec": round(self.retry_after_sec, 4),
            "breaker_state": self.breaker_state,
            "snapshots": [s.to_dict() for s in self.snapshots],
        }


@dataclass
class _BucketState:
    policy: QuotaPolicy
    tokens: float
    tool_calls: float
    usd: float
    last_refill_ts: float
    breaker_state: str = "CLOSED"  # CLOSED, OPEN, HALF_OPEN
    consecutive_rejections: int = 0
    opened_until_ts: float = 0.0

    def refill(self, now: float) -> None:
        if now > self.last_refill_ts:
            elapsed = now - self.last_refill_ts
            self.tokens = min(self.policy.tokens_capacity, self.tokens + elapsed * self.policy.tokens_refill_per_sec)
            self.tool_calls = min(
                self.policy.tool_calls_capacity,
                self.tool_calls + elapsed * self.policy.tool_calls_refill_per_sec,
            )
            self.usd = min(self.policy.usd_capacity, self.usd + elapsed * self.policy.usd_refill_per_sec)
            self.last_refill_ts = now

        if self.breaker_state == "OPEN" and now >= self.opened_until_ts:
            self.breaker_state = "HALF_OPEN"

    def snapshot(self, scope_key: str) -> ScopeStateSnapshot:
        return ScopeStateSnapshot(
            scope_key=scope_key,
            tokens_remaining=self.tokens,
            tool_calls_remaining=self.tool_calls,
            usd_remaining=self.usd,
            breaker_state=self.breaker_state,
            consecutive_rejections=self.consecutive_rejections,
        )


class HierarchicalQuotaEngine:
    """Thread-safe hierarchical token bucket and circuit breaker for multi-tenant agents."""

    def __init__(
        self,
        org_policy: Optional[QuotaPolicy] = None,
        tenant_policy: Optional[QuotaPolicy] = None,
        session_policy: Optional[QuotaPolicy] = None,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.org_policy = org_policy or QuotaPolicy(
            tokens_capacity=200000.0,
            tokens_refill_per_sec=4000.0,
            tool_calls_capacity=200.0,
            tool_calls_refill_per_sec=5.0,
            usd_capacity=25.0,
            usd_refill_per_sec=0.05,
        )
        self.tenant_policy = tenant_policy or QuotaPolicy(
            tokens_capacity=80000.0,
            tokens_refill_per_sec=1500.0,
            tool_calls_capacity=60.0,
            tool_calls_refill_per_sec=2.0,
            usd_capacity=10.0,
            usd_refill_per_sec=0.02,
        )
        self.session_policy = session_policy or QuotaPolicy(
            tokens_capacity=24000.0,
            tokens_refill_per_sec=500.0,
            tool_calls_capacity=20.0,
            tool_calls_refill_per_sec=0.5,
            usd_capacity=3.0,
            usd_refill_per_sec=0.005,
        )
        self.org_policy.validate()
        self.tenant_policy.validate()
        self.session_policy.validate()
        self._clock = clock_fn
        self._lock = threading.RLock()
        self._states: Dict[str, _BucketState] = {}
        self._custom_policies: Dict[str, QuotaPolicy] = {}

    def set_scope_policy(self, scope_key: str, policy: QuotaPolicy) -> None:
        policy.validate()
        with self._lock:
            self._custom_policies[scope_key] = policy
            if scope_key in self._states:
                st = self._states[scope_key]
                st.policy = policy
                st.tokens = min(st.tokens, policy.tokens_capacity)
                st.tool_calls = min(st.tool_calls, policy.tool_calls_capacity)
                st.usd = min(st.usd, policy.usd_capacity)

    def _get_or_create(self, scope_key: str, default_policy: QuotaPolicy, now: float) -> _BucketState:
        if scope_key not in self._states:
            pol = self._custom_policies.get(scope_key, default_policy)
            self._states[scope_key] = _BucketState(
                policy=pol,
                tokens=pol.tokens_capacity,
                tool_calls=pol.tool_calls_capacity,
                usd=pol.usd_capacity,
                last_refill_ts=now,
            )
        state = self._states[scope_key]
        state.refill(now)
        return state

    def consume(self, request: UsageRequest, now_ts: Optional[float] = None) -> QuotaDecision:
        """Atomically evaluate and consume tokens, tool calls, and USD budget across all hierarchy levels."""
        if not request.org_id or not request.tenant_id or not request.session_id:
            raise QuotaConfigError("org_id, tenant_id, and session_id must be non-empty")
        if request.tokens < 0 or request.tool_calls < 0 or request.usd_cost < 0:
            raise QuotaConfigError("Usage request dimensions cannot be negative")

        with self._lock:
            now = float(self._clock() if now_ts is None else now_ts)
            scope_specs = (
                (f"org:{request.org_id}", self.org_policy),
                (f"tenant:{request.org_id}/{request.tenant_id}", self.tenant_policy),
                (f"session:{request.org_id}/{request.tenant_id}/{request.session_id}", self.session_policy),
            )
            states: List[Tuple[str, _BucketState]] = [
                (key, self._get_or_create(key, pol, now)) for key, pol in scope_specs
            ]

            # 1. Check circuit breakers and single-request burst caps
            for key, st in states:
                if st.breaker_state == "OPEN":
                    retry = max(0.0, st.opened_until_ts - now)
                    return QuotaDecision(
                        allowed=False,
                        reason=f"Circuit breaker OPEN at {key}",
                        bottleneck_scope=key,
                        bottleneck_dimension="circuit_breaker",
                        retry_after_sec=retry,
                        breaker_state="OPEN",
                        snapshots=tuple(s.snapshot(k) for k, s in states),
                    )
                if request.tokens > st.policy.max_tokens_per_request:
                    return self._reject(states, key, "burst_tokens", 0.0, now, "Request tokens exceed burst cap")
                if request.tool_calls > st.policy.max_tool_calls_per_request:
                    return self._reject(states, key, "burst_tool_calls", 0.0, now, "Request tool_calls exceed burst cap")
                if request.usd_cost > st.policy.max_usd_per_request:
                    return self._reject(states, key, "burst_usd", 0.0, now, "Request usd_cost exceeds burst cap")

            # 2. Check bucket sufficiency across ALL levels before any deduction
            worst_retry = 0.0
            bottleneck_scope: Optional[str] = None
            bottleneck_dim: Optional[str] = None

            for key, st in states:
                checks = (
                    ("tokens", request.tokens, st.tokens, st.policy.tokens_refill_per_sec),
                    ("tool_calls", request.tool_calls, st.tool_calls, st.policy.tool_calls_refill_per_sec),
                    ("usd_cost", request.usd_cost, st.usd, st.policy.usd_refill_per_sec),
                )
                for dim, need, avail, rate in checks:
                    if need > avail + 1e-12:
                        deficit = need - avail
                        wait = (deficit / rate) if rate > 0 else float("inf")
                        if bottleneck_scope is None or wait > worst_retry:
                            worst_retry = wait
                            bottleneck_scope = key
                            bottleneck_dim = dim

            if bottleneck_scope is not None:
                return self._reject(
                    states,
                    bottleneck_scope,
                    bottleneck_dim or "unknown",
                    worst_retry,
                    now,
                    f"Insufficient {bottleneck_dim} quota at {bottleneck_scope}",
                )

            # 3. Atomic commit across all tiers
            for _, st in states:
                st.tokens -= request.tokens
                st.tool_calls -= request.tool_calls
                st.usd -= request.usd_cost
                st.consecutive_rejections = 0
                if st.breaker_state == "HALF_OPEN":
                    st.breaker_state = "CLOSED"

            return QuotaDecision(
                allowed=True,
                reason="admitted",
                bottleneck_scope=None,
                bottleneck_dimension=None,
                retry_after_sec=0.0,
                breaker_state="CLOSED",
                snapshots=tuple(s.snapshot(k) for k, s in states),
            )

    def _reject(
        self,
        states: List[Tuple[str, _BucketState]],
        bottleneck_scope: str,
        dim: str,
        retry_after: float,
        now: float,
        reason: str,
    ) -> QuotaDecision:
        overall_state = "CLOSED"
        for key, st in states:
            if key == bottleneck_scope:
                st.consecutive_rejections += 1
                if st.breaker_state == "HALF_OPEN" or st.consecutive_rejections >= st.policy.breaker_trip_failures:
                    st.breaker_state = "OPEN"
                    st.opened_until_ts = now + st.policy.breaker_cooldown_sec
                overall_state = st.breaker_state
        return QuotaDecision(
            allowed=False,
            reason=reason,
            bottleneck_scope=bottleneck_scope,
            bottleneck_dimension=dim,
            retry_after_sec=retry_after,
            breaker_state=overall_state,
            snapshots=tuple(s.snapshot(k) for k, s in states),
        )
