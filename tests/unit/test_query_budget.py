"""
Tests for the critic replan loop's wall-clock budget.

Context: a query that answered in ~11s reached 35.7s once the critic replanned twice,
overshooting the client's timeout. The user then saw nothing at all -- the extra passes
made the answer better and the outcome worse. This policy decides when to stop.

The cost of being wrong is asymmetric, so the tests are written around that: stopping
too early loses some answer quality, stopping too late loses the entire answer.
"""

from __future__ import annotations

import pytest

from tests.conftest import load_service_module

_budget = load_service_module("query-service", "graph.budget")

NEXT_PASS_SAFETY_FACTOR = _budget.NEXT_PASS_SAFETY_FACTOR
budget_exhausted = _budget.budget_exhausted
estimate_pass_ms = _budget.estimate_pass_ms


def timings(**stages: tuple) -> dict:
    """Build a stage_timings map from ``stage=(total_ms, calls)`` pairs."""
    return {
        name: {"ms": float(ms), "calls": float(calls)}
        for name, (ms, calls) in stages.items()
    }


# ---------------------------------------------------------------------------
# Estimating the cost of the next pass
# ---------------------------------------------------------------------------

def test_estimate_sums_the_repeated_stages() -> None:
    estimate = estimate_pass_ms(
        timings(retrieve=(2000, 1), rerank=(1000, 1), synthesize=(5000, 1))
    )

    assert estimate == pytest.approx(8000)


def test_estimate_uses_mean_cost_not_running_total() -> None:
    """
    Totals accumulate across iterations; using them would inflate on every loop.

    After two passes a 2s retrieve reads as 4000ms total. Treating that as the cost of
    the *next* pass would make the estimate grow without the pipeline slowing down,
    and the loop would cut itself off far too early.
    """
    estimate = estimate_pass_ms(timings(retrieve=(4000, 2), synthesize=(10000, 2)))

    assert estimate == pytest.approx(7000)


def test_estimate_ignores_stages_that_never_ran() -> None:
    estimate = estimate_pass_ms(timings(retrieve=(2000, 1), rerank=(0, 0)))

    assert estimate == pytest.approx(2000)


def test_analyze_is_excluded_from_the_estimate() -> None:
    """`analyze` runs once before the loop and is never repeated by a replan."""
    estimate = estimate_pass_ms(timings(analyze=(9000, 1), retrieve=(1000, 1)))

    assert estimate == pytest.approx(1000)


def test_estimate_of_nothing_is_zero() -> None:
    assert estimate_pass_ms({}) == 0.0
    assert estimate_pass_ms(None) == 0.0


# ---------------------------------------------------------------------------
# The stop decision
# ---------------------------------------------------------------------------

def test_replan_allowed_when_time_clearly_remains() -> None:
    # 50s left, a pass costs 8s.
    assert budget_exhausted(100.0, timings(retrieve=(8000, 1)), now=50.0) is False


def test_replan_blocked_when_the_next_pass_would_overrun() -> None:
    """The 35.7s incident: time remains, but not enough for another full pass."""
    # 5s left, a pass costs 11s.
    assert budget_exhausted(100.0, timings(retrieve=(11000, 1)), now=95.0) is True


def test_replan_blocked_once_the_deadline_has_passed() -> None:
    assert budget_exhausted(100.0, timings(retrieve=(1000, 1)), now=101.0) is True


def test_safety_margin_is_applied() -> None:
    """
    A replan usually enables sparse and graph retrieval, so the next pass costs more
    than the last. Remaining time that merely equals the estimate is not enough.
    """
    # Pass costs 10s; exactly 10s remains.
    assert budget_exhausted(100.0, timings(retrieve=(10000, 1)), now=90.0) is True

    # With the safety factor applied there is just enough.
    just_enough = 10.0 * NEXT_PASS_SAFETY_FACTOR + 0.5
    assert (
        budget_exhausted(100.0, timings(retrieve=(10000, 1)), now=100.0 - just_enough)
        is False
    )


# ---------------------------------------------------------------------------
# Failure modes -- the budget must never make things worse
# ---------------------------------------------------------------------------

def test_no_deadline_disables_the_budget() -> None:
    """
    Setting query_budget_seconds=0 must restore exactly the old behaviour.

    An operator turning the cap off should only remove the cap, never introduce a
    different failure.
    """
    assert budget_exhausted(None, timings(retrieve=(999999, 1))) is False
    assert budget_exhausted(0, timings(retrieve=(999999, 1))) is False


def test_replan_allowed_when_nothing_has_been_measured() -> None:
    """
    With no evidence there is nothing to extrapolate from, so do not block.

    Refusing on an empty estimate would silently disable the critic loop altogether --
    a much larger behaviour change than intended, and one that would look like a
    quality regression with no error anywhere.
    """
    assert budget_exhausted(100.0, {}, now=99.9) is False
    assert budget_exhausted(100.0, None, now=99.9) is False


def test_malformed_timings_do_not_raise() -> None:
    """Timing data is diagnostic; it must never be able to fail a query."""
    assert budget_exhausted(100.0, {"retrieve": {}}, now=50.0) is False
    assert budget_exhausted(100.0, {"retrieve": None}, now=50.0) is False


def test_decision_is_pure_and_repeatable() -> None:
    stage_timings = timings(retrieve=(8000, 1))

    first = budget_exhausted(100.0, stage_timings, now=95.0)
    second = budget_exhausted(100.0, stage_timings, now=95.0)

    assert first == second is True
