"""The fixture of crates/actor-typed/kernel/specs/interface/typed_behavior_interceptor_contract.qnt (#1822, #1311)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_behavior_interceptor_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/typed_behavior_interceptor_traces.json",
    runs=(
        "monitorReturnTest",
        "monitorFailureTest",
        "transformAndFilterTest",
        "deduplicateSameTransformTest",
        "rejectDifferentTransformStackTest",
        "bypassAndSignalPassthroughTest",
        "wrapSameThenBypassTest",
    ),
    fields=(
        "alive",
        "conflictPanicked",
        "activeMatcherId",
        "transformDepth",
        "transformedCount",
        "bypassedCount",
        "unhandledCount",
        "deliveredCount",
        "signalCount",
        "lastAction",
        "lastOutcome",
        "monitorEvents",
    ),
    mutants=(
        Mutant(
            "target_before_monitor",
            (('["monitor", target]', '[target, "monitor"]'),),
            runs=("monitorReturnTest", "monitorFailureTest"),
            violates=("monitorBeforeTarget", "receiveMonitored"),
        ),
        # Bug 1: stacking two different transformMessages matchers does not panic.
        Mutant(
            "different_transform_allowed",
            (
                (
                    '    else if (selfId == otherId) "SameTransform"\n    else "TransformConflict"',
                    '    else if (selfId == otherId) "SameTransform"\n    else "NotTransform"',
                ),
                (
                    "        assert(conflictPanicked),\n        assert(not(alive)),",
                    "        assert(transformDepth >= 1),",
                ),
            ),
            runs=("rejectDifferentTransformStackTest",),
        ),
        # Bug 2: stacking the same transformMessages matcher fails to deduplicate.
        Mutant(
            "same_transform_duplicates",
            (
                ('    else if (selfId == otherId) "SameTransform"', '    else if (selfId == otherId) "NotTransform"'),
                (
                    "        assert(transformDepth == 1),\n        assert(transformedCount == 2),",
                    "        assert(transformDepth >= 1),",
                ),
            ),
            runs=("deduplicateSameTransformTest",),
        ),
        # Bug 3: non-matching message type is intercepted instead of bypassing.
        Mutant(
            "mismatch_intercepted_instead_of_bypassed",
            (
                (
                    '  pure def decideMessageRouting(anyFlag: bool, typeMatches: bool): str =\n    if (anyFlag or typeMatches) "Intercept" else "Bypass"',
                    '  pure def decideMessageRouting(anyFlag: bool, typeMatches: bool): str =\n    "Intercept"',
                ),
                (
                    "        assert(transformedCount == 1),\n        assert(bypassedCount == 1),\n        assert(deliveredCount == 2),\n        assert(signalCount == 1),",
                    "        assert(deliveredCount == 2),\n        assert(signalCount == 1),",
                ),
            ),
            runs=("bypassAndSignalPassthroughTest",),
        ),
    ),
)
