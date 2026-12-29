"""The fixture of crates/actor-typed/kernel/specs/interface/typed_classic_adapter_contract.qnt (#1882).

Integers as numbers; statuses, signals and handled messages as strings.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_classic_adapter_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/typed_classic_adapter_traces.json",
    runs=(
        "watchTypedCauseTest",
        "watchSupervisedTypedCauseTest",
        "deliversRawAndCarriedTest",
        "restartsClassicChildAndKeepsDeferredMessageTest",
        "stopsFailingClassicAndTypedChildrenTest",
        "restartedParentStopsItsTypedChildTest",
        "restartedParentRestartsClassicChildAndForgetsFailuresTest",
        "restartedParentRecordsLaterFailureTest",
        "respawnsInsideTerminatedSignalTest",
    ),
    fields=("classicStatus", "classicStarts", "adaptedStarts", "typedStatus", "signals", "handled"),
    project=project,
    mutants=(
        Mutant(
            "replaces_typed_cause",
            (('if (thrown) "ChildFailed(typed,original)"', 'if (thrown) "ChildFailed(typed,replaced)"'),),
            runs=("watchTypedCauseTest", "watchSupervisedTypedCauseTest"),
            violates=("preservesTypedCause", "throwTypedCause"),
        ),
        # The typed parent before #1882: every child is stopped, a classic
        # child too, and the message queued behind its failure is lost.
        Mutant(
            "stops_classic_children",
            (("    else if (failure == InitFailure) Stop\n    else Restart", "    else Stop"),),
            runs=("restartsClassicChildAndKeepsDeferredMessageTest",),
            skips=(("restartsClassicChildAndKeepsDeferredMessageTest", ("tellClassic", "stopClassic")),),
        ),
        # A typed actor that takes only the envelope of its typed references,
        # as every typed actor did before #1882.
        Mutant(
            "rejects_raw",
            (
                (
                    'handled\' = handled.append(if (raw) "adapted:raw" else "adapted:carried"),\n'
                    "    adaptedCrashed' = adaptedCrashed,",
                    'handled\' = (if (raw) handled else handled.append("adapted:carried")),\n'
                    "    adaptedCrashed' = (adaptedCrashed or raw),",
                ),
            ),
            runs=("deliversRawAndCarriedTest",),
        ),
        # Dropping the `toTyped` reference takes back the message in flight.
        Mutant(
            "drop_cancels_message",
            (('    handled\' = handled.append("adapted:dropped"),', "    handled' = handled,"),),
            runs=("deliversRawAndCarriedTest",),
        ),
        # The termination's bookkeeping runs after the `Terminated` signal and
        # undoes the watch the signal made.
        Mutant(
            "unwatches_after_signal",
            (
                (
                    "      watched' = if (respawn) afterTermination.union(Set(Classic)) else afterTermination,",
                    "      watched' = afterTermination,",
                ),
            ),
            runs=("respawnsInsideTerminatedSignalTest",),
        ),
        # The list of typed children dies with an incarnation, so a restarted
        # parent takes its typed child for a classic one and restarts it.
        Mutant(
            "forgets_typed_children_on_restart",
            (
                (
                    "  action restartAdapted: bool = all {\n    typedTracked' = typedTracked,",
                    "  action restartAdapted: bool = all {\n    typedTracked' = false,",
                ),
            ),
            runs=("restartedParentStopsItsTypedChildTest",),
        ),
        # A normally spawned typed actor that refuses raw messages of its own
        # type sent through `toClassic`/`toTyped`, as before #2287.
        Mutant(
            "rejects_typed_raw",
            (
                (
                    '    handled\' = handled.append(if (raw) "typed:raw" else "typed:carried"),\n'
                    "    typedRawCrashed' = typedRawCrashed,",
                    '    handled\' = (if (raw) handled else handled.append("typed:carried")),\n'
                    "    typedRawCrashed' = (typedRawCrashed or raw),",
                ),
            ),
            runs=("deliversRawAndCarriedTest",),
        ),
    ),
)
