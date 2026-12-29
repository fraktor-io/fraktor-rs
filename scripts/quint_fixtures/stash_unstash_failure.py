"""The fixture of crates/actor-typed/kernel/specs/interface/stash_unstash_failure_contract.qnt (#1713)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def number(value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def project(field: str, value: object) -> object:
    if field == "frames":
        return [number(frame["behavior"]) for frame in value]
    if isinstance(value, list):
        return [number(item) for item in value]
    return number(value)


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/stash_unstash_failure_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/stash_unstash_failure_traces.json",
    runs=(
        "failWhileUnstashingTest",
        "failInNestedUnstashTest",
        "failAfterNestedUnstashTest",
        "failAfterUnstashTest",
        "failWhileUnstashingRestartTest",
        "failInNestedUnstashRestartTest",
        "failAfterUnstashRestartTest",
        "failByErrorWhileUnstashingTest",
        "failByErrorInNestedUnstashTest",
        "failByErrorWhileUnstashingRestartTest",
        "resumeWhileUnstashingTest",
        "resumeInNestedUnstashTest",
        "resumeAfterUnstashTest",
        "resumeByErrorWhileUnstashingTest",
    ),
    fields=("frames", "handlers", "postStop", "preRestart", "stashed", "resumedTo"),
    project=project,
    mutants=(
        # Before #1713: the actor sends PostStop/PreRestart to the behavior it
        # ran when the delivery began, whatever the stash kept.
        Mutant(
            "ignores_the_kept_behavior",
            (("    val installed = if (kept != 0) kept else behavior", "    val installed = behavior"),),
            runs=("failWhileUnstashingTest", "failWhileUnstashingRestartTest"),
        ),
        # Each unstash keeps its own behavior, so a failure in a nested
        # unstash reaches the innermost behavior instead of the outermost.
        Mutant(
            "keeps_the_innermost",
            (("    val keeps = kept == 0", "    val keeps = true"),),
            runs=("failInNestedUnstashTest", "failInNestedUnstashRestartTest"),
        ),
        # #2195: forgetting `kept` when `try_unstash` returns `Err(ActorError)`
        # drops the active unstashed behavior and signals the outer behavior.
        Mutant(
            "forgets_kept_on_error",
            (("    val installedErr = if (kept != 0) kept else behavior", "    val installedErr = behavior"),),
            runs=("failByErrorWhileUnstashingTest", "failByErrorWhileUnstashingRestartTest"),
        ),
        # #1295: under resume the actor goes back to the behavior the delivery
        # began with instead of the behavior the stash kept.
        Mutant(
            "resume_ignores_the_kept_behavior",
            (("    val installedResume = if (kept != 0) kept else behavior", "    val installedResume = behavior"),),
            runs=("resumeWhileUnstashingTest",),
        ),
        # #1295: under resume the stash loses the messages the failed unstash
        # did not hand out.
        Mutant(
            "resume_drops_the_stash",
            (("    stashed' = stashed,\n    postStop' = postStop,", "    stashed' = 0,\n    postStop' = postStop,"),),
            runs=("resumeInNestedUnstashTest",),
        ),
        # #1295: a restart keeps the old stash instead of the new, empty one
        # the initial behavior builds.
        Mutant(
            "restart_keeps_the_stash",
            (
                (
                    "  pure def stashAfter(restart: bool, left: int): int = if (restart) 0 else left",
                    "  pure def stashAfter(restart: bool, left: int): int = left",
                ),
            ),
            runs=("failWhileUnstashingRestartTest",),
        ),
    ),
)
