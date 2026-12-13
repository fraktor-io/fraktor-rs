"""The fixture of tools/quint-shards-domain/specs/quint_shards.qnt (#2620).

Each field is written as text, so the replay in tools/quint-shards-domain
reads it without a JSON or ITF library: a flag is 0 or 1, a set or a map
over the specs or shards is its values in key order joined by commas (`-`
when empty), and a record joins its parts with `;`.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def text(value: object) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, str):
        return value
    if isinstance(value, dict) and "#bigint" in value:
        return value["#bigint"]
    if isinstance(value, dict) and "#map" in value:
        pairs = sorted(value["#map"], key=lambda pair: int(pair[0]["#bigint"]))
        return ",".join(text(item) for _, item in pairs) or "-"
    if isinstance(value, dict) and "#set" in value:
        return ",".join(sorted((text(item) for item in value["#set"]), key=int)) or "-"
    if isinstance(value, dict) and set(value) == {"every", "split"}:
        return f"{text(value['every'])};{text(value['split'])}"
    if isinstance(value, dict) and set(value) == {"shard", "received", "plan", "mine"}:
        return ";".join(text(value[key]) for key in ("shard", "received", "plan", "mine"))
    raise SystemExit(f"quint_shards fixture: cannot write {value!r}")


FIXTURE = Fixture(
    spec="tools/quint-shards-domain/specs/quint_shards.qnt",
    out="tools/quint-shards-domain/tests/quint_shards_traces.json",
    runs=(
        "leaveOutTest",
        "noCheckoutTest",
        "everyTest",
        "allSelectedTest",
        "allSelectedSharedTest",
        "anotherBaseTest",
        "lostPlanTest",
        "alteredPlanTest",
    ),
    # The fixed runs are in the instance quint_shards_seven, which names each variable by its module.
    fields=tuple(
        f"quint_shards_seven::quint_shards::{name}"
        for name in (
            "registry",
            "workflow",
            "split",
            "selected",
            "fetched",
            "published",
            "mask",
            "jobs",
            "seen",
            "verified",
            "gate",
        )
    ),
    mutants=(
        # A shard job that goes on without a plan: the job whose plan is lost runs its spec.
        Mutant(
            "accepts_unreceived_plan",
            (("val accepted = received and agrees(altered, mine)", "val accepted = agrees(altered, mine)"),),
            violates=("acceptsOnlyThePublishedPlan", "shard"),
        ),
        # A shard job that compares only the run-all flag: the job given a plan with a spec moved runs it.
        Mutant(
            "accepts_any_split",
            (
                (
                    "planned.every == mine.every and SPECS.forall(i => planned.split.get(i) == mine.split.get(i))",
                    "planned.every == mine.every",
                ),
            ),
            violates=("acceptsOnlyThePublishedPlan", "shard"),
        ),
        # Leaving out shards while every spec is checked: a shard with unselected specs can be left out.
        Mutant(
            "leaves_out_when_all",
            (
                (
                    "mask' = if (fetched and not(every)) emptyShards(split, selected) else Set(),",
                    "mask' = if (fetched) emptyShards(split, selected) else Set(),",
                ),
            ),
            violates=("leftOutHoldsNothingRequired", "shard"),
        ),
        # A detector that publishes the plan without the run-all flag: the plan no longer says what the run checks.
        Mutant(
            "publishes_without_every",
            (("published' = { every: every, split: split },", "published' = { every: false, split: split },"),),
            violates=("plansTheSplit", "detect"),
        ),
    ),
    project=lambda field, value: text(value),
    main="quint_shards_seven",
)
