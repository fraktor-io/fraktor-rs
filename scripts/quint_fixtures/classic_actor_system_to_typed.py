"""Traces for the identity and lifetime of a classic system's typed view."""

from quint_fixtures import Fixture, Mutant


def project(_field: str, systems: object) -> object:
    assert isinstance(systems, dict)
    return {system: {**state, "adapter": int(state["adapter"]["#bigint"])} for system, state in systems["#map"]}


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/classic_actor_system_to_typed_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/classic_actor_system_to_typed_traces.json",
    fields=("systems",),
    project=project,
    runs=("sameInstanceTest", "keepsCacheTest", "terminateTest", "dropOwnerTest", "concurrentFirstConversionsTest"),
    mutants=(
        Mutant(
            "recreates_adapter",
            (
                (
                    "action adapt(id: str): bool = adaptAs(id, false, false)",
                    "action adapt(id: str): bool = adaptAs(id, true, false)",
                ),
            ),
            ("sameInstanceTest",),
        ),
        Mutant(
            "drop_terminates",
            (
                (
                    "action dropView(id: str): bool = dropViewAs(id, false)",
                    "action dropView(id: str): bool = dropViewAs(id, true)",
                ),
            ),
            ("keepsCacheTest",),
        ),
        Mutant(
            "conversion_drives_termination",
            (
                (
                    "action adaptConcurrently(id: str): bool = adaptAs(id, false, false)",
                    "action adaptConcurrently(id: str): bool = adaptAs(id, false, true)",
                ),
            ),
            ("concurrentFirstConversionsTest",),
        ),
    ),
)
