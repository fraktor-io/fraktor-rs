"""The fixture of crates/actor-typed/kernel/specs/interface/typed_props_spawn_contract.qnt (#1337).

Integers as numbers, and each recorded spawn effect as
`[kind, name, props, resolvedDispatcher]`.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and set(value) == {"kind", "name", "props", "resolvedDispatcher"}:
        return [
            value["kind"],
            value["name"],
            project(field, value["props"]),
            project(field, value["resolvedDispatcher"]),
        ]
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_props_spawn_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_props_spawn_traces.json",
    runs=("defaultAndOverridePropsTest", "interleavedMailboxAndDispatcherTest", "emptyPropsSpawnTest"),
    fields=("currentProps", "effects"),
    project=project,
    mutants=(
        # Pre-#1337 behavior: Spawned / SpawnedAnonymous ignores props and records [].
        Mutant(
            "ignores_props",
            (
                (
                    'kind: "named",\n      name: name,\n      props: currentProps,',
                    'kind: "named",\n      name: name,\n      props: [],',
                ),
                (
                    'kind: "anon",\n      name: "",\n      props: currentProps,',
                    'kind: "anon",\n      name: "",\n      props: [],',
                ),
            ),
            runs=("defaultAndOverridePropsTest", "interleavedMailboxAndDispatcherTest"),
        ),
    ),
)
