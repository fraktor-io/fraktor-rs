"""The fixture of crates/actor-typed/kernel/specs/interface/spawn_protocol_contract.qnt (#426).

Sets of live child names as sorted lists of strings, integers as numbers.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#set" in value:
        return sorted(project(field, item) for item in value["#set"])
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/spawn_protocol_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/spawn_protocol_traces.json",
    runs=("uniqueNameCollisionAndSkipTest", "anonymousAndNamedSpawnTest", "stopChildFreesNameForReuseTest"),
    fields=("children", "anonSeq", "lastReplyName", "lastSpawnKind", "spawnCount"),
    project=project,
    mutants=(
        # Mutant 1: skips collision suffix resolution and always replies with base name.
        Mutant(
            "skip_collision_suffix",
            (
                (
                    "val resolved = resolveUniqueName(children, base)\n"
                    "    all {\n"
                    '      resolved != "",\n'
                    "      not(resolved.in(children)),",
                    'val resolved = base\n    all {\n      resolved != "",',
                ),
            ),
            runs=("uniqueNameCollisionAndSkipTest",),
        ),
        # Mutant 2: treats anonymous spawn as a named spawn instead of anonymous.
        Mutant(
            "empty_name_spawns_named",
            (
                (
                    "lastReplyName' = genName,\n      lastSpawnKind' = \"anon\",",
                    "lastReplyName' = genName,\n      lastSpawnKind' = \"named\",",
                ),
            ),
            runs=("anonymousAndNamedSpawnTest",),
        ),
        # Mutant 3: stopped child stays in children set, blocking reuse of child-1.
        Mutant(
            "stale_stopped_child_blocks_reuse",
            (("children' = children.exclude(Set(name)),", "children' = children,"),),
            runs=("stopChildFreesNameForReuseTest",),
        ),
    ),
)
