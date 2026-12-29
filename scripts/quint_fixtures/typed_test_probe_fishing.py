"""The fixture of crates/actor-testkit-typed/bundle/specs/interface/typed_test_probe_fishing_contract.qnt (#2297)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def number(value: object) -> int:
    return int(value["#bigint"]) if isinstance(value, dict) else int(value)


def project(field: str, value: object) -> object:
    # A message becomes the number the replay tells the probe: kind * 100 + seq.
    if field == "lastResult":
        return [number(message["kind"]) * 100 + number(message["seq"]) for message in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-testkit-typed/bundle/specs/interface/typed_test_probe_fishing_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_test_probe_fishing_traces.json",
    runs=(
        "fishCompleteKeepsRestTest",
        "fishFailKeepsRestTest",
        "fishTimeoutReportsSeenTest",
        "fishEchoReentersTest",
        "nestedWithinClampsTest",
        "withinRestoresOnPanicTest",
        "withinMinChecksTest",
        "fishInsideWithinTest",
    ),
    fields=("lastResult", "lastVerdict", "blocks", "lastWithin"),
    project=project,
    mutants=(
        Mutant("ignore_collects", (), ("bugIgnoreCollectsTest",)),
        Mutant("timeout_forgets_seen", (), ("bugTimeoutForgetsSeenTest",)),
        Mutant("panic_keeps_end", (), ("bugPanicKeepsEndTest",)),
        Mutant("no_clamp", (), ("bugNoClampTest",)),
    ),
)
