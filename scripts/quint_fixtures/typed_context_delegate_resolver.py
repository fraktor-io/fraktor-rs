# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/fraktor-actor-typed/specs/typed_context_delegate_resolver.qnt (#264)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_context_delegate_resolver.qnt",
    out="crates/fraktor-testkit-typed/tests/typed_context_delegate_resolver_traces.json",
    runs=(
        "delegateSameImmediateTest",
        "delegateSameSwitchTest",
        "delegateUnhandledSwitchTest",
        "resolverOriginAndMinimalTest",
    ),
    fields=("activeBehavior", "lastEvent", "unhandledCount", "lastSerialized", "lastResolved"),
    mutants=(
        # Bug: `delegate` keeps the caller behavior when the delegator returns `Behaviors::same()`.
        Mutant(
            "same_keeps_caller",
            (('    val nextAfterSame = "Pong"', '    val nextAfterSame = "Ping"'),),
            runs=("delegateSameImmediateTest",),
        ),
        # Bug: `delegate` skips publishing `UnhandledMessage` when the delegator returns `Behaviors::unhandled()`.
        Mutant(
            "unhandled_skips_event",
            (("    val unhandledDelta = 1", "    val unhandledDelta = 0"),),
            runs=("delegateUnhandledSwitchTest",),
        ),
        # Bug: `ActorRefResolver` allows serializing an `ActorRef` whose cell belongs to another system.
        Mutant(
            "allows_foreign_cell",
            (('    val foreignOutcome = "Rejected"', '    val foreignOutcome = "Sys2"'),),
            runs=("resolverOriginAndMinimalTest",),
        ),
    ),
)
