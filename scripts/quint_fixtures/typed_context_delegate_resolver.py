# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor-typed/kernel/specs/interface/typed_context_delegate_resolver_contract.qnt (#264)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_context_delegate_resolver_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/typed_context_delegate_resolver_traces.json",
    runs=(
        "delegateSameImmediateTest",
        "delegateSameSwitchTest",
        "delegateUnhandledSwitchTest",
        "delegateConsumedUnhandledSwitchTest",
        "delegateFailureResumeTest",
        "resolverOriginAndMinimalTest",
        "resolverDeserDebugLoggingTest",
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
        # Bug: `delegate` skips the empty `UnhandledMessage` when the delegator consumes the message and
        # returns `Behaviors::unhandled()`, as it did for a context without an erased view (#510, #514).
        Mutant(
            "consumed_unhandled_skips_event",
            (("    val consumedUnhandledDelta = 1", "    val consumedUnhandledDelta = 0"),),
            runs=("delegateConsumedUnhandledSwitchTest",),
            violates=("delegateUnhandledPublishesAndSwitches", "delegateConsumedFromPong"),
        ),
        # Bug: `delegate` keeps the caller behavior when the delegator returns `Behaviors::unhandled()`.
        Mutant(
            "unhandled_keeps_caller",
            (('    val unhandledDestination = "Ping"', '    val unhandledDestination = "Pong"'),),
            runs=("delegateUnhandledSwitchTest",),
            skips=(("delegateUnhandledSwitchTest", ("handlePingInPing",)),),
            violates=("delegateUnhandledPublishesAndSwitches", "delegateUnPingableFromPong"),
        ),
        # Bug: `delegate` turns the delegator's typed failure into a panic of another type (#311).
        Mutant(
            "failure_loses_type",
            (('    val failurePayload = "DelegatedFailure"', '    val failurePayload = "String"'),),
            runs=("delegateFailureResumeTest",),
            skips=(("delegateFailureResumeTest", ("delegatePongFromPing",)),),
            violates=("delegateFailureResumesTypedSupervisor", "delegateFailingFromPing"),
        ),
        # Bug: `ActorRefResolver` allows serializing an `ActorRef` whose cell belongs to another system.
        Mutant(
            "allows_foreign_cell",
            (('    val foreignOutcome = "Rejected"', '    val foreignOutcome = "Sys2"'),),
            runs=("resolverOriginAndMinimalTest",),
        ),
        # Bug: deserialization debug logging is skipped even when Debug is enabled (#429).
        Mutant(
            "skips_deser_debug_log",
            (
                (
                    '    val deserLogOnInvalid = if (debugEnabled) "DeserDebugInvalid" else "DeserDebugSuppressed"',
                    '    val deserLogOnInvalid = "DeserDebugSuppressed"',
                ),
            ),
            runs=("resolverDeserDebugLoggingTest",),
            violates=("deserDebugLoggingMatchesFilter", "resolveInvalidPath"),
        ),
    ),
)
