# SPDX-License-Identifier: Apache-2.0
"""Named extension registry runs and their negative controls (#1549, #2532)."""

from quint_fixtures import Fixture, Mutant


def project_state(_field, value):
    """Keep native traces unchanged when the Wasm registry is idle."""
    if value["wasm"] == {"collected": [], "declared": False, "expected": [], "result": "pending", "evaluated": []}:
        del value["wasm"]
    return value


FIXTURE = Fixture(
    project=project_state,
    spec="crates/fraktor-actor/specs/extension_registry.qnt",
    out="crates/fraktor-actor-kernel/tests/extension_registry_traces.json",
    runs=(
        "concurrentRegistrationTest",
        "failedRegistrationTest",
        "concurrentLookupTest",
        "concurrentMembershipTest",
        "anonymousRegistrationTest",
        "anonymousWaiterWithNamedOwnerTest",
        "unwoundRegistrationTest",
        "timedOutRegistrationTest",
        "reenteredRegistrationTest",
        "reentryFailureWakesWaiterTest",
        "reentryFailureSurvivesUnwindTest",
        "classicUnwindTest",
        "classicAgainstWeakTest",
        "weakAgainstClassicTest",
        "typedAgainstClassicTest",
        "classicReentryTest",
        "classicReentryFailureWakesWaiterTest",
        "classicConcurrentLookupTest",
        "classicConcurrentMembershipTest",
        "noWaitSignalTest",
        "localCoordinatorRegistrationTest",
        "foreignCoordinatorRegistrationTest",
        "wasmRepeatedTest",
        "wasmLostTest",
        "wasmDuplicateTest",
        "wasmOmittedTest",
        "wasmEmptyTest",
        "autoloadLibraryTest",
        "autoloadListedTest",
        "duplicateStartupTest",
        "listedStartupFailureTest",
        "libraryStartupFailureTest",
        "typedPastDeadlineTest",
        "typedFailureAfterDeadlineTest",
        "typedReentryTest",
        "typedUnwindTest",
        "unpreparedNoSignalTypedTest",
        "preparedStartupTest",
        "preparedNoSignalStartupTest",
        "failedPreparationTest",
        "panickedPreparationTest",
        "joinedPreparationStartupTest",
        "joinedSameExtensionTest",
        "joinedReversedOrderTest",
        "joinedFailureTest",
        "unpreparedClassicStartupTest",
        "unpreparedNoSignalClassicStartupTest",
    ),
    fields=("state",),
    mutants=(
        Mutant(
            "wasm_collect_twice",
            (("if (countId(seen, id) == 0) seen.append(id) else seen", "seen.append(id)"),),
            ("wasmRepeatedTest",),
        ),
        Mutant(
            "wasm_early_id",
            (("evaluated: if (manifestMatches) state.wasm.collected else []", "evaluated: state.wasm.collected"),),
            ("wasmLostTest",),
        ),
        Mutant(
            "expire_typed_waiter",
            (
                (
                    "registry: { ...state.registry, classicDeadline: TimedOut }",
                    "registry: { ...state.registry, classicDeadline: TimedOut, contender: TimedOut }",
                ),
            ),
            ("typedPastDeadlineTest",),
            violates=("typedDoesNotExpire", "tickClassicDeadline"),
        ),
        Mutant(
            "prepare_only_without_signal",
            (("val prepares = true", "val prepares = not(waitable)"),),
            ("preparedStartupTest",),
            violates=("preparationPrecedesUserActors", "bootPrepared"),
        ),
        Mutant(
            "prepare_after_logger",
            (
                (
                    "else if (succeeds) [2, 6, 1, 5, 3, 4] else [2, 6, 1]",
                    "else if (succeeds) [2, 5, 6, 1, 3, 4] else [2, 6, 1]",
                ),
            ),
            ("preparedNoSignalStartupTest",),
            violates=("preparationPrecedesUserActors", "bootPrepared"),
        ),
        Mutant(
            "replace_callers_preparation",
            (
                (
                    "val order = joinPreparations(joinPreparations([], typed), joinPreparations([], callers))",
                    "val order = joinPreparations([], typed)",
                ),
            ),
            ("joinedPreparationStartupTest",),
            violates=("joinedRunsFirstPreparations", "bootJoined"),
        ),
        Mutant(
            "repeat_joined_preparation",
            (("if (prepares(order, extensionOf(event))) order else order.append(event)", "order.append(event)"),),
            ("joinedPreparationStartupTest",),
            violates=("joinedRunsFirstPreparations", "bootJoined"),
        ),
        Mutant(
            "keep_later_preparation",
            (
                (
                    "if (prepares(order, extensionOf(event))) order else order.append(event)",
                    "order.select(other => extensionOf(other) != extensionOf(event)).append(event)",
                ),
            ),
            ("joinedSameExtensionTest", "joinedReversedOrderTest"),
            violates=("joinedRunsFirstPreparations", "bootJoined"),
        ),
        Mutant(
            "change_startup_on_observation",
            (
                (
                    'Set("startup", "preparedStartup", "joinedStartup", "classicStartup").contains(state.mode),\n'
                    "    state' = state,",
                    'Set("startup", "preparedStartup", "joinedStartup", "classicStartup").contains(state.mode),\n'
                    '    state\' = if (state.mode == "startup") state\n'
                    "      else { ...state, startup: { ...state.startup, terminated: not(state.startup.terminated) } },",
                ),
            ),
            ("preparedStartupTest", "joinedSameExtensionTest", "unpreparedClassicStartupTest"),
            violates=("startupFailureTerminates", "observeStartup"),
        ),
        Mutant(
            "prepare_classic_system",
            (("attempted: [2, 5, 3], failure: false", "attempted: [2, 1, 5, 3], failure: false"),),
            ("unpreparedNoSignalClassicStartupTest",),
            violates=("classicDoesNotPrepare", "bootClassic"),
        ),
        Mutant(
            "report_preparation_panic_as_error",
            (
                (
                    "outcome: outcome, reported: outcome,",
                    'outcome: outcome, reported: if (outcome == "panic") "error" else outcome,',
                ),
            ),
            ("panickedPreparationTest",),
            violates=("preparationPanicStaysPanic", "bootPrepared"),
        ),
        Mutant(
            "report_unwind_as_error",
            (("finish(Failed(0), Unwound)", "finish(Failed(0), InitError(0))"),),
            ("typedUnwindTest",),
            violates=("callersAgree", "unwind"),
        ),
        Mutant(
            "duplicate_factory",
            (
                (
                    "contender: reply(state.registry.entry, resolveRequest(state.registry.joiner)),",
                    "factories: state.registry.factories + 1,\n      contender: reply(state.registry.entry, resolveRequest(state.registry.joiner)),",
                ),
            ),
            ("concurrentRegistrationTest",),
        ),
        Mutant(
            "retry_failed_factory",
            (
                (
                    "state' = { ...state, registry: { ...state.registry, observed: reply(state.registry.entry, request) } },",
                    'val retry = request == "register" and match state.registry.entry {\n'
                    "      | Failed(_) => true\n"
                    "      | _ => false\n"
                    "    }\n"
                    "    state' = { ...state, registry: { ...state.registry,\n"
                    "      factories: if (retry) state.registry.factories + 1 else state.registry.factories,\n"
                    "      observed: if (retry) InitError(state.registry.factories + 1) else reply(state.registry.entry, request),\n"
                    "    } },",
                ),
            ),
            ("failedRegistrationTest",),
        ),
        Mutant(
            "duplicate_startup",
            (("countId(attempted, 2) > 0 or countId(attempted, id) > 0", "countId(attempted, 2) > 0"),),
            ("duplicateStartupTest",),
        ),
        Mutant(
            "skip_startup_termination",
            (("terminated: failed", "terminated: false"),),
            ("listedStartupFailureTest", "libraryStartupFailureTest"),
        ),
        Mutant(
            "reject_anonymous_waiter",
            (
                (
                    "val waits = mayWait(state.registry.entry, caller)",
                    'val waits = mayWait(state.registry.entry, caller) and caller != "anonymous"',
                ),
            ),
            ("anonymousRegistrationTest",),
            (("anonymousRegistrationTest", ("resolve",)),),
            ("distinctCallersWait", "queue"),
        ),
        Mutant(
            "ignore_context_id",
            (
                (
                    "| KnownWeak(id) => owner == KnownClassic(id) or owner == KnownWeak(id)",
                    "| KnownWeak(_) => owner != AnonymousClassic and owner != AnonymousWeak",
                ),
            ),
            ("concurrentRegistrationTest",),
            (("concurrentRegistrationTest", ("resolve",)),),
            ("distinctCallersWait", "queue"),
        ),
        Mutant(
            "reject_classic_waiter",
            (
                (
                    "val waits = mayWait(state.registry.entry, caller)",
                    'val waits = mayWait(state.registry.entry, caller) and state.registry.entry != Creating("classic")',
                ),
            ),
            ("weakAgainstClassicTest",),
            (("weakAgainstClassicTest", ("resolve",)),),
            ("distinctCallersWait", "queue"),
        ),
        Mutant(
            "reject_concurrent_lookup_waiter",
            (
                (
                    "val waits = mayWait(state.registry.entry, caller)",
                    'val waits = mayWait(state.registry.entry, caller) and caller != "lookup"',
                ),
            ),
            ("classicConcurrentLookupTest",),
            (("classicConcurrentLookupTest", ("resolve",)),),
            ("distinctCallersWait", "queue"),
        ),
        Mutant(
            "keep_unwound_reservation",
            (("finish(Failed(0), Unwound)", "finish(state.registry.entry, Unwound)"),),
            ("unwoundRegistrationTest",),
            (("unwoundRegistrationTest", ('call("register")',)),),
            ("unpublishedWhileCreating", "unwind"),
        ),
        Mutant(
            "keep_classic_unwound_reservation",
            (
                (
                    "finish(Failed(0), Unwound)",
                    'finish(if (state.registry.entry == Creating("classic")) state.registry.entry else Failed(0), Unwound)',
                ),
            ),
            ("classicUnwindTest",),
            (("classicUnwindTest", ('call("register")',)),),
            ("unpublishedWhileCreating", "unwind"),
        ),
        Mutant(
            "skip_classic_unwind_notification",
            (
                (
                    "queued: notified(state.registry.queued),",
                    'queued: if (owner == Unwound and state.registry.entry == Creating("classic")) state.registry.queued else notified(state.registry.queued),',
                ),
            ),
            ("classicUnwindTest",),
            (("classicUnwindTest", ("resolve",)),),
            ("completionNotifiesWaiter", "unwind"),
        ),
        Mutant(
            "skip_unwind_notification",
            (
                (
                    "queued: notified(state.registry.queued),",
                    "queued: if (owner == Unwound) state.registry.queued else notified(state.registry.queued),",
                ),
            ),
            ("unwoundRegistrationTest",),
            (("unwoundRegistrationTest", ("resolve",)),),
            ("completionNotifiesWaiter", "unwind"),
        ),
        Mutant(
            "skip_reentry_notification",
            (
                (
                    "val queued = if (fails) notified(state.registry.queued) else state.registry.queued",
                    "val queued = state.registry.queued",
                ),
            ),
            ("reentryFailureWakesWaiterTest",),
            (("reentryFailureWakesWaiterTest", ("resolve",)),),
            ("completionNotifiesWaiter", "reenter"),
        ),
        Mutant(
            "overwrite_reentry_failure",
            (
                (
                    "entry: if (saved) state.registry.entry else entry,",
                    "entry: if (saved and owner != Instance(state.registry.factories)) state.registry.entry else entry,",
                ),
            ),
            ("reentryFailureWakesWaiterTest",),
            (),
            ("reentryFailureIsRetained", "complete"),
        ),
        Mutant(
            "accept_foreign_coordinator",
            (("val entry = if (owned) Ready(1) else Failed(coordinatorSystemMismatch)", "val entry = Ready(1)"),),
            ("foreignCoordinatorRegistrationTest",),
            (),
            ("coordinatorOwnership", "registerCoordinator"),
        ),
    ),
)
