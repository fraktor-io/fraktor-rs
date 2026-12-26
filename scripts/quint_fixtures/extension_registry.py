# SPDX-License-Identifier: Apache-2.0
"""Named extension registry runs and their negative controls (#1549, #2532)."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor/kernel/specs/interface/extension_registry_contract.qnt",
    out="crates/actor/kernel/tests/extension_registry_traces.json",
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
    fields=(
        "mode",
        "wasm",
        "entry",
        "factories",
        "owner",
        "reentry",
        "joiner",
        "queued",
        "contender",
        "observed",
        "classicDeadline",
        "startup",
    ),
    mutants=(
        Mutant(
            "wasm_collect_twice",
            (("if (countId(seen, id) == 0) seen.append(id) else seen", "seen.append(id)"),),
            ("wasmRepeatedTest",),
        ),
        Mutant("wasm_early_id", (("if (matched) collected else []", "collected"),), ("wasmLostTest",)),
        Mutant(
            "expire_typed_waiter",
            (
                (
                    "contender' = contender,\n    observed' = observed,\n    classicDeadline' = TimedOut,",
                    "contender' = TimedOut,\n    observed' = observed,\n    classicDeadline' = TimedOut,",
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
                    'mode == "startup" or mode == "preparedStartup" or mode == "joinedStartup" or mode == "classicStartup",\n'
                    "    mode' = mode,\n"
                    "    wasm' = wasm,\n"
                    "    keepReg,\n"
                    "    startup' = startup,",
                    'mode == "startup" or mode == "preparedStartup" or mode == "joinedStartup" or mode == "classicStartup",\n'
                    "    mode' = mode,\n"
                    "    wasm' = wasm,\n"
                    "    keepReg,\n"
                    '    startup\' = if (mode == "startup") startup\n'
                    "      else { ...startup, terminated: not(startup.terminated) },",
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
            (("pure def resolveFactories(f: int): int = f", "pure def resolveFactories(f: int): int = f + 1"),),
            ("concurrentRegistrationTest",),
        ),
        Mutant(
            "retry_failed_factory",
            (
                (
                    "pure def callFactories(e: Entry, req: str, f: int): int = f",
                    "pure def callFactories(e: Entry, req: str, f: int): int =\n"
                    '    if (req == "register" and match e { | Failed(_) => true | _ => false }) f + 1 else f',
                ),
                (
                    "pure def callObserved(e: Entry, req: str, f: int): Reply = reply(e, req)",
                    "pure def callObserved(e: Entry, req: str, f: int): Reply =\n"
                    '    if (req == "register" and match e { | Failed(_) => true | _ => false }) InitError(f + 1) else reply(e, req)',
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
            (("val waits = mayWait(entry, caller)", 'val waits = mayWait(entry, caller) and caller != "anonymous"'),),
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
                    "val waits = mayWait(entry, caller)",
                    'val waits = mayWait(entry, caller) and entry != Creating("classic")',
                ),
            ),
            ("weakAgainstClassicTest",),
            (("weakAgainstClassicTest", ("resolve",)),),
            ("distinctCallersWait", "queue"),
        ),
        Mutant(
            "reject_concurrent_lookup_waiter",
            (("val waits = mayWait(entry, caller)", 'val waits = mayWait(entry, caller) and caller != "lookup"'),),
            ("classicConcurrentLookupTest",),
            (("classicConcurrentLookupTest", ("resolve",)),),
            ("distinctCallersWait", "queue"),
        ),
        Mutant(
            "keep_unwound_reservation",
            (("finish(Failed(0), Unwound)", "finish(entry, Unwound)"),),
            ("unwoundRegistrationTest",),
            (("unwoundRegistrationTest", ('call("register")',)),),
            ("unpublishedWhileCreating", "unwind"),
        ),
        Mutant(
            "keep_classic_unwound_reservation",
            (
                (
                    "finish(Failed(0), Unwound)",
                    'finish(if (entry == Creating("classic")) entry else Failed(0), Unwound)',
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
                    "queued' = notified(queued),",
                    'queued\' = if (nextOwner == Unwound and entry == Creating("classic")) queued else notified(queued),',
                ),
            ),
            ("classicUnwindTest",),
            (("classicUnwindTest", ("resolve",)),),
            ("completionNotifiesWaiter", "unwind"),
        ),
        Mutant(
            "skip_unwind_notification",
            (("queued' = notified(queued),", "queued' = if (nextOwner == Unwound) queued else notified(queued),"),),
            ("unwoundRegistrationTest",),
            (("unwoundRegistrationTest", ("resolve",)),),
            ("completionNotifiesWaiter", "unwind"),
        ),
        Mutant(
            "skip_reentry_notification",
            (("val nextQueued = if (fails) notified(queued) else queued", "val nextQueued = queued"),),
            ("reentryFailureWakesWaiterTest",),
            (("reentryFailureWakesWaiterTest", ("resolve",)),),
            ("completionNotifiesWaiter", "reenter"),
        ),
        Mutant(
            "overwrite_reentry_failure",
            (
                (
                    "entry' = if (saved) entry else nextEntry,",
                    "entry' = if (saved and nextOwner != Instance(factories)) entry else nextEntry,",
                ),
            ),
            ("reentryFailureWakesWaiterTest",),
            (),
            ("reentryFailureIsRetained", "complete"),
        ),
        Mutant(
            "accept_foreign_coordinator",
            (
                (
                    "val nextEntry = if (owned) Ready(1) else Failed(coordinatorSystemMismatch)",
                    "val nextEntry = Ready(1)",
                ),
            ),
            ("foreignCoordinatorRegistrationTest",),
            (),
            ("coordinatorOwnership", "registerCoordinator"),
        ),
    ),
)
