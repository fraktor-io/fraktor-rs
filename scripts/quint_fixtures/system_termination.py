"""The fixture of crates/fraktor-actor/specs/system_termination.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

# The order of the runs of system_termination.qnt after a failure of the root
# guardian or of /system, and the order its user_first_on_failure mutant takes.
FAILURE_ORDER = """    .then(finish("systemChild")).then(finish("system"))
    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("root"))"""
USER_FIRST_ORDER = """    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("systemChild")).then(finish("system")).then(finish("root"))"""
REVERSED = "callbacks.foldl([], (reversed, c) => [c].concat(reversed))"


FIXTURE = actor_fixture(
    "system_termination",
    runs=(
        "individualTest",
        "ordinaryTest",
        "terminationHooksTest",
        "hookDiedBeforeUserTest",
        "hookDiedWhileWaitingTest",
        "duplicateHookRegistrationTest",
        "stopChildWhileWaitingTest",
        "systemFailureTest",
        "rootFailureTest",
        "terminateFromReceiveTest",
        "terminateStartsOnlyTest",
        "deferredReplySenderTest",
    ),
    fields=("requested", "log", "hooks", "dead", "sgPhase", "outcome"),
    mutants=(
        # postStop no longer reaches the function ref: it is closed first.
        Mutant("no_handler", (('log.append("postStop").append("handler")', 'log.append("postStop")'),)),
        # The system ends its actors without their postStop (#271); the
        # leaf's function ref closes with it, unanswered.
        Mutant(
            "no_post_stop",
            (
                ("requested != Idle, not(hookRan),", "requested == Individual, not(hookRan),"),
                (
                    "requested != Idle, hookRan, not(closed),",
                    "requested != Idle, hookRan or requested == System, not(closed),",
                ),
            ),
            ("ordinaryTest", "terminationHooksTest"),
            (("ordinaryTest", ("postStop",)), ("terminationHooksTest", ("postStop",))),
        ),
        # The system guardian stops as soon as /user has ended, without
        # telling the hooks or waiting for them (#481); the hooks are left
        # unanswered, so the copy ends with no release.
        Mutant(
            "no_wait",
            (('sgPhase\' = if (hooks.size() == 0) "stopped" else "terminating",', 'sgPhase\' = "stopped",'),),
            ("terminationHooksTest",),
            (("terminationHooksTest", ('hookFinish("hookA")', 'hookFinish("hookB")', "completeSgHooks")),),
        ),
        # A hook that stops before /user ends stays registered (#481): the
        # system guardian waits for it at the end, and never stops.
        Mutant(
            "dead_hook_kept",
            (
                (
                    'sgPhase == "active",\n    hooks.contains(h),\n    hooks\' = hooks.exclude(Set(h)),',
                    'sgPhase == "active",\n    hooks.contains(h),\n    hooks\' = hooks,',
                ),
            ),
            ("hookDiedBeforeUserTest",),
            (
                (
                    "hookDiedBeforeUserTest",
                    (
                        "completeSgHooks",
                        'finish("systemChild")',
                        'finish("system")',
                        'finish("root")',
                        "runCallbacks",
                        "callbacksReturn",
                        "completeWhenTerminated",
                    ),
                ),
            ),
        ),
        # The system guardian ignores a hook that stops while it waits for
        # the hooks (#936): it keeps waiting for that hook, and never stops.
        Mutant(
            "dead_hook_ignored_while_waiting",
            (
                (
                    "sgPhase == \"terminating\",\n    hooks.contains(h),\n    hooks' = hooks.exclude(Set(h)), dead' = dead.union(Set(h)),",
                    "sgPhase == \"terminating\",\n    hooks.contains(h),\n    hooks' = hooks, dead' = dead.union(Set(h)),",
                ),
            ),
            ("hookDiedWhileWaitingTest",),
            (
                (
                    "hookDiedWhileWaitingTest",
                    (
                        "completeSgHooks",
                        'finish("systemChild")',
                        'finish("system")',
                        'finish("root")',
                        "runCallbacks",
                        "callbacksReturn",
                        "completeWhenTerminated",
                    ),
                ),
            ),
        ),
        # The system guardian stops its child while it waits for the hooks
        # (#634): the child ends with the hook below it, and the system
        # ends without the hook's answer.
        Mutant(
            "stop_child_while_waiting",
            (
                (
                    """    sgPhase == "terminating",
    hooks' = hooks, sgPhase' = sgPhase, requested' = requested, log' = log, dead' = dead,
    keepLogMeta,""",
                    """    sgPhase == "terminating",
    hooks' = Set(), sgPhase' = sgPhase, requested' = requested, log' = log.append("systemChild"),
    dead' = allHooks,
    seen' = seen.union(Set("systemChild")), endedBeforeReturn' = endedBeforeReturn,""",
                ),
            ),
            ("stopChildWhileWaitingTest",),
            (("stopChildWhileWaitingTest", ('hookFinish("hookA")', 'finish("systemChild")')),),
        ),
        # whenTerminated completes normally after a failure of the root
        # guardian (#408).
        Mutant(
            "root_failure_succeeds",
            (('outcome\' = if (requested == RootFailure) "failed" else "ok",', 'outcome\' = "ok",'),),
            ("rootFailureTest",),
        ),
        # A failure of the root guardian or of /system stops /user first
        # (#409).
        Mutant(
            "user_first_on_failure",
            (
                (
                    "pure def systemFirst(r: Request): bool = failure(r)",
                    "pure def systemFirst(r: Request): bool = false",
                ),
                *(
                    (f".then(request({request}))\n{FAILURE_ORDER}", f".then(request({request}))\n{USER_FIRST_ORDER}")
                    for request in ("SystemFailure", "RootFailure")
                ),
            ),
            ("systemFailureTest", "rootFailureTest"),
        ),
        # The termination callbacks run in the order they were registered
        # (#480).
        Mutant("callbacks_in_registration_order", ((REVERSED, "callbacks"),), ("ordinaryTest",)),
        # The termination callbacks run twice (#480).
        Mutant(
            "callbacks_twice",
            ((f"log.concat({REVERSED})", f"log.concat({REVERSED}).concat({REVERSED})"),),
            ("ordinaryTest",),
        ),
        # whenTerminated completes before the termination callbacks run
        # (#480, #741).
        Mutant(
            "completes_before_callbacks",
            (
                ('    callbacksRan, outcome == "",', '    logged(log, "root"), outcome == "",'),
                (
                    '.then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)\n    .then(registerCallback("cbC"))',
                    '.then(completeWhenTerminated).then(runCallbacks).then(callbacksReturn)\n    .then(registerCallback("cbC"))',
                ),
            ),
            ("ordinaryTest",),
        ),
        # Before #708: `terminate()` from the `receive` ends the system on
        # the spot (#688), so the end runs before the `receive` returns.
        Mutant(
            "terminate_at_once_in_the_receive",
            (
                (
                    "reserved' = true, region' = region,\n    requested' = requested,",
                    "reserved' = reserved, region' = region,\n    requested' = System,",
                ),
                (".then(reenterTerminate).then(release).then(settleReserved)", ".then(reenterTerminate)"),
                (
                    '.then(finish("root")).then(runCallbacks).then(reenterRegister("cbC"))',
                    '.then(finish("root")).then(release).then(runCallbacks).then(reenterRegister("cbC"))',
                ),
            ),
            ("terminateFromReceiveTest",),
        ),
        # Before item 2226 S4: `terminate()` ends the system inside the call,
        # so the whole end is done before the caller drives the system.
        Mutant(
            "terminate_ends_in_the_call",
            (
                (
                    ".then(terminateStarts).expect(pending and not(complete) and invariant)\n    .then(driveEnd).then(postStop)",
                    ".then(terminateStarts)\n    .then(postStop)",
                ),
                (
                    '.then(completeWhenTerminated)\n    .expect(complete and outcome == "ok" and invariant)\n'
                    "  run terminationHooksTest",
                    ".then(completeWhenTerminated).then(driveEnd)\n  run terminationHooksTest",
                ),
            ),
            ("terminateStartsOnlyTest",),
        ),
        # A callback registers another, and the registration is accepted:
        # the new callback never runs.
        Mutant(
            "register_from_a_callback",
            (
                (
                    "callbacks' = if (callbacksRan) callbacks else callbacks.append(c),\n"
                    "    log' = if (callbacksRan) log.append(disposal.get(c)).append(refusal.get(c)) else log,",
                    'callbacks\' = if (callbacksRan and region != "callbacks") callbacks else callbacks.append(c),\n'
                    '    log\' = if (callbacksRan and region != "callbacks") log.append(disposal.get(c)).append(refusal.get(c))'
                    " else log,",
                ),
            ),
            ("terminateFromReceiveTest",),
        ),
        # Before #1414: the refused callback is dropped while the system
        # holds its executor, so a `Drop` that calls the system back never
        # returns. The copy refuses without the `Drop` returning.
        Mutant(
            "refused_callback_dropped_in_the_lock",
            (("log.append(disposal.get(c)).append(refusal.get(c))", "log.append(refusal.get(c))"),),
            ("ordinaryTest", "terminateFromReceiveTest"),
        ),
        # Before #1927: `flush_deferred_replies` named the recipient itself as
        # the sender instead of the stopped actor (`leaf`).
        Mutant(
            "deferred_reply_recipient_as_sender",
            (
                (
                    'deferredReplySender\' = "leaf",\n    log\' = log.append("deferredReply:leaf"),',
                    'deferredReplySender\' = "receiver",\n    log\' = log.append("deferredReply:receiver"),',
                ),
            ),
            ("deferredReplySenderTest",),
        ),
    ),
)
