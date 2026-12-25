# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_handshake_contract.qnt` (#2404)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_handshake_contract.qnt",
    out="crates/remote/kernel/tests/remote_handshake_traces.json",
    runs=(
        "firstPullSendsRequestTest",
        "waitAndRetryTest",
        "firstPullDuringCallbackTest",
        "requestCompletesAndRespondsTest",
        "quarantinedRequestRepliesTest",
        "quarantinedHandshakeCompletesTest",
        "requestTimestampsTest",
        "requestAfterQuarantineRenewsTest",
        "responseFromLocalUidTouchesTest",
        "injectBeforeCompletionTest",
        "injectDuringCallbackTest",
        "injectThenLivenessProbeTest",
        "inputAfterLivenessProbeTest",
        "callbackDeadlineTest",
        "stoppedLaneUserDeliveryTest",
        "stoppedLaneStillRegistersTest",
        "stoppedLaneAdmitsRequestTest",
        "stoppedLaneCompletionTest",
        "zeroUidPeerTest",
        "timeoutAndCancellationTest",
        "deadlineBeforeFirstPullTest",
        "injectThenDrainPendingTest",
        "idleLivenessProbeTest",
    ),
    fields=("association",),
    mutants=(
        Mutant(
            name="skip_known_peer_request",
            edits=(("action firstPull = firstPullWith(true)", "action firstPull = firstPullWith(false)"),),
            runs=("firstPullSendsRequestTest",),
            violates=("beginsWithRequest", "firstPull"),
        ),
        Mutant(
            name="reject_retired_uid",
            edits=(
                (
                    "action completeHandshake = completeWith(false, true)",
                    "action completeHandshake = completeWith(true, true)",
                ),
            ),
            runs=("quarantinedRequestRepliesTest",),
            violates=("retiredHandshakeCompletes", "completeHandshake"),
        ),
        Mutant(
            name="keep_deadline",
            edits=(
                (
                    "action completeHandshake = completeWith(false, true)",
                    "action completeHandshake = completeWith(false, false)",
                ),
            ),
            runs=("waitAndRetryTest",),
            violates=("timersMatchLanePhase", "completeHandshake"),
        ),
        Mutant(
            name="keep_lane_state_at_timeout",
            edits=(("action timeout = timeoutWith(true)", "action timeout = timeoutWith(false)"),),
            runs=("timeoutAndCancellationTest",),
            violates=("terminalLaneClean", "timeout"),
        ),
        Mutant(
            name="renew_every_registration",
            edits=(
                (
                    "action completeHandshake = completeWith(false, true)",
                    "action completeHandshake = completeRenewing(false, true, true)",
                ),
            ),
            runs=("requestTimestampsTest",),
            violates=("renewsOnlyOnReplacement", "completeHandshake"),
        ),
        Mutant(
            name="ignore_while_stopped",
            edits=(
                (
                    "): bool = receiveGuarded(message, controlLane, checkDestination, touchResponse, false)",
                    "): bool = receiveGuarded(message, controlLane, checkDestination, touchResponse, not(running(association)))",
                ),
            ),
            runs=("stoppedLaneAdmitsRequestTest",),
            violates=("receiptDeferred", "receiveHandshake"),
        ),
        Mutant(
            name="notify_stopped_lane",
            edits=(
                (
                    "    completeNotifying(rejectRetired, cancelDeadline, renewAlways, false)",
                    "    completeNotifying(rejectRetired, cancelDeadline, renewAlways, true)",
                ),
            ),
            runs=("stoppedLaneCompletionTest",),
            violates=("terminalLaneClean", "completeHandshake"),
        ),
        # The bug runs themselves: each takes the broken step, which the kernel refuses.
        Mutant(name="bug_send_user_before_response", edits=(), runs=("bugSendUserBeforeResponseTest",)),
        Mutant(name="bug_accept_wrong_destination", edits=(), runs=("bugAcceptWrongDestinationTest",)),
        Mutant(name="bug_send_request_from_callback", edits=(), runs=("bugSendRequestFromCompletionCallbackTest",)),
        Mutant(name="bug_deliver_to_unregistered_zero", edits=(), runs=("bugDeliverToUnregisteredZeroTest",)),
        Mutant(name="reject_local_uid", edits=(), runs=("bugRejectLocalUidTest",)),
        Mutant(name="bug_keep_deferred_after_completion", edits=(), runs=("bugKeepDeferredAfterCompletionTest",)),
        Mutant(name="hold_input_after_probe", edits=(), runs=("bugWaitForAnotherPullAfterProbeTest",)),
        Mutant(name="drop_callback_deadline", edits=(), runs=("bugDiscardCallbackDeadlineTest",)),
        Mutant(name="drop_known_while_stopped", edits=(), runs=("bugDropKnownWhileStoppedTest",)),
        Mutant(
            name="drop_early_inject",
            edits=(("action injectTick = injectTickWith(true)", "action injectTick = injectTickWith(false)"),),
            runs=("injectBeforeCompletionTest",),
            violates=("tickMarksInjection", "injectTick"),
        ),
        Mutant(
            name="skip_response_touch",
            edits=(
                (
                    "action receiveHandshake(message: Handshake, controlLane: bool): bool = receiveWith(message, controlLane, true)",
                    (
                        "action receiveHandshake(message: Handshake, controlLane: bool): bool =\n"
                        "    receiveTouching(message, controlLane, true, false)"
                    ),
                ),
            ),
            runs=("quarantinedHandshakeCompletesTest",),
            violates=("responseRenews", "receiveHandshake"),
        ),
    ),
    project=project_stream_value,
)
