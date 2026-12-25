# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/virtual_publisher_contract.qnt`."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/virtual_publisher_contract.qnt",
    out="crates/stream/kernel/tests/virtual_publisher_traces.json",
    runs=(
        "subscribeBeforeRegisterAttachesOnceTest",
        "registerBeforeSubscribeAttachesOnceTest",
        "cancelTimeoutBeforeRegisterRejectsLaterUserTest",
        "cancelTimeoutAfterRegisterRejectsLaterUserTest",
        "noopBeforeRegisterTest",
        "noopBeforeCancelTest",
        "noopBeforeWarnTest",
        "warnTimeoutAllowsSubsequentSubscriptionTest",
    ),
    fields=(
        "vpState",
        "publisherRegistered",
        "realSubscriberCount",
        "cancellingSubscribed",
        "rejectedSubscribers",
        "timedOut",
        "warnLogged",
        "duplicateSubscribeViolation",
        "postTimeoutAcceptedViolation",
    ),
    mutants=(
        Mutant(
            name="noop_cancels",
            edits=(
                (
                    "    cancellingSubscribed' = false,\n    rejectedSubscribers' = rejectedSubscribers,",
                    "    cancellingSubscribed' = true,\n    rejectedSubscribers' = rejectedSubscribers,",
                ),
            ),
            runs=("noopBeforeWarnTest",),
            violates=("timeoutRecorded", "timeoutNoop"),
        ),
        Mutant(
            name="noop_logs",
            edits=(
                (
                    "    rejectedSubscribers' = rejectedSubscribers,\n    timedOut' = false,\n    warnLogged' = false,",
                    "    rejectedSubscribers' = rejectedSubscribers,\n    timedOut' = false,\n    warnLogged' = true,",
                ),
            ),
            runs=("noopBeforeRegisterTest",),
            violates=("timeoutRecorded", "timeoutNoop"),
        ),
        Mutant(
            name="skip_reject_count",
            edits=(("rejectedSubscribers' = rejectedSubscribers + 1,", "rejectedSubscribers' = rejectedSubscribers,"),),
            runs=("subscribeBeforeRegisterAttachesOnceTest",),
        ),
    ),
    project=project,
)
