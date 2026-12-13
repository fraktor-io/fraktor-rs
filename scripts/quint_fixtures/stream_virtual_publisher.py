# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/virtual_publisher.qnt`."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/virtual_publisher.qnt",
    out="crates/fraktor-stream-kernel/tests/virtual_publisher_traces.json",
    runs=(
        "subscribeBeforeRegisterAttachesOnceTest",
        "registerBeforeSubscribeAttachesOnceTest",
        "cancelTimeoutBeforeRegisterRejectsLaterUserTest",
        "cancelTimeoutAfterRegisterRejectsLaterUserTest",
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
    ),
    mutants=(
        Mutant(
            name="skip_reject_count",
            edits=(("rejectedSubscribers' = rejectedSubscribers + 1,", "rejectedSubscribers' = rejectedSubscribers,"),),
            runs=("subscribeBeforeRegisterAttachesOnceTest",),
        ),
    ),
    project=project,
)
