# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_quarantine.qnt` (#265)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_quarantine.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_quarantine_traces.json",
    runs=(
        "onlyMatchingKnownUidTest",
        "probeCannotReleaseSameUidTest",
        "newUidReleasesGateButKeepsOldMarkerTest",
        "inFlightAndReentrantSendAreGatedTest",
        "idleStopPreservesMarkerUntilRemovalTest",
        "harmlessAndControlReplyRulesTest",
        "parkedFrameUsesRemovedAssociationTest",
        "unknownOriginIsDeliveredTest",
        "removedAssociationRejectsInboundTest",
        "inboundQuarantinedNoticeTargetMatchingTest",
    ),
    fields=("association",),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugPublishBeforeInstallingMarkerTest",
                "bugForwardParkedFrameAfterQuarantineTest",
                "bugReentrantSendBypassesGateTest",
                "bugIdleStopErasesMarkerTest",
                "bugHandshakeErasesOldMarkerTest",
                "bugReplyToQuarantineNoticeTest",
                "bugRemoveBeforeUnusedDeadlineTest",
                "bugAcceptInboundOnRemovedAssociationTest",
                "bugCheckParkedFrameAgainstReplacementTest",
                "bugDropPreHandshakeInboundTest",
                "bugPublishQuarantinedNoticeWrongUidTest",
                "bugPublishQuarantinedNoticeWrongAddressTest",
            ),
        ),
    ),
    project=project_stream_value,
)
