# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_quarantine_contract.qnt` (#265)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_quarantine_contract.qnt",
    out="crates/remote/kernel/tests/remote_quarantine_traces.json",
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
