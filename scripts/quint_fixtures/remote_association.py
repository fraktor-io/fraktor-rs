# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_association.qnt` (#442)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_association.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_association_traces.json",
    runs=(
        "localUidFromDistinctAddressAllowedTest",
        "samePeerReRegistrationIdempotentTest",
        "crossAssociationCollisionPreservesOwnerTest",
        "delayedOldUidHandshakeRspAndQuarantineTest",
        "selfAddressRejectedAndHarmlessQuarantineTest",
    ),
    fields=(
        "inc1",
        "inc2",
        "peer1",
        "peer2",
        "lastOp",
        "lastAssoc",
        "lastUid",
        "lastReg",
        "lastTrans",
        "lastDelivery",
        "lastSentQuarantined",
        "uidState1",
        "uidState2",
        "lastStatus",
    ),
    mutants=(
        Mutant(
            name="reject_local_uid",
            edits=(
                ("completeHandshakeWith(assoc, uid, false, false)", "completeHandshakeWith(assoc, uid, true, false)"),
            ),
            runs=("localUidFromDistinctAddressAllowedTest",),
            violates=("localUidAdmittedOnDistinctAddr", "completeHandshake"),
        ),
        Mutant(
            name="collision_overwrites_owner",
            edits=(
                ("completeHandshakeWith(assoc, uid, false, false)", "completeHandshakeWith(assoc, uid, false, true)"),
            ),
            runs=("crossAssociationCollisionPreservesOwnerTest",),
            violates=("uidOwnershipSticky", "completeHandshake"),
        ),
        Mutant(
            name="deliver_quarantined_uid",
            edits=(("inboundMessageWith(assoc, originUid, false)", "inboundMessageWith(assoc, originUid, true)"),),
            runs=("delayedOldUidHandshakeRspAndQuarantineTest",),
            violates=("quarantinedUidNeverDelivered", "inboundMessage"),
        ),
        Mutant(
            name="quarantined_peer_known",
            edits=(('pure val BUG: str = "Fixed"', 'pure val BUG: str = "BugQuarantinedPeerKnown"'),),
            runs=("delayedOldUidHandshakeRspAndQuarantineTest",),
            violates=("uidStateFollowsPeerAndQuarantine", "quarantineUid"),
        ),
        Mutant(
            name="harmless_is_plain",
            edits=(('pure val BUG: str = "Fixed"', 'pure val BUG: str = "BugHarmlessIsPlain"'),),
            runs=("selfAddressRejectedAndHarmlessQuarantineTest",),
            violates=("harmlessStatusIsHarmless", "quarantineUid"),
        ),
    ),
)
