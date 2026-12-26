"""The fixture of crates/actor/kernel/specs/interface/event_stream_subchannel_contract.qnt (#2094)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "event_stream_subchannel",
    runs=(
        "rejectNullSubscriberTest",
        "rejectNullUnsubscriberTest",
        "subchannelUpdateOnUnsubscribeTest",
        "subchannelUpdateOnUnsubscribeAllTest",
        "subchannelUnsubscribeClassesWithTraitTest",
        "subchannelMultiParentBranchIsolationTest",
    ),
    fields=("observed",),
    mutants=(
        Mutant("accept_null_subscribe", (), ("bugAcceptNullSubscribeBreaksInvariantTest",)),
        Mutant("accept_null_unsubscribe", (), ("bugAcceptNullUnsubscribeBreaksInvariantTest",)),
        Mutant("accept_null_unsubscribe_all", (), ("bugAcceptNullUnsubscribeAllBreaksInvariantTest",)),
        Mutant("unsubscribe_keeps_subclass", (), ("bugUnsubscribeKeepsSubclassBreaksInvariantTest",)),
        Mutant("unsubscribe_keeps_target", (), ("bugUnsubscribeKeepsTargetBreaksInvariantTest",)),
        Mutant("unsubscribe_removes_other_branch", (), ("bugUnsubscribeRemovesOtherBranchBreaksInvariantTest",)),
        Mutant("unsubscribe_subclass_removes_super", (), ("bugUnsubscribeSubclassRemovesSuperBreaksInvariantTest",)),
        Mutant("unsubscribe_all_keeps_subclass", (), ("bugUnsubscribeAllKeepsSubclassBreaksInvariantTest",)),
        Mutant("publish_delivers_stale", (), ("bugPublishDeliversStaleBreaksInvariantTest",)),
    ),
)
