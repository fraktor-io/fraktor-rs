# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/fraktor-actor-typed/specs/typed_event_stream_forwarder.qnt (#431)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_event_stream_forwarder.qnt",
    out="crates/fraktor-testkit-typed/tests/typed_event_stream_forwarder_traces.json",
    runs=(
        "subscribeAndPublishTest",
        "overlappingTopicsTest",
        "unsubscribeKeepsQueuedTest",
        "resubscribeKeepsOrderTest",
    ),
    fields=("mailbox", "received"),
    mutants=(
        # Clearing a bridge ahead of its queued events loses what was published before `Unsubscribe`.
        Mutant(
            "clears_ahead_of_queue",
            (("mailbox.set(s, mailbox.get(s).append(Clear))", "mailbox.set(s, [Clear])"),),
            runs=("unsubscribeKeepsQueuedTest",),
            violates=("drainedDelivered", "bridgeStep"),
        ),
        # Handing a subscription to the bridge outside its mailbox lets an earlier clear drop it.
        Mutant(
            "adds_outside_mailbox",
            (
                (
                    "mailbox' = mailbox.set(s, mailbox.get(s).append(Add(topic))),\n    takenTopics' = takenTopics,",
                    "mailbox' = mailbox,\n    takenTopics' = takenTopics.set(s, takenTopics.get(s).union(Set(topic))),",
                ),
            ),
            runs=("resubscribeKeepsOrderTest",),
            violates=("drainedDelivered", "bridgeStep"),
        ),
        # Delivering an event once per matching subscription duplicates it.
        Mutant(
            "delivers_per_topic",
            (("if (matching > 0) 1 else 0", "matching"),),
            runs=("overlappingTopicsTest",),
            violates=("receivedIsOwedPrefix", "bridgeStep"),
        ),
    ),
)
