# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor-typed/kernel/specs/interface/typed_event_stream_forwarder_contract.qnt (#431)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_event_stream_forwarder_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/typed_event_stream_forwarder_traces.json",
    runs=(
        "subscribeAndPublishTest",
        "overlappingTopicsTest",
        "unsubscribeKeepsQueuedTest",
        "resubscribeKeepsOrderTest",
    ),
    fields=("mb0", "mb1", "recv0", "recv1"),
    project=project_stream_value,
    mutants=(
        # Clearing a bridge ahead of its queued events loses what was published before `Unsubscribe`.
        Mutant(
            "clears_ahead_of_queue",
            (
                (
                    "mb0' = if (s == 0) mb0.append(ITEM_CLEAR) else mb0,\n"
                    "    mb1' = if (s == 1) mb1.append(ITEM_CLEAR) else mb1,",
                    "mb0' = if (s == 0) [ITEM_CLEAR] else mb0,\n    mb1' = if (s == 1) [ITEM_CLEAR] else mb1,",
                ),
            ),
            runs=("unsubscribeKeepsQueuedTest",),
            violates=("drainedDelivered", "bridgeStep"),
        ),
        # Handing a subscription to the bridge outside its mailbox lets an earlier clear drop it.
        Mutant(
            "adds_outside_mailbox",
            (
                (
                    "mb0' = if (s == 0) mb0.append(addItem(topic)) else mb0,\n"
                    "    mb1' = if (s == 1) mb1.append(addItem(topic)) else mb1,\n"
                    "    t00' = t00, t01' = t01, t10' = t10, t11' = t11,",
                    "mb0' = mb0,\n"
                    "    mb1' = mb1,\n"
                    "    t00' = if (s == 0 and topic == 0) true else t00,"
                    " t01' = if (s == 0 and topic == 1) true else t01,"
                    " t10' = if (s == 1 and topic == 0) true else t10,"
                    " t11' = if (s == 1 and topic == 1) true else t11,",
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
