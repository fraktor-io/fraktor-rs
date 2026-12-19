# SPDX-License-Identifier: Apache-2.0
"""Topic delivery, overflow and cancellation in stream-typed."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/stream_typed_materializer_pubsub.qnt",
    out="crates/fraktor-stream-typed/tests/stream_typed_pub_sub_traces.json",
    runs=(
        "pubSubSourceAndSinkDeliveryTest",
        "pubSubOverflowAndDeadTopicTest",
        "pubSubOverflowDropBufferTest",
        "pubSubOverflowFailTest",
        "pubSubDeadTopicAndCancelDropTest",
    ),
    fields=(
        "pubSubOverflowStrategy",
        "topicAlive",
        "pubSubSourceState",
        "pubSubBuffered",
        "pubSubDelivered",
        "pubSubDroppedOnCancel",
        "pubSubDroppedOnOverflow",
        "pubSubPublished",
        "pubSubDeadLetters",
    ),
    project=project_stream_value,
    mutants=(
        Mutant("leak_buffer", (), ("bugLeakBufferOnPubSubCancelTest",)),
        Mutant("missing_dead_letter", (), ("bugDropPublishWithoutDeadLetterTest",)),
    ),
)
