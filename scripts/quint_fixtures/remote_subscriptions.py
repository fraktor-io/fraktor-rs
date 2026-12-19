# SPDX-License-Identifier: Apache-2.0
"""Remote subscription traces. Fixture declaration is a port target for #1226."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_subscriptions.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_subscriptions_traces.json",
    runs=("sharedTest", "deferredTest"),
    fields=("firstA", "secondA", "firstB", "publishing", "published", "pending", "output"),
    project=project_stream_value,
    mutants=(
        Mutant(
            name="extra_watch",
            edits=(("add and not(firstA or secondA)", "add"),),
            runs=("sharedTest",),
            violates=("subscriptionEffects", "change"),
        ),
        Mutant(
            name="early_unwatch",
            edits=(("firstA and not(secondA)", "firstA"),),
            runs=("sharedTest",),
            violates=("subscriptionEffects", "change"),
        ),
        Mutant(
            name="undrained",
            edits=(('publication(false, 0, "watchBThenUnwatchA")', 'publication(false, 1, "watchBThenUnwatchA")'),),
            runs=("deferredTest",),
            violates=("serialized", "finish"),
        ),
    ),
)
