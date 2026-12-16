# SPDX-License-Identifier: Apache-2.0
"""Project EventBusSpec runs onto return values, deliveries, and lifecycle state."""

from quint_fixtures import Mutant, actor_fixture

PAIR_RUNS = ("lookupSubscriptionsTest", "scanningSubscriptionsTest", "managedSubscriptionsTest")


def recipient_ids(pairs):
    return sorted(int(pair["#tup"][1]["#bigint"]) for pair in pairs["#set"])


def project(field, value):
    if field == "bus":
        return {
            key: sorted(int(actor["#bigint"]) for actor in value[key]["#set"])
            for key in ("watched", "stoppedSubscribers", "stoppedClassifiers")
        }
    return {
        "changed": value["changed"],
        "deliveries": recipient_ids(value["deliveries"]),
        "deadLetters": recipient_ids(value["deadLetters"]),
    }


FIXTURE = actor_fixture(
    "event_bus_classification",
    runs=PAIR_RUNS
    + (
        "scanningOverlappingMatchesTest",
        "classifierDeathKeepsSubscriptionsTest",
        "subscriberDeathRemovesSubscriptionsTest",
        "partialUnsubscribeEndsWatchTest",
    ),
    fields=("bus", "outcome"),
    project=project,
    mutants=(
        Mutant("duplicate_subscribe_succeeds", (("changed: added", "changed: true"),), PAIR_RUNS),
        Mutant("missing_unsubscribe_succeeds", (("changed: removed", "changed: true"),), PAIR_RUNS),
        Mutant(
            "unsubscribe_removes_other_channels",
            (
                (
                    "members: bus.members.exclude(Set((c, s)))",
                    "members: if (removed) removeSubscriber(bus.members, s) else bus.members",
                ),
            ),
            PAIR_RUNS,
        ),
        Mutant(
            "classifier_death_removes_pairs",
            (
                (
                    "...bus, stoppedClassifiers: bus.stoppedClassifiers.union(Set(c))",
                    "...bus, stoppedClassifiers: bus.stoppedClassifiers.union(Set(c)), members: bus.members.filter(p => p._1 != c)",
                ),
            ),
            ("classifierDeathKeepsSubscriptionsTest",),
        ),
        Mutant(
            "subscriber_death_keeps_pairs",
            (("if (bus.watched.contains(s)) removeSubscriber(bus.members, s) else bus.members", "bus.members"),),
            ("subscriberDeathRemovesSubscriptionsTest",),
        ),
        Mutant(
            "partial_unsubscribe_keeps_watch",
            (
                (
                    "watched: if (removed) bus.watched.exclude(Set(s)) else bus.watched",
                    "watched: if (removed and bus.members.filter(p => p._2 == s).size() == 1) bus.watched.exclude(Set(s)) else bus.watched",
                ),
            ),
            ("partialUnsubscribeEndsWatchTest",),
        ),
        Mutant("bug_duplicate_subscribe_returns_true", (), ("bugDuplicateSubscribeReturnsTrueTest",)),
        Mutant("bug_missing_unsubscribe_returns_true", (), ("bugMissingUnsubscribeReturnsTrueTest",)),
        Mutant("bug_publish_drops_delivery", (), ("bugPublishDropsDeliveryTest",)),
    ),
)
