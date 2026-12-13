"""Replay fixtures for the typed local receptionist (issue #1338)."""

from __future__ import annotations

import json

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict):
        if "#bigint" in value:
            return int(value["#bigint"])
        if "#set" in value:
            return sorted((project(field, item) for item in value["#set"]), key=json.dumps)
        return {name: project(name, item) for name, item in value.items()}
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/local_receptionist.qnt",
    out="crates/fraktor-testkit-typed/tests/local_receptionist_traces.json",
    runs=(
        "duplicateRegistrationTest",
        "deregisterOneKeyTest",
        "terminationTest",
        "duplicateSubscriptionTest",
        "registerThenSubscribeTest",
        "subscribeThenRegisterTest",
        "lastDeregisterAllowsSubscribeTest",
        "partialDeregisterKeepsServiceWatchTest",
        "registerWhileSubscriberNoticeQueuedTest",
    ),
    fields=("registry", "output"),
    project=project,
    mutants=(
        Mutant(
            "silent_duplicate",
            (
                (
                    "val updated = { ...watchedState, services: watchedState.services.union(Set(pair)) }\n"
                    "      { state: updated, sent: { listings: notify(updated, Set(key)), acknowledged: true } }",
                    "val updated = { ...watchedState, services: watchedState.services.union(Set(pair)) }\n"
                    "      { state: updated, sent: { listings: if (state.services.contains(pair)) Set() "
                    "else notify(updated, Set(key)), acknowledged: true } }",
                ),
            ),
            runs=("duplicateRegistrationTest",),
            violates=("registrationsNotifySubscribers", "register"),
        ),
        Mutant(
            "deregister_all_keys",
            (
                (
                    "val removed = { ...state, services: state.services.exclude(Set(pair)) }",
                    "val removed = { ...state, services: state.services.filter(p => p.actor != actor) }",
                ),
            ),
            runs=("deregisterOneKeyTest",),
        ),
        Mutant(
            "retain_terminated_service",
            (
                (
                    "val updated = { ...popped, services: popped.services.filter(p => p.actor != actor) }",
                    "val updated = popped",
                ),
            ),
            runs=("terminationTest",),
            violates=("serviceTerminationRemovesRegistrations", "deliver"),
        ),
        Mutant(
            "merge_watches",
            (
                ("else if (not(registered(state, actor)) and watching(state, actor, Subscriber))", "else if (false)"),
                ("else if (not(subscribed(state, actor)) and watching(state, actor, Service))", "else if (false)"),
            ),
            runs=("registerThenSubscribeTest", "subscribeThenRegisterTest"),
        ),
        Mutant(
            "conflict_on_queued_notice",
            (
                (
                    "else if (not(registered(state, actor)) and watching(state, actor, Subscriber))",
                    "else if (not(registered(state, actor)) and subscribed(state, actor))",
                ),
            ),
            runs=("registerWhileSubscriberNoticeQueuedTest",),
        ),
    ),
)
