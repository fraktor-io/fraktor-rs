"""Replay fixtures for the typed local receptionist (issue #1338)."""

from __future__ import annotations

import json

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if field == "registry" and isinstance(value, dict):
        services = [{"actor": actor, "key": key} for key in (0, 1) for actor in (0, 1) if value[f"s{key}{actor}"]]
        subscribers = [{"actor": actor, "key": key} for key in (0, 1) for actor in (0, 1) if value[f"sub{key}{actor}"]]
        watched = [
            {"actor": actor, "role": role}
            for actor in (0, 1)
            for role, suffix in ((0, "Svc"), (1, "Sub"))
            if value[f"w{actor}{suffix}"]
        ]
        queued = [
            {"actor": actor, "role": role}
            for actor in (0, 1)
            for role, suffix in ((0, "Svc"), (1, "Sub"))
            if value[f"q{actor}{suffix}"]
        ]
        alive = [actor for actor in (0, 1) if value[f"alive{actor}"]]
        return {
            "alive": alive,
            "queued": sorted(queued, key=json.dumps),
            "running": value["running"],
            "services": sorted(services, key=json.dumps),
            "subscribers": sorted(subscribers, key=json.dumps),
            "watched": sorted(watched, key=json.dumps),
        }
    if field == "output" and isinstance(value, dict):
        slots = ((0, 0, "l00"), (0, 1, "l01"), (1, 0, "l10"), (1, 1, "l11"), (2, 0, "lq0"), (2, 1, "lq1"))
        listings = []
        for recipient, key, prefix in slots:
            if value[prefix]:
                instances = [actor for actor in (0, 1) if value[f"k{key}a{actor}"]]
                listings.append({"instances": instances, "key": key, "recipient": recipient})
        return {"acknowledged": value["acknowledged"], "listings": sorted(listings, key=json.dumps)}
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/local_receptionist_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/local_receptionist_traces.json",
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
                    "s11: watchedState.s11 or (key == 1 and actor == 1),\n"
                    "      }\n"
                    "      { state: updated, sent: notifyKeys(updated, key == 0, key == 1, true) }",
                    "s11: watchedState.s11 or (key == 1 and actor == 1),\n"
                    "      }\n"
                    "      { state: updated, sent: if (hasService(state, key, actor)) { ...silent, acknowledged: true } "
                    "else notifyKeys(updated, key == 0, key == 1, true) }",
                ),
            ),
            runs=("duplicateRegistrationTest",),
            violates=("registrationsNotifySubscribers", "register"),
        ),
        Mutant(
            "deregister_all_keys",
            (
                (
                    "val removed = {\n"
                    "        ...state,\n"
                    "        s00: state.s00 and not(key == 0 and actor == 0),\n"
                    "        s01: state.s01 and not(key == 0 and actor == 1),\n"
                    "        s10: state.s10 and not(key == 1 and actor == 0),\n"
                    "        s11: state.s11 and not(key == 1 and actor == 1),\n"
                    "      }",
                    "val removed = {\n"
                    "        ...state,\n"
                    "        s00: state.s00 and actor != 0,\n"
                    "        s01: state.s01 and actor != 1,\n"
                    "        s10: state.s10 and actor != 0,\n"
                    "        s11: state.s11 and actor != 1,\n"
                    "      }",
                ),
            ),
            runs=("deregisterOneKeyTest",),
        ),
        Mutant(
            "retain_terminated_service",
            (
                (
                    "val updated = {\n"
                    "        ...popped,\n"
                    "        s00: popped.s00 and actor != 0,\n"
                    "        s01: popped.s01 and actor != 1,\n"
                    "        s10: popped.s10 and actor != 0,\n"
                    "        s11: popped.s11 and actor != 1,\n"
                    "      }",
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
