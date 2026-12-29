"""The fixture of crates/actor-testkit/bundle/specs/interface/test_actor_auto_pilot_contract.qnt (#1548)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/actor-testkit/bundle/specs/interface/test_actor_auto_pilot_contract.qnt",
    out="crates/actor-testkit/bundle/tests/test_actor_auto_pilot_traces.json",
    runs=(
        "haveAnAutoPilotTest",
        "replaceAutoPilotTest",
        "pilotRunsBeforeIgnoreFilterTest",
        "pilotSelfSendReentrancyTest",
        "stopAfterSelfSendTest",
        "stopWhileFollowupPendingTest",
        "stopProbeDropsActivePilotTest",
    ),
    fields=(
        "running",
        "pilotKind",
        "queued",
        "forwardedA",
        "forwardedB",
        "installedPilots",
        "droppedPilots",
        "pendingFollowups",
        "deadLettered",
    ),
    project=project,
    mutants=(
        # Negative control 1: pilot continues running after returning NoAutoPilot.
        Mutant(
            "continues_after_no_auto_pilot",
            (
                (
                    "    pilotKind' = PILOT_NONE,\n    droppedPilots' = droppedPilots + 1,",
                    "    pilotKind' = pilotKind,\n    droppedPilots' = droppedPilots,",
                ),
            ),
            runs=("haveAnAutoPilotTest",),
        ),
        # Negative control 2: active pilot suppresses queueing of the handled message.
        Mutant(
            "pilot_suppresses_queue",
            (
                (
                    "      queued' = if (ignored) queued else queued.append(payload),",
                    "      queued' = if (ignored or pilotKind != PILOT_NONE) queued else queued.append(payload),",
                ),
            ),
            runs=("haveAnAutoPilotTest", "pilotRunsBeforeIgnoreFilterTest"),
        ),
        # Negative control 3: replacing a pilot keeps the old pilot instead of installing the new one.
        Mutant(
            "replace_keeps_old_pilot",
            (("      pilotKind' = kind,", "      pilotKind' = if (hadPilot) pilotKind else kind,"),),
            runs=("replaceAutoPilotTest",),
        ),
        # Negative control 4: a stop from the test thread leaves the follow-up
        # unforwarded and sends it to dead letters, although the sender's tell
        # returns after the follow-up's turn.
        Mutant(
            "self_send_unforwarded_on_stop",
            (
                (
                    '      queued\' = queued.append("trigger-self").append("self-followup"),',
                    '      queued\' = queued.append("trigger-self"),',
                ),
                (
                    '      forwardedA\' = if (pilotKind == PILOT_A) forwardedA.append("trigger-self").append("self-followup") else forwardedA,',
                    '      forwardedA\' = if (pilotKind == PILOT_A) forwardedA.append("trigger-self") else forwardedA,',
                ),
                (
                    '      forwardedB\' = if (pilotKind == PILOT_B) forwardedB.append("trigger-self").append("self-followup") else forwardedB,',
                    '      forwardedB\' = if (pilotKind == PILOT_B) forwardedB.append("trigger-self") else forwardedB,',
                ),
                (
                    "      pendingFollowups' = pendingFollowups,\n"
                    "      selfSendHeld' = false,\n"
                    "      stopRequested' = stopRequested,\n"
                    "      deadLettered' = deadLettered,\n"
                    "      ops' = ops + 1,\n"
                    "    }\n"
                    "  }\n"
                    "\n"
                    "  // The same self-send",
                    "      pendingFollowups' = 1,\n"
                    "      selfSendHeld' = false,\n"
                    "      stopRequested' = stopRequested,\n"
                    "      deadLettered' = deadLettered,\n"
                    "      ops' = ops + 1,\n"
                    "    }\n"
                    "  }\n"
                    "\n"
                    "  // The same self-send",
                ),
                (
                    "    running,\n    quiescent,\n    ops < 7,\n    val hadPilot",
                    "    running,\n    not(stopRequested),\n    ops < 7,\n    val hadPilot",
                ),
                (
                    "      pendingFollowups' = pendingFollowups,\n"
                    "      selfSendHeld' = selfSendHeld,\n"
                    "      stopRequested' = stopRequested,\n"
                    "      deadLettered' = deadLettered,\n"
                    "      ops' = ops + 1,\n"
                    "    }\n"
                    "  }\n"
                    "\n"
                    "  // A message sent to the stopped probe",
                    "      pendingFollowups' = 0,\n"
                    "      selfSendHeld' = selfSendHeld,\n"
                    "      stopRequested' = stopRequested,\n"
                    '      deadLettered\' = if (pendingFollowups > 0) deadLettered.append("self-followup") else deadLettered,\n'
                    "      ops' = ops + 1,\n"
                    "    }\n"
                    "  }\n"
                    "\n"
                    "  // A message sent to the stopped probe",
                ),
            ),
            runs=("stopAfterSelfSendTest",),
            violates=("pendingOnlyAfterHeldSelfSend", "sendTriggerSelfMessage"),
        ),
        # Negative control 5: the stop that reaches the probe keeps its pilot.
        Mutant(
            "stop_keeps_pilot",
            (
                (
                    "      droppedPilots' = droppedPilots + activePilots,\n      pilotKind' = PILOT_NONE,",
                    "      droppedPilots' = droppedPilots,\n      pilotKind' = pilotKind,",
                ),
            ),
            runs=("stopWhileFollowupPendingTest",),
        ),
    ),
)
