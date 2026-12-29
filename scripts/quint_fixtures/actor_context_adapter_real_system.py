"""The fixture of crates/actor-typed/kernel/specs/interface/actor_context_adapter_real_system_contract.qnt (#1942)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(_field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/actor_context_adapter_real_system_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/actor_context_adapter_real_system_traces.json",
    runs=(
        "adapterReplaceAndUnhandledTest",
        "adapterDeadLetterAfterStopTest",
        "spawnedAdapterStopRedirectsToDeadLettersTest",
        "askReplyTimeoutAndImmediateFailuresTest",
        "crossSystemAskLiveAndTerminatedTest",
    ),
    fields=(
        "actorAlive",
        "sharedRefCreated",
        "spawnedAdapterAlive",
        "lastAdapted",
        "unhandledCount",
        "deadLetterCount",
        "askCount",
        "deliveredReplies",
        "deliveredTimeouts",
        "immediateFailures",
        "zeroRequests",
        "ignoredLateCompletions",
        "lastClass",
        "lastAskId",
    ),
    project=project,
    mutants=(
        Mutant(
            "omits_zero_request",
            (("zeroRequests' = zeroRequests + 1,", "zeroRequests' = zeroRequests,"),),
            runs=("askReplyTimeoutAndImmediateFailuresTest",),
            violates=("failedAsksStillSend", "askZeroTimeout"),
        ),
        # A broken registration that keeps the first adapter instead of replacing it.
        Mutant(
            "keeps_first_adapter",
            (
                (
                    'adapterA\' = if (cls == "A") nextFnId else adapterA,',
                    'adapterA\' = if (cls == "A" and adapterA == 0) nextFnId else adapterA,',
                ),
            ),
            runs=("adapterReplaceAndUnhandledTest",),
        ),
        # A broken ask that delivers a second reply even after completion.
        Mutant(
            "delivers_late_completion",
            (
                (
                    "deliveredReplies' = deliveredReplies,\n    deliveredTimeouts' = deliveredTimeouts,\n    immediateFailures' = immediateFailures,\n    ignoredLateCompletions' = ignoredLateCompletions + 1,",
                    "deliveredReplies' = deliveredReplies + 1,\n    deliveredTimeouts' = deliveredTimeouts,\n    immediateFailures' = immediateFailures,\n    ignoredLateCompletions' = ignoredLateCompletions,",
                ),
            ),
            runs=("askReplyTimeoutAndImmediateFailuresTest",),
            violates=("askOneShotConsistent", "ignoreLateCompletion"),
        ),
        # A broken stop_child that leaves a spawned adapter FunctionRef alive (#2010).
        Mutant(
            "stop_adapter_keeps_adapting",
            (
                (
                    "  action stopAdapter: bool = all {\n"
                    "    actorAlive,\n"
                    "    spawnedAdapterAlive,\n"
                    "    actorAlive' = actorAlive,\n"
                    "    adapterA' = adapterA,\n"
                    "    adapterB' = adapterB,\n"
                    "    sharedRefCreated' = sharedRefCreated,\n"
                    "    spawnedAdapterVersion' = spawnedAdapterVersion,\n"
                    "    spawnedAdapterAlive' = false,",
                    "  action stopAdapter: bool = all {\n"
                    "    actorAlive,\n"
                    "    spawnedAdapterAlive,\n"
                    "    actorAlive' = actorAlive,\n"
                    "    adapterA' = adapterA,\n"
                    "    adapterB' = adapterB,\n"
                    "    sharedRefCreated' = sharedRefCreated,\n"
                    "    spawnedAdapterVersion' = spawnedAdapterVersion,\n"
                    "    spawnedAdapterAlive' = true,",
                ),
            ),
            runs=("spawnedAdapterStopRedirectsToDeadLettersTest",),
        ),
        # A broken cross-system ask that checks the caller's local table and fails immediately (#2010).
        Mutant(
            "remote_ask_fails_immediately",
            (
                (
                    "  action askRemoteLive: bool = all {\n"
                    "    actorAlive,\n"
                    "    askCount < MaxAsks,\n"
                    "    val id = askCount + 1\n"
                    "    all {\n"
                    "      ask1' = if (id == 1) 1 else ask1,\n"
                    "      ask2' = if (id == 2) 1 else ask2,\n"
                    "      ask3' = if (id == 3) 1 else ask3,\n"
                    "      askCount' = id,\n"
                    "      deliveredReplies' = deliveredReplies,\n"
                    "      deliveredTimeouts' = deliveredTimeouts,\n"
                    "      immediateFailures' = immediateFailures,\n"
                    "      ignoredLateCompletions' = ignoredLateCompletions,\n"
                    "      zeroRequests' = zeroRequests,\n"
                    "      terminatedRequests' = terminatedRequests,\n"
                    '      lastClass\' = "",\n'
                    "      lastAskId' = id,\n"
                    "      keepAdapters,\n"
                    "    }\n"
                    "  }",
                    "  action askRemoteLive: bool = all {\n"
                    "    actorAlive,\n"
                    "    askCount < MaxAsks,\n"
                    "    ask1' = ask1,\n"
                    "    ask2' = ask2,\n"
                    "    ask3' = ask3,\n"
                    "    askCount' = askCount,\n"
                    "    deliveredReplies' = deliveredReplies,\n"
                    "    deliveredTimeouts' = deliveredTimeouts,\n"
                    "    immediateFailures' = immediateFailures + 1,\n"
                    "    ignoredLateCompletions' = ignoredLateCompletions,\n"
                    "    zeroRequests' = zeroRequests,\n"
                    "    terminatedRequests' = terminatedRequests,\n"
                    '    lastClass\' = "",\n'
                    "    lastAskId' = 0,\n"
                    "    keepAdapters,\n"
                    "  }",
                ),
            ),
            runs=("crossSystemAskDispatchTest",),
        ),
    ),
)
