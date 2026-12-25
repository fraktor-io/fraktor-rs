# SPDX-License-Identifier: Apache-2.0
"""TokioSpawner spawn, spawn_blocking, and detached_dropper boundary."""

from quint_fixtures import Fixture


def observed_state(_field, state):
    return {
        "asyncTask": state["asyncTask"]["tag"],
        "blockingTask": state["blockingTask"]["tag"],
        "blockingOnWorker": state["blockingOnWorker"],
        "dropper": state["dropper"]["tag"],
        "dropperReturned": state["dropperReturned"],
        "dropOnWorker": state["dropOnWorker"],
        "dropHasRuntimeContext": state["dropHasRuntimeContext"],
        "workerTaskReplied": state["workerTaskReplied"],
    }


FIXTURE = Fixture(
    spec="crates/actor/adaptor-tokio/specs/interface/tokio_spawner_contract.qnt",
    out="crates/actor/adaptor-tokio/tests/tokio_spawner_traces.json",
    runs=(
        "spawnAndBlockingOffWorkerTest",
        "spawnCancelAndPanicTest",
        "spawnPanicTest",
        "detachedDropperCompletesOffWorkerWithContextTest",
        "dropInlineOnWorkerControlTest",
        "dropWithoutHandleEnterControlTest",
        "blockingOnWorkerControlTest",
    ),
    fields=("s",),
    project=observed_state,
)
