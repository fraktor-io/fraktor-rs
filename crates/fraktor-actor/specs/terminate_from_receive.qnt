// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// `terminate()` called from an actor's `receive` (#708), read from Pekko
// v2.0.0 only.
//
// `terminate()` sets `terminating` and calls `finalTerminate()`, which only
// stops the user guardian (`ActorSystem.scala:1120-1148`). The guardian's
// stop reaches each actor as a `Terminate` system message, which its mailbox
// handles after the current message (`dispatch/Mailbox.scala:287-290`). So
// the `receive` that called `terminate()` goes on and returns, the actor's
// `postStop` runs after that, and `whenTerminated` completes once, after the
// actor has stopped (`ActorRefProvider.scala:464-468`).
//
// One actor is alive. `log` is what an observer sees, in order: the start of
// the `receive`, the `terminate()` call with whether `whenTerminated` was
// already complete, the return of the `receive`, the `postStop`, and the
// completion of `whenTerminated`.
module terminate_from_receive {
  var phase: str
  var requested: bool
  var postStops: int
  var completed: bool
  var log: List[str]

  action init = all {
    phase' = "idle", requested' = false, postStops' = 0, completed' = false, log' = [],
  }

  action deliver = all {
    phase == "idle", not(requested),
    phase' = "receiving", log' = log.append("receive"),
    requested' = requested, postStops' = postStops, completed' = completed,
  }

  action callTerminate = all {
    phase == "receiving", not(requested),
    requested' = true,
    log' = log.append(if (completed) "terminate:completed" else "terminate:pending"),
    phase' = phase, postStops' = postStops, completed' = completed,
  }

  action returnFromReceive = all {
    phase == "receiving",
    phase' = "returned", log' = log.append("receiveReturns"),
    requested' = requested, postStops' = postStops, completed' = completed,
  }

  // The `Terminate` waits for the current message.
  action stopActor = all {
    requested, phase != "receiving", postStops == 0,
    postStops' = 1, log' = log.append("postStop"),
    phase' = phase, requested' = requested, completed' = completed,
  }

  action complete = all {
    requested, postStops == 1, not(completed),
    completed' = true, log' = log.append("terminated"),
    phase' = phase, requested' = requested, postStops' = postStops,
  }

  action step = any {
    deliver,
    callTerminate,
    returnFromReceive,
    stopActor,
    complete,
    all {
      phase == "returned",
      not(requested) or completed,
      phase' = phase,
      requested' = requested,
      postStops' = postStops,
      completed' = completed,
      log' = log,
    },
  }

  def seen(e: str): bool = log.indices().exists(i => log[i] == e)
  def before(a: str, b: str): bool =
    log.indices().forall(j => log[j] == b implies log.indices().exists(i => i < j and log[i] == a))

  val invariant = all {
    postStops <= 1,
    completed implies postStops == 1,
    not(seen("terminate:completed")),
    before("receiveReturns", "postStop"),
    before("postStop", "terminated"),
    log.indices().forall(i => log.indices().forall(j => j < i implies log[j] != log[i])),
  }

  run terminateFromReceiveTest = init.then(deliver).then(callTerminate).then(returnFromReceive)
    .then(stopActor).then(complete)
    .expect(log == ["receive", "terminate:pending", "receiveReturns", "postStop", "terminated"] and invariant)
}
