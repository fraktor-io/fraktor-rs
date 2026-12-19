// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Pekko v2.0.0 `ActorSystemAdapter.scala:128-136` installs stop supervision
// with rethrowTypedFailure = false. `Supervision.scala:100-119,162-170` logs
// the failure; `ActorAdapter.scala:168-176` stops the actor. The original
// `ClassicSupervisingTypedSpec.scala:143-150` observes PostStop and termination.
//
// One actor and one receive failure. Each step drains the runtime to observe
// the outcome. The failure step also allows a message queued behind the
// failed receive. `AbstractDispatcher.scala:279-285` swaps in the dead letter
// mailbox and drains the old one. `Mailboxes.scala:69-72` preserves the
// message and recipient in the dead letter. Each receive runs to completion
// without scheduling callbacks or making reentrant calls.
module system_actor_supervision {
  type State = {
    phase: str,
    signals: List[str],
    errorLogs: List[str],
    sent: List[str],
    received: List[str],
    deadLetters: List[str],
  }

  var state: State

  pure def stopsOnFailure: bool = true

  action init = state' = {
    phase: "absent",
    signals: List(),
    errorLogs: List(),
    sent: List(),
    received: List(),
    deadLetters: List(),
  }

  action startSystemActor = all {
    state.phase == "absent",
    state' = { ...state, phase: "running", sent: List("before"), received: List("before") },
  }

  action failSystemActor(queued: bool): bool = {
    val sent = if (queued) state.sent.append("queued") else state.sent
    all {
      state.phase == "running",
      state.signals == List(),
      state' = if (stopsOnFailure)
        { ...state, phase: "stopped", signals: List("post-stop"), errorLogs: List("stop-supervisor"),
          sent: sent, deadLetters: if (queued) List("queued") else List() }
      else
        { ...state, signals: List("pre-restart"), errorLogs: List("system-guardian"),
          sent: sent, received: sent },
    }
  }

  action sendAfterFailure = all {
    state.signals != List(),
    state' = if (state.phase == "stopped")
      { ...state, sent: state.sent.append("after"), deadLetters: state.deadLetters.append("after") }
    else
      { ...state, sent: state.sent.append("after"), received: state.received.append("after") },
  }

  action step = any {
    startSystemActor,
    nondet queued = oneOf(Set(false, true))
    failSystemActor(queued),
    sendAfterFailure,
  }

  val failedSystemActorStops = (state.signals != List()) implies all {
    state.phase == "stopped",
    state.signals == List("post-stop"),
    state.errorLogs == List("stop-supervisor"),
  }

  val onlyHealthyMessageReceived = (state.phase != "absent") implies state.received == List("before")

  val eachPingHasOneDestination = state.received.concat(state.deadLetters) == state.sent

  val invariant = all { failedSystemActorStops, onlyHealthyMessageReceived, eachPingHasOneDestination }

  run laterMessageBecomesDeadLetterTest =
    init
      .then(startSystemActor)
      .then(failSystemActor(false))
      .then(sendAfterFailure)
      .expect(invariant and state.deadLetters == List("after"))

  run queuedMessageAlsoBecomesDeadLetterTest =
    init
      .then(startSystemActor)
      .then(failSystemActor(true))
      .then(sendAfterFailure)
      .expect(invariant and state.deadLetters == List("queued", "after"))
}
