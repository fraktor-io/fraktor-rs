// spec-kind: interface
// One ask with a deadline from outside the actor system, to a recipient that
// replies only when told to, and two recipients its result is piped to. Each
// action ends after what it sends has arrived; nobody waits on the ask.
// Pekko's pipeTo (PipeToSupport.scala L31-36) runs
// `future.andThen { case Success(r) => recipient ! r; case Failure(f) => recipient ! Status.Failure(f) }(executionContext)`,
// sending a successful result as it is and a failed one as Status.Failure,
// once, whenever the future completes, before or after the pipe, and
// dispatching every delivery (reply, failure, or timeout) on the execution
// context (dispatcher) rather than synchronously on the replying, calling, or
// observer thread (#164, #2609). An ask's future completes once: with the first
// reply (a normal value, Status.Success, or Status.Failure per
// AskSupport.scala L621-629), or with AskTimeoutException at its deadline,
// which the scheduler runs with nobody waiting (AskSupport.scala L727-745).
// Terminate ends the system of the asked recipient. The timeout rides on that
// system's scheduler (AskSupport.scala L379, L725), whose close drops it
// without running it (LightArrayRevolverScheduler.scala L188-210), so an ask
// that is pending then never expires, and a later reply still completes it
// (#1452). The recipients piped to live in another system whose dispatcher
// drains queued deliveries asynchronously (`Dispatch`).
module ask_pipe_timeout {
  import ask_types.* from "./ask_start_contract"

  type Action = Start | PipeFirst | PipeSecond | Reply | Fail | Expire | Look | Dispatch | Terminate
  type Piped = { piped: bool, queued: int, replies: int, failures: int }
  type PipeState = {
    outcome: Outcome,
    first: Piped,
    second: Piped,
    systemTerminated: bool,
    observerDeliveries: int,
  }

  var s: PipeState
  var lastAction: Action
  var terminatedWhilePending: bool

  pure val unpiped: Piped = { piped: false, queued: 0, replies: 0, failures: 0 }

  action init: bool = all {
    s' = {
      outcome: Pending,
      first: unpiped,
      second: unpiped,
      systemTerminated: false,
      observerDeliveries: 0,
    },
    lastAction' = Start,
    terminatedWhilePending' = false,
  }

  action transition(updated: PipeState, label: Action): bool = all {
    s' = updated,
    lastAction' = label,
    terminatedWhilePending' = terminatedWhilePending,
  }

  pure def isFailureOutcome(outcome: Outcome): bool =
    outcome == Failed or outcome == TimedOut

  // What a recipient gets when the ask completes with `outcome`.
  // Every delivery (reply, failure, or timeout) is queued on the dispatcher
  // (`queued`), never run synchronously on the replying, calling, or observer
  // thread (#164, #2609).
  pure def deliver(p: Piped, outcome: Outcome): Piped =
    if (outcome == Replied) { ...p, queued: p.queued + 1 }
    else if (outcome == Failed) { ...p, queued: p.queued + 1 }
    else if (outcome == TimedOut) { ...p, queued: p.queued + 1 }
    else p

  // Drains queued deliveries on the dispatcher.
  pure def drain(p: Piped, outcome: Outcome): Piped =
    if (outcome == Replied) { ...p, replies: p.replies + p.queued, queued: 0 }
    else if (isFailureOutcome(outcome)) { ...p, failures: p.failures + p.queued, queued: 0 }
    else p

  // A pipe to a completed ask queues its result on the dispatcher.
  pure def pipe(p: Piped, outcome: Outcome): Piped =
    if (p.piped) p
    else if (outcome == Pending) { ...p, piped: true }
    else deliver({ ...p, piped: true }, outcome)

  // The ask completes once; the recipients piped to before it get the result.
  pure def complete(r: PipeState, outcome: Outcome): PipeState =
    if (r.outcome != Pending) r
    else {
      ...r,
      outcome: outcome,
      first: if (r.first.piped) deliver(r.first, outcome) else r.first,
      second: if (r.second.piped) deliver(r.second, outcome) else r.second,
    }

  action pipeFirst: bool = all { not(s.first.piped), transition({ ...s, first: pipe(s.first, s.outcome) }, PipeFirst) }
  action pipeSecond: bool = all { not(s.second.piped), transition({ ...s, second: pipe(s.second, s.outcome) }, PipeSecond) }
  action reply: bool = transition(complete(s, Replied), Reply)
  action failReply: bool = transition(complete(s, Failed), Fail)
  // Once the asked recipient's system has terminated, its scheduler no longer
  // runs the timeout.
  action expire: bool = all {
    s.outcome != TimedOut,
    transition(if (s.systemTerminated) s else complete(s, TimedOut), Expire),
  }
  // An observer (`is_completed`, `poll`, `try_await_result`) looks at the ask
  // after the clock has passed the deadline, before the asked system's
  // scheduler ticks: a look never expires the ask (#2475). Only the scheduler
  // of the asked recipient's system ends the ask at its deadline.
  action look: bool = all {
    s.outcome != TimedOut,
    transition(s, Look),
  }
  // The dispatcher runs all queued deliveries.
  action dispatch: bool =
    transition({ ...s, first: drain(s.first, s.outcome), second: drain(s.second, s.outcome) }, Dispatch)
  action terminate: bool = all {
    not(s.systemTerminated),
    s' = { ...s, systemTerminated: true },
    lastAction' = Terminate,
    terminatedWhilePending' = (s.outcome == Pending),
  }
  action step: bool = any { pipeFirst, pipeSecond, reply, failReply, expire, look, dispatch, terminate }

  // Each piped recipient gets exactly one message once the ask has completed:
  // a failure (delivered or queued on the dispatcher) when the ask failed with
  // Status.Failure or timed out, and a reply (delivered or queued) when it succeeded.
  pure def received(p: Piped, outcome: Outcome): bool = all {
    p.replies + p.failures + p.queued == (if (p.piped and outcome != Pending) 1 else 0),
    p.failures + (if (isFailureOutcome(outcome)) p.queued else 0) == (if (p.piped and isFailureOutcome(outcome)) 1 else 0),
    p.replies + (if (outcome == Replied) p.queued else 0) == (if (p.piped and outcome == Replied) 1 else 0),
  }

  val deliveryConsistency: bool =
    received(s.first, s.outcome) and received(s.second, s.outcome) and s.observerDeliveries == 0

  // A deadline that had not fired before the asked recipient's system
  // terminated must never complete the ask as TimedOut afterwards (#129).
  val noExpiryAfterTermination: bool =
    not(terminatedWhilePending and s.outcome == TimedOut)

  // The outcomes of an ask that has started and sent its question. ask_start
  // and explicit_ask have the others.
  pure def reaches(outcome: Outcome): bool =
    match outcome {
      | NotAsked => false
      | Pending => true
      | Replied => true
      | RepliedInFactory => false
      | Failed => true
      | RecipientTerminated => false
      | NotSent => false
      | TimedOut => true
      | TimedOutUnnamed => false
      | Refused => false
      | FactoryPanicked => false
      | NoReplyRecipient => false
      | UnsupportedRecipient => false
    }

  val invariant: bool = reaches(s.outcome) and deliveryConsistency and noExpiryAfterTermination

  // Broken transitions (not connected to `step`) for negative control tests.
  pure def brokenComplete(r: PipeState, outcome: Outcome): PipeState = {
    ...r,
    outcome: outcome,
    first: if (r.first.piped) deliver(r.first, outcome) else r.first,
    second: if (r.second.piped) deliver(r.second, outcome) else r.second,
  }

  action bugDoubleCompleteReply: bool = transition(brokenComplete(s, Replied), Reply)
  action bugExpireAfterFailure: bool = transition(brokenComplete(s, TimedOut), Expire)
  action bugExpireAfterTerminate: bool = all {
    s.outcome != TimedOut,
    transition(complete(s, TimedOut), Expire),
  }
  action bugFailDropsPiped: bool = transition({ ...s, outcome: Failed }, Fail)
  action bugPipeAfterFailSilent: bool = all {
    not(s.first.piped),
    transition({ ...s, first: { ...s.first, piped: true } }, PipeFirst),
  }
  action bugFailDeliveredAsReply: bool =
    transition({
      ...s,
      outcome: Failed,
      first: if (s.first.piped) { ...s.first, replies: s.first.replies + 1 } else s.first,
      second: if (s.second.piped) { ...s.second, replies: s.second.replies + 1 } else s.second,
    }, Fail)
  action bugLookDeliversOnObserver: bool = all {
    s.outcome == Pending,
    not(s.systemTerminated),
    transition({
      ...s,
      outcome: TimedOut,
      first: if (s.first.piped) { ...s.first, failures: s.first.failures + 1 } else s.first,
      second: if (s.second.piped) { ...s.second, failures: s.second.failures + 1 } else s.second,
      observerDeliveries: s.observerDeliveries
        + (if (s.first.piped) 1 else 0)
        + (if (s.second.piped) 1 else 0),
    }, Look),
  }
  action bugReplyDeliversOnReplier: bool = all {
    s.outcome == Pending,
    transition({
      ...s,
      outcome: Replied,
      first: if (s.first.piped) { ...s.first, replies: s.first.replies + 1 } else s.first,
      second: if (s.second.piped) { ...s.second, replies: s.second.replies + 1 } else s.second,
      observerDeliveries: s.observerDeliveries
        + (if (s.first.piped) 1 else 0)
        + (if (s.second.piped) 1 else 0),
    }, Reply),
  }
  action bugPipeAfterReplyDeliversInline: bool = all {
    not(s.first.piped),
    s.outcome == Replied,
    transition({
      ...s,
      first: { ...s.first, piped: true, replies: s.first.replies + 1 },
      observerDeliveries: s.observerDeliveries + 1,
    }, PipeFirst),
  }

  run pipeThenExpireTest = init
    .then(pipeFirst).expect(s.outcome == Pending and s.first.failures == 0 and s.first.queued == 0 and invariant)
    .then(expire).expect(s.outcome == TimedOut and s.first.queued == 1 and s.first.failures == 0 and invariant)
    .then(dispatch).expect(s.outcome == TimedOut and s.first.queued == 0 and s.first.failures == 1 and invariant)
    .then(pipeSecond).expect(s.second.queued == 1 and s.second.failures == 0 and invariant)
    .then(dispatch).expect(s.second.queued == 0 and s.second.failures == 1 and invariant)
    .then(reply).expect(s.outcome == TimedOut and s.first.replies == 0 and s.second.replies == 0 and invariant)

  run expireThenPipeTest = init
    .then(expire).expect(s.outcome == TimedOut and invariant)
    .then(pipeFirst).expect(s.first.queued == 1 and s.first.failures == 0 and invariant)
    .then(dispatch).expect(s.first.queued == 0 and s.first.failures == 1 and invariant)

  run pipeThenLookThenDispatchTest = init
    .then(pipeFirst).expect(s.outcome == Pending and s.first.queued == 0 and invariant)
    .then(look).expect(s.outcome == Pending and s.first.queued == 0 and s.first.failures == 0 and s.observerDeliveries == 0 and invariant)
    .then(expire).expect(s.outcome == TimedOut and s.first.queued == 1 and s.first.failures == 0 and s.observerDeliveries == 0 and invariant)
    .then(dispatch).expect(s.outcome == TimedOut and s.first.queued == 0 and s.first.failures == 1 and s.observerDeliveries == 0 and invariant)

  run lookThenPipeThenDispatchTest = init
    .then(look).expect(s.outcome == Pending and s.observerDeliveries == 0 and invariant)
    .then(expire).expect(s.outcome == TimedOut and s.observerDeliveries == 0 and invariant)
    .then(pipeFirst).expect(s.first.queued == 1 and s.first.failures == 0 and invariant)
    .then(dispatch).expect(s.first.queued == 0 and s.first.failures == 1 and invariant)

  run replyThenExpireTest = init
    .then(pipeFirst)
    .then(reply).expect(s.outcome == Replied and s.first.queued == 1 and s.first.replies == 0 and invariant)
    .then(dispatch).expect(s.outcome == Replied and s.first.queued == 0 and s.first.replies == 1 and invariant)
    .then(expire).expect(s.outcome == Replied and s.first.failures == 0 and s.first.queued == 0 and invariant)
    .then(pipeSecond).expect(s.second.queued == 1 and s.second.replies == 0 and invariant)
    .then(dispatch).expect(s.second.queued == 0 and s.second.replies == 1 and s.second.failures == 0 and invariant)

  run expireThenReplyTest = init
    .then(pipeFirst)
    .then(expire).expect(s.first.queued == 1 and invariant)
    .then(dispatch).expect(s.first.failures == 1 and invariant)
    .then(reply).expect(s.outcome == TimedOut and s.first.replies == 0 and s.first.failures == 1 and invariant)

  run terminateThenExpireTest = init
    .then(pipeFirst)
    .then(terminate).expect(s.outcome == Pending and s.systemTerminated and terminatedWhilePending and invariant)
    .then(expire).expect(s.outcome == Pending and s.first.failures == 0 and s.first.queued == 0 and noExpiryAfterTermination and invariant)
    .then(reply).expect(s.outcome == Replied and s.first.queued == 1 and noExpiryAfterTermination and invariant)
    .then(dispatch).expect(s.outcome == Replied and s.first.replies == 1 and noExpiryAfterTermination and invariant)
    .then(pipeSecond).expect(s.second.queued == 1 and s.second.failures == 0 and invariant)
    .then(dispatch).expect(s.second.replies == 1 and s.second.failures == 0 and invariant)

  run expireThenTerminateTest = init
    .then(pipeFirst)
    .then(expire).expect(s.outcome == TimedOut and s.first.queued == 1 and invariant)
    .then(dispatch).expect(s.outcome == TimedOut and s.first.failures == 1 and invariant)
    .then(terminate).expect(
      s.outcome == TimedOut and s.first.failures == 1 and not(terminatedWhilePending) and noExpiryAfterTermination and invariant
    )
    .then(reply).expect(s.outcome == TimedOut and s.first.replies == 0 and invariant)

  run pipeThenFailTest = init
    .then(pipeFirst).expect(s.outcome == Pending and s.first.failures == 0 and invariant)
    .then(failReply).expect(s.outcome == Failed and s.first.queued == 1 and s.first.failures == 0 and s.first.replies == 0 and invariant)
    .then(dispatch).expect(s.outcome == Failed and s.first.queued == 0 and s.first.failures == 1 and s.first.replies == 0 and invariant)
    .then(pipeSecond).expect(s.second.queued == 1 and s.second.failures == 0 and s.second.replies == 0 and invariant)
    .then(dispatch).expect(s.second.queued == 0 and s.second.failures == 1 and s.second.replies == 0 and invariant)
    .then(expire).expect(s.outcome == Failed and s.first.failures == 1 and s.second.failures == 1 and invariant)
    .then(reply).expect(s.outcome == Failed and s.first.replies == 0 and s.second.replies == 0 and invariant)

  run failThenPipeTest = init
    .then(failReply).expect(s.outcome == Failed and invariant)
    .then(pipeFirst).expect(s.first.queued == 1 and s.first.failures == 0 and s.first.replies == 0 and invariant)
    .then(dispatch).expect(s.first.queued == 0 and s.first.failures == 1 and s.first.replies == 0 and invariant)
    .then(expire).expect(s.outcome == Failed and s.first.failures == 1 and invariant)

  run terminateThenFailTest = init
    .then(pipeFirst)
    .then(terminate).expect(s.outcome == Pending and s.systemTerminated and invariant)
    .then(expire).expect(s.outcome == Pending and s.first.failures == 0 and invariant)
    .then(failReply).expect(s.outcome == Failed and s.first.queued == 1 and s.first.replies == 0 and invariant)
    .then(dispatch).expect(s.outcome == Failed and s.first.failures == 1 and s.first.replies == 0 and invariant)
    .then(pipeSecond).expect(s.second.queued == 1 and s.second.replies == 0 and invariant)
    .then(dispatch).expect(s.second.failures == 1 and s.second.replies == 0 and invariant)

  // Negative controls (#1863, #164, #2609): broken transitions must violate `invariant`.
  run doubleCompleteReplyViolatesInvariantTest = init
    .then(pipeFirst)
    .then(reply).expect(s.outcome == Replied and s.first.queued == 1 and invariant)
    .then(dispatch).expect(s.outcome == Replied and s.first.replies == 1 and invariant)
    .then(bugDoubleCompleteReply).expect(s.first.replies == 1 and s.first.queued == 1 and not(invariant))

  run replyAfterTimeoutViolatesInvariantTest = init
    .then(pipeFirst)
    .then(expire).expect(s.outcome == TimedOut and s.first.queued == 1 and invariant)
    .then(dispatch).expect(s.outcome == TimedOut and s.first.failures == 1 and invariant)
    .then(bugDoubleCompleteReply).expect(s.first.queued == 1 and s.first.failures == 1 and not(invariant))

  run expireAfterFailViolatesInvariantTest = init
    .then(pipeFirst)
    .then(failReply).expect(s.outcome == Failed and s.first.queued == 1 and invariant)
    .then(dispatch).expect(s.outcome == Failed and s.first.failures == 1 and invariant)
    .then(bugExpireAfterFailure).expect(s.first.failures == 1 and s.first.queued == 1 and not(invariant))

  run failDropsPipedViolatesInvariantTest = init
    .then(pipeFirst)
    .then(bugFailDropsPiped).expect(s.outcome == Failed and s.first.queued == 0 and s.first.failures == 0 and not(invariant))

  run pipeAfterFailSilentViolatesInvariantTest = init
    .then(failReply).expect(s.outcome == Failed and invariant)
    .then(bugPipeAfterFailSilent).expect(s.outcome == Failed and s.first.piped and s.first.queued == 0 and s.first.failures == 0 and not(invariant))

  run failDeliveredAsReplyViolatesInvariantTest = init
    .then(pipeFirst)
    .then(bugFailDeliveredAsReply).expect(s.outcome == Failed and s.first.replies == 1 and s.first.failures == 0 and not(invariant))

  run lookDeliversOnObserverViolatesInvariantTest = init
    .then(pipeFirst)
    .then(bugLookDeliversOnObserver).expect(s.outcome == TimedOut and s.observerDeliveries == 1 and not(invariant))

  run replyDeliversOnReplierViolatesInvariantTest = init
    .then(pipeFirst)
    .then(bugReplyDeliversOnReplier).expect(s.outcome == Replied and s.first.replies == 1 and s.observerDeliveries == 1 and not(invariant))

  run pipeAfterReplyDeliversInlineViolatesInvariantTest = init
    .then(reply).expect(s.outcome == Replied and invariant)
    .then(bugPipeAfterReplyDeliversInline).expect(s.outcome == Replied and s.first.replies == 1 and s.observerDeliveries == 1 and not(invariant))

  // Negative control (#129): firing an unelapsed deadline after termination
  // must violate `noExpiryAfterTermination` (and therefore `invariant`).
  run expireAfterTerminateViolatesInvariantTest = init
    .then(pipeFirst)
    .then(terminate).expect(s.outcome == Pending and s.systemTerminated and terminatedWhilePending and invariant)
    .then(bugExpireAfterTerminate).expect(
      s.outcome == TimedOut and s.first.queued == 1 and s.first.failures == 0 and not(noExpiryAfterTermination) and not(invariant)
    )
}
