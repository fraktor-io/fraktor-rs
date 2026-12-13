// One ask with a deadline from outside the actor system, to a recipient that
// replies only when told to, and two recipients its result is piped to. Each
// action ends after what it sends has arrived; nobody waits on the ask.
// Pekko's pipeTo (PipeToSupport.scala L32-35) sends a successful result as it
// is and a failed one as Status.Failure, once, whenever the future completes,
// before or after the pipe. An ask's future completes once: with the first
// reply (a normal value, Status.Success, or Status.Failure per
// AskSupport.scala L621-629), or with AskTimeoutException at its deadline,
// which the scheduler runs with nobody waiting (AskSupport.scala L727-745).
// Terminate ends the system of the asked recipient. The timeout rides on that
// system's scheduler (AskSupport.scala L379, L725), whose close drops it
// without running it (LightArrayRevolverScheduler.scala L188-210), so an ask
// that is pending then never expires, and a later reply still completes it
// (#1452). The recipients piped to live in another system.
module ask_pipe_timeout {
  type Outcome = Pending | Replied | Failed | TimedOut
  type Action = Start | PipeFirst | PipeSecond | Reply | Fail | Expire | Terminate
  type Piped = { piped: bool, replies: int, failures: int }
  type PipeState = { outcome: Outcome, first: Piped, second: Piped, systemTerminated: bool }

  var s: PipeState
  var lastAction: Action

  pure val unpiped: Piped = { piped: false, replies: 0, failures: 0 }

  action init: bool = all {
    s' = { outcome: Pending, first: unpiped, second: unpiped, systemTerminated: false },
    lastAction' = Start,
  }

  action transition(updated: PipeState, label: Action): bool = all {
    s' = updated,
    lastAction' = label,
  }

  pure def isFailureOutcome(outcome: Outcome): bool =
    outcome == Failed or outcome == TimedOut

  // What a recipient gets when the ask completes with `outcome`.
  pure def deliver(p: Piped, outcome: Outcome): Piped =
    if (outcome == Replied) { ...p, replies: p.replies + 1 }
    else if (isFailureOutcome(outcome)) { ...p, failures: p.failures + 1 }
    else p

  // A pipe to a completed ask sends its result at once.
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
  action terminate: bool = all { not(s.systemTerminated), transition({ ...s, systemTerminated: true }, Terminate) }
  action step: bool = any { pipeFirst, pipeSecond, reply, failReply, expire, terminate }

  // Each piped recipient gets exactly one message once the ask has completed:
  // a failure when the ask failed with Status.Failure or timed out, and a
  // reply when it succeeded.
  pure def received(p: Piped, outcome: Outcome): bool = all {
    p.replies + p.failures == (if (p.piped and outcome != Pending) 1 else 0),
    p.failures == (if (p.piped and isFailureOutcome(outcome)) 1 else 0),
    p.replies == (if (p.piped and outcome == Replied) 1 else 0),
  }

  val invariant: bool = received(s.first, s.outcome) and received(s.second, s.outcome)

  // Broken transitions (not connected to `step`) for negative control tests.
  pure def brokenComplete(r: PipeState, outcome: Outcome): PipeState = {
    ...r,
    outcome: outcome,
    first: if (r.first.piped) deliver(r.first, outcome) else r.first,
    second: if (r.second.piped) deliver(r.second, outcome) else r.second,
  }

  action bugDoubleCompleteReply: bool = transition(brokenComplete(s, Replied), Reply)
  action bugExpireAfterFailure: bool = transition(brokenComplete(s, TimedOut), Expire)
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

  run pipeThenExpireTest = init
    .then(pipeFirst).expect(s.outcome == Pending and s.first.failures == 0 and invariant)
    .then(expire).expect(s.outcome == TimedOut and s.first.failures == 1 and invariant)
    .then(pipeSecond).expect(s.second.failures == 1 and invariant)
    .then(reply).expect(s.outcome == TimedOut and s.first.replies == 0 and s.second.replies == 0 and invariant)

  run expireThenPipeTest = init
    .then(expire).expect(s.outcome == TimedOut and invariant)
    .then(pipeFirst).expect(s.first.failures == 1 and invariant)

  run replyThenExpireTest = init
    .then(pipeFirst)
    .then(reply).expect(s.outcome == Replied and s.first.replies == 1 and invariant)
    .then(expire).expect(s.outcome == Replied and s.first.failures == 0 and invariant)
    .then(pipeSecond).expect(s.second.replies == 1 and s.second.failures == 0 and invariant)

  run expireThenReplyTest = init
    .then(pipeFirst)
    .then(expire).expect(s.first.failures == 1 and invariant)
    .then(reply).expect(s.outcome == TimedOut and s.first.replies == 0 and s.first.failures == 1 and invariant)

  run terminateThenExpireTest = init
    .then(pipeFirst)
    .then(terminate).expect(s.outcome == Pending and s.systemTerminated and invariant)
    .then(expire).expect(s.outcome == Pending and s.first.failures == 0 and invariant)
    .then(reply).expect(s.outcome == Replied and s.first.replies == 1 and invariant)
    .then(pipeSecond).expect(s.second.replies == 1 and s.second.failures == 0 and invariant)

  run expireThenTerminateTest = init
    .then(pipeFirst)
    .then(expire).expect(s.outcome == TimedOut and s.first.failures == 1 and invariant)
    .then(terminate).expect(s.outcome == TimedOut and s.first.failures == 1 and invariant)
    .then(reply).expect(s.outcome == TimedOut and s.first.replies == 0 and invariant)

  run pipeThenFailTest = init
    .then(pipeFirst).expect(s.outcome == Pending and s.first.failures == 0 and invariant)
    .then(failReply).expect(s.outcome == Failed and s.first.failures == 1 and s.first.replies == 0 and invariant)
    .then(pipeSecond).expect(s.second.failures == 1 and s.second.replies == 0 and invariant)
    .then(expire).expect(s.outcome == Failed and s.first.failures == 1 and s.second.failures == 1 and invariant)
    .then(reply).expect(s.outcome == Failed and s.first.replies == 0 and s.second.replies == 0 and invariant)

  run failThenPipeTest = init
    .then(failReply).expect(s.outcome == Failed and invariant)
    .then(pipeFirst).expect(s.first.failures == 1 and s.first.replies == 0 and invariant)
    .then(expire).expect(s.outcome == Failed and s.first.failures == 1 and invariant)

  run terminateThenFailTest = init
    .then(pipeFirst)
    .then(terminate).expect(s.outcome == Pending and s.systemTerminated and invariant)
    .then(expire).expect(s.outcome == Pending and s.first.failures == 0 and invariant)
    .then(failReply).expect(s.outcome == Failed and s.first.failures == 1 and s.first.replies == 0 and invariant)
    .then(pipeSecond).expect(s.second.failures == 1 and s.second.replies == 0 and invariant)

  // Negative controls (#1863): broken transitions must violate `invariant`.
  run doubleCompleteReplyViolatesInvariantTest = init
    .then(pipeFirst)
    .then(reply).expect(s.outcome == Replied and s.first.replies == 1 and invariant)
    .then(bugDoubleCompleteReply).expect(s.first.replies == 2 and not(invariant))

  run replyAfterTimeoutViolatesInvariantTest = init
    .then(pipeFirst)
    .then(expire).expect(s.outcome == TimedOut and s.first.failures == 1 and invariant)
    .then(bugDoubleCompleteReply).expect(s.first.replies == 1 and s.first.failures == 1 and not(invariant))

  run expireAfterFailViolatesInvariantTest = init
    .then(pipeFirst)
    .then(failReply).expect(s.outcome == Failed and s.first.failures == 1 and invariant)
    .then(bugExpireAfterFailure).expect(s.first.failures == 2 and not(invariant))

  run failDropsPipedViolatesInvariantTest = init
    .then(pipeFirst)
    .then(bugFailDropsPiped).expect(s.outcome == Failed and s.first.failures == 0 and not(invariant))

  run pipeAfterFailSilentViolatesInvariantTest = init
    .then(failReply).expect(s.outcome == Failed and invariant)
    .then(bugPipeAfterFailSilent).expect(s.outcome == Failed and s.first.piped and s.first.failures == 0 and not(invariant))

  run failDeliveredAsReplyViolatesInvariantTest = init
    .then(pipeFirst)
    .then(bugFailDeliveredAsReply).expect(s.outcome == Failed and s.first.replies == 1 and s.first.failures == 0 and not(invariant))
}
