// spec-kind: interface
// Local selection ask and resolveOne (#569, #1892).
// Live targets hold replies until delivered explicitly; missing targets fail
// resolveOne with ActorNotFound (Pekko ActorSelectionSpec.scala:331) at once,
// with no drive of the system: the empty reference answers the Identify on the
// sender's thread (ActorSelection.scala:232-235, ActorRef.scala:676-681, #1748).
// Advancing the actor clock past the timeout without ticking the scheduler does
// not expire a timed ask on poll; only the scheduler tick at the deadline reaches
// DeadlineExpired (Pekko AskSupport.scala:725-747, AskSpec.scala:153,169).
module actor_selection_ask {
  type AskResult = NoAsk | AwaitingReply | WaitLimit | DeadlineExpired | Reply(str)
  type ResolveResult = NoResolve | IdentifyQueued | WaitLimitWithIdentifyQueued | IdentifiedTarget | ActorNotFound
  type Observation = {
    timed: AskResult,
    untimed: AskResult,
    distinctSenders: bool,
    resolution: ResolveResult,
  }
  type Command = Init({ seconds: int })
    | AskTimed({ seconds: int }) | AskTimedShort({ millis: int }) | AskUntimed | AdvanceClock({ seconds: int })
    | ReplyTimed({ message: str }) | ReplyUntimed({ message: str }) | PollTimed | ExpireTimed
    | Resolve({ seconds: int }) | ResolveMissing({ seconds: int }) | PollResolve
    | DeliverIdentify

  pure val InitialClock = 10
  pure val ReplacementClock = 120
  pure val AskTimeout = 60
  pure val ShortTimeoutMillis = 40
  pure val TimedReply = "timed reply"
  pure val UntimedReply = "untimed reply"

  var observed: Observation
  var command: Command
  var actorClock: int
  var targetPresent: bool
  var deadlineElapsed: bool

  action init = all {
    actorClock' = InitialClock,
    command' = Init({ seconds: InitialClock }),
    observed' = { timed: NoAsk, untimed: NoAsk, distinctSenders: false, resolution: NoResolve },
    targetPresent' = true,
    deadlineElapsed' = false,
  }

  action record(operation: Command, observation: Observation): bool = all {
    command' = operation,
    observed' = observation,
    actorClock' = actorClock,
    targetPresent' = targetPresent,
    deadlineElapsed' = deadlineElapsed,
  }

  action askTimed = all {
    actorClock == InitialClock,
    observed.resolution == NoResolve,
    observed.timed == NoAsk,
    not(deadlineElapsed),
    record(AskTimed({ seconds: AskTimeout }),
      { ...observed, timed: AwaitingReply, distinctSenders: observed.untimed != NoAsk }),
  }

  action askTimedShort = all {
    actorClock == InitialClock,
    observed.resolution == NoResolve,
    observed.timed == NoAsk,
    not(deadlineElapsed),
    record(AskTimedShort({ millis: ShortTimeoutMillis }),
      { ...observed, timed: AwaitingReply, distinctSenders: observed.untimed != NoAsk }),
  }

  action askUntimed = all {
    actorClock == InitialClock,
    observed.resolution == NoResolve,
    observed.untimed == NoAsk,
    record(AskUntimed, { ...observed, untimed: AwaitingReply, distinctSenders: observed.timed != NoAsk }),
  }

  action resolve = all {
    actorClock == InitialClock,
    observed.timed == NoAsk and observed.untimed == NoAsk and observed.resolution == NoResolve,
    command' = Resolve({ seconds: AskTimeout }),
    observed' = { ...observed, resolution: IdentifyQueued },
    actorClock' = actorClock,
    targetPresent' = true,
    deadlineElapsed' = deadlineElapsed,
  }

  action resolveMissing = all {
    actorClock == InitialClock,
    observed.timed == NoAsk and observed.untimed == NoAsk and observed.resolution == NoResolve,
    command' = ResolveMissing({ seconds: AskTimeout }),
    observed' = { ...observed, resolution: ActorNotFound },
    actorClock' = actorClock,
    targetPresent' = false,
    deadlineElapsed' = deadlineElapsed,
  }

  action advanceClock = all {
    actorClock == InitialClock,
    observed.timed != NoAsk or observed.untimed != NoAsk or observed.resolution == IdentifyQueued,
    actorClock' = ReplacementClock,
    command' = AdvanceClock({ seconds: ReplacementClock }),
    observed' = observed,
    targetPresent' = targetPresent,
    deadlineElapsed' = deadlineElapsed,
  }

  action replyUntimed = all {
    actorClock == ReplacementClock,
    observed.untimed == AwaitingReply,
    record(ReplyUntimed({ message: UntimedReply }), { ...observed, untimed: Reply(UntimedReply) }),
  }

  action pollTimed = all {
    actorClock == ReplacementClock,
    observed.timed == AwaitingReply,
    record(PollTimed, { ...observed, timed: WaitLimit }),
  }

  action replyTimed = all {
    actorClock == ReplacementClock,
    observed.timed == AwaitingReply or observed.timed == WaitLimit,
    record(ReplyTimed({ message: TimedReply }), { ...observed, timed: Reply(TimedReply) }),
  }

  action expireTimed = all {
    observed.timed == AwaitingReply or observed.timed == WaitLimit,
    not(deadlineElapsed),
    command' = ExpireTimed,
    observed' = { ...observed, timed: DeadlineExpired },
    actorClock' = actorClock,
    targetPresent' = targetPresent,
    deadlineElapsed' = true,
  }

  action pollResolve = all {
    actorClock == ReplacementClock,
    observed.resolution == IdentifyQueued,
    record(PollResolve, { ...observed, resolution: WaitLimitWithIdentifyQueued }),
  }

  action deliverIdentify = all {
    actorClock == ReplacementClock,
    targetPresent,
    observed.resolution == IdentifyQueued or observed.resolution == WaitLimitWithIdentifyQueued,
    record(DeliverIdentify, { ...observed, resolution: IdentifiedTarget }),
  }

  // After the clock is replaced (or a terminal outcome is reached), stay idle.
  action idle = all {
    observed.untimed != AwaitingReply,
    observed.timed != AwaitingReply and observed.timed != WaitLimit,
    observed.resolution != IdentifyQueued and observed.resolution != WaitLimitWithIdentifyQueued,
    actorClock == ReplacementClock or observed.timed == DeadlineExpired or observed.resolution == ActorNotFound,
    observed' = observed,
    command' = command,
    actorClock' = actorClock,
    targetPresent' = targetPresent,
    deadlineElapsed' = deadlineElapsed,
  }

  action step = any {
    askTimed, askTimedShort, askUntimed, resolve, resolveMissing, advanceClock,
    replyUntimed, pollTimed, replyTimed, expireTimed, pollResolve, deliverIdentify,
    idle,
  }

  // Negative-control defect actions (not in step): each models a broken
  // transition that must violate invariant (#1892).
  action pollTimedBugExpiresOnClockReplacement = all {
    actorClock == ReplacementClock,
    observed.timed == AwaitingReply,
    record(PollTimed, { ...observed, timed: DeadlineExpired }),
  }

  action askUntimedBugReusesSender = all {
    actorClock == InitialClock,
    observed.resolution == NoResolve,
    observed.untimed == NoAsk,
    record(AskUntimed, { ...observed, untimed: AwaitingReply, distinctSenders: false }),
  }

  action replyTimedBugAfterDeadlineExpired = all {
    observed.timed == DeadlineExpired,
    record(ReplyTimed({ message: TimedReply }), { ...observed, timed: Reply(TimedReply) }),
  }

  action resolveMissingBugIdentifiesTarget = all {
    actorClock == InitialClock,
    observed.timed == NoAsk and observed.untimed == NoAsk and observed.resolution == NoResolve,
    command' = ResolveMissing({ seconds: AskTimeout }),
    observed' = { ...observed, resolution: IdentifiedTarget },
    actorClock' = actorClock,
    targetPresent' = false,
    deadlineElapsed' = deadlineElapsed,
  }

  // The Identify of a selection that matched no actor waits for a drive of the
  // system, so resolveOne fails only at its timeout (#1748).
  action resolveMissingBugQueuesIdentify = all {
    actorClock == InitialClock,
    observed.timed == NoAsk and observed.untimed == NoAsk and observed.resolution == NoResolve,
    command' = ResolveMissing({ seconds: AskTimeout }),
    observed' = { ...observed, resolution: IdentifyQueued },
    actorClock' = actorClock,
    targetPresent' = false,
    deadlineElapsed' = deadlineElapsed,
  }

  action deliverLiveBugReturnsNotFound = all {
    targetPresent,
    observed.resolution == IdentifyQueued or observed.resolution == WaitLimitWithIdentifyQueued,
    record(DeliverIdentify, { ...observed, resolution: ActorNotFound }),
  }

  val invariant = all {
    ReplacementClock > InitialClock + AskTimeout,
    observed.distinctSenders == (observed.timed != NoAsk and observed.untimed != NoAsk),
    observed.timed.in(Set(NoAsk, AwaitingReply, WaitLimit, DeadlineExpired, Reply(TimedReply))),
    (observed.timed == DeadlineExpired) == deadlineElapsed,
    observed.untimed.in(Set(NoAsk, AwaitingReply, Reply(UntimedReply))),
    observed.resolution.in(Set(NoResolve, IdentifyQueued, WaitLimitWithIdentifyQueued, IdentifiedTarget, ActorNotFound)),
    (observed.resolution == IdentifiedTarget) implies targetPresent,
    (observed.resolution == ActorNotFound) implies not(targetPresent),
    observed.resolution.in(Set(IdentifyQueued, WaitLimitWithIdentifyQueued)) implies targetPresent,
    (observed.resolution != NoResolve) implies (observed.timed == NoAsk and observed.untimed == NoAsk),
  }

  run repliesAcrossClockReplacementTest = init
    .then(askTimed)
    .then(askUntimed)
    .then(advanceClock)
    .then(replyUntimed)
    .then(pollTimed)
    .expect(observed.timed == WaitLimit and observed.untimed == Reply(UntimedReply))
    .then(replyTimed)
    .expect(invariant and observed.distinctSenders and observed.timed == Reply(TimedReply))

  run identifyAfterZeroWaitTest = init
    .then(resolve)
    .then(advanceClock)
    .then(pollResolve)
    .expect(observed.resolution == WaitLimitWithIdentifyQueued)
    .then(deliverIdentify)
    .expect(invariant and observed.resolution == IdentifiedTarget)

  run timedAskDeadlineExpiredTest = init
    .then(askTimedShort)
    .then(expireTimed)
    .expect(invariant and observed.timed == DeadlineExpired)

  run resolveMissingActorNotFoundTest = init
    .then(resolveMissing)
    .expect(invariant and observed.resolution == ActorNotFound)

  // Negative-control tests: each defect action must break invariant.
  run clockReplacementBugExpiresTimedAskTest = init
    .then(askTimed)
    .then(advanceClock)
    .then(pollTimedBugExpiresOnClockReplacement)
    .expect(not(invariant))

  run sharedSenderBugBreaksInvariantTest = init
    .then(askTimed)
    .then(askUntimedBugReusesSender)
    .expect(not(invariant))

  run lateReplyAfterExpiryBugBreaksInvariantTest = init
    .then(askTimedShort)
    .then(expireTimed)
    .then(replyTimedBugAfterDeadlineExpired)
    .expect(not(invariant))

  run missingTargetBugIdentifiesTargetTest = init
    .then(resolveMissingBugIdentifiesTarget)
    .expect(not(invariant))

  run missingTargetBugQueuesIdentifyTest = init
    .then(resolveMissingBugQueuesIdentify)
    .expect(not(invariant))

  run liveTargetBugReturnsNotFoundTest = init
    .then(resolve)
    .then(advanceClock)
    .then(deliverLiveBugReturnsNotFound)
    .expect(not(invariant))
}
