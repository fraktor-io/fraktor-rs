// spec-kind: interface
// What an operation on an actor system does before and after the system
// terminates, as Pekko v2.0.0 does it (observed against pekko-actor_3 2.0.0
// on 2026-12-08, and read from the source):
//
// - A tell to a stopped actor, to dead letters, or through a selection whose
//   actor is gone publishes a DeadLetter on the system's event stream, also
//   after the system terminated: the stopped cell's mailbox is the dead
//   letter mailbox (dispatch/Mailbox.scala DeadLetterMailbox.enqueue) and
//   DeadLetterActorRef.! publishes (actor/ActorRef.scala EmptyLocalActorRef).
// - An ask to a terminated recipient fails at once with AskTimeoutException
//   "had already been terminated" and still tells the recipient, so one
//   DeadLetter (pattern/AskSupport.scala L372-374).
// - An ask through a selection, and resolveOne, start a PromiseActorRef whose
//   scheduleOnce throws IllegalStateException("cannot enqueue after timer
//   shutdown") once the scheduler closed (pattern/AskSupport.scala L455-464,
//   L728; actor/ActorSelection.scala L75-83; actor/LightArrayRevolverScheduler
//   .scala L181-186, L225-238).
// - registerOnTermination throws RejectedExecutionException("ActorSystem
//   already terminated.") (actor/ActorSystem.scala L1351-1353), actorOf throws
//   IllegalStateException("cannot create children while terminating or
//   terminated") (actor/dungeon/Children.scala L313-314), and scheduleOnce
//   throws IllegalStateException (LightArrayRevolverScheduler.scala L181-186).
module terminated_system_operations {
  type Op = Init | Terminate | TellStopped | TellDeadLetters | TellSelection | AskRef | AskSelection | ResolveOne
    | RegisterOnTermination | ActorOf | ScheduleOnce
  type Outcome = Idle | Delivered | DeadLetter | Dropped | Pending | RecipientTerminated | Refused | Resolved
    | NotFound | Accepted | Rejected
  type SystemState = { terminated: bool, outcome: Outcome, deadLetters: int }

  var s: SystemState
  var lastOp: Op

  // The outcome of `op` in a system that has or has not terminated, and
  // whether it publishes one DeadLetter.
  pure def decide(op: Op, terminated: bool): (Outcome, int) =
    if (op == TellStopped or op == TellDeadLetters) (DeadLetter, 1)
    else if (op == TellSelection) { if (terminated) (DeadLetter, 1) else (Delivered, 0) }
    else if (op == AskRef) { if (terminated) (RecipientTerminated, 1) else (Pending, 0) }
    else if (op == AskSelection) { if (terminated) (Refused, 0) else (Pending, 0) }
    else if (op == ResolveOne) { if (terminated) (Refused, 0) else (Resolved, 0) }
    else if (terminated) (Rejected, 0)
    else (Accepted, 0)

  action init: bool = all {
    s' = { terminated: false, outcome: Idle, deadLetters: 0 },
    lastOp' = Init,
  }

  action operate(op: Op): bool = all {
    val decided = decide(op, s.terminated)
    all {
      s' = { ...s, outcome: decided._1, deadLetters: s.deadLetters + decided._2 },
      lastOp' = op,
    },
  }

  action terminate: bool = all {
    not(s.terminated),
    s' = { ...s, terminated: true, outcome: Idle },
    lastOp' = Terminate,
  }

  action step: bool = any {
    terminate,
    nondet op = oneOf(Set(TellStopped, TellDeadLetters, TellSelection, AskRef, AskSelection, ResolveOne,
      RegisterOnTermination, ActorOf, ScheduleOnce))
    operate(op),
  }

  // A terminated system refuses what would start work in it, and every
  // dead letter it publishes is counted.
  val invariant: bool = all {
    s.deadLetters >= 0,
    (s.terminated and (lastOp == RegisterOnTermination or lastOp == ActorOf or lastOp == ScheduleOnce))
      implies s.outcome == Rejected,
    (s.terminated and (lastOp == AskSelection or lastOp == ResolveOne)) implies s.outcome == Refused,
    (s.terminated and lastOp == AskRef) implies s.outcome == RecipientTerminated,
    (lastOp == TellStopped or lastOp == TellDeadLetters or (s.terminated and lastOp == TellSelection))
      implies s.outcome == DeadLetter,
  }

  // Runs replayed by the Rust driver, one operation after the termination
  // each, and the running system as the control.
  run tellsBeforeTerminationTest = init.then(operate(TellStopped)).then(operate(TellDeadLetters))
    .then(operate(TellSelection)).expect(s.deadLetters == 2)
  run tellStoppedAfterTerminationPublishesTest = init.then(terminate).then(operate(TellStopped))
    .expect(s.outcome == DeadLetter and s.deadLetters == 1)
  run tellDeadLettersAfterTerminationPublishesTest = init.then(terminate).then(operate(TellDeadLetters))
    .expect(s.outcome == DeadLetter and s.deadLetters == 1)
  run tellSelectionAfterTerminationPublishesTest = init.then(terminate).then(operate(TellSelection))
    .expect(s.outcome == DeadLetter and s.deadLetters == 1)
  run asksBeforeTerminationTest = init.then(operate(AskRef)).then(operate(AskSelection)).then(operate(ResolveOne))
    .expect(s.outcome == Resolved)
  run askRefAfterTerminationFailsAtOnceTest = init.then(terminate).then(operate(AskRef))
    .expect(s.outcome == RecipientTerminated and s.deadLetters == 1)
  run askSelectionAfterTerminationIsRefusedTest = init.then(terminate).then(operate(AskSelection))
    .expect(s.outcome == Refused)
  run resolveOneAfterTerminationIsRefusedTest = init.then(terminate).then(operate(ResolveOne))
    .expect(s.outcome == Refused)
  run startsBeforeTerminationAreAcceptedTest = init.then(operate(RegisterOnTermination)).then(operate(ActorOf))
    .then(operate(ScheduleOnce)).expect(s.outcome == Accepted)
  run registerOnTerminationAfterTerminationIsRejectedTest = init.then(terminate)
    .then(operate(RegisterOnTermination)).expect(s.outcome == Rejected)
  run actorOfAfterTerminationIsRejectedTest = init.then(terminate).then(operate(ActorOf))
    .expect(s.outcome == Rejected)
  run scheduleOnceAfterTerminationIsRejectedTest = init.then(terminate).then(operate(ScheduleOnce))
    .expect(s.outcome == Rejected)
}
