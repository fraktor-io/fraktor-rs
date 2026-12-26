// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// On whose stack an actor runs, when the execution context that was given to
// the system runs every task on the stack of its caller (#2992).
//
// Written from Apache Pekko v2.0.0. Its tests, under
// `actor-tests/src/test/scala/org/apache/pekko/`:
// - `actor/ActorSystemDispatcherSpec.scala:53-76`: the runs of an actor go to
//   the execution context that was passed in.
// - `dispatch/ExecutionContextSpec.scala:71-97`: a task that is submitted from
//   inside another one does not run inside it.
// - `dispatch/ExecutionContextSpec.scala:204-214`: it has run when the
//   outermost `execute` returns.
// The code, under `actor/src/main/scala/org/apache/pekko/`:
// - `dispatch/AbstractDispatcher.scala:618`: `ec.execute(command)`. Whoever has
//   a run to submit hands it to the context, and nobody does it for another.
// - `dispatch/Dispatcher.scala:80-84,146-171`: a `tell` puts the message into
//   the mailbox, and submits a run unless the mailbox has one already.
// - `dispatch/Mailbox.scala:262-294`: a run takes the messages one by one.
// - `dispatch/BatchingExecutor.scala:67-75,138-148`: what a thread submits from
//   inside a task waits in the batch of that thread (a `ThreadLocal`).
// - `dispatch/BatchingExecutor.scala:91-99`: a throw of the context leaves no
//   batch behind.
// - `actor/dungeon/Dispatch.scala:136-148,172-179`: it does not reach whoever
//   sends either. `dispatch/Dispatcher.scala:146-171` sets the mailbox idle for
//   a rejection only, so an actor whose run was lost never runs again.
//
// Left out: the order of several runs that wait for one caller, which Pekko
// leaves open (`dispatch/BatchingExecutor.scala:58-59`), and the end of a run
// after `throughput` messages, 5 by default (`dispatch/Mailbox.scala:277-294`).
// So no caller has two runs waiting, and no walk sends more than 5 messages.

module given_execution_context_rules {
  pure val CALLERS = Set("first", "second")
  pure val ACTORS = Set("a", "b", "c")
  pure val NOBODY = "nobody"
  pure val MESSAGES = 5

  type System = {
    // The actor that each caller is inside of. A caller whose `tell` has
    // returned is inside of nobody.
    inside: str -> str,
    // The actor whose run waits until its caller has left the one it is in.
    waits: str -> str,
    // Who submitted the run that an actor has. An idle actor has none.
    submitter: str -> str,
    // The messages that no run has taken yet, and those that one has.
    mail: str -> int,
    begun: str -> int,
    // The actor whose run the context threw at.
    lost: str,
    sent: int,
  }

  pure val quiet: System = {
    inside: CALLERS.mapBy(_ => NOBODY),
    waits: CALLERS.mapBy(_ => NOBODY),
    submitter: ACTORS.mapBy(_ => NOBODY),
    mail: ACTORS.mapBy(_ => 0),
    begun: ACTORS.mapBy(_ => 0),
    lost: NOBODY,
    sent: 0,
  }

  pure def isIdle(s: System, actor: str): bool = s.submitter.get(actor) == NOBODY

  pure def enqueued(s: System, actor: str): System =
    { ...s, mail: s.mail.set(actor, s.mail.get(actor) + 1), sent: s.sent + 1 }

  // The message comes with a run that `caller` submits.
  pure def enqueuedWithRun(s: System, caller: str, actor: str): System = {
    val filled = enqueued(s, actor)
    { ...filled, submitter: s.submitter.set(actor, caller) }
  }

  // The run of `actor` takes its next message, on the stack of `caller`.
  pure def enter(s: System, caller: str, actor: str): System = {
    ...s,
    inside: s.inside.set(caller, actor),
    mail: s.mail.set(actor, s.mail.get(actor) - 1),
    begun: s.begun.set(actor, s.begun.get(actor) + 1),
  }

  // `caller` sends from outside of any actor. An idle actor runs before `tell`
  // returns, whatever another caller is inside of.
  pure def told(s: System, caller: str, actor: str): System =
    if (isIdle(s, actor)) enter(enqueuedWithRun(s, caller, actor), caller, actor) else enqueued(s, actor)

  // The actor that `caller` is inside of sends.
  pure def toldFromInside(s: System, caller: str, actor: str): System = {
    val submitted = enqueuedWithRun(s, caller, actor)
    if (isIdle(s, actor)) { ...submitted, waits: s.waits.set(caller, actor) } else enqueued(s, actor)
  }

  // The run of the actor that `caller` is inside of is over.
  pure def runEnds(s: System, caller: str): System = {
    ...s,
    inside: s.inside.set(caller, NOBODY),
    waits: s.waits.set(caller, NOBODY),
    submitter: s.submitter.set(s.inside.get(caller), NOBODY),
  }

  // The actor that `caller` is inside of has handled its message.
  pure def handled(s: System, caller: str): System = {
    val actor = s.inside.get(caller)
    val waiting = s.waits.get(caller)
    if (s.mail.get(actor) > 0) enter(s, caller, actor)
    else if (waiting == NOBODY) runEnds(s, caller)
    else enter(runEnds(s, caller), caller, waiting)
  }

  // Every run is at the caller that submitted it, and only an actor with a run
  // has messages.
  pure def everyRunIsAtItsSubmitter(s: System): bool = ACTORS.forall(actor => {
    val caller = s.submitter.get(actor)
    if (caller == NOBODY) s.mail.get(actor) == 0
    else s.lost == actor or s.inside.get(caller) == actor or s.waits.get(caller) == actor
  })

  pure def nothingWaitsForACallerThatIsBack(s: System): bool =
    CALLERS.forall(caller => s.inside.get(caller) == NOBODY implies s.waits.get(caller) == NOBODY)

  pure def contractHolds(s: System): bool = everyRunIsAtItsSubmitter(s) and nothingWaitsForACallerThatIsBack(s)
}

module given_execution_context {
  import given_execution_context_rules.*

  var system: System

  action init = system' = quiet

  action tellBy(caller: str, actor: str): bool = all {
    system.inside.get(caller) == NOBODY,
    system.sent < MESSAGES,
    system' = told(system, caller, actor),
  }

  action tell = {
    nondet caller = CALLERS.oneOf()
    nondet actor = ACTORS.oneOf()
    tellBy(caller, actor)
  }

  action tellFromInsideBy(caller: str, actor: str): bool = all {
    system.inside.get(caller) != NOBODY,
    system.sent < MESSAGES,
    system.waits.get(caller) == NOBODY or not(isIdle(system, actor)),
    system' = toldFromInside(system, caller, actor),
  }

  action tellFromInside = {
    nondet caller = CALLERS.oneOf()
    nondet actor = ACTORS.oneOf()
    tellFromInsideBy(caller, actor)
  }

  action finishBy(caller: str): bool = all {
    system.inside.get(caller) != NOBODY,
    system' = handled(system, caller),
  }

  action finish = {
    nondet caller = CALLERS.oneOf()
    finishBy(caller)
  }

  // The context throws at the run that `caller` submits. `tell` returns.
  action tellInVainBy(caller: str, actor: str): bool = all {
    system.inside.get(caller) == NOBODY,
    system.sent < MESSAGES,
    system.lost == NOBODY,
    isIdle(system, actor),
    system' = { ...enqueuedWithRun(system, caller, actor), lost: actor },
  }

  action tellInVain = {
    nondet caller = CALLERS.oneOf()
    nondet actor = ACTORS.oneOf()
    tellInVainBy(caller, actor)
  }

  // It throws at the run that waited for `caller`.
  action finishInVainBy(caller: str): bool = all {
    system.inside.get(caller) != NOBODY,
    system.waits.get(caller) != NOBODY,
    system.mail.get(system.inside.get(caller)) == 0,
    system.lost == NOBODY,
    system' = { ...runEnds(system, caller), lost: system.waits.get(caller) },
  }

  action finishInVain = {
    nondet caller = CALLERS.oneOf()
    finishInVainBy(caller)
  }

  action step = any {
    tell,
    tellFromInside,
    finish,
    tellInVain,
    finishInVain,
  }

  val contractKept = contractHolds(system)

  // The name that `scripts/quint-check-specs.sh` simulates.
  val invariant = contractKept

  run aBlockedActorHoldsUpNoOtherCallerTest =
    init
      .then(tellBy("first", "a"))
      .then(tellBy("second", "b"))
      .expect(contractKept and system.inside == Map("first" -> "a", "second" -> "b"))
      .then(finishBy("second"))
      .expect(contractKept and system.inside == Map("first" -> "a", "second" -> NOBODY))

  run aRunThatAnActorCausesWaitsForItTest =
    init
      .then(tellBy("first", "a"))
      .then(tellFromInsideBy("first", "b"))
      .then(tellFromInsideBy("first", "a"))
      .expect(contractKept and system.inside.get("first") == "a" and system.begun.get("b") == 0)
      .then(finishBy("first"))
      .expect(contractKept and system.inside.get("first") == "a" and system.begun.get("a") == 2)
      .then(finishBy("first"))
      .expect(contractKept and system.inside.get("first") == "b")
      .then(finishBy("first"))
      .expect(contractKept and system.inside.get("first") == NOBODY)

  run aCallerGoesOnAfterAThrowTest =
    init
      .then(tellBy("first", "a"))
      .then(tellFromInsideBy("first", "b"))
      .then(finishInVainBy("first"))
      .expect(contractKept and system.inside.get("first") == NOBODY)
      .then(tellBy("first", "c"))
      .expect(contractKept and system.inside.get("first") == "c")
}

// Broken ways to hand a run over, one per walk. The replay has to refuse them.
module given_execution_context_mutants {
  import given_execution_context_rules.*
  import given_execution_context.*

  pure def other(caller: str): str = if (caller == "first") "second" else "first"

  pure def leftWaiting(s: System, caller: str, actor: str, at: str): System = {
    val submitted = enqueuedWithRun(s, caller, actor)
    { ...submitted, waits: s.waits.set(at, actor) }
  }

  // One flag and one list serve the whole system (#2992): while another caller
  // is inside an actor, `tell` leaves the run to that one and returns.
  action mutantTellSharesOneLoopBy(caller: str, actor: str): bool = all {
    system.inside.get(caller) == NOBODY,
    system.sent < MESSAGES,
    system.waits.get(other(caller)) == NOBODY,
    system' =
      if (isIdle(system, actor) and system.inside.get(other(caller)) != NOBODY)
        leftWaiting(system, caller, actor, other(caller))
      else told(system, caller, actor),
  }

  action mutantTellSharesOneLoop = {
    nondet caller = CALLERS.oneOf()
    nondet actor = ACTORS.oneOf()
    mutantTellSharesOneLoopBy(caller, actor)
  }

  action stepSharedLoop = any { mutantTellSharesOneLoop, tellFromInside, finish }

  // A run that an actor submits begins at once, inside that actor.
  action mutantTellFromInsideNestsBy(caller: str, actor: str): bool = all {
    system.inside.get(caller) != NOBODY,
    system.sent < MESSAGES,
    isIdle(system, actor),
    system' = enter(enqueuedWithRun(system, caller, actor), caller, actor),
  }

  action mutantTellFromInsideNests = {
    nondet caller = CALLERS.oneOf()
    nondet actor = ACTORS.oneOf()
    mutantTellFromInsideNestsBy(caller, actor)
  }

  action stepNestedRun = any { tell, mutantTellFromInsideNests }

  // The throw leaves the caller marked as handing over, so that its next `tell`
  // returns and leaves the run to nobody.
  action mutantTellAfterAThrowWaitsBy(caller: str, actor: str): bool = all {
    system.inside.get(caller) == NOBODY,
    system.sent < MESSAGES,
    system.lost != NOBODY,
    system.submitter.get(system.lost) == caller,
    isIdle(system, actor),
    system' = leftWaiting(system, caller, actor, caller),
  }

  action mutantTellAfterAThrowWaits = {
    nondet caller = CALLERS.oneOf()
    nondet actor = ACTORS.oneOf()
    mutantTellAfterAThrowWaitsBy(caller, actor)
  }

  action stepStuckCaller = any { tellInVain, mutantTellAfterAThrowWaits }

  run oneLoopForTheSystemBreaksTheContractTest =
    init
      .then(tellBy("first", "a"))
      .then(mutantTellSharesOneLoopBy("second", "b"))
      .expect(not(everyRunIsAtItsSubmitter(system)) and system.inside.get("second") == NOBODY)

  run aNestedRunBreaksTheContractTest =
    init
      .then(tellBy("first", "a"))
      .then(mutantTellFromInsideNestsBy("first", "b"))
      .expect(not(everyRunIsAtItsSubmitter(system)))

  run aStuckCallerBreaksTheContractTest =
    init
      .then(tellInVainBy("first", "a"))
      .then(mutantTellAfterAThrowWaitsBy("first", "b"))
      .expect(not(nothingWaitsForACallerThatIsBack(system)))
}

// The proof by induction that `quint verify` checks: `isGood` holds at first,
// and a step from any state in which it holds keeps it. So the contract holds
// after any number of steps.
//
// The parts that the contract does not name are Pekko's at v2.0.0
// (9fbd2283b1cf701c90a1223bf621942c191db61f), under
// `actor/src/main/scala/org/apache/pekko/dispatch/`:
// - `AbstractDispatcher.scala:618`: `ec.execute(command)`. A run is at the one
//   caller that handed it over (`placesAreOfSubmittedRuns`).
// - `BatchingExecutor.scala:67-84`: the batch of a thread gives its next task
//   out after the one before has returned, so what waits is not what runs.
module given_execution_context_induction {
  import given_execution_context_rules.*
  import given_execution_context as context

  // Whether the state is still the freely chosen one.
  var isAnywhere: bool

  // An actor that a caller is inside of, or that waits for it, has a run which
  // that caller submitted and the context did not throw at.
  pure def placesAreOfSubmittedRuns(s: System): bool = CALLERS.forall(caller => and {
    val actor = s.inside.get(caller)
    actor != NOBODY implies (s.submitter.get(actor) == caller and s.lost != actor),
    val waiting = s.waits.get(caller)
    waiting != NOBODY implies and {
      s.submitter.get(waiting) == caller,
      s.lost != waiting,
      s.inside.get(caller) != waiting,
      s.mail.get(waiting) > 0,
    },
  })

  pure def aLostRunWasSubmitted(s: System): bool =
    s.lost != NOBODY implies s.submitter.get(s.lost) != NOBODY

  // No message is lost or made up. It also keeps the counts in their range.
  pure def everyMessageWaitsOrHasBegun(s: System): bool = and {
    s.sent <= MESSAGES,
    ACTORS.forall(actor => s.mail.get(actor) >= 0 and s.begun.get(actor) >= 0),
    s.sent == s.mail.get("a") + s.mail.get("b") + s.mail.get("c")
      + s.begun.get("a") + s.begun.get("b") + s.begun.get("c"),
  }

  pure def isGood(s: System): bool = and {
    contractHolds(s),
    placesAreOfSubmittedRuns(s),
    aLostRunWasSubmitted(s),
    everyMessageWaitsOrHasBegun(s),
  }

  action anywhere = {
    nondet inside = CALLERS.setOfMaps(ACTORS.union(Set(NOBODY))).oneOf()
    nondet waits = CALLERS.setOfMaps(ACTORS.union(Set(NOBODY))).oneOf()
    nondet submitter = ACTORS.setOfMaps(CALLERS.union(Set(NOBODY))).oneOf()
    nondet mail = ACTORS.setOfMaps(0.to(MESSAGES)).oneOf()
    nondet begun = ACTORS.setOfMaps(0.to(MESSAGES)).oneOf()
    nondet lost = ACTORS.union(Set(NOBODY)).oneOf()
    nondet sent = 0.to(MESSAGES).oneOf()
    context::system' = {
      inside: inside, waits: waits, submitter: submitter, mail: mail, begun: begun, lost: lost, sent: sent,
    }
  }

  action init = any {
    all { isAnywhere' = false, context::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, isGood(context::system), isAnywhere' = false, context::step }

  // `isAnywhere or isGood(..)`, in the form that Apalache splits into the parts
  // of the invariant.
  val inductive = (if (isAnywhere) Set() else Set(true)).forall(_ => isGood(context::system))
}
