// spec-kind: impl

// Checks mailbox_contract.qnt on the run loop of the mailbox as mailbox_scheduling.qnt describes it.
//
// mailbox_scheduling.qnt models two senders, two threads, the scheduled bit, the suspend count, the system
// messages and the stop. It is imported as it is. This module tells the contract what its steps mean
// for users:
//
//   control(c, Suspend), control(c, Resume) : the parent fails and is resumed
//   control(c, Terminate)                   : somebody asks for the stop
//   failInvoke, decide                      : the handler fails, and the supervisor resumes the actor
//   processSystem with Terminate            : the letters go out, and the watcher hears of the stop
//   closeOutside                            : the same at the end of the system
//
// What the internal model decides: which thread runs the actor and when, whether a suspension or a stop
// is seen before the next message, and whether a sender or a run wakes the actor.
//
// What this file adds: the call of a send before its first step, and the names of the messages. The
// internal model only counts messages, so `waiting` names them in the order in which they were counted.
// Therefore this check says nothing about order; mailbox_contract_unbounded_queue.qnt does. In the
// internal model a send can wait for the gate only, so `fireAndForget` is checked against the gate only.
//
// Left out: a handler or a system message that panics or fails outside the contract's events
// (panicInvoke, panicSystem, failSystem), a pool that refuses work (shutdownPool), and a run that ends
// early (yieldRun). What happens to the actor after it has stopped (wake, dropCell, reenter,
// dropDone) shows nothing to users. A second Suspend in a row and a second Terminate are not explored.
module mailbox_contract_scheduling {
  import mailbox_rules.* from "./mailbox_contract"
  import mailbox_scheduling as inner from "./mailbox_scheduling"

  var s: Contract
  var waiting: List[Message]
  // A broken close has left the gate locked.
  var gateStays: bool

  action initWith(mode: inner::Mode): bool =
    all { inner::initWith(mode), s' = fresh, waiting' = List(), gateStays' = false }
  action init = initWith(inner::Fixed)

  action tells(after: Contract, left: List[Message]): bool =
    all { s' = after, waiting' = left, gateStays' = gateStays }
  action nothingShown = tells(s, waiting)

  def phase(sender: str): inner::SenderPhase = inner::senders.get(sender).phase
  def open(sender: str): Set[Message] = s.observed.sending.filter(m => m.from == sender)

  // The internal model has no step left. These are the conditions of its own steps. While the gate is
  // held the mailbox is closed, and then only these steps do not need it.
  val quiet = and {
    not(inner::st.gateHeld) or gateStays,
    // A sender between its steps can go on, and one that has only called needs the gate.
    inner::SENDERS.forall(x => phase(x) == inner::SReady and (open(x) == Set() or not(inner::gateFree))),
    inner::regs.keys().forall(r => inner::regs.get(r).phase == inner::RIdle),
    inner::countIn(Set(inner::Rescheduling, inner::Refetching)) == 0,
    inner::gateFree implies and {
      inner::st.submitted == 0, inner::countIn(Set(inner::Running, inner::Finishing)) == 0,
    },
  }

  // ---- a send --------------------------------------------------------------

  action sendBegins(sender: str): bool = all {
    open(sender) == Set(), inner::senders.get(sender).left > 0,
    inner::setState(inner::st), tells(callSend(s, nextOf(s, sender)), waiting),
  }

  // The first step puts the message into the mailbox.
  action sendArrives(sender: str): bool = {
    nondet message = open(sender).oneOf()
    val taken = accept(s, message)
    all {
      inner::send(sender),
      if (inner::st.closed) tells(toDeadLetters(returnSend(taken, message), message), waiting)
      else tells(taken, waiting.append(message)),
    }
  }

  // The last step of a sender is its return.
  action sendGoesOn(sender: str): bool = {
    nondet message = open(sender).oneOf()
    val ends = phase(sender) != inner::SRegistering or not(inner::mayReserve(inner::st))
    all {
      any { inner::register(sender), inner::fetchOr(sender), inner::act(sender) },
      if (ends) tells(returnSend(s, message), waiting) else nothingShown,
    }
  }

  // ---- suspension and stop -------------------------------------------------

  action parentFails(c: str): bool =
    all { not(s.parentFailed), inner::control(c, inner::Suspend), tells(failParent(s), waiting) }
  action parentResumes(c: str): bool =
    all { s.parentFailed, inner::control(c, inner::Resume), tells(resumeParent(s), waiting) }
  action stopAskedFor(c: str): bool =
    all { not(s.stopAsked), inner::control(c, inner::Terminate), tells(askStop(s), waiting) }
  action supervisorResumes = all { s.failed, inner::decide, tells(resume(s), waiting) }
  action systemSenderGoesOn(r: str): bool =
    all { any { inner::regRead(r), inner::regFetchOr(r) }, nothingShown }

  // The internal model says how many messages the close finds.
  def closed(c: Contract): Contract =
    stop(waiting.slice(0, inner::st.queue).foldl(c, (x, m) => toDeadLetters(x, m)))

  action systemEnds = all {
    inner::closeOutside,
    tells(closed(if (s.stopAsked) s else askStop(s)), waiting.slice(inner::st.queue, waiting.length())),
  }
  action releaseGate = all { not(gateStays), inner::releaseGate, nothingShown }

  // ---- a run ---------------------------------------------------------------

  action messageBegins(w: str): bool = all {
    waiting.length() > 0, inner::startInvoke(w), tells(begin(s, waiting.head()), waiting.tail()),
  }
  action handlerReturns(w: str): bool = all { inner::endInvoke(w), tells(endHandler(s), waiting) }
  action handlerFails(w: str): bool = all { inner::failInvoke(w), tells(failActor(s), waiting) }

  action systemMessage(w: str): bool = all {
    inner::processSystem(w),
    if (inner::st.sys.head().kind == inner::Terminate)
      tells(closed(s), waiting.slice(inner::st.queue, waiting.length()))
    else nothingShown,
  }

  action runGoesOn(w: str): bool =
    all { any { inner::take(w), inner::clearSysFlag(w), inner::drainDone(w) }, nothingShown }

  action runEnds(w: str): bool = all {
    any {
      inner::decideFinish(w), inner::finishIdle(w), inner::finishRegister(w), inner::finishFetchOr(w),
    },
    nothingShown,
  }

  // Each part picks on its own, so that a random walk does not end because of one bad pick.
  action step = any {
    { nondet sender = inner::SENDERS.oneOf() sendBegins(sender) },
    { nondet sender = inner::SENDERS.oneOf() any { sendArrives(sender), sendGoesOn(sender) } },
    {
      nondet c = inner::CONTROLLERS.oneOf()
      any { parentFails(c), parentResumes(c), stopAskedFor(c) }
    },
    { nondet r = inner::regs.keys().oneOf() systemSenderGoesOn(r) },
    supervisorResumes, systemEnds, releaseGate,
    { nondet w = inner::WORKERS.oneOf() any { messageBegins(w), handlerReturns(w), handlerFails(w) } },
    { nondet w = inner::WORKERS.oneOf() any { systemMessage(w), runGoesOn(w), runEnds(w) } },
  }

  val invariant = contractHolds(s, quiet)

  // ---- runs ----------------------------------------------------------------

  // Not part of `step`: a close that never lets the gate go.
  action closeBugKeepsTheGate = all {
    inner::st.gateHeld, inner::setState(inner::st), s' = s, waiting' = waiting, gateStays' = true,
  }

  pure def m(sender: str, n: int): Message = { from: sender, nth: n }

  run heldWhileSuspendedAndGoesOnByItselfTest =
    init.then(sendBegins("s1")).then(sendArrives("s1")).then(sendGoesOn("s1")).then(sendGoesOn("s1"))
      .then(runGoesOn("w1")).then(runGoesOn("w1")).then(messageBegins("w1"))
      // The send returns while the handler runs.
      .then(sendBegins("s2")).then(sendArrives("s2")).then(sendGoesOn("s2"))
      .expect(invariant and quiet and isRunning(s))
      .then(handlerFails("w1")).then(runEnds("w1")).then(runEnds("w1")).then(runEnds("w1"))
      .expect(invariant and quiet and s.failed and waiting == List(m("s2", 0)))
      .then(supervisorResumes).expect(not(quiet))
      .then(systemSenderGoesOn(inner::PARENT)).then(systemSenderGoesOn(inner::PARENT))
      .then(runGoesOn("w2")).then(runGoesOn("w2")).then(systemMessage("w2")).then(runGoesOn("w2"))
      .then(messageBegins("w2"))
      .expect(invariant and s.observed.handled == List(m("s1", 0), m("s2", 0)))

  // Broken versions. The first four are modes that mailbox_scheduling.qnt names.
  run twoRunsBreakTheContractTest =
    initWith(inner::CheckThenAct)
      .then(sendBegins("s1")).then(sendArrives("s1")).then(sendBegins("s2")).then(sendArrives("s2"))
      .then(sendGoesOn("s1")).then(sendGoesOn("s2")).then(sendGoesOn("s1")).then(sendGoesOn("s2"))
      .then(runGoesOn("w1")).then(runGoesOn("w1")).then(messageBegins("w1"))
      .then(runGoesOn("w2")).then(runGoesOn("w2")).expect(invariant)
      .then(messageBegins("w2")).expect(not(oneAtATime(s)))

  run lostWakeupBreaksTheContractTest =
    initWith(inner::LostWakeup)
      .then(sendBegins("s1")).then(sendArrives("s1")).then(sendGoesOn("s1")).then(sendGoesOn("s1"))
      .then(runGoesOn("w1")).then(runGoesOn("w1")).then(messageBegins("w1")).then(handlerReturns("w1"))
      .then(runEnds("w1"))
      .then(sendBegins("s2")).then(sendArrives("s2")).then(sendGoesOn("s2")).expect(invariant)
      .then(runEnds("w1")).expect(not(nothingWaitsForADriver(s, quiet)))

  run overlookedSuspensionBreaksTheContractTest =
    initWith(inner::MessagesBeforeSystem)
      .then(sendBegins("s1")).then(sendArrives("s1")).then(sendGoesOn("s1")).then(sendGoesOn("s1"))
      .then(sendBegins("s2")).then(sendArrives("s2")).then(sendGoesOn("s2"))
      .then(runGoesOn("w1")).then(messageBegins("w1")).then(parentFails("c1"))
      .then(handlerReturns("w1")).expect(invariant)
      .then(messageBegins("w1")).expect(not(holdObeyed(s)))

  run closeDuringARunBreaksTheContractTest =
    initWith(inner::CloseDuringRun)
      .then(sendBegins("s1")).then(sendArrives("s1")).then(sendGoesOn("s1")).then(sendGoesOn("s1"))
      .then(runGoesOn("w1")).then(runGoesOn("w1")).then(messageBegins("w1")).expect(invariant)
      .then(systemEnds).expect(not(stopIsFinal(s)))

  run lockedGateBreaksTheContractTest =
    init.then(sendBegins("s1")).then(systemEnds).expect(invariant and not(quiet))
      .then(closeBugKeepsTheGate).expect(not(fireAndForget(s, quiet)))
}
