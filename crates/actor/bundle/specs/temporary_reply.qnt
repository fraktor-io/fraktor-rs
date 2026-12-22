// spec-kind: interface
// Observable lifecycle of a temporary reply address, Pekko's PromiseActorRef
// (pattern/AskSupport.scala), with one watcher. The address is an ask's, piped
// to one recipient and without a deadline, or a scatter-gather request's, with
// one askable routee or with no askable routees. Both kinds end in one way:
// a reply, an expiry and a stop each decide the outcome once and tell the
// watcher once (AskSupport.scala L654-678, L742-745), so no entry can end the
// address without telling its watcher (#705, #772, #775).
// The sandbox drains actor work between actions. The clock of a scatter-gather
// is manual, with integral seconds. Replacing it changes the clock domain, not
// elapsed time. ReplyAt advances the clock inside a routee before it sends its
// reply. StartRace models two competing routees in a local
// ScatterGatherFirstCompleted pool (ScatterGatherFirstCompletedSpec.scala:62,92):
// the first routee to reply decides the shared request once, the loser's first
// reply completes only its own ask without dead-lettering, and a duplicate or
// post-timeout reply to an ended routee address goes to dead letters.
// StopFromSystem and StopFromContext stop only the reply address (#775): the
// ask fails with ActorKilledException("Stopped"), which reaches the asker once
// (#772), and the watcher is told once.
// The deadline of a scatter-gather's ask rides on the scheduler of the
// routee's system (AskSupport.scala L379, L725; ScatterGatherFirstCompleted.scala
// L67-69). StartRemoteRoutee puts the routee, which is the watcher, and the
// asker in another system, so Terminate, which stops the gathering system,
// leaves the address as it is (#705, #1452). StartRemoteDeadline puts only the
// routee in another system, and the watcher and the asker in the gathering
// system. TerminateDeadlineSystem stops the routee's system: Pekko's scheduler
// close runs no ask timeout (LightArrayRevolverScheduler.scala L188-210), so a
// pending address loses its deadline and stays pending past it, and a later
// reply still completes it (#1452).
// A reply to an ask's address once the ask has ended goes to dead letters,
// one each, as PromiseActorRef.! sends it (AskSupport.scala L615-630, #2030).
// A Status.Failure reply fails a pending address with its cause and also goes
// to dead letters once the ask has ended (AskSupport.scala L621-629, #1907).
// askDeadLetters counts them. A scatter-gather's address sends a late reply
// to dead letters through ScatterGatherReply.post, which this model does not
// count.
module temporary_reply {
  type Kind = Ask | Gather

  // Where the routee lives: with the pool (Local), in another system with the
  // watcher and the asker (RemoteRoutee), alone in another system
  // (RemoteDeadline), two competing routees in a local pool (MultiRoutee), or
  // a non-empty list with no directly askable routees (Unqueryable).
  type Layout = Local | RemoteRoutee | RemoteDeadline | MultiRoutee | Unqueryable

  type Outcome = Pending | Replied | Failed | TimedOut | NoRoutees | Stopped

  type Action =
    StartAsk | Start | StartSeveral | StartNoRoutee | StartRemoteRoutee | StartRemoteDeadline | StartRace
    | Advance({ reading: int }) | ReplaceClock({ reading: int }) | Watch | Unwatch | Reply | ReplyFailure
    | ReplyAt({ reading: int }) | ReplyFrom({ routee: int }) | StopRoutee({ routee: int })
    | Terminate | TerminateDeadlineSystem | StopFromSystem | StopFromContext

  type ReplyState = {
    kind: Kind,
    layout: Layout,
    now: int,
    deadline: int,
    timerKey: int,
    outcome: Outcome,
    replies: int,
    watching: bool,
    notices: int,
    systemTerminated: bool,
    deadlineSystemTerminated: bool,
    askDeadLetters: int,
    routee1Pending: bool,
    routee2Pending: bool,
    winner: int,
    gatherDeadLetters: int
  }

  var s: ReplyState
  var before: ReplyState
  var lastAction: Action

  pure val ask = {
    kind: Ask, layout: Local, now: 0, deadline: 0, timerKey: 0, outcome: Pending, replies: 0,
    watching: false, notices: 0, systemTerminated: false, deadlineSystemTerminated: false, askDeadLetters: 0,
    routee1Pending: false, routee2Pending: false, winner: 0, gatherDeadLetters: 0
  }

  pure val gather = { ...ask, kind: Gather, now: 10, deadline: 15, timerKey: 1 }

  pure val remoteRoutee = { ...gather, layout: RemoteRoutee }

  pure val remoteDeadline = { ...gather, layout: RemoteDeadline }

  pure val multiRoutee = {
    ...gather, layout: MultiRoutee, timerKey: 2, routee1Pending: true, routee2Pending: true
  }

  pure val unqueryable = {
    ...gather, layout: Unqueryable, deadline: 0, timerKey: 0, outcome: Pending, replies: 0
  }

  action begin(initial: ReplyState, kind: Action): bool = all {
    s' = initial,
    before' = initial,
    lastAction' = kind,
  }

  action init: bool = any {
    begin(ask, StartAsk),
    begin(gather, Start),
    begin(unqueryable, StartSeveral),
    begin(unqueryable, StartNoRoutee),
    begin(remoteRoutee, StartRemoteRoutee),
    begin(remoteDeadline, StartRemoteDeadline),
    begin(multiRoutee, StartRace),
  }

  action transition(updated: ReplyState, label: Action): bool = all {
    s' = updated,
    before' = s,
    lastAction' = label,
  }

  // The one way an address ends: the outcome is decided once, the deadline
  // goes, the asker hears the outcome once, and a watcher is told once.
  pure def complete(r: ReplyState, outcome: Outcome): ReplyState = {
    ...r,
    deadline: 0,
    timerKey: 0,
    outcome: outcome,
    replies: r.replies + 1,
    watching: false,
    notices: r.notices + (if (r.watching) 1 else 0)
  }

  pure def armed(r: ReplyState): bool =
    if (r.layout == MultiRoutee) r.timerKey > 0 else r.outcome == Pending and r.timerKey == 1

  // Stopping a pending address fails the ask with "Stopped". An address that
  // has ended stays as it is.
  pure def stop(r: ReplyState): ReplyState =
    if (r.outcome == Pending) complete(r, Stopped) else r

  pure def routeePending(r: ReplyState, routee: int): bool =
    if (routee == 1) r.routee1Pending else r.routee2Pending

  pure def clearRoutee(r: ReplyState, routee: int): ReplyState = {
    val r1 = if (routee == 1) false else r.routee1Pending
    val r2 = if (routee == 2) false else r.routee2Pending
    val remaining = (if (r1) 1 else 0) + (if (r2) 1 else 0)
    {
      ...r,
      routee1Pending: r1,
      routee2Pending: r2,
      timerKey: remaining,
      deadline: if (remaining > 0) r.deadline else 0,
    }
  }

  pure def finishRaceReply(r: ReplyState, routee: int): ReplyState =
    if (routeePending(r, routee)) {
      val cleared = clearRoutee(r, routee)
      if (r.outcome == Pending) {
        ...cleared,
        outcome: Replied,
        replies: r.replies + 1,
        winner: routee,
      } else cleared
    } else {
      ...r,
      gatherDeadLetters: r.gatherDeadLetters + 1,
    }

  pure def finishRaceStop(r: ReplyState, routee: int): ReplyState =
    if (routeePending(r, routee)) {
      val cleared = clearRoutee(r, routee)
      if (r.outcome == Pending) {
        ...cleared,
        outcome: Stopped,
        replies: r.replies + 1,
      } else cleared
    } else r

  pure def expireRace(r: ReplyState): ReplyState = {
    val cleared = { ...r, routee1Pending: false, routee2Pending: false, timerKey: 0, deadline: 0 }
    if (r.outcome == Pending) { ...cleared, outcome: TimedOut, replies: r.replies + 1 } else cleared
  }

  action replaceClock(reading: int): bool = all {
    s.kind == Gather,
    not(s.deadlineSystemTerminated),
    val deadline = if (armed(s)) reading + (s.deadline - s.now) else 0
    transition({ ...s, now: reading, deadline: deadline }, ReplaceClock({ reading: reading })),
  }

  action advance(reading: int): bool = all {
    s.kind == Gather,
    reading >= s.now,
    val moved = { ...s, now: reading }
    val updated = if (s.layout == MultiRoutee) (
      if (armed(s) and reading >= s.deadline) expireRace(moved) else moved
    ) else (
      if (armed(s) and reading >= s.deadline) complete(moved, TimedOut) else moved
    )
    transition(updated, Advance({ reading: reading })),
  }

  // A reply that finds an ask's address ended is one dead letter.
  pure def lateReply(r: ReplyState): ReplyState =
    if (r.kind == Ask) { ...r, askDeadLetters: r.askDeadLetters + 1 } else r

  action reply: bool = all {
    s.layout != MultiRoutee,
    s.layout != Unqueryable,
    transition(if (s.outcome == Pending) complete(s, Replied) else lateReply(s), Reply),
  }

  // A Status.Failure reply fails a pending address with its cause, and goes to
  // dead letters when an ask's address has already ended (AskSupport.scala L615-630).
  action replyFailure: bool = all {
    s.layout != MultiRoutee,
    s.layout != Unqueryable,
    transition(if (s.outcome == Pending) complete(s, Failed) else lateReply(s), ReplyFailure),
  }

  action replyAt(reading: int): bool = all {
    s.kind == Gather,
    s.layout != MultiRoutee,
    s.layout != Unqueryable,
    not(s.deadlineSystemTerminated),
    reading >= s.now,
    val moved = { ...s, now: reading }
    val outcome = if (reading >= s.deadline) TimedOut else Replied
    transition(if (s.outcome == Pending) complete(moved, outcome) else moved, ReplyAt({ reading: reading })),
  }

  action replyFrom(routee: int): bool = all {
    s.layout == MultiRoutee,
    routee == 1 or routee == 2,
    transition(finishRaceReply(s, routee), ReplyFrom({ routee: routee })),
  }

  action stopRoutee(routee: int): bool = all {
    s.layout == MultiRoutee,
    routee == 1 or routee == 2,
    transition(finishRaceStop(s, routee), StopRoutee({ routee: routee })),
  }

  action watch: bool = all {
    s.layout != MultiRoutee,
    s.layout != Unqueryable,
    val updated = if (s.outcome == Pending) { ...s, watching: true }
                  else { ...s, notices: s.notices + 1 }
    transition(updated, Watch),
  }

  action unwatch: bool = all {
    s.layout != MultiRoutee,
    s.layout != Unqueryable,
    transition({ ...s, watching: false }, Unwatch),
  }

  // The gathering system terminates while the routee, the watcher and the
  // asker live on in another system. The deadline lives on the routee's
  // system, so the reply address stays as it is.
  action terminate: bool = all {
    s.layout == RemoteRoutee,
    transition({ ...s, systemTerminated: true }, Terminate),
  }

  // The routee's system, which keeps the deadline, terminates while the
  // watcher and the asker live on in the gathering system. Its scheduler drops
  // the deadline without running it, so a pending address stays pending.
  action terminateDeadlineSystem: bool = all {
    s.layout == RemoteDeadline,
    val updated = if (armed(s)) { ...s, deadline: 0, timerKey: 0 } else s
    transition({ ...updated, deadlineSystemTerminated: true }, TerminateDeadlineSystem),
  }

  action stopFromSystem: bool = all {
    s.layout != MultiRoutee,
    s.layout != Unqueryable,
    transition(stop(s), StopFromSystem),
  }
  action stopFromContext: bool = all {
    s.layout != MultiRoutee,
    s.layout != Unqueryable,
    transition(stop(s), StopFromContext),
  }

  // Negative-control bug actions (#1894): not part of `step`, exercised only
  // by negative-control `run` tests to confirm `invariant` rejects each defect.

  // #772: a reply after the address already ended delivers a second reply.
  action replyBugDoubleCompletes: bool = all {
    s.layout != MultiRoutee,
    s.outcome != Pending,
    transition({ ...s, replies: s.replies + 1 }, Reply),
  }

  // #705/#775: completing a watched address skips the watcher's Terminated notice.
  action stopBugSkipsWatcherNotice: bool = all {
    s.layout != MultiRoutee,
    s.outcome == Pending,
    s.watching,
    transition({ ...complete(s, Stopped), notices: s.notices }, StopFromContext),
  }

  // #2030: a late reply to an ended ask address is dropped instead of dead-lettered.
  action askReplyBugDropsDeadLetter: bool = all {
    s.kind == Ask,
    s.outcome != Pending,
    transition(s, Reply),
  }

  // Multi-routee race: a losing routee overwrites the first winner.
  action replyFromBugOverwritesWinner(routee: int): bool = all {
    s.layout == MultiRoutee,
    routeePending(s, routee),
    s.outcome == Replied,
    val cleared = clearRoutee(s, routee)
    transition({ ...cleared, winner: routee }, ReplyFrom({ routee: routee })),
  }

  // Multi-routee race: a losing routee delivers a second reply to the asker.
  action replyFromBugDoubleCompletes(routee: int): bool = all {
    s.layout == MultiRoutee,
    routeePending(s, routee),
    s.outcome != Pending,
    val cleared = clearRoutee(s, routee)
    transition({ ...cleared, replies: s.replies + 1 }, ReplyFrom({ routee: routee })),
  }

  // Multi-routee race: a loser's first reply is erroneously sent to dead letters.
  action replyFromBugDeadLettersLoser(routee: int): bool = all {
    s.layout == MultiRoutee,
    routeePending(s, routee),
    s.outcome == Replied,
    val cleared = clearRoutee(s, routee)
    transition({ ...cleared, gatherDeadLetters: s.gatherDeadLetters + 1 }, ReplyFrom({ routee: routee })),
  }

  // Multi-routee race: a duplicate reply to an ended routee is dropped instead of dead-lettered.
  action replyFromBugDropsDuplicateDeadLetter(routee: int): bool = all {
    s.layout == MultiRoutee,
    not(routeePending(s, routee)),
    transition(s, ReplyFrom({ routee: routee })),
  }

  action step: bool = any {
    all {
      nondet reading = Set(0, 1, 10, 100).oneOf()
      replaceClock(reading)
    },
    all {
      nondet delta = Set(0, 1, 2, 5).oneOf()
      advance(s.now + delta)
    },
    all {
      nondet delta = Set(0, 1, 2, 5).oneOf()
      replyAt(s.now + delta)
    },
    replyFrom(1),
    replyFrom(2),
    stopRoutee(1),
    stopRoutee(2),
    reply,
    replyFailure,
    watch,
    unwatch,
    terminate,
    terminateDeadlineSystem,
    stopFromSystem,
    stopFromContext,
  }

  val timerInvariant: bool =
    if (s.layout == MultiRoutee) all {
      s.timerKey == (if (s.routee1Pending) 1 else 0) + (if (s.routee2Pending) 1 else 0),
      if (s.timerKey > 0) s.deadline > s.now else s.deadline == 0,
      if (s.outcome == Pending) all {
        s.replies == 0,
        s.notices == 0,
        s.routee1Pending,
        s.routee2Pending,
      } else all {
        s.replies == 1,
        not(s.watching),
      },
    } else if (s.layout == Unqueryable) all {
      s.kind == Gather,
      s.outcome == Pending,
      s.timerKey == 0,
      s.deadline == 0,
      s.replies == 0,
      s.notices == 0,
      not(s.watching),
    } else if (s.outcome == Pending) all {
      s.replies == 0,
      s.notices == 0,
      if (s.timerKey == 1) s.deadline > s.now else s.deadline == 0,
      s.kind == Ask implies s.timerKey == 0,
      (s.kind == Gather and not(s.deadlineSystemTerminated)) implies s.timerKey == 1,
    } else all {
      s.timerKey == 0,
      s.deadline == 0,
      s.replies == 1,
      not(s.watching),
    }

  val raceInvariant: bool =
    if (s.layout == MultiRoutee) all {
      s.kind == Gather,
      s.outcome == Pending implies s.winner == 0,
      s.outcome == Replied implies (s.winner == 1 or s.winner == 2),
      s.winner == 1 implies not(s.routee1Pending),
      s.winner == 2 implies not(s.routee2Pending),
      (s.outcome == TimedOut or s.outcome == Stopped) implies s.winner == 0,
      before.winner != 0 implies s.winner == before.winner,
      before.outcome != Pending implies (s.outcome == before.outcome and s.replies == 1),
    } else all {
      not(s.routee1Pending),
      not(s.routee2Pending),
      s.winner == 0,
      s.gatherDeadLetters == 0,
    }

  val transitionInvariant: bool = match lastAction {
    | StartAsk => s == ask
    | Start => s == gather
    | StartSeveral => s == unqueryable
    | StartNoRoutee => s == unqueryable
    | StartRemoteRoutee => s == remoteRoutee
    | StartRemoteDeadline => s == remoteDeadline
    | StartRace => s == multiRoutee
    | ReplaceClock(_) => all {
        s.timerKey == before.timerKey,
        s.outcome == before.outcome,
        s.watching == before.watching,
        armed(before) implies s.deadline - s.now == before.deadline - before.now,
      }
    | Advance(pick) =>
        if (before.layout == MultiRoutee) (
          if (armed(before) and pick.reading >= before.deadline)
            s.timerKey == 0 and s.outcome == (if (before.outcome == Pending) TimedOut else before.outcome)
          else s.outcome == before.outcome and s.timerKey == before.timerKey
        ) else (
          if (armed(before) and pick.reading >= before.deadline) s.outcome == TimedOut
          else s.outcome == before.outcome
        )
    | Watch => s.watching == (before.outcome == Pending) and s.outcome == before.outcome
    | Unwatch => not(s.watching) and s.outcome == before.outcome
    | Reply => s.outcome == (if (before.outcome == Pending) Replied else before.outcome)
    | ReplyFailure => s.outcome == (if (before.outcome == Pending) Failed else before.outcome)
    | ReplyAt(pick) =>
        if (before.outcome == Pending)
          s.outcome == (if (pick.reading >= before.deadline) TimedOut else Replied)
        else s.outcome == before.outcome
    | ReplyFrom(pick) => all {
        if (routeePending(before, pick.routee) and before.outcome == Pending)
          s.outcome == Replied and s.winner == pick.routee
        else s.outcome == before.outcome and s.winner == before.winner,
        not(routeePending(s, pick.routee)),
      }
    | StopRoutee(pick) => all {
        if (routeePending(before, pick.routee) and before.outcome == Pending)
          s.outcome == Stopped and s.winner == 0
        else s.outcome == before.outcome and s.winner == before.winner,
        not(routeePending(s, pick.routee)),
      }
    | Terminate => s == { ...before, systemTerminated: true }
    | TerminateDeadlineSystem => all {
        s.outcome == before.outcome,
        s.timerKey == 0,
        s.replies == before.replies,
        s.notices == before.notices,
        s.deadlineSystemTerminated,
      }
    | StopFromSystem => s.outcome == (if (before.outcome == Pending) Stopped else before.outcome)
    | StopFromContext => s.outcome == (if (before.outcome == Pending) Stopped else before.outcome)
  }

  val noticeInvariant: bool = {
    val completing = before.outcome == Pending and s.outcome != Pending and before.watching
    val watchingEnded = lastAction == Watch and before.outcome != Pending
    s.notices == before.notices + (if (completing or watchingEnded) 1 else 0)
  }

  val systemInvariant: bool = all {
    s.kind == before.kind,
    s.layout == before.layout,
    s.systemTerminated == (before.systemTerminated or lastAction == Terminate),
    s.deadlineSystemTerminated == (before.deadlineSystemTerminated or lastAction == TerminateDeadlineSystem),
  }

  // Each reply or Status.Failure that finds an ask's address ended is one dead
  // letter, and nothing else is.
  val askDeadLetterInvariant: bool =
    s.askDeadLetters == before.askDeadLetters
      + (if ((lastAction == Reply or lastAction == ReplyFailure) and before.kind == Ask and before.outcome != Pending) 1 else 0)

  // In a multi-routee race, only a reply to an already-ended routee address is
  // dead-lettered; a loser's first reply completes its own ask without a dead letter.
  val gatherDeadLetterInvariant: bool = {
    val lateRaceReply = match lastAction {
      | ReplyFrom(pick) => before.layout == MultiRoutee and not(routeePending(before, pick.routee))
      | _ => false
    }
    s.gatherDeadLetters == before.gatherDeadLetters + (if (lateRaceReply) 1 else 0)
  }

  val invariant: bool =
    timerInvariant
      and raceInvariant
      and transitionInvariant
      and noticeInvariant
      and systemInvariant
      and askDeadLetterInvariant
      and gatherDeadLetterInvariant

  // The ask's reply address.

  run askStopFromSystemTest = begin(ask, StartAsk)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(stopFromSystem).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)
    .then(reply).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and s.askDeadLetters == 1 and invariant)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)

  run askReplyAfterReplyTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.askDeadLetters == 0 and invariant)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.askDeadLetters == 1 and invariant)
    .then(reply).expect(s.askDeadLetters == 2 and invariant)

  run askStopFromContextTest = begin(ask, StartAsk)
    .then(watch)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run askStopAfterReplyTest = begin(ask, StartAsk)
    .then(watch).expect(s.watching and s.notices == 0 and invariant)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.notices == 1 and not(s.watching) and invariant)
    .then(stopFromSystem)
    .then(stopFromContext).expect(s.outcome == Replied and s.replies == 1 and s.notices == 1 and invariant)

  run askUnwatchBeforeStopTest = begin(ask, StartAsk)
    .then(watch)
    .then(unwatch)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 0 and invariant)

  run askReplyFailureTest = begin(ask, StartAsk)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(replyFailure).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and s.askDeadLetters == 0 and invariant)
    .then(reply).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and s.askDeadLetters == 1 and invariant)
    .then(replyFailure).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and s.askDeadLetters == 2 and invariant)
    .then(stopFromSystem).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and invariant)

  run askReplyFailureAfterReplyTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.askDeadLetters == 0 and invariant)
    .then(replyFailure).expect(s.outcome == Replied and s.replies == 1 and s.askDeadLetters == 1 and invariant)

  // The scatter-gather's reply address.

  run clockExpiresTest = begin(gather, Start)
    .then(advance(12))
    .then(replaceClock(100)).expect(s.deadline == 103 and s.timerKey == 1)
    .then(advance(102)).expect(s.outcome == Pending)
    .then(replaceClock(4)).expect(s.deadline == 5 and s.timerKey == 1)
    .then(advance(5)).expect(s.outcome == TimedOut and s.timerKey == 0)
    .then(reply).expect(s.replies == 1 and invariant)

  run clockCancelsTest = begin(gather, Start)
    .then(advance(12))
    .then(replaceClock(1)).expect(s.deadline == 4 and s.timerKey == 1)
    .then(replaceClock(100)).expect(s.deadline == 103 and s.timerKey == 1)
    .then(reply).expect(s.outcome == Replied and s.timerKey == 0)
    .then(advance(104)).expect(s.replies == 1 and invariant)

  run replyAtDeadlineTest = begin(gather, Start)
    .then(advance(12))
    .then(watch)
    .then(replaceClock(100)).expect(s.deadline == 103)
    .then(replyAt(103)).expect(s.outcome == TimedOut and s.notices == 1 and invariant)
    .then(reply).expect(s.replies == 1 and s.notices == 1 and invariant)

  run onlySeveralRouteesTest = begin(unqueryable, StartSeveral)
    .expect(s.outcome == Pending and s.replies == 0 and s.timerKey == 0 and invariant)
    .then(advance(15)).expect(s.outcome == Pending and s.replies == 0 and s.timerKey == 0 and invariant)

  run onlyNoRouteeTest = begin(unqueryable, StartNoRoutee)
    .expect(s.outcome == Pending and s.replies == 0 and s.timerKey == 0 and invariant)
    .then(advance(15)).expect(s.outcome == Pending and s.replies == 0 and s.timerKey == 0 and invariant)

  run watchReplyTest = begin(gather, Start)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(watch).expect(s.notices == 0)
    .then(reply).expect(s.notices == 1 and not(s.watching))
    .then(reply).expect(s.notices == 1)
    .then(watch).expect(s.notices == 2 and invariant)

  run watchTimeoutTest = begin(gather, Start)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(advance(14)).expect(s.notices == 0)
    .then(replaceClock(100)).expect(s.deadline == 101 and s.notices == 0)
    .then(advance(101)).expect(s.outcome == TimedOut and s.notices == 1)
    .then(reply).expect(s.notices == 1 and invariant)

  run unwatchBeforeTimeoutTest = begin(gather, Start)
    .then(watch)
    .then(unwatch).expect(not(s.watching))
    .then(advance(15)).expect(s.outcome == TimedOut and s.notices == 0 and invariant)

  run unwatchBeforeReplyTest = begin(gather, Start)
    .then(watch)
    .then(unwatch).expect(not(s.watching))
    .then(reply).expect(s.outcome == Replied and s.notices == 0 and invariant)

  run terminateLeavesDeadlineTest = begin(remoteRoutee, StartRemoteRoutee)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(terminate).expect(s.outcome == Pending and s.timerKey == 1 and s.replies == 0 and s.notices == 0 and invariant)
    .then(advance(14)).expect(s.outcome == Pending and invariant)
    .then(advance(15)).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run terminateThenReplyTest = begin(remoteRoutee, StartRemoteRoutee)
    .then(terminate).expect(s.outcome == Pending and invariant)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.notices == 0 and invariant)
    .then(watch).expect(s.notices == 1 and invariant)

  run terminateAfterReplyTest = begin(remoteRoutee, StartRemoteRoutee)
    .then(watch)
    .then(reply).expect(s.outcome == Replied and s.notices == 1)
    .then(terminate).expect(s.outcome == Replied and s.notices == 1 and invariant)

  run deadlineSystemEndsPendingTest = begin(remoteDeadline, StartRemoteDeadline)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(terminateDeadlineSystem).expect(s.outcome == Pending and s.timerKey == 0 and s.deadline == 0 and invariant)
    .then(advance(20)).expect(s.outcome == Pending and s.replies == 0 and s.notices == 0 and invariant)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run deadlineSystemAfterExpiryTest = begin(remoteDeadline, StartRemoteDeadline)
    .then(watch)
    .then(advance(15)).expect(s.outcome == TimedOut and s.notices == 1)
    .then(terminateDeadlineSystem).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)

  run stopFromSystemTest = begin(gather, Start)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(stopFromSystem).expect(s.outcome == Stopped and s.timerKey == 0 and s.replies == 1 and s.notices == 1 and invariant)
    .then(reply).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)
    .then(advance(20)).expect(s.replies == 1 and s.notices == 1 and invariant)
    .then(stopFromSystem).expect(s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run stopFromContextTest = begin(remoteRoutee, StartRemoteRoutee)
    .then(watch)
    .then(stopFromContext).expect(s.outcome == Stopped and s.timerKey == 0 and s.replies == 1 and s.notices == 1 and invariant)
    .then(reply)
    .then(advance(20))
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)

  run stopReplyWithoutWatcherTest = begin(gather, Start)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 0 and invariant)
    .then(watch).expect(s.notices == 1 and invariant)

  run stopReplyAfterTimeoutTest = begin(gather, Start)
    .then(watch)
    .then(advance(15)).expect(s.outcome == TimedOut and s.notices == 1)
    .then(stopFromContext).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)
    .then(stopFromSystem).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)
  run gatherReplyFailureTest = begin(gather, Start)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(replyFailure).expect(s.outcome == Failed and s.timerKey == 0 and s.replies == 1 and s.notices == 1 and invariant)
    .then(advance(20)).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and invariant)

  // Negative controls (#1907): broken transitions kept out of `step`, each
  // checked with `not(invariant)` so `quint test` proves the invariant rejects
  // double completion, misclassified Status.Failure, dropped late replies, and
  // missed watcher notices.

  action bugDoubleReply: bool =
    transition(complete(s, Replied), Reply)

  action bugDoubleFailureOverwritesReply: bool =
    transition(complete(s, Failed), ReplyFailure)

  action bugFailureAsReplied: bool =
    transition(if (s.outcome == Pending) complete(s, Replied) else lateReply(s), ReplyFailure)

  action bugDropLateAskReply: bool =
    transition(if (s.outcome == Pending) complete(s, Replied) else s, Reply)

  action bugStopSkipsWatcherNotice: bool =
    transition({ ...stop(s), notices: s.notices }, StopFromSystem)

  // #130: completing a watched normal ask via reply skips the watcher's Terminated notice.
  action bugAskReplySkipsWatcherNotice: bool = all {
    s.kind == Ask,
    s.layout == Local,
    s.outcome == Pending,
    s.watching,
    transition({ ...complete(s, Replied), notices: s.notices }, Reply),
  }

  run bugDoubleReplyViolatesInvariantTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and invariant)
    .then(bugDoubleReply).expect(s.replies == 2 and not(invariant))

  run bugDoubleFailureOverwritesReplyViolatesInvariantTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and invariant)
    .then(bugDoubleFailureOverwritesReply).expect(s.outcome == Failed and s.replies == 2 and not(invariant))

  run bugFailureAsRepliedViolatesInvariantTest = begin(ask, StartAsk)
    .then(bugFailureAsReplied).expect(s.outcome == Replied and not(invariant))

  run bugDropLateAskReplyViolatesInvariantTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.askDeadLetters == 0 and invariant)
    .then(bugDropLateAskReply).expect(s.askDeadLetters == 0 and not(invariant))

  run bugStopSkipsWatcherNoticeViolatesInvariantTest = begin(ask, StartAsk)
    .then(watch)
    .then(bugStopSkipsWatcherNotice).expect(s.outcome == Stopped and s.notices == 0 and not(invariant))

  run bugAskReplySkipsWatcherNoticeViolatesInvariantTest = begin(ask, StartAsk)
    .then(watch).expect(s.watching and s.notices == 0 and invariant)
    .then(bugAskReplySkipsWatcherNotice).expect(s.outcome == Replied and s.replies == 1 and s.notices == 0 and not(noticeInvariant) and not(invariant))

  // Multi-routee race: first-completed winner selection (ScatterGatherFirstCompleted).

  run raceSecondRouteeWinsTest = begin(multiRoutee, StartRace)
    .then(replyFrom(2)).expect(s.outcome == Replied and s.winner == 2 and s.replies == 1 and s.timerKey == 1 and s.gatherDeadLetters == 0 and invariant)
    .then(replyFrom(1)).expect(s.outcome == Replied and s.winner == 2 and s.replies == 1 and s.timerKey == 0 and s.gatherDeadLetters == 0 and invariant)
    .then(replyFrom(2)).expect(s.outcome == Replied and s.winner == 2 and s.replies == 1 and s.gatherDeadLetters == 1 and invariant)
    .then(advance(15)).expect(s.outcome == Replied and s.winner == 2 and s.replies == 1 and invariant)

  run raceFirstRouteeWinsLoserExpiresTest = begin(multiRoutee, StartRace)
    .then(replyFrom(1)).expect(s.outcome == Replied and s.winner == 1 and s.replies == 1 and s.timerKey == 1 and invariant)
    .then(advance(15)).expect(s.outcome == Replied and s.winner == 1 and s.replies == 1 and s.timerKey == 0 and invariant)
    .then(replyFrom(2)).expect(s.outcome == Replied and s.winner == 1 and s.replies == 1 and s.gatherDeadLetters == 1 and invariant)

  run raceBothExpireTest = begin(multiRoutee, StartRace)
    .then(advance(15)).expect(s.outcome == TimedOut and s.winner == 0 and s.replies == 1 and s.timerKey == 0 and invariant)
    .then(replyFrom(1)).expect(s.outcome == TimedOut and s.replies == 1 and s.gatherDeadLetters == 1 and invariant)
    .then(replyFrom(2)).expect(s.outcome == TimedOut and s.replies == 1 and s.gatherDeadLetters == 2 and invariant)

  run raceStopFirstRouteeBlocksSecondTest = begin(multiRoutee, StartRace)
    .then(stopRoutee(1)).expect(s.outcome == Stopped and s.winner == 0 and s.replies == 1 and s.timerKey == 1 and invariant)
    .then(replyFrom(2)).expect(s.outcome == Stopped and s.winner == 0 and s.replies == 1 and s.timerKey == 0 and s.gatherDeadLetters == 0 and invariant)

  // Negative controls (#1894): each test reaches a broken state and confirms
  // `invariant` rejects it.

  run bugDoubleReplyBreaksInvariantTest = begin(gather, Start)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and invariant)
    .then(replyBugDoubleCompletes).expect(not(timerInvariant) and not(invariant))

  run bugSkipWatcherNoticeBreaksInvariantTest = begin(gather, Start)
    .then(watch).expect(s.watching and invariant)
    .then(stopBugSkipsWatcherNotice).expect(not(noticeInvariant) and not(invariant))

  run bugAskLateReplyDroppedBreaksInvariantTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.askDeadLetters == 0 and invariant)
    .then(askReplyBugDropsDeadLetter).expect(not(askDeadLetterInvariant) and not(invariant))

  run bugRaceSecondRouteeOverwritesWinnerTest = begin(multiRoutee, StartRace)
    .then(replyFrom(2)).expect(s.winner == 2 and invariant)
    .then(replyFromBugOverwritesWinner(1)).expect(not(raceInvariant) and not(invariant))

  run bugRaceSecondRouteeDoubleCompletesTest = begin(multiRoutee, StartRace)
    .then(replyFrom(2)).expect(s.winner == 2 and s.replies == 1 and invariant)
    .then(replyFromBugDoubleCompletes(1)).expect(not(timerInvariant) and not(raceInvariant) and not(invariant))

  run bugRaceLoserDeadLetteredTest = begin(multiRoutee, StartRace)
    .then(replyFrom(2)).expect(s.winner == 2 and s.gatherDeadLetters == 0 and invariant)
    .then(replyFromBugDeadLettersLoser(1)).expect(not(gatherDeadLetterInvariant) and not(invariant))

  run bugRaceDuplicateReplyDroppedTest = begin(multiRoutee, StartRace)
    .then(replyFrom(2)).expect(s.winner == 2 and invariant)
    .then(replyFromBugDropsDuplicateDeadLetter(2)).expect(not(gatherDeadLetterInvariant) and not(invariant))

  // Negative controls (#131): a non-empty list with only Several or NoRoutee
  // must stay pending with zero timers instead of failing early with NoRoutees.
  pure val bugEarlyNoRoutees = { ...unqueryable, outcome: NoRoutees, replies: 1 }

  run bugOnlySeveralFailsEarlyTest = begin(bugEarlyNoRoutees, StartSeveral)
    .expect(s.outcome == NoRoutees and s.replies == 1 and not(timerInvariant) and not(transitionInvariant) and not(invariant))

  run bugOnlyNoRouteeFailsEarlyTest = begin(bugEarlyNoRoutees, StartNoRoutee)
    .expect(s.outcome == NoRoutees and s.replies == 1 and not(timerInvariant) and not(transitionInvariant) and not(invariant))
}
