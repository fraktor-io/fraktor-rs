// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Copyright (c) 2026 fraktor-rs contributors
//
// How the run of a mailbox reaches an executor directly through the mailbox's
// waiting-run slot without a shared list or end-time gather (#105, #1564, #2446).
//
// The executor gets the mailbox itself, called a box here (#2480). A box knows
// no number, so the thread that runs it takes whichever run waits. The number
// in `boxes` only names the hand-over that the box came from, for the replay.
// The sender keeps the number of its run, to take back no newer one.
//
// The rules count contexts by sums and not by the sizes of filtered sets, and
// `owned` counts the boxes that own a run. The solver of `quint verify` compares
// all pairs of elements for the size of a set.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
//   dispatch/Dispatcher.scala:146-171 : `registerForExecution` hands the
//       mailbox that won the scheduled bit to the executor, retries once on
//       rejection, then clears the bit and reports the error.
//   dispatch/Mailbox.scala:216-238, 262-272 : the scheduled bit and `run`,
//       which clears the bit at the end and re-schedules when messages remain.
//   dispatch/AbstractDispatcher.scala:279-285 : `unregister` closes the mailbox
//       of a stopping actor.
//
// Stage 2 (#2446) simplification:
//   - Guardians have their own mailboxes, so the shared manual list carries no
//     guardian work and no end-time `gather` moves runs out of mailboxes.
//   - Only forced release (`Executor::force_release`) closes open mailboxes
//     from outside.
module dispatcher_direct_run_impl {
  import direct_run_rules as contract from "../../../bundle/specs/interface/system_termination_contract"

  pure val CALLERS = Set(1, 2, 3)
  pure val WORKERS = Set(11, 12)
  pure val CTX = CALLERS.union(WORKERS)
  pure val MAILBOXES = Set("a", "b")

  type Ref = (str, int)
  type Scope = { sends: int, refusals: int, shut: bool, dies: bool }
  type State = {
    mode: str,
    scope: Scope,
    sched: str -> bool,
    closed: str -> bool,
    waiting: str -> int,
    last: str -> int,
    msgs: str -> int,
    boxes: Set[Ref],
    // The boxes of each mailbox that own their run, which only `boxOwnsRun` has.
    owned: str -> int,
    shares: int,
    alive: bool,
    open: bool,
    pc: int -> str,
    at: int -> str,
    no: int -> int,
    sends: int,
    refusals: int,
    refusedIdle: str -> bool,
    tookNewer: bool,
  }

  pure val CORE = { sends: 3, refusals: 2, shut: false, dies: true }
  pure val SHUT = { sends: 3, refusals: 2, shut: true, dies: true }
  pure val ALL = { sends: 10, refusals: 4, shut: true, dies: true }

  var s: State
  var seen: contract::Contract

  pure def start(mode: str, scope: Scope): State = {
    mode: mode,
    scope: scope,
    sched: MAILBOXES.mapBy(_ => false),
    closed: MAILBOXES.mapBy(_ => false),
    waiting: MAILBOXES.mapBy(_ => 0),
    last: MAILBOXES.mapBy(_ => 0),
    msgs: MAILBOXES.mapBy(_ => 0),
    boxes: Set(),
    owned: MAILBOXES.mapBy(_ => 0),
    shares: 0,
    alive: true,
    open: true,
    pc: CTX.mapBy(_ => "idle"),
    at: CTX.mapBy(_ => "a"),
    no: CTX.mapBy(_ => 0),
    sends: 0,
    refusals: 0,
    refusedIdle: MAILBOXES.mapBy(_ => false),
    tookNewer: false,
  }

  pure def among(t: State, pcs: Set[str]): Set[int] = CTX.filter(c => pcs.contains(t.pc.get(c)))

  pure def bit(b: bool): int = if (b) 1 else 0

  pure def isAt(t: State, c: int, m: str, p: str): bool = t.pc.get(c) == p and t.at.get(c) == m

  pure def handing(t: State, c: int, m: str): bool = isAt(t, c, m, "hand") or isAt(t, c, m, "refused")

  // How many of the five contexts are in one place. These are the members of CTX.
  pure def sumOf(one: int, two: int, three: int, eleven: int, twelve: int): int = one + two + three + eleven + twelve

  pure def handingOn(t: State, m: str): int =
    sumOf(bit(handing(t, 1, m)), bit(handing(t, 2, m)), bit(handing(t, 3, m)), bit(handing(t, 11, m)), bit(handing(t, 12, m)))

  pure def runningOn(t: State, m: str): int =
    sumOf(
      bit(isAt(t, 1, m, "running")), bit(isAt(t, 2, m, "running")), bit(isAt(t, 3, m, "running")),
      bit(isAt(t, 11, m, "running")), bit(isAt(t, 12, m, "running")),
    )

  pure def wonOn(t: State, m: str): int =
    sumOf(
      bit(isAt(t, 1, m, "won")), bit(isAt(t, 2, m, "won")), bit(isAt(t, 3, m, "won")),
      bit(isAt(t, 11, m, "won")), bit(isAt(t, 12, m, "won")),
    )

  pure def inBoxes(t: State, m: str): int =
    if (t.mode != "boxOwnsRun") 0 else t.owned.get(m) + handingOn(t, m)

  pure def places(t: State, m: str): int =
    wonOn(t, m) + runningOn(t, m) + inBoxes(t, m) + bit(t.waiting.get(m) != 0)

  pure def oneRunPerMailbox(t: State): bool = MAILBOXES.forall(m =>
    t.closed.get(m) or places(t, m) == bit(t.sched.get(m))
  )

  pure def oneRunner(t: State): bool = MAILBOXES.forall(m => runningOn(t, m) <= 1)

  // Every context is at "a" or "b", so the places of both are all live work.
  pure def live(t: State): int = places(t, "a") + places(t, "b")

  pure def sharesBalanced(t: State): bool = t.shares == live(t)

  pure def numberHasABox(t: State): bool = MAILBOXES.forall(m =>
    t.waiting.get(m) == 0 or not(t.alive)
      or t.boxes.contains((m, t.waiting.get(m)))
      or CTX.exists(c => handing(t, c, m) and t.no.get(c) == t.waiting.get(m))
  )

  // Two boxes of one mailbox would compete for its only waiting run. A box has
  // the last number of its mailbox, so a mailbox has one box at most, and nobody
  // hands the mailbox over while the executor has it. This says more than that
  // the boxes and the hand-overs of a mailbox are one at most.
  pure def oneBoxPerMailbox(t: State): bool = and {
    t.boxes.forall(r => r._2 == t.last.get(r._1) and CTX.forall(c => not(handing(t, c, r._1)))),
    MAILBOXES.forall(m => handingOn(t, m) <= 1),
  }

  pure def refusalTakesItsOwn(t: State): bool = not(t.tookNewer)

  pure def noStrandedMessage(t: State): bool = MAILBOXES.forall(m =>
    t.msgs.get(m) == 0 or t.sched.get(m) or t.closed.get(m) or t.refusedIdle.get(m)
  )

  pure def closedKeepsNothing(t: State): bool = MAILBOXES.forall(m =>
    not(t.closed.get(m)) or t.waiting.get(m) == 0
  )

  pure def closeIsAnnounced(t: State): bool =
    t.open or MAILBOXES.forall(m => t.closed.get(m))

  pure def quiet(t: State): bool = CTX.forall(c => t.pc.get(c) == "idle")

  pure def quietMeansNothingLeft(t: State): bool =
    not(quiet(t) and t.alive and t.open and t.boxes == Set())
      or (t.shares == 0 and MAILBOXES.forall(m => t.waiting.get(m) == 0))

  pure def observeContract(c: contract::Contract, t: State): contract::Contract =
    contract::observe(
      c,
      oneRunPerMailbox(t) and oneRunner(t),
      sharesBalanced(t),
      closedKeepsNothing(t),
      refusalTakesItsOwn(t),
    )

  pure def goto(t: State, c: int, p: str): State = { ...t, pc: t.pc.set(c, p) }
  pure def done(t: State, c: int): State = { ...t, pc: t.pc.set(c, "idle"), at: t.at.set(c, "a"), no: t.no.set(c, 0) }

  pure def sent(t: State, c: int, m: str): State = {
    val u = { ...t, msgs: t.msgs.setBy(m, x => x + 1), sends: t.sends + 1, refusedIdle: t.refusedIdle.set(m, false) }
    if (t.sched.get(m)) u
    else goto({ ...u, sched: t.sched.set(m, true), shares: t.shares + 1, at: t.at.set(c, m) }, c, "won")
  }

  pure def submitted(t: State, c: int): State = {
    val m = t.at.get(c)
    if (t.closed.get(m) and t.mode != "noRecheck") done({ ...t, shares: t.shares - 1 }, c)
    else {
      val n = t.last.get(m) + 1
      val u = { ...t, last: t.last.set(m, n), no: t.no.set(c, n) }
      if (t.mode == "boxOwnsRun") goto(u, c, "hand")
      else goto({ ...u, waiting: t.waiting.set(m, n) }, c, "hand")
    }
  }

  pure def accepted(t: State, c: int): State =
    done({
      ...t,
      boxes: t.boxes.union(Set((t.at.get(c), t.no.get(c)))),
      owned: if (t.mode == "boxOwnsRun") t.owned.setBy(t.at.get(c), x => x + 1) else t.owned,
    }, c)

  pure def refusedOnce(t: State, c: int): State =
    goto({ ...t, refusals: if (t.alive) t.refusals + 1 else t.refusals }, c, "refused")

  pure def refusedTwice(t: State, c: int): State = {
    val m = t.at.get(c)
    val own = t.mode == "boxOwnsRun" or t.waiting.get(m) == t.no.get(c)
    val u = { ...t, refusals: if (t.alive) t.refusals + 1 else t.refusals }
    if (u.mode == "refusedLeaves") done(u, c)
    else if (own or (u.mode == "refusalByMailbox" and u.waiting.get(m) != 0))
      done({
        ...u,
        sched: if (u.mode == "refusedStaysScheduled") u.sched else u.sched.set(m, false),
        shares: u.shares - 1,
        waiting: if (u.mode == "refusedKeepsNumber") u.waiting else u.waiting.set(m, 0),
        refusedIdle: u.refusedIdle.set(m, own),
        tookNewer: u.tookNewer or not(own),
      }, c)
    else done(u, c)
  }

  pure def ranBox(t: State, w: int, r: Ref): State = {
    val m = r._1
    val u = {
      ...t,
      boxes: t.boxes.exclude(Set(r)),
      owned: if (t.mode == "boxOwnsRun") t.owned.setBy(m, x => x - 1) else t.owned,
    }
    val n = if (u.mode == "boxOwnsRun") r._2 else u.waiting.get(m)
    if (not(u.open) or u.mode == "boxRunsNothing") u
    else if (n != 0) goto({ ...u, waiting: u.waiting.set(m, 0), at: u.at.set(w, m), no: u.no.set(w, n) }, w, "running")
    else u
  }

  pure def finished(t: State, w: int): State = {
    val m = t.at.get(w)
    val left = if (t.msgs.get(m) > 0) t.msgs.get(m) - 1 else 0
    val u = { ...t, msgs: t.msgs.set(m, left) }
    if (left > 0 and not(u.closed.get(m)) and u.open and u.mode != "noLookAgain") {
      val n = u.last.get(m) + 1
      if (u.mode == "boxOwnsRun") goto({ ...u, last: u.last.set(m, n), no: u.no.set(w, n) }, w, "hand")
      else goto({ ...u, last: u.last.set(m, n), waiting: u.waiting.set(m, n), no: u.no.set(w, n) }, w, "hand")
    } else {
      done({ ...u, sched: u.sched.set(m, false), shares: u.shares - 1 }, w)
    }
  }

  pure def stoppedInRun(t: State, w: int): State = {
    val m = t.at.get(w)
    done({ ...t, closed: t.closed.set(m, true), msgs: t.msgs.set(m, 0), shares: t.shares - 1 }, w)
  }

  pure def closedMailbox(t: State, m: str): State = {
    val had = t.waiting.get(m) != 0
    {
      ...t,
      closed: t.closed.set(m, true),
      msgs: t.msgs.set(m, 0),
      waiting: if (t.mode == "closeKeepsNumber") t.waiting else t.waiting.set(m, 0),
      shares: if (had and t.mode != "closeKeepsShare") t.shares - 1 else t.shares,
    }
  }

  pure def shutSystem(t: State): State = {
    val dropped = bit(t.waiting.get("a") != 0) + bit(t.waiting.get("b") != 0)
    {
      ...t,
      open: t.mode == "silentClose",
      closed: MAILBOXES.mapBy(_ => true),
      msgs: MAILBOXES.mapBy(_ => 0),
      waiting: MAILBOXES.mapBy(_ => 0),
      shares: t.shares - dropped,
    }
  }

  pure def died(t: State): State = {
    ...t,
    alive: false,
    boxes: Set(),
    owned: MAILBOXES.mapBy(_ => 0),
    shares: t.shares - t.owned.get("a") - t.owned.get("b"),
  }

  action startWith(mode: str, scope: Scope): bool = {
    val t = start(mode, scope)
    all { s' = t, seen' = observeContract(contract::fresh, t) }
  }

  action init = {
    nondet scope = oneOf(Set(CORE, SHUT, ALL))
    startWith("none", scope)
  }

  // The name keeps the solver from working the state out once for each use.
  action applyState(t: State): bool = {
    val after = t
    all { s' = after, seen' = observeContract(seen, after) }
  }

  def free(c: int, group: Set[int]): bool =
    s.pc.get(c) == "idle" and group.forall(d => s.pc.get(d) == "idle" implies c <= d)

  def mayRefuse: bool = s.refusals < s.scope.refusals or not(s.alive)

  action step = any {
    all {
      s.sends < s.scope.sends,
      nondet c = oneOf(CALLERS)
      nondet m = oneOf(MAILBOXES)
      all { free(c, CALLERS), not(s.closed.get(m)), applyState(sent(s, c, m)) },
    },
    nondet c = oneOf(CALLERS)
    all { s.pc.get(c) == "won", applyState(submitted(s, c)) },
    nondet c = oneOf(CTX)
    all { s.pc.get(c) == "hand", s.alive, applyState(accepted(s, c)) },
    nondet c = oneOf(CTX)
    all { s.pc.get(c) == "hand", mayRefuse, applyState(refusedOnce(s, c)) },
    nondet c = oneOf(CTX)
    all { s.pc.get(c) == "refused", applyState(refusedTwice(s, c)) },
    all {
      s.boxes != Set(),
      nondet w = oneOf(WORKERS)
      nondet r = oneOf(s.boxes)
      all { free(w, WORKERS), applyState(ranBox(s, w, r)) },
    },
    nondet w = oneOf(WORKERS)
    all { s.pc.get(w) == "running", applyState(finished(s, w)) },
    nondet w = oneOf(WORKERS)
    all { s.pc.get(w) == "running", applyState(stoppedInRun(s, w)) },
    nondet c = oneOf(CALLERS)
    nondet m = oneOf(MAILBOXES)
    all { free(c, CALLERS), s.open, not(s.closed.get(m)), CTX.forall(d => not(isAt(s, d, m, "running"))), applyState(closedMailbox(s, m)) },
    nondet c = oneOf(CALLERS)
    all { s.scope.shut, free(c, CALLERS), s.open, CTX.forall(d => s.pc.get(d) != "running"), applyState(shutSystem(s)) },
    all { s.scope.dies, s.alive, applyState(died(s)) },
  }

  invariant contractKept = contract::contractHolds(seen)

  val invariant = and {
    contractKept,
    oneRunPerMailbox(s),
    oneRunner(s),
    sharesBalanced(s),
    numberHasABox(s),
    oneBoxPerMailbox(s),
    refusalTakesItsOwn(s),
    noStrandedMessage(s),
    closedKeepsNothing(s),
    closeIsAnnounced(s),
    quietMeansNothingLeft(s),
  }

  // #1564: a refused sender whose own run was already claimed leaves a newer
  // run in the mailbox untouched, whereas `refusalByMailbox` steals it.
  run refusalByMailboxViolatesContractTest = {
    val t0 = start("refusalByMailbox", CORE)
    val t1 = sent(t0, 1, "a")
    val t2 = submitted(t1, 1)
    val t3 = refusedOnce(t2, 1)
    // Simulate another worker having run (a, 1) and a newer run (a, 2) now waiting.
    val t4 = { ...t3, waiting: t3.waiting.set("a", 2), last: t3.last.set("a", 2), shares: 1 }
    val t5 = refusedTwice(t4, 1)
    all { s' = t5, seen' = observeContract(contract::fresh, t5) }
      .expect(not(refusalTakesItsOwn(s)) and not(contractKept))
  }

  // A box knows no number. If an executor kept a mailbox whose run was taken
  // back, that box would run the newer run, and the box of that run nothing.
  run boxTakesTheRunThatWaitsTest = {
    val t0 = submitted(sent(start("none", CORE), 1, "a"), 1)
    val t1 = { ...accepted(t0, 1), waiting: t0.waiting.set("a", 2), last: t0.last.set("a", 2) }
    val t2 = { ...t1, boxes: Set(("a", 1), ("a", 2)) }
    val t3 = ranBox(t2, 11, ("a", 1))
    val t4 = ranBox(t3, 12, ("a", 2))
    all { s' = t4, seen' = observeContract(contract::fresh, t4) }
      .expect(and {
        s.pc.get(11) == "running", s.no.get(11) == 2, s.pc.get(12) == "idle",
        oneRunner(s), oneRunPerMailbox(s), contractKept,
      })
  }
}

module dispatcher_direct_run_replay {
  import dispatcher_direct_run_impl.*

  type Step =
    | Init
    | Send({ c: int, m: str })
    | Submit({ c: int })
    | Accept({ c: int })
    | Refuse({ c: int })
    | RefuseAgain({ c: int })
    | RunBox({ c: int, m: str, n: int })
    | Finish({ c: int })
    | StopInRun({ c: int })
    | Close({ c: int, m: str })
    | Shut({ c: int })
    | Die
    | Rest

  var lastStep: Step

  action begin(mode: str): bool = all {
    startWith(mode, ALL),
    lastStep' = Init,
  }

  action replayInit = begin("none")

  action takeStep(t: State, step: Step): bool = all {
    applyState(t),
    lastStep' = step,
  }

  action rSend(c: int, m: str): bool = all {
    free(c, CALLERS),
    s.sends < s.scope.sends,
    not(s.closed.get(m)),
    takeStep(sent(s, c, m), Send({ c: c, m: m })),
  }
  action rSubmit(c: int): bool = all {
    s.pc.get(c) == "won",
    takeStep(submitted(s, c), Submit({ c: c })),
  }
  action rAccept(c: int): bool = all {
    s.pc.get(c) == "hand",
    s.alive,
    takeStep(accepted(s, c), Accept({ c: c })),
  }
  action rRefuse(c: int): bool = all {
    s.pc.get(c) == "hand",
    mayRefuse,
    takeStep(refusedOnce(s, c), Refuse({ c: c })),
  }
  action rRefuseAgain(c: int): bool = all {
    s.pc.get(c) == "refused",
    takeStep(refusedTwice(s, c), RefuseAgain({ c: c })),
  }
  action rRunBox(w: int, r: Ref): bool = all {
    free(w, WORKERS),
    s.boxes.contains(r),
    takeStep(ranBox(s, w, r), RunBox({ c: w, m: r._1, n: r._2 })),
  }
  action rFinish(w: int): bool = all {
    s.pc.get(w) == "running",
    takeStep(finished(s, w), Finish({ c: w })),
  }
  action rStopInRun(w: int): bool = all {
    s.pc.get(w) == "running",
    takeStep(stoppedInRun(s, w), StopInRun({ c: w })),
  }
  action rClose(c: int, m: str): bool = all {
    free(c, CALLERS),
    s.open,
    not(s.closed.get(m)),
    CTX.forall(d => not(isAt(s, d, m, "running"))),
    takeStep(closedMailbox(s, m), Close({ c: c, m: m })),
  }
  action rShut(c: int): bool = all {
    free(c, CALLERS),
    s.open,
    CTX.forall(d => s.pc.get(d) != "running"),
    takeStep(shutSystem(s), Shut({ c: c })),
  }
  action rDie: bool = all {
    s.alive,
    takeStep(died(s), Die),
  }
  action rRest: bool = all {
    s' = s,
    seen' = seen,
    lastStep' = Rest,
  }

  val starters = CALLERS.filter(c => free(c, CALLERS))
  action replayMessages = any {
    all {
      starters != Set(),
      nondet c = oneOf(starters)
      nondet m = oneOf(MAILBOXES)
      rSend(c, m),
    },
    all {
      among(s, Set("won")) != Set(),
      nondet c = oneOf(among(s, Set("won")))
      rSubmit(c),
    },
    all {
      among(s, Set("hand")) != Set(),
      nondet c = oneOf(among(s, Set("hand")))
      any { rAccept(c), rRefuse(c) },
    },
    all {
      among(s, Set("refused")) != Set(),
      nondet c = oneOf(among(s, Set("refused")))
      rRefuseAgain(c),
    },
    all {
      among(s, Set("running")) != Set(),
      nondet w = oneOf(among(s, Set("running")))
      rFinish(w),
    },
    all {
      WORKERS.filter(c => free(c, WORKERS)) != Set(),
      s.boxes != Set(),
      nondet w = oneOf(WORKERS.filter(c => free(c, WORKERS)))
      nondet r = oneOf(s.boxes)
      rRunBox(w, r),
    },
    rRest,
  }

  action replayStep = any {
    replayMessages,
    all {
      s.sends >= 3,
      nondet chance = oneOf(1.to(40))
      any {
        all {
          starters != Set(),
          nondet c = oneOf(starters)
          nondet m = oneOf(MAILBOXES)
          any {
            all { chance <= 2, rClose(c, m) },
            all { chance == 3, rShut(c) },
          },
        },
        all { chance == 4, rDie },
        all {
          among(s, Set("running")) != Set(),
          nondet w = oneOf(among(s, Set("running")))
          all { chance <= 6, rStopInRun(w) },
        },
      },
    },
  }

  action handsOver(c: int, m: str): bool = rSend(c, m).then(rSubmit(c)).then(rAccept(c))

  action refusedTwiceSeq(mode: str): bool =
    begin(mode).then(rSend(1, "a")).then(rSubmit(1)).then(rRefuse(1)).then(rRefuseAgain(1))
  run refusedTwiceTest = refusedTwiceSeq("none").then(handsOver(1, "a")).expect(invariant and s.msgs.get("a") == 2)
  run refusedStaysScheduledTest = refusedTwiceSeq("refusedStaysScheduled").expect(not(oneRunPerMailbox(s)))
  run refusedKeepsNumberTest = refusedTwiceSeq("refusedKeepsNumber").expect(not(numberHasABox(s)) and not(sharesBalanced(s)))
  run refusedLeavesTest = refusedTwiceSeq("refusedLeaves").expect(not(quietMeansNothingLeft(s)))

  action closedLateSeq(mode: str): bool =
    begin(mode).then(rSend(1, "a")).then(rClose(2, "a")).then(rSubmit(1))
  run closedLateTest = closedLateSeq("none").expect(invariant and s.pc.get(1) == "idle" and s.shares == 0)
  run noRecheckTest = closedLateSeq("noRecheck").expect(not(closedKeepsNothing(s)))

  action closedBoxSeq(mode: str): bool =
    begin(mode).then(handsOver(1, "a")).then(rClose(1, "a"))
  run closedBoxTest = closedBoxSeq("none").then(rRunBox(11, ("a", 1))).expect(invariant and quiet(s) and s.shares == 0)
  run closeKeepsNumberTest = closedBoxSeq("closeKeepsNumber").expect(not(closedKeepsNothing(s)))
  run closeKeepsShareTest = closedBoxSeq("closeKeepsShare").expect(not(sharesBalanced(s)))

  // The box is the way of its run into the system, so a box that takes nothing
  // leaves the run behind.
  run boxRunsNothingTest = begin("boxRunsNothing").then(handsOver(1, "a")).then(rRunBox(11, ("a", 1)))
    .expect(not(numberHasABox(s)) and not(quietMeansNothingLeft(s)))

  action secondMessageSeq(mode: str): bool =
    begin(mode).then(rSend(1, "a")).then(rSend(2, "a")).then(rSubmit(1)).then(rAccept(1))
      .then(rRunBox(11, ("a", 1))).then(rFinish(11))
  run secondMessageTest = secondMessageSeq("none").then(rAccept(11)).then(rRunBox(11, ("a", 2))).then(rFinish(11))
    .expect(invariant and quiet(s) and s.shares == 0)
  run noLookAgainTest = secondMessageSeq("noLookAgain").expect(not(noStrandedMessage(s)))

  action lostBoxSeq(mode: str): bool =
    begin(mode).then(handsOver(1, "a")).then(rDie)
  run lostBoxTest = lostBoxSeq("none").expect(invariant and s.waiting.get("a") == 1 and s.shares == 1)
  run boxOwnsRunTest = lostBoxSeq("boxOwnsRun").expect(not(oneRunPerMailbox(s)))

  action shutWithABoxSeq(mode: str): bool =
    begin(mode).then(handsOver(1, "a")).then(rShut(1))
  run shutWithABoxTest = shutWithABoxSeq("none").then(rRunBox(11, ("a", 1))).expect(invariant and quiet(s) and s.shares == 0)
  run silentCloseTest = shutWithABoxSeq("silentClose").expect(not(s.open) == false)
}
