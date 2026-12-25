// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Clean-room model of how a pooled system delivers messages to `/system` and
// `/` through their per-guardian actor mailboxes on
// `pekko.actor.internal-dispatcher` (#2395, #2446).
//
// Pekko v2.0.0:
// - The root (`/`), `/user`, and `/system` guardians are actors with mailboxes
//   on `pekko.actor.internal-dispatcher` (`ActorRefProvider.scala:545-606`).
//   Messages sent to them enqueue directly into their mailboxes and schedule
//   runs on the internal dispatcher pool without manual driving.
// - Each mailbox runs on at most one thread at a time and processes messages
//   in FIFO order (`dispatch/Mailbox.scala:226-295`). Independent guardians
//   (`/` and `/system`) can process messages concurrently on separate pool
//   threads.
// - Closing a mailbox routes every remaining queued message and every later
//   send to dead letters (`Mailbox.cleanUp`, `dispatch/Mailbox.scala:355-373`),
//   so no envelope is stranded or lost.
//
// Changed on purpose:
// - Models three envelopes (1 and 2 to `/system` in order, 3 to `/`) and two
//   internal-dispatcher pool threads so every overlap between enqueuing,
//   concurrent mailbox execution, and mailbox close fits in a small checkable
//   state space.
module pooled_boundary_delivery {
  import pooled_guardian_delivery_rules as contract from "../../../bundle/specs/interface/system_termination_contract"

  // "unsent" | "boundary" | "queued" | "delivering" | "delivered" | "dead" | "lost"
  type Place = str

  type Input =
    | Init
    | Enqueue({ envelope: int })
    | StartRun({ thread: int, guardian: str })
    | FinishRun({ thread: int })
    | CloseMailbox({ guardian: str })
    | Idle

  type State = {
    at: int -> Place,
    sysQueue: List[int],
    rootQueue: List[int],
    holding: int -> int,
    sysClosed: bool,
    rootClosed: bool,
    lastAction: str,
  }

  var input: Input
  var now: State
  var seen: contract::Contract

  pure val envelopes = Set(1, 2, 3)
  pure val threads = Set(1, 2)
  pure val guardians = Set("/system", "/")

  pure def recipientOf(e: int): str = if (e == 3) "/" else "/system"

  pure def isBusy(holding: int -> int, g: str): bool =
    threads.exists(t => holding.get(t) != 0 and recipientOf(holding.get(t)) == g)

  pure def anyStrandedIn(s: State): bool =
    envelopes.exists(e => s.at.get(e) == "boundary")

  pure def anyLostIn(s: State): bool =
    envelopes.exists(e => s.at.get(e) == "lost")

  pure def exclusiveIn(s: State): bool =
    s.holding.get(1) == 0 or s.holding.get(2) == 0
      or recipientOf(s.holding.get(1)) != recipientOf(s.holding.get(2))

  pure def orderIn(s: State): bool =
    s.at.get(2).in(Set("delivering", "delivered")) implies s.at.get(1) == "delivered"

  pure def track(c: contract::Contract, s: State): contract::Contract =
    contract::observe(c, anyStrandedIn(s), anyLostIn(s), exclusiveIn(s), orderIn(s))

  action apply(taken: Input, state: State): bool = all {
    input' = taken,
    now' = state,
    seen' = track(seen, state),
  }

  action init = {
    val start: State = {
      at: envelopes.mapBy(_ => "unsent"),
      sysQueue: [],
      rootQueue: [],
      holding: threads.mapBy(_ => 0),
      sysClosed: false,
      rootClosed: false,
      lastAction: "init",
    }
    all {
      input' = Init,
      now' = start,
      seen' = track(contract::fresh, start),
    }
  }

  // Send `e` to its guardian's mailbox: enqueues when open, or routes directly
  // to dead letters when the guardian's mailbox has closed.
  action enqueue(e: int): bool = all {
    now.at.get(e) == "unsent",
    e == 2 implies now.at.get(1) != "unsent",
    val g = recipientOf(e)
    val closed = if (g == "/system") now.sysClosed else now.rootClosed
    apply(Enqueue({ envelope: e }), {
      ...now,
      at: now.at.set(e, if (closed) "dead" else "queued"),
      sysQueue: if (g == "/system" and not(closed)) now.sysQueue.append(e) else now.sysQueue,
      rootQueue: if (g == "/" and not(closed)) now.rootQueue.append(e) else now.rootQueue,
      lastAction: "enqueue",
    }),
  }

  // Pool thread `t` claims the scheduled mailbox run of guardian `g` and starts
  // delivering the head envelope.
  action startRun(t: int, g: str): bool = all {
    now.holding.get(t) == 0,
    not(isBusy(now.holding, g)),
    val q = if (g == "/system") now.sysQueue else now.rootQueue
    val closed = if (g == "/system") now.sysClosed else now.rootClosed
    all {
      not(closed),
      q.length() > 0,
      val firstEnv = q[0]
      val restEnvs = q.slice(1, q.length())
      apply(StartRun({ thread: t, guardian: g }), {
        ...now,
        at: now.at.set(firstEnv, "delivering"),
        sysQueue: if (g == "/system") restEnvs else now.sysQueue,
        rootQueue: if (g == "/") restEnvs else now.rootQueue,
        holding: now.holding.set(t, firstEnv),
        lastAction: "startRun",
      }),
    },
  }

  // Pool thread `t` finishes delivering its envelope and releases the mailbox.
  action finishRun(t: int): bool = all {
    now.holding.get(t) != 0,
    val e = now.holding.get(t)
    apply(FinishRun({ thread: t }), {
      ...now,
      at: now.at.set(e, "delivered"),
      holding: now.holding.set(t, 0),
      lastAction: "finishRun",
    }),
  }

  // Close guardian `g`'s mailbox once idle, draining queued envelopes to dead letters.
  action closeMailbox(g: str): bool = all {
    not(isBusy(now.holding, g)),
    if (g == "/system") not(now.sysClosed) else not(now.rootClosed),
    val nextAt = envelopes.mapBy(e =>
      if (recipientOf(e) == g and now.at.get(e) == "queued") "dead" else now.at.get(e))
    apply(CloseMailbox({ guardian: g }), {
      ...now,
      at: nextAt,
      sysQueue: if (g == "/system") [] else now.sysQueue,
      rootQueue: if (g == "/") [] else now.rootQueue,
      sysClosed: now.sysClosed or g == "/system",
      rootClosed: now.rootClosed or g == "/",
      lastAction: "closeMailbox",
    }),
  }

  def isDone: bool = envelopes.forall(e => now.at.get(e).in(Set("delivered", "dead")))

  action idle = all {
    now.sysClosed and now.rootClosed and isDone,
    apply(Idle, { ...now, lastAction: "idle" }),
  }

  action step = {
    nondet e = oneOf(envelopes)
    nondet t = oneOf(threads)
    nondet g = oneOf(guardians)
    nondet late = oneOf(1.to(8))
    any {
      enqueue(e),
      startRun(t, g),
      finishRun(t),
      all { late == 1 or isDone, closeMailbox(g) },
      idle,
    }
  }

  // Defect actions for negative-control runs.
  action enqueueBugLeavesAtBoundary(e: int): bool = all {
    now.at.get(e) == "unsent",
    apply(Enqueue({ envelope: e }), {
      ...now,
      at: now.at.set(e, "boundary"),
      lastAction: "enqueue",
    }),
  }

  action startRunBugNoExclusivity(t: int, g: str): bool = all {
    now.holding.get(t) == 0,
    val q = if (g == "/system") now.sysQueue else now.rootQueue
    all {
      q.length() > 0,
      val firstEnv = q[0]
      val restEnvs = q.slice(1, q.length())
      apply(StartRun({ thread: t, guardian: g }), {
        ...now,
        at: now.at.set(firstEnv, "delivering"),
        sysQueue: if (g == "/system") restEnvs else now.sysQueue,
        rootQueue: if (g == "/") restEnvs else now.rootQueue,
        holding: now.holding.set(t, firstEnv),
        lastAction: "startRun",
      }),
    },
  }

  action closeMailboxBugDropsQueued(g: str): bool = all {
    not(isBusy(now.holding, g)),
    val nextAt = envelopes.mapBy(e =>
      if (recipientOf(e) == g and now.at.get(e) == "queued") "lost" else now.at.get(e))
    apply(CloseMailbox({ guardian: g }), {
      ...now,
      at: nextAt,
      sysQueue: if (g == "/system") [] else now.sysQueue,
      rootQueue: if (g == "/") [] else now.rootQueue,
      sysClosed: now.sysClosed or g == "/system",
      rootClosed: now.rootClosed or g == "/",
      lastAction: "closeMailbox",
    }),
  }

  action enqueueBugDropsAfterClose(e: int): bool = all {
    now.at.get(e) == "unsent",
    apply(Enqueue({ envelope: e }), {
      ...now,
      at: now.at.set(e, "lost"),
      lastAction: "enqueue",
    }),
  }

  invariant contractKept = contract::contractHolds(seen)
  val noStrandedEnvelope = not(anyStrandedIn(now))
  val oneAtATime = exclusiveIn(now)
  val inOrder = orderIn(now)
  val nothingLost = and {
    not(anyLostIn(now)),
    now.sysClosed implies now.sysQueue == [],
    now.rootClosed implies now.rootQueue == [],
  }

  val invariant = and { contractKept, noStrandedEnvelope, oneAtATime, inOrder, nothingLost }

  // #2395: idle pool delivers envelopes to `/system` in order without a caller driving.
  run fixedIdlePoolDeliversInOrderTest =
    init
      .then(enqueue(1))
      .then(enqueue(2))
      .then(startRun(1, "/system"))
      .expect(now.at.get(1) == "delivering" and invariant)
      .then(finishRun(1))
      .then(startRun(2, "/system"))
      .then(finishRun(2))
      .expect(now.at.get(1) == "delivered" and now.at.get(2) == "delivered" and invariant)

  // Independent guardians (`/` and `/system`) run concurrently on two pool threads.
  run fixedOtherGuardianIsDeliveredMeanwhileTest =
    init
      .then(enqueue(1)).then(enqueue(2)).then(enqueue(3))
      .then(startRun(1, "/system"))
      .then(startRun(2, "/"))
      .expect(now.holding.get(1) == 1 and now.holding.get(2) == 3 and invariant)
      .then(finishRun(1)).then(finishRun(2))
      .then(startRun(1, "/system")).then(finishRun(1))
      .expect(isDone and invariant)

  // Closing `/system`'s mailbox drains queued messages to dead letters and routes late sends there too.
  run fixedCloseDrainsAndRoutesLateSendsToDeadLettersTest =
    init
      .then(enqueue(1))
      .then(closeMailbox("/system"))
      .expect(now.at.get(1) == "dead" and invariant)
      .then(enqueue(2))
      .expect(now.at.get(2) == "dead" and invariant)

  // Negative controls: each breaks one rule of the invariant.
  run bugLeaveAtBoundaryStrandsEnvelopeTest =
    init
      .then(enqueueBugLeavesAtBoundary(1))
      .expect(not(noStrandedEnvelope) and not(contractKept) and not(invariant))

  run bugNoExclusivityDeliversTwoAtOnceTest =
    init
      .then(enqueue(1)).then(enqueue(2))
      .then(startRun(1, "/system"))
      .then(startRunBugNoExclusivity(2, "/system"))
      .expect(not(oneAtATime) and not(inOrder) and not(contractKept) and not(invariant))

  run bugDropAtCloseLosesEnvelopeTest =
    init
      .then(enqueue(1))
      .then(closeMailboxBugDropsQueued("/system"))
      .expect(not(nothingLost) and not(contractKept) and not(invariant))

  run bugDropAfterCloseLosesEnvelopeTest =
    init
      .then(closeMailbox("/system"))
      .then(enqueueBugDropsAfterClose(1))
      .expect(not(nothingLost) and not(contractKept) and not(invariant))
}
