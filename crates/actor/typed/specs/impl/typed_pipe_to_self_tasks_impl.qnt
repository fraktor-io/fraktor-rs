// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Per-future dispatcher tasks backing `ActorContext::pipe_to_self` via
// `DetachedFuture` (#2684). The mechanisms it states:
// - First poll runs inside `pipe_to_self`.
// - Multiple wakes before a poll coalesce into one poll (`wakeTwice`).
// - Spurious wakes poll once and stay pending (`wakeSpurious`).
// - A reentrant wake during a poll schedules one follow-up poll without losing
//   the wake (`completeReentrant`).
// - Dropping the last waker without waking releases the pending future cleanly
//   without running `map_result` (`dropSource`).
// - A dispatcher that refuses a poll drops the future and delivers a failure to
//   `map_result` (`refusePoll`, `Dispatcher.scala:103-118`) without panicking
//   the waking thread.
//
// Apache Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:280-294`
// - `actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118`
//
// Changed on purpose / Rust-specific:
// A Scala `Future` runs its `onComplete` callback without polling; Rust futures
// must be polled on `DetachedFuture` tasks scheduled onto the actor's
// dispatcher.
module typed_pipe_to_self_tasks_impl {
  import typed_pipe_to_self_tasks_rules as contract from "../boundary/typed_pipe_to_self_tasks_boundary"

  type Action = Init | PipePending | WakeSpurious | WakeTwice | Complete | CompleteReentrant | DropSource | RefusePoll

  pure val Idle = "idle"
  pure val Pending = "pending"

  var rule: str
  var lastAction: Action
  var phase: str
  var polls: int
  var live: int
  var handled: List[str]
  var mapRuns: int
  var seen: contract::Contract

  action initWith(broken: str): bool = all {
    rule' = broken,
    lastAction' = Init,
    phase' = Idle,
    polls' = 0,
    live' = 0,
    handled' = [],
    mapRuns' = 0,
    seen' = contract::fresh,
  }

  action init = initWith("correct")
  action initLosesWakeDuringPoll = initWith("losesWakeDuringPoll")
  action initPollsOnEveryWake = initWith("pollsOnEveryWake")
  action initKeepsDoneFuture = initWith("keepsDoneFuture")
  action initSwallowsRefusal = initWith("swallowsRefusal")
  action initKeepsAbandonedFuture = initWith("keepsAbandonedFuture")

  // Pipe a pending future: first poll runs inside `pipe_to_self`.
  action pipePending: bool = all {
    phase == Idle,
    lastAction' = PipePending,
    phase' = Pending,
    polls' = polls + 1,
    live' = live + 1,
    handled' = handled,
    mapRuns' = mapRuns,
    seen' = seen,
    rule' = rule,
  }

  // Source wakes without completing: polls once and remains pending.
  action wakeSpurious: bool = all {
    phase == Pending,
    lastAction' = WakeSpurious,
    phase' = Pending,
    polls' = polls + 1,
    live' = live,
    handled' = handled,
    mapRuns' = mapRuns,
    seen' = seen,
    rule' = rule,
  }

  // Source wakes twice before the dispatcher runs the poll: coalesced to 1 poll.
  action wakeTwice: bool = all {
    phase == Pending,
    val nextPolls = polls + (if (rule == "pollsOnEveryWake") 2 else 1)
    all {
      lastAction' = WakeTwice,
      phase' = Pending,
      polls' = nextPolls,
      live' = live,
      handled' = handled,
      mapRuns' = mapRuns,
      seen' = contract::observe(seen, false, nextPolls - polls > 1, false, false),
      rule' = rule,
    }
  }

  // Source completes the future: polled once, future dropped, result adapted.
  action complete: bool = all {
    phase == Pending,
    val nextLive = if (rule == "keepsDoneFuture") live else live - 1
    all {
      lastAction' = Complete,
      phase' = Idle,
      polls' = polls + 1,
      live' = nextLive,
      handled' = handled.append("ok"),
      mapRuns' = mapRuns + 1,
      seen' = contract::observe(seen, false, false, nextLive > 0, false),
      rule' = rule,
    }
  }

  // Future wakes itself during the first poll after wake, then completes on
  // the follow-up poll: 2 polls total, future dropped, result adapted.
  action completeReentrant: bool = all {
    phase == Pending,
    val nextPolls = polls + (if (rule == "losesWakeDuringPoll") 1 else 2)
    val lost = nextPolls - polls < 2
    val nextLive = if (lost or rule == "keepsDoneFuture") live else live - 1
    all {
      lastAction' = CompleteReentrant,
      phase' = if (lost) Pending else Idle,
      polls' = nextPolls,
      live' = nextLive,
      handled' = if (lost) handled else handled.append("ok"),
      mapRuns' = if (lost) mapRuns else mapRuns + 1,
      seen' = contract::observe(seen, lost, false, not(lost) and nextLive > 0, false),
      rule' = rule,
    }
  }

  // Source drops the last waker without waking: future is dropped, nothing sent.
  action dropSource: bool = all {
    phase == Pending,
    val nextLive = if (rule == "keepsAbandonedFuture") live else live - 1
    all {
      lastAction' = DropSource,
      phase' = Idle,
      polls' = polls,
      live' = nextLive,
      handled' = handled,
      mapRuns' = mapRuns,
      seen' = contract::observe(seen, false, false, nextLive > 0, false),
      rule' = rule,
    }
  }

  // Dispatcher refuses the poll task: future is dropped and `map_result`
  // receives a `PipedFailure::Panicked` refusal failure inside the actor.
  action refusePoll: bool = all {
    phase == Pending,
    val nextMapRuns = if (rule == "swallowsRefusal") mapRuns else mapRuns + 1
    val swallowed = nextMapRuns == mapRuns
    all {
      lastAction' = RefusePoll,
      phase' = if (swallowed) Pending else Idle,
      polls' = polls,
      live' = if (swallowed) live else live - 1,
      handled' = if (swallowed) handled else handled.append("refused"),
      mapRuns' = nextMapRuns,
      seen' = contract::observe(seen, false, false, false, swallowed),
      rule' = rule,
    }
  }

  action step = any {
    pipePending,
    wakeSpurious,
    wakeTwice,
    complete,
    completeReentrant,
    dropSource,
    refusePoll,
  }

  invariant contractKept = contract::contractHolds(seen)

  val liveMatchesPhase = if (phase == Pending) live == 1 else live == 0
  val handledMatchesMapRuns = handled.length() == mapRuns
  val invariant = all { contractKept, liveMatchesPhase, handledMatchesMapRuns }

  // --- Positive runs ---

  run coalescedWakesAndCompleteTest =
    init.then(pipePending).then(wakeSpurious).then(wakeTwice).then(complete)
      .expect(all { polls == 4, live == 0, handled == ["ok"], mapRuns == 1, invariant })

  run reentrantWakeCompletesTest =
    init.then(pipePending).then(completeReentrant)
      .expect(all { polls == 3, live == 0, handled == ["ok"], mapRuns == 1, invariant })

  run droppedSourceReleasesFutureTest =
    init.then(pipePending).then(dropSource)
      .expect(all { polls == 1, live == 0, handled == [], mapRuns == 0, invariant })

  run refusedPollDeliversFailureTest =
    init.then(pipePending).then(refusePoll)
      .expect(all { polls == 1, live == 0, handled == ["refused"], mapRuns == 1, invariant })

  // --- Negative controls ---

  run brokenLosesWakeDuringPollTest =
    initLosesWakeDuringPoll.then(pipePending).then(completeReentrant)
      .expect(all { polls == 2, handled == [], not(contractKept), not(invariant) })

  run brokenPollsOnEveryWakeTest =
    initPollsOnEveryWake.then(pipePending).then(wakeTwice)
      .expect(all { polls == 3, not(contractKept), not(invariant) })

  run brokenKeepsDoneFutureTest =
    initKeepsDoneFuture.then(pipePending).then(complete)
      .expect(all { live == 1, not(liveMatchesPhase), not(contractKept), not(invariant) })

  run brokenSwallowsRefusalTest =
    initSwallowsRefusal.then(pipePending).then(refusePoll)
      .expect(all { handled == [], live == 1, not(contractKept), not(invariant) })

  run brokenKeepsAbandonedFutureTest =
    initKeepsAbandonedFuture.then(pipePending).then(dropSource)
      .expect(all { live == 1, not(liveMatchesPhase), not(contractKept), not(invariant) })
}
