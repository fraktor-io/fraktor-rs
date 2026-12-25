// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Clean-room model of the start of an actor on a calling-thread dispatcher
// while another thread sends to it
// (`crates/actor/kernel/src/kernel/dispatch/mailbox.rs`, `dispatch_calling_thread`,
// #2613). Apache Pekko v2.0.0:
//   - `actor/RepointableActorRef.scala:224-250`: the starting thread sends the
//     kept messages to the new cell, and so handles them itself.
//   - `testkit/.../CallingThreadDispatcher.scala:279-306`: a thread that has the
//     `ctdLock` handles the system messages and its own queue.
//   - `testkit/.../CallingThreadDispatcher.scala:331-332`: a thread without the
//     lock tries again while a system message or a message waits.
//
// The threads:
//   - The other thread sends messages before the start (`otherSends`).
//   - The starter takes them into its own queue and puts `Create` on the list of
//     system messages (`starterPoints`).
//   - The other thread may win the run for `Create` (`otherReserves`), because
//     its own send sees the started actor.
//   - The starter wants to run the actor (`starterAttaches`). It waits while the
//     other thread has the run.
//   - The other thread handles `Create` (`otherRunsCreate`). It does not handle
//     what waits in the queue of the starter. The starter then goes on.
//
// Broken mode (negative control):
//   - `CreateOnly`: the waiting starter goes on as soon as `Create` is gone, and
//     leaves the messages in its own queue.
module calling_thread_start_impl {
  import calling_thread_start_rules as contract from "../boundary/calling_thread_start_boundary"

  type Mode = Fixed | CreateOnly

  type State = {
    mode: Mode,
    started: bool,
    createWaits: bool,
    otherHasRun: bool,
    starterWaits: bool,
    starterDone: bool,
    waiting: int,
    handledByStarter: int,
    handledByOther: int,
  }

  var s: State
  var seen: contract::Contract

  action initWith(mode: Mode): bool = all {
    s' = {
      mode: mode,
      started: false,
      createWaits: false,
      otherHasRun: false,
      starterWaits: false,
      starterDone: false,
      waiting: 0,
      handledByStarter: 0,
      handledByOther: 0,
    },
    seen' = contract::fresh,
  }

  action init = initWith(Fixed)

  action initCreateOnly = initWith(CreateOnly)

  action otherSends: bool = all {
    not(s.started),
    s.waiting < 2,
    s' = { ...s, waiting: s.waiting + 1 },
    seen' = seen,
  }

  action starterPoints: bool = all {
    not(s.started),
    s' = { ...s, started: true, createWaits: true },
    seen' = seen,
  }

  action otherReserves: bool = all {
    s.createWaits,
    not(s.otherHasRun),
    s' = { ...s, otherHasRun: true },
    seen' = seen,
  }

  action starterAttaches: bool = all {
    s.started,
    not(s.starterWaits),
    not(s.starterDone),
    if (s.otherHasRun) all {
      s' = { ...s, starterWaits: true },
      seen' = seen,
    } else all {
      s' = {
        ...s,
        createWaits: false,
        starterDone: true,
        waiting: 0,
        handledByStarter: s.handledByStarter + s.waiting,
      },
      seen' = contract::starterGoesOn(seen, 0),
    },
  }

  action otherRunsCreate: bool = {
    val left = if (s.mode == CreateOnly) s.waiting else 0
    all {
      s.otherHasRun,
      if (s.starterWaits) all {
        s' = {
          ...s,
          createWaits: false,
          otherHasRun: false,
          starterWaits: false,
          starterDone: true,
          waiting: left,
          handledByStarter: s.handledByStarter + s.waiting - left,
        },
        seen' = contract::starterGoesOn(seen, left),
      } else all {
        s' = { ...s, createWaits: false, otherHasRun: false },
        seen' = seen,
      },
    }
  }

  /// Nothing is left to do.
  action idle: bool = all {
    s.starterDone,
    not(s.otherHasRun),
    s' = s,
    seen' = seen,
  }

  action step = any {
    otherSends,
    starterPoints,
    otherReserves,
    starterAttaches,
    otherRunsCreate,
    idle,
  }

  invariant contractKept = contract::contractHolds(seen)
  val nothingLeftBehind = s.starterDone implies s.waiting == 0
  val starterHandlesWhatItTook = s.handledByOther == 0
  val invariant = all {
    contractKept,
    nothingLeftBehind,
    starterHandlesWhatItTook,
  }

  run starterGoesOnAfterCreateOfOtherThreadTest =
    initWith(Fixed)
      .then(otherSends)
      .then(starterPoints)
      .then(otherReserves)
      .then(starterAttaches)
      .expect(s.starterWaits and s.waiting == 1 and s.handledByStarter == 0 and invariant)
      .then(otherRunsCreate)
      .expect(s.starterDone and s.waiting == 0 and s.handledByStarter == 1 and invariant)

  run starterFindsCreateHandledTest =
    initWith(Fixed)
      .then(otherSends)
      .then(starterPoints)
      .then(otherReserves)
      .then(otherRunsCreate)
      .expect(not(s.starterDone) and not(s.createWaits) and s.waiting == 1 and invariant)
      .then(starterAttaches)
      .expect(s.starterDone and s.waiting == 0 and s.handledByStarter == 1 and invariant)

  run createOnlyViolatesInvariantTest =
    initWith(CreateOnly)
      .then(otherSends)
      .then(starterPoints)
      .then(otherReserves)
      .then(starterAttaches)
      .then(otherRunsCreate)
      .expect(s.starterDone and s.waiting == 1 and not(nothingLeftBehind) and not(invariant))
}
