// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// The last promise of death_watch.qnt, stoppedWatcherReceivesTerminated: a watcher
// hears of the end of what it watches (#1922, #2410).
//
// The model is death_watch.qnt, and nothing here adds to it. That file also lists the
// Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f) source of each action and the
// deliberate changes. The promise comes from
// actor-tests/src/test/scala/org/apache/pekko/actor/DeathWatchSpec.scala:134-142 and from
// actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-124, 134-164.
//
// It has a file of its own because it takes more than half of the time of the model
// checker. With all promises in one run, the weekly run came to 92 % of its limit before
// the watch from outside was in the model.
module death_watch_delivery {
  import death_watch_model as m from "./death_watch_impl"

  action init: bool = m::init

  action step: bool = m::step

  val invariant = m::stoppedWatcherReceivesTerminated

  // A watcher is owed a notice from the end of the target until it hears of it, so the
  // promise is about something.
  run watcherHearsOfTheEndTest =
    init
      .then(m::watch("w", "c"))
      .then(m::deliverWatch("c"))
      .then(m::beginStop("c"))
      .then(m::finishStop("c"))
      .expect(invariant and m::owedTerminated == Set(("w", "c", 1)) and m::delivered == List())
      .then(m::deliverDWN("w"))
      .expect(invariant and m::owedTerminated == Set(("w", "c", 1)) and m::delivered == List())
      .then(m::receiveTerminated("w"))
      .expect(invariant and m::owedTerminated == Set() and m::delivered.length() == 1)
}

// What the watchers hear when the outside asks actors on threads for a watch.
// outside_watch_threads_mbt_test.rs replays these traces (#2410). They are those of
// death_watch_outside_replay without a call from inside, which needs a run of its own on
// a thread.
module death_watch_threads_replay {
  import death_watch_outside_replay as outside from "./death_watch_impl"

  action init: bool = outside::init

  // startRun stands here three times, as there.
  action step: bool = any {
    outside::answerClosed,
    outside::continueRun,
    outside::startRun,
    outside::startRun,
    outside::startRun,
    outside::askWatch,
    outside::askUnwatch,
    outside::askStop,
  }
}
