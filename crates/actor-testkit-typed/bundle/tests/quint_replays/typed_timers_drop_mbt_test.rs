// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The drops of what a typed actor keeps in its timers, in its context and in its supervisor, as its
//! behavior cancels timers and as its incarnation ends (#3906), and as a timer delivers a clone of its
//! message (#4240), on worker threads.
//!
//! Two values that panic together would end the process, so each case runs in a child process.
//!
//! Also replays `actor-typed/kernel/specs/boundary/typed_timers_drop_boundary.qnt`.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, io,
  process::Command,
  rc::Rc,
};

use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, SupervisorStrategy};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::TestError;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::{
  ending_typed_actor::{Ending, EndingActor, Heard, Holder, BACKOFF, HOLDERS},
  walks::{Recorder, Walks},
};

const SPEC: &str = "../../actor-typed/kernel/specs/boundary/typed_timers_drop_boundary.qnt";
const MAIN: &str = "typed_timers_drop_boundary";
const SEED: &str = "0x3906";
/// The random walks of a replay, and the steps of each. Most walks have ended after five.
const WALKS: (usize, usize) = (600, 5);
/// The walk of a broken model has one way to go.
const MUTANT_WALKS: (usize, usize) = (1, 3);

/// Names the case that a child process runs.
const CASE: &str = "FRAKTOR_TYPED_TIMERS_DROP_CASE";

/// Puts `behavior` under the supervisor that makes it end as `ending` says.
pub(crate) fn supervised<M: Send + 'static>(ending: Ending, behavior: Behavior<M>) -> Behavior<M> {
  let backoff = SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0)
    .with_reset_backoff_after(BACKOFF * 2)
    .with_max_restarts(1)
    .with_logging_enabled(false);
  match ending {
    | Ending::Stop | Ending::Restart | Ending::FailedStart | Ending::RejectedStart => behavior,
    | Ending::SupervisedRestart => {
      Behaviors::supervise(behavior).on_failure::<TestError>(SupervisorStrategy::restart().with_logging_enabled(false))
    },
    | Ending::StopInBackoff | Ending::GiveUp | Ending::StopInReplay => {
      Behaviors::supervise(behavior).on_failure::<TestError>(backoff)
    },
  }
}

/// Runs `case` in a process of its own, which must end by itself.
fn in_child_process(name: &str, case: impl FnOnce()) {
  if env::var(CASE).is_ok_and(|running| running == name) {
    case();
    return;
  }
  let path = format!("typed_timers_drop_mbt_test::{name}");
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &path, "--nocapture"])
    .env(CASE, name)
    .output()
    .expect("the child process starts");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "`{name}` ends with {}\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "`{name}` ran no case\n{stdout}");
}

/// Ends an incarnation that keeps values in `holders`.
fn end_with(ending: Ending, holders: &[Holder]) -> EndingActor {
  let mut actor = EndingActor::start(ending);
  holders.iter().for_each(|holder| actor.hold(*holder));
  actor.end();
  for holder in holders {
    let values = if *holder == Holder::ReceiveTimeout { 1 } else { 2 };
    assert_eq!(actor.dropped(*holder), values, "{ending:?}, {holder:?}: every value is gone once");
  }
  let timers = holders.iter().filter(|holder| matches!(holder, Holder::Timers | Holder::LateTimers)).count() * 2;
  assert_eq!(actor.cancelled(), timers, "{ending:?}: every timer is cancelled");
  assert_eq!(actor.last_signals(), 1, "{ending:?}: the last signal arrives");
  assert_goes_on(&actor);
  actor
}

/// No panic of a drop leaves: the actor publishes none, and the other actors go on.
fn assert_goes_on(actor: &EndingActor) {
  assert_eq!(actor.drop_errors(), 0, "no drop is an `Error`");
  assert!(actor.others_run(), "the system goes on");
}

fn assert_stopped(actor: &EndingActor) {
  assert!(actor.parent_is_told() && actor.watcher_is_told(), "`Terminated` arrives");
}

fn assert_restarted(actor: &EndingActor) {
  assert!(actor.runs_again(), "the next incarnation handles messages");
  assert!(!actor.parent_is_told() && !actor.watcher_is_told(), "the actor has not ended");
}

#[test]
fn a_stop_drops_each_timer_by_itself() {
  in_child_process("a_stop_drops_each_timer_by_itself", || {
    assert_stopped(&end_with(Ending::Stop, &[Holder::Timers]));
  });
}

#[test]
fn a_stop_drops_each_timer_of_its_post_stop_by_itself() {
  in_child_process("a_stop_drops_each_timer_of_its_post_stop_by_itself", || {
    assert_stopped(&end_with(Ending::Stop, &[Holder::LateTimers]));
  });
}

#[test]
fn a_stop_drops_the_receive_timeout_apart_from_the_timers() {
  in_child_process("a_stop_drops_the_receive_timeout_apart_from_the_timers", || {
    assert_stopped(&end_with(Ending::Stop, &[Holder::Timers, Holder::LateTimers, Holder::ReceiveTimeout]));
  });
}

#[test]
fn a_restart_drops_each_timer_by_itself() {
  in_child_process("a_restart_drops_each_timer_by_itself", || {
    assert_restarted(&end_with(Ending::Restart, &[Holder::Timers]));
  });
}

#[test]
fn a_restart_drops_each_timer_of_its_pre_restart_by_itself() {
  in_child_process("a_restart_drops_each_timer_of_its_pre_restart_by_itself", || {
    assert_restarted(&end_with(Ending::Restart, &[Holder::LateTimers, Holder::ReceiveTimeout]));
  });
}

#[test]
fn a_supervisor_restarts_behind_timers_that_panic() {
  in_child_process("a_supervisor_restarts_behind_timers_that_panic", || {
    assert_restarted(&end_with(Ending::SupervisedRestart, &[Holder::Timers, Holder::LateTimers]));
  });
}

#[test]
fn a_stop_in_a_backoff_drops_each_stashed_input_by_itself() {
  in_child_process("a_stop_in_a_backoff_drops_each_stashed_input_by_itself", || {
    assert_stopped(&end_with(Ending::StopInBackoff, &[Holder::Stash]));
  });
}

#[test]
fn a_supervisor_that_gives_up_drops_each_stashed_input_by_itself() {
  in_child_process("a_supervisor_that_gives_up_drops_each_stashed_input_by_itself", || {
    assert_stopped(&end_with(Ending::GiveUp, &[Holder::Stash]));
  });
}

/// The first input stops the restarted actor, and the ones behind it go to the dead letters.
#[test]
fn a_stop_in_a_replay_sends_each_input_behind_it_to_the_dead_letters() {
  in_child_process("a_stop_in_a_replay_sends_each_input_behind_it_to_the_dead_letters", || {
    for of_another_type in [false, true] {
      let mut actor = EndingActor::start(Ending::StopInReplay);
      if of_another_type {
        actor.hold_inputs_of_another_type();
      } else {
        actor.hold(Holder::Stash);
      }
      actor.end();
      assert_eq!(actor.dropped(Holder::Stash), 2, "every input is gone once");
      assert_eq!(actor.drop_errors(), 2, "the kernel tells of each message that it discards");
      assert_eq!(actor.last_signals(), 1, "the last signal of the incarnation that ran arrives");
      assert!(actor.others_run(), "the system goes on");
      assert_stopped(&actor);
    }
  });
}

/// No behavior ever ran, so no signal arrives. `cancel_errors` is what a stuck task leaves.
fn fail_start(ending: Ending, cancel_errors: usize) {
  for (actor, cancelled, errors) in
    [(EndingActor::start(ending), 2, 0), (EndingActor::start_with_stuck_tasks(ending), 1, cancel_errors)]
  {
    assert_eq!(actor.dropped(Holder::Timers), 2, "every message is gone once");
    assert_eq!(actor.dropped(Holder::ReceiveTimeout), 1, "the receive timeout is gone");
    assert_eq!((actor.cancelled(), actor.cancel_errors()), (cancelled, errors), "each timer is cancelled");
    assert_eq!(actor.last_signals(), 0, "no signal arrives");
    assert_goes_on(&actor);
    assert_stopped(&actor);
  }
}

/// The supervisor around every behavior stops the actor (`PropsAdapter.scala:34`), so its `PostStop`
/// cancels the timers and tells of a failure.
#[test]
fn a_start_that_fails_ends_each_timer_in_its_post_stop() {
  in_child_process("a_start_that_fails_ends_each_timer_in_its_post_stop", || fail_start(Ending::FailedStart, 1));
}

/// `validateAsInitial` panics outside of that supervisor. The actor is dropped while this panic
/// unwinds, without a `PostStop` (`ActorCell.scala:661-702`).
#[test]
fn a_start_that_panics_ends_each_timer_with_the_actor() {
  in_child_process("a_start_that_panics_ends_each_timer_with_the_actor", || fail_start(Ending::RejectedStart, 0));
}

#[test]
fn a_stop_in_a_backoff_drops_everything_that_the_actor_keeps() {
  in_child_process("a_stop_in_a_backoff_drops_everything_that_the_actor_keeps", || {
    let holders = [Holder::Timers, Holder::LateTimers, Holder::ReceiveTimeout, Holder::Stash];
    assert_stopped(&end_with(Ending::StopInBackoff, &holders));
  });
}

#[test]
fn a_task_that_fails_to_cancel_stops_the_rest_and_replaces_the_signal() {
  in_child_process("a_task_that_fails_to_cancel_stops_the_rest_and_replaces_the_signal", || {
    for ending in [Ending::Stop, Ending::Restart] {
      let mut actor = EndingActor::start_with_stuck_tasks(ending);
      actor.hold(Holder::Timers);
      actor.end();
      assert_eq!(actor.cancelled(), 1, "{ending:?}: `cancelAll` stops at the first task, as in Pekko");
      assert_eq!(actor.dropped(Holder::Timers), 2, "{ending:?}: every message is gone once");
      assert_eq!(actor.cancel_errors(), 1, "{ending:?}: the failure goes on");
      assert_eq!(actor.last_signals(), 0, "{ending:?}: it takes the place of the last signal, as in Pekko");
      assert_goes_on(&actor);
      if ending == Ending::Stop {
        assert_stopped(&actor);
      } else {
        assert_restarted(&actor);
      }
    }
  });
}

/// The last signal is over, so its timers go with the actor, and nothing hears of the stuck task.
#[test]
fn a_late_task_that_fails_to_cancel_stays_inside() {
  in_child_process("a_late_task_that_fails_to_cancel_stays_inside", || {
    let mut actor = EndingActor::start_with_stuck_tasks(Ending::Stop);
    actor.hold(Holder::LateTimers);
    actor.end();
    assert_eq!((actor.cancelled(), actor.cancel_errors()), (1, 0), "no signal and no `Error` tells of it");
    assert_eq!((actor.dropped(Holder::LateTimers), actor.last_signals()), (2, 1), "every message is gone once");
    assert_goes_on(&actor);
    assert_stopped(&actor);
  });
}

#[test]
fn a_behavior_that_cancels_all_timers_hears_of_no_drop() {
  in_child_process("a_behavior_that_cancels_all_timers_hears_of_no_drop", || {
    let mut actor = EndingActor::start(Ending::Restart);
    actor.hold(Holder::Timers);
    actor.cancel_all();
    assert_eq!(actor.heard(), Heard::Nothing, "no call fails for a drop");
    assert_eq!((actor.cancelled(), actor.dropped(Holder::Timers)), (2, 2), "both timers are gone");
    assert_eq!(actor.active(), 0, "the behavior finds no timer");
    assert_goes_on(&actor);
  });
}

#[test]
fn a_timer_that_starts_again_runs_behind_the_panic_of_the_old_message() {
  in_child_process("a_timer_that_starts_again_runs_behind_the_panic_of_the_old_message", || {
    let mut actor = EndingActor::start(Ending::Restart);
    actor.hold(Holder::Timers);
    actor.start_timer_again();
    assert_eq!((actor.heard(), actor.active()), (Heard::Nothing, 2), "the new timer runs");
    assert_eq!((actor.dropped(Holder::Timers), actor.dropped(Holder::Replacement)), (1, 0), "the old message is gone");
    actor.end();
    assert_eq!(actor.cancelled(), 3, "the new timer was scheduled, and the restart cancels it");
    assert_eq!(
      (actor.dropped(Holder::Timers), actor.dropped(Holder::Replacement)),
      (2, 1),
      "the restart drops the rest"
    );
    assert_goes_on(&actor);
    assert_restarted(&actor);
  });
}

#[test]
fn a_refused_cancel_leaves_every_timer_as_it_is() {
  in_child_process("a_refused_cancel_leaves_every_timer_as_it_is", || {
    let mut actor = EndingActor::start_with_stuck_tasks(Ending::Restart);
    actor.hold(Holder::Timers);
    actor.cancel_all();
    assert_eq!((actor.heard(), actor.active()), (Heard::CancelFailure, 2), "`cancelAll` keeps the timers, as in Pekko");
    actor.start_timer_again();
    assert_eq!((actor.heard(), actor.active()), (Heard::CancelFailure, 2), "the old timer stays, as in Pekko");
    assert_eq!(actor.cancelled(), 1, "neither the second task nor a new one is reached");
    assert_eq!(
      (actor.dropped(Holder::Timers), actor.dropped(Holder::Replacement)),
      (0, 1),
      "only the new message goes"
    );
    actor.end();
    assert_eq!((actor.dropped(Holder::Timers), actor.last_signals()), (2, 0), "the restart drops both messages");
    assert_goes_on(&actor);
    assert_restarted(&actor);
  });
}

/// The old message and the new one go while the scheduler panics. The payload of the old message
/// panics in its own drop as well.
#[test]
fn a_scheduler_that_fails_leaves_no_timer_behind_an_old_message_that_panics() {
  in_child_process("a_scheduler_that_fails_leaves_no_timer_behind_an_old_message_that_panics", || {
    let mut actor = EndingActor::start_with_full_scheduler(Ending::Restart);
    actor.hold(Holder::Timers);
    actor.start_timer_again();
    assert_eq!(actor.heard(), Heard::ScheduleFailure, "the behavior hears of the scheduler, as in Pekko");
    assert_eq!(actor.active(), 1, "the old timer is gone, and the new one never ran");
    assert_eq!((actor.dropped(Holder::Timers), actor.dropped(Holder::Replacement)), (1, 1), "both messages are gone");
    actor.end();
    assert_eq!((actor.cancelled(), actor.dropped(Holder::Timers)), (2, 2), "the restart ends the other timer");
    assert_restarted(&actor);
  });
}

#[test]
fn a_key_that_the_old_message_starts_again_names_one_timer_to_cancel() {
  in_child_process("a_key_that_the_old_message_starts_again_names_one_timer_to_cancel", || {
    let mut actor = EndingActor::start(Ending::Restart);
    actor.hold(Holder::Timers);
    actor.arm_drop();
    actor.start_timer_again();
    assert_eq!((actor.heard(), actor.active()), (Heard::Nothing, 2), "the key starts again");
    actor.cancel_first();
    assert_eq!(actor.active(), 1, "the key names no second timer behind the cancelled one");
    assert_eq!(actor.cancelled(), 3, "the old timer, its replacement and the nested one are cancelled");
    let of_the_key = [Holder::Timers, Holder::Replacement, Holder::Nested].map(|holder| actor.dropped(holder));
    assert_eq!(of_the_key, [1, 1, 1], "each message of the key is gone");
    actor.fire_timers();
    let delivered = HOLDERS.map(|holder| (holder, actor.delivered(holder))).into_iter().filter(|(_, count)| *count > 0);
    assert_eq!(delivered.collect::<Vec<_>>(), [(Holder::Timers, 1)], "only the timer of the other key fires");
    actor.end();
    assert_restarted(&actor);
  });
}

#[test]
fn the_last_start_of_a_key_wins_in_the_drop_of_the_old_message() {
  in_child_process("the_last_start_of_a_key_wins_in_the_drop_of_the_old_message", || {
    let mut actor = EndingActor::start(Ending::Restart);
    actor.hold(Holder::Timers);
    actor.arm_drop();
    actor.start_timer_again();
    actor.fire_timers();
    let delivered = [Holder::Timers, Holder::Replacement, Holder::Nested].map(|holder| actor.delivered(holder));
    assert_eq!(delivered, [1, 0, 1], "the nested timer fires in place of the replacement");
    actor.cancel_all();
    assert_eq!((actor.active(), actor.cancelled()), (0, 2), "no timer is left behind the two that fired");
    actor.end();
    assert_restarted(&actor);
  });
}

/// `cancel()` of the old task, or the scheduler, starts the key before the behavior does. The
/// replacement takes the place of that timer, and nobody cancels its task, as in Pekko
/// (`TimerSchedulerImpl.scala:136-137,150-153`).
#[test]
fn a_timer_that_starts_under_a_replacement_is_forgotten_uncancelled() {
  in_child_process("a_timer_that_starts_under_a_replacement_is_forgotten_uncancelled", || {
    for arm in [EndingActor::arm_cancel as fn(&EndingActor), EndingActor::arm_schedule] {
      let mut actor = EndingActor::start(Ending::Restart);
      actor.hold(Holder::Timers);
      arm(&actor);
      actor.start_timer_again();
      assert_eq!((actor.heard(), actor.active()), (Heard::Nothing, 2), "the replacement runs");
      assert_eq!(actor.cancelled(), 1, "only the old task is cancelled, in one pass");
      assert_eq!((actor.dropped(Holder::Forgotten), actor.dropped(Holder::Replacement)), (1, 0), "the last start wins");
      assert_goes_on(&actor);
      actor.fire_timers();
      let delivered = [Holder::Timers, Holder::Replacement, Holder::Forgotten].map(|holder| actor.delivered(holder));
      assert_eq!(delivered, [1, 1, 0], "the actor discards what the forgotten task sends");
      actor.end();
      assert_restarted(&actor);
    }
  });
}

/// `cancelTimer` and `cancelAll` take one pass, as in Pekko (`TimerSchedulerImpl.scala:150-160`). A
/// timer that a `cancel()` starts meanwhile leaves the table with the others, uncancelled.
#[test]
fn a_timer_that_a_cancel_starts_is_forgotten_uncancelled() {
  in_child_process("a_timer_that_a_cancel_starts_is_forgotten_uncancelled", || {
    let calls = [EndingActor::cancel_first as fn(&EndingActor), EndingActor::cancel_all, EndingActor::end];
    for (cancel, active, cancelled) in calls.into_iter().zip([1, 0, 2]).zip([1, 2, 2]).map(|((c, a), n)| (c, a, n)) {
      let mut actor = EndingActor::start(Ending::Restart);
      actor.hold(Holder::Timers);
      actor.arm_cancel();
      cancel(&actor);
      assert_eq!((actor.heard(), actor.active()), (Heard::Nothing, active), "the key names no timer");
      assert_eq!((actor.cancelled(), actor.dropped(Holder::Forgotten)), (cancelled, 1), "one pass cancels no new task");
      assert_goes_on(&actor);
      actor.fire_timers();
      assert_eq!(actor.delivered(Holder::Forgotten), 0, "the actor discards what the forgotten task sends");
    }
  });
}

/// A cancel takes the timers away before it drops them, so a nested start finds its key free.
#[test]
fn a_timer_that_a_cancelled_message_starts_keeps_running() {
  in_child_process("a_timer_that_a_cancelled_message_starts_keeps_running", || {
    for (cancel, active) in [(EndingActor::cancel_first as fn(&EndingActor), 2), (EndingActor::cancel_all, 1)] {
      let mut actor = EndingActor::start(Ending::Restart);
      actor.hold(Holder::Timers);
      actor.arm_drop();
      cancel(&actor);
      assert_eq!((actor.heard(), actor.active()), (Heard::Nothing, active), "the nested timer runs");
      actor.cancel_first();
      assert_eq!((actor.active(), actor.dropped(Holder::Nested)), (active - 1, 1), "the key names it alone");
      actor.end();
      assert_eq!(actor.cancelled(), 3, "every timer was cancelled once");
      assert_restarted(&actor);
    }
  });
}

/// Pekko hands over the one object that the timer keeps (`TimerSchedulerImpl.scala:162-187`).
#[test]
fn a_timer_delivers_its_clone_beside_an_original_that_panics() {
  in_child_process("a_timer_delivers_its_clone_beside_an_original_that_panics", || {
    let mut actor = EndingActor::start(Ending::Restart);
    actor.hold(Holder::Timers);
    actor.deliver_copies();
    assert_eq!((actor.delivered(Holder::Timers), actor.dropped(Holder::Timers)), (2, 2), "both clones arrive");
    assert_eq!((actor.active(), actor.last_signals()), (0, 0), "the incarnation goes on without its timers");
    assert_goes_on(&actor);
    actor.end();
    assert_eq!(actor.cancelled(), 0, "no timer is left to cancel");
    assert_restarted(&actor);
  });
}

#[test]
fn a_clone_that_panics_in_a_delivery_restarts_the_actor() {
  in_child_process("a_clone_that_panics_in_a_delivery_restarts_the_actor", || {
    let mut actor = EndingActor::start(Ending::Restart);
    actor.hold(Holder::Timers);
    actor.deliver_failing_clone();
    assert_eq!((actor.delivered(Holder::Timers), actor.dropped(Holder::Timers)), (0, 2), "no message is left");
    assert_eq!((actor.cancelled(), actor.last_signals()), (1, 1), "the restart cancels the other timer");
    assert_goes_on(&actor);
    assert_restarted(&actor);
  });
}

/// Whether the scheduler of the system works, panics as it cancels a timer, or takes no more than the
/// first ones.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Tasks {
  Cancellable,
  Stuck,
  Full,
}

/// What the actor has shown so far.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(from = "SpecState")]
struct Observed {
  #[serde(flatten)]
  counts: BTreeMap<String, usize>,
  #[serde(flatten)]
  facts: BTreeMap<&'static str, bool>,
  heard: String,
}

/// The state of the spec that shows in the system.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecState {
  active: usize,
  cancelled: usize,
  received: usize,
  dropped: Counts,
  heard: Heard,
  drop_errors: usize,
  cancel_errors: usize,
  last_signals: usize,
  parent_told: bool,
  watcher_told: bool,
  runs_again: bool,
  others_run: bool,
}

/// A number of values for each place.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Counts {
  timers: usize,
  late_timers: usize,
  receive_timeout: usize,
  stash: usize,
  replacement: usize,
  nested: usize,
  forgotten: usize,
}

impl Counts {
  fn of(count: impl Fn(Holder) -> usize) -> Self {
    Self {
      timers: count(Holder::Timers),
      late_timers: count(Holder::LateTimers),
      receive_timeout: count(Holder::ReceiveTimeout),
      stash: count(Holder::Stash),
      replacement: count(Holder::Replacement),
      nested: count(Holder::Nested),
      forgotten: count(Holder::Forgotten),
    }
  }

  fn named(&self) -> [(String, usize); 7] {
    let prefix = "dropped";
    [
      (format!("{prefix}Timers"), self.timers),
      (format!("{prefix}LateTimers"), self.late_timers),
      (format!("{prefix}ReceiveTimeout"), self.receive_timeout),
      (format!("{prefix}Stash"), self.stash),
      (format!("{prefix}Replacement"), self.replacement),
      (format!("{prefix}Nested"), self.nested),
      (format!("{prefix}Forgotten"), self.forgotten),
    ]
  }
}

impl From<SpecState> for Observed {
  fn from(spec: SpecState) -> Self {
    let mut counts = BTreeMap::from([
      ("active".to_owned(), spec.active),
      ("cancelled".to_owned(), spec.cancelled),
      ("received".to_owned(), spec.received),
      ("dropErrors".to_owned(), spec.drop_errors),
      ("cancelErrors".to_owned(), spec.cancel_errors),
      ("lastSignals".to_owned(), spec.last_signals),
    ]);
    counts.extend(spec.dropped.named());
    let facts = BTreeMap::from([
      ("parentTold", spec.parent_told),
      ("watcherTold", spec.watcher_told),
      ("runsAgain", spec.runs_again),
      ("othersRun", spec.others_run),
    ]);
    Self { counts, facts, heard: format!("{:?}", spec.heard) }
  }
}

impl Observed {
  fn of(actor: &EndingActor) -> Self {
    Self::from(SpecState {
      active: actor.active(),
      cancelled: actor.cancelled(),
      received: actor.delivered(Holder::Timers),
      dropped: Counts::of(|holder| actor.dropped(holder)),
      heard: actor.heard(),
      drop_errors: actor.drop_errors(),
      cancel_errors: actor.cancel_errors(),
      last_signals: actor.last_signals(),
      parent_told: actor.parent_is_told(),
      watcher_told: actor.watcher_is_told(),
      runs_again: actor.runs_again(),
      others_run: actor.others_run(),
    })
  }

  fn before_the_start() -> Self {
    Self::from(SpecState {
      active: 0,
      cancelled: 0,
      received: 0,
      dropped: Counts::of(|_| 0),
      heard: Heard::Nothing,
      drop_errors: 0,
      cancel_errors: 0,
      last_signals: 0,
      parent_told: false,
      watcher_told: false,
      runs_again: false,
      others_run: true,
    })
  }
}

/// What the walks took.
#[derive(Clone, Debug, Default)]
struct Taken {
  /// Every end, with a place that had values.
  ends: BTreeSet<(Ending, Tasks, Holder)>,
  /// Every call of the behavior to its timers.
  calls: BTreeSet<(Call, Tasks)>,
}

/// What the behavior asks of its timers.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Call {
  CancelAll,
  /// `cancel()` of the first task starts its key again.
  CancelAllInCancel,
  StartAgain,
  /// The drop of the old message starts the key once more.
  StartAgainInDrop,
  /// `cancel()` of the old task starts the key first.
  StartAgainInCancel,
  /// The scheduler starts the key first.
  StartAgainInSchedule,
  /// No call, but the timers deliver, and each original panics in its drop.
  Deliver,
  /// No call, but the first timer delivers. Its clone panics, and then the last handle of its original.
  DeliverFailingClone,
}

#[derive(Default)]
struct EndingDriver {
  live: Option<(EndingActor, Ending, Tasks)>,
  held: BTreeSet<Holder>,
  taken: Rc<RefCell<Taken>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl EndingDriver {
  fn start(&mut self, ending: Ending, tasks: Tasks) {
    let actor = match tasks {
      | Tasks::Cancellable => EndingActor::start(ending),
      | Tasks::Stuck => EndingActor::start_with_stuck_tasks(ending),
      | Tasks::Full => EndingActor::start_with_full_scheduler(ending),
    };
    self.live = Some((actor, ending, tasks));
  }

  /// The first start gives no behavior that runs, which ends the actor.
  fn fail_start(&mut self, ending: Ending, tasks: Tasks) {
    self.start(ending, tasks);
    let holders = [Holder::Timers, Holder::ReceiveTimeout];
    self.taken.borrow_mut().ends.extend(holders.map(|holder| (ending, tasks, holder)));
  }

  fn hold(&mut self, holder: Holder) {
    let (actor, ending, _) = self.live.as_mut().expect("the walk has started the actor");
    // The other kind of input takes a way of its own to the dead letters. A test of its own covers both.
    if holder == Holder::Stash && *ending == Ending::StopInReplay {
      actor.hold_inputs_of_another_type();
    } else {
      actor.hold(holder);
    }
    self.held.insert(holder);
  }

  fn end(&mut self) {
    let (actor, ending, tasks) = self.live.as_ref().expect("the walk has started the actor");
    actor.end();
    self.taken.borrow_mut().ends.extend(self.held.iter().map(|holder| (*ending, *tasks, *holder)));
  }

  fn call(&mut self, call: Call) {
    let (actor, _, tasks) = self.live.as_ref().expect("the walk has started the actor");
    match call {
      | Call::CancelAll => actor.cancel_all(),
      | Call::CancelAllInCancel => {
        actor.arm_cancel();
        actor.cancel_all();
      },
      | Call::StartAgain => actor.start_timer_again(),
      | Call::StartAgainInDrop => {
        actor.arm_drop();
        actor.start_timer_again();
      },
      | Call::StartAgainInCancel => {
        actor.arm_cancel();
        actor.start_timer_again();
      },
      | Call::StartAgainInSchedule => {
        actor.arm_schedule();
        actor.start_timer_again();
      },
      | Call::Deliver => actor.deliver_copies(),
      | Call::DeliverFailingClone => actor.deliver_failing_clone(),
    }
    self.taken.borrow_mut().calls.insert((call, *tasks));
  }

  /// Does what the broken model gets wrong.
  fn take(&mut self, step: Broken) {
    match step {
      | Broken::End => self.end(),
      | Broken::RejectedStart => self.fail_start(Ending::RejectedStart, Tasks::Stuck),
      | Broken::Call(call) => self.call(call),
    }
  }
}

impl ReplayDriver for EndingDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.live = None;
        self.held.clear();
      },
      | "failStart" => self.fail_start(pick(step, "ending")?, pick(step, "tasks")?),
      | "start" | "startBroken" | "startFor" => self.start(pick(step, "ending")?, pick(step, "tasks")?),
      | "hold" | "holdOnly" => self.hold(pick(step, "holder")?),
      | "cancelAll" => self.call(Call::CancelAll),
      | "cancelAllInCancel" => self.call(Call::CancelAllInCancel),
      | "startAgain" => self.call(Call::StartAgain),
      | "startAgainInDrop" => self.call(Call::StartAgainInDrop),
      | "startAgainInCancel" => self.call(Call::StartAgainInCancel),
      | "startAgainInSchedule" => self.call(Call::StartAgainInSchedule),
      | "deliver" => self.call(Call::Deliver),
      | "deliverFailingClone" => self.call(Call::DeliverFailingClone),
      | "end" => self.end(),
      | "rest" => {},
      | other => match MUTANTS.iter().find(|(mutant, ..)| other == format!("mutant{mutant}")) {
        | Some((_, broken, _)) => self.take(*broken),
        | None => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Observed> {
    State::from_driver(self)
  }
}

impl Driver for EndingDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<EndingDriver> for Observed {
  fn from_driver(driver: &EndingDriver) -> Result<Self> {
    Ok(driver.live.as_ref().map_or_else(Self::before_the_start, |(actor, ..)| Self::of(actor)))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Walks, Taken) {
  let driver = EndingDriver::default();
  let taken = Rc::clone(&driver.taken);
  let (recorder, walks) = Recorder::over(driver);
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_owned(),
    },
  };
  let outcome = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder),
    | ReplayMode::Live => run_test(recorder, config),
  };
  (walks.finish(outcome), taken.take())
}

fn matches_the_spec(mode: ReplayMode) {
  let (walks, taken) = replay(mode, "step", WALKS);
  assert_eq!(walks.differences, BTreeSet::new(), "the actor follows {MAIN}.qnt");
  for tasks in [Tasks::Cancellable, Tasks::Stuck, Tasks::Full] {
    for call in [Call::CancelAll, Call::StartAgain] {
      assert!(taken.calls.contains(&(call, tasks)), "walks take {call:?} with {tasks:?}");
    }
  }
  let with_working_scheduler = [
    Call::CancelAllInCancel,
    Call::StartAgainInDrop,
    Call::StartAgainInCancel,
    Call::StartAgainInSchedule,
    Call::Deliver,
    Call::DeliverFailingClone,
  ];
  for call in with_working_scheduler {
    assert!(taken.calls.contains(&(call, Tasks::Cancellable)), "walks take {call:?}");
  }
  let with_every_scheduler = [Tasks::Cancellable, Tasks::Stuck, Tasks::Full]
    .map(|tasks| [(Ending::Stop, tasks), (Ending::Restart, tasks)])
    .into_iter()
    .flatten();
  let supervised = [Ending::SupervisedRestart, Ending::StopInBackoff, Ending::GiveUp, Ending::StopInReplay];
  for (ending, tasks) in with_every_scheduler.chain(supervised.map(|ending| (ending, Tasks::Cancellable))) {
    let has_values = |holder: &Holder| match holder {
      | Holder::Timers | Holder::ReceiveTimeout => true,
      | Holder::LateTimers => tasks != Tasks::Full,
      | Holder::Stash => ending.has_backoff(),
      | Holder::Replacement | Holder::Nested | Holder::Forgotten => false,
    };
    for holder in HOLDERS.into_iter().filter(has_values) {
      assert!(taken.ends.contains(&(ending, tasks, holder)), "walks end with {ending:?}, {tasks:?} and {holder:?}");
    }
  }
  for (ending, tasks) in [Ending::FailedStart, Ending::RejectedStart]
    .into_iter()
    .flat_map(|ending| [(ending, Tasks::Cancellable), (ending, Tasks::Stuck)])
  {
    assert!(taken.ends.contains(&(ending, tasks, Holder::Timers)), "walks take {ending:?} with {tasks:?}");
  }
}

/// A field, its value in the broken model, and its value in the system.
type ExpectedDifference = (&'static str, &'static str, &'static str);

/// The step that a broken model gets wrong.
#[derive(Clone, Copy)]
enum Broken {
  End,
  RejectedStart,
  Call(Call),
}

/// Each broken model, with every field in which the system differs after its action.
const MUTANTS: [(&str, Broken, &[ExpectedDifference]); 27] = [
  (
    "StopTimersAbort",
    Broken::End,
    &[
      ("cancelled", "1", "2"),
      ("lastSignals", "0", "1"),
      ("othersRun", "false", "true"),
      ("parentTold", "false", "true"),
      ("watcherTold", "false", "true"),
    ],
  ),
  (
    "RestartTimersAbort",
    Broken::End,
    &[
      ("cancelled", "1", "2"),
      ("lastSignals", "0", "1"),
      ("othersRun", "false", "true"),
      ("runsAgain", "false", "true"),
    ],
  ),
  (
    "SupervisedTimersAbort",
    Broken::End,
    &[
      ("cancelled", "1", "2"),
      ("lastSignals", "0", "1"),
      ("othersRun", "false", "true"),
      ("runsAgain", "false", "true"),
    ],
  ),
  (
    "StopInBackoffStashAborts",
    Broken::End,
    &[("othersRun", "false", "true"), ("parentTold", "false", "true"), ("watcherTold", "false", "true")],
  ),
  (
    "GiveUpStashAborts",
    Broken::End,
    &[("othersRun", "false", "true"), ("parentTold", "false", "true"), ("watcherTold", "false", "true")],
  ),
  ("DeadLettersStopAtPanic", Broken::End, &[("dropErrors", "1", "2")]),
  ("LaterTimersKeepRunning", Broken::End, &[("cancelled", "1", "2")]),
  ("DropIsAnError", Broken::End, &[("dropErrors", "2", "0")]),
  ("DropReplacesSignal", Broken::End, &[("lastSignals", "0", "1")]),
  ("SignalRunsBehindStuckTask", Broken::End, &[("lastSignals", "1", "0")]),
  ("StopCancelsBehindStuckTask", Broken::End, &[("cancelled", "2", "1")]),
  ("LateStuckTaskIsAnError", Broken::End, &[("cancelErrors", "1", "0")]),
  (
    "RejectedStartAborts",
    Broken::RejectedStart,
    &[
      ("droppedReceiveTimeout", "0", "1"),
      ("droppedTimers", "0", "2"),
      ("othersRun", "false", "true"),
      ("parentTold", "false", "true"),
      ("watcherTold", "false", "true"),
    ],
  ),
  ("LateTimersStay", Broken::End, &[("cancelled", "0", "2"), ("droppedLateTimers", "0", "2")]),
  (
    "CancelAllAborts",
    Broken::Call(Call::CancelAll),
    &[("active", "2", "0"), ("cancelled", "1", "2"), ("othersRun", "false", "true")],
  ),
  ("DropFailsCall", Broken::Call(Call::CancelAll), &[("heard", r#""DropFailure""#, r#""Nothing""#)]),
  ("CancelAllGoesOnBehindStuckTask", Broken::Call(Call::CancelAll), &[("cancelled", "2", "1")]),
  ("RefusedCancelForgetsTimers", Broken::Call(Call::CancelAll), &[("active", "0", "2")]),
  ("CancelAllTakesSecondPass", Broken::Call(Call::CancelAllInCancel), &[("cancelled", "3", "2")]),
  (
    "StartsAgainBehindStuckTask",
    Broken::Call(Call::StartAgain),
    &[("droppedReplacement", "0", "1"), ("droppedTimers", "1", "0"), ("heard", r#""Nothing""#, r#""CancelFailure""#)],
  ),
  ("OldMessageStopsNewTimer", Broken::Call(Call::StartAgain), &[("active", "1", "2")]),
  ("FullSchedulerLeavesTimer", Broken::Call(Call::StartAgain), &[("active", "2", "1")]),
  (
    "NestedStartLeavesTwoTimers",
    Broken::Call(Call::StartAgainInDrop),
    &[("cancelled", "1", "2"), ("droppedReplacement", "0", "1")],
  ),
  ("StartAgainTakesSecondPass", Broken::Call(Call::StartAgainInCancel), &[("cancelled", "2", "1")]),
  (
    "DeliveryAborts",
    Broken::Call(Call::DeliverFailingClone),
    &[
      ("cancelled", "0", "1"),
      ("droppedTimers", "1", "2"),
      ("lastSignals", "0", "1"),
      ("othersRun", "false", "true"),
      ("runsAgain", "false", "true"),
    ],
  ),
  (
    "DropLosesDelivery",
    Broken::Call(Call::Deliver),
    &[
      ("active", "2", "0"),
      ("cancelled", "1", "0"),
      ("lastSignals", "1", "0"),
      ("received", "0", "2"),
      ("runsAgain", "true", "false"),
    ],
  ),
  ("DeliveryDropIsAnError", Broken::Call(Call::DeliverFailingClone), &[("dropErrors", "1", "0")]),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (mutant, _, expected) in MUTANTS {
    let action = format!("mutant{mutant}");
    let expected: BTreeSet<_> = expected
      .iter()
      .map(|(field, model, system)| (action.clone(), field.to_string(), model.to_string(), system.to_string()))
      .collect();
    let (walks, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_WALKS);
    assert_eq!(walks.differences, expected, "the walk of `{action}` leaves the system in these fields");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_timers_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_timers_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}
