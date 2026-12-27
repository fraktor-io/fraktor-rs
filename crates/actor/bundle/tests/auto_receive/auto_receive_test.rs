// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One scene for each way that a message reaches a cell.
//!
//! The steps are what Apache Pekko 2.0.0 did in the same scenes. The replay
//! plays more of them.

use std::sync::atomic::Ordering;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::Directive::{self, Restart, Stop};
use fraktor_actor_kernel::kernel::actor::{ActorContext, Kill, PoisonPill, Terminated};
use fraktor_actor_kernel::kernel::message::Message;

use crate::scene::{identify, Drive, Quiet, Scene, CANCEL, DECIDE, SCHEDULE};

/// Checks the steps of the subject in the scene that `play` plays, on a system
/// that the test runs by hand and on one with threads.
#[track_caller]
fn plays(on_failure: Directive, play: impl Fn(&mut Scene), steps: &[&str]) {
  for drive in [Drive::ByHand, Drive::OnThreads] {
    let mut scene = Scene::start(drive, on_failure);
    play(&mut scene);
    scene.expect(steps);
  }
}

#[test]
fn an_ordinary_message_goes_to_receive() {
  plays(Stop, |scene| scene.tell("hello"), &[CANCEL, "receive hello from asker", SCHEDULE]);
}

#[test]
fn the_parent_decides_on_a_failure_before_the_timeout_is_scheduled() {
  let fail = |scene: &mut Scene| {
    scene.orders.fails.store(true, Ordering::SeqCst);
    scene.tell("hello");
  };
  let failed = [CANCEL, "receive hello from asker", DECIDE, SCHEDULE];
  plays(Stop, fail, &[&failed[..], &[CANCEL, "post_stop"]].concat());
  plays(Restart, fail, &[&failed[..], &["pre_restart hello from asker", CANCEL, SCHEDULE]].concat());
}

#[test]
fn a_kill_or_a_poison_pill_is_logged_after_the_timeout_is_cancelled() {
  let killed = [CANCEL, "log Kill,asker", DECIDE, SCHEDULE, CANCEL, "post_stop"];
  plays(Stop, |scene| scene.tell(Kill), &killed);
  plays(Stop, |scene| scene.tell(PoisonPill), &[CANCEL, "log PoisonPill,asker", SCHEDULE, CANCEL, "post_stop"]);
}

#[test]
fn an_identify_is_answered_and_leaves_the_timeout_alone() {
  plays(Stop, |scene| scene.tell(identify()), &["log Identify(7),asker", "answer the asker"]);
}

/// Checks what `receive` gets for the end of a target that the subject watched
/// with `watch`.
#[track_caller]
fn receives(watch: fn(&mut ActorContext<'_>, &ActorRef) -> ActorRef, received: &str) {
  let play = |scene: &mut Scene| {
    scene.command(move |context, target| {
      watch(context, target);
    });
    scene.stop_target();
  };
  plays(Stop, play, &[CANCEL, "log Terminated(target),target", received, SCHEDULE]);
}

#[test]
fn a_terminated_goes_to_receive() {
  receives(
    |context, target| context.watch(target).expect("a first watch is accepted"),
    "receive Terminated from target",
  );
}

#[test]
fn the_message_of_a_watch_with_goes_to_receive_whatever_it_is() {
  receives(
    |context, target| context.watch_with(target, "gone").expect("a first watch is accepted"),
    "receive gone from target",
  );
  receives(
    |context, target| context.watch_with(target, Kill).expect("a first watch is accepted"),
    "receive Kill from target",
  );
  receives(
    |context, target| context.watch_with(target, PoisonPill).expect("a first watch is accepted"),
    "receive PoisonPill from target",
  );
  // An `Identify` has no `PartialEq`.
  receives(
    |context, target| context.watch_with_any(target, identify()).expect("a first watch is accepted"),
    "receive Identify from target",
  );
}

// The kill is a message like any other until the subject takes it out of its
// stash. Then it arrives as one that the target sent.
#[test]
fn the_kill_of_a_watch_with_kills_once_it_was_stashed_and_unstashed() {
  let play = |scene: &mut Scene| {
    scene.orders.stashes.store(true, Ordering::SeqCst);
    scene.command(|context, target| {
      context.watch_with(target, Kill).expect("a first watch is accepted");
    });
    scene.stop_target();
    scene.expect(&[CANCEL, "log Terminated(target),target", "receive Kill from target", SCHEDULE]);
    scene.command(|context, _| context.unstash_all());
  };
  plays(Stop, play, &[CANCEL, "log Kill,target", DECIDE, SCHEDULE, CANCEL, "post_stop"]);
}

// The message of this watch is a `Terminated` itself. After the stash it arrives
// as the notice of the target, and `receive` gets it again.
#[test]
fn the_terminated_of_a_watch_with_goes_to_receive_also_once_it_was_stashed_and_unstashed() {
  let received = [CANCEL, "log Terminated(target),target", "receive Terminated from target", SCHEDULE];
  let play = |scene: &mut Scene| {
    let earlier = scene.terminated();
    let earlier = earlier.downcast_ref::<Terminated>().expect("a Terminated").clone();
    scene.orders.stashes.store(true, Ordering::SeqCst);
    scene.command(move |context, target| {
      context.watch_with(target, earlier.clone()).expect("a first watch is accepted");
    });
    scene.expect(&received);
    scene.command(|context, _| context.unstash_all());
  };
  plays(Stop, play, &received);
}

#[test]
fn an_ordinary_message_that_a_timer_brings_goes_to_receive() {
  let play = |scene: &mut Scene| {
    scene.start_timer(Message::new("tick"));
    scene.fire_tick();
  };
  plays(Stop, play, &[CANCEL, "receive tick from dead letters", SCHEDULE]);
}

#[test]
fn a_timer_leaves_the_timeout_alone_when_its_message_does() {
  let play = |scene: &mut Scene| {
    scene.start_timer(Message::new(Quiet));
    scene.fire_tick();
  };
  plays(Stop, play, &["receive Quiet from dead letters"]);
}

#[test]
fn a_kill_or_a_poison_pill_that_a_timer_brings_is_logged_as_sent_by_the_actor() {
  let kill = |scene: &mut Scene| {
    scene.start_timer(Message::new(Kill));
    scene.fire_tick();
  };
  plays(Stop, kill, &[CANCEL, "log Kill,self", DECIDE, SCHEDULE, CANCEL, "post_stop"]);
  let poison_pill = |scene: &mut Scene| {
    scene.start_timer(Message::new(PoisonPill));
    scene.fire_tick();
  };
  plays(Stop, poison_pill, &[CANCEL, "log PoisonPill,self", SCHEDULE, CANCEL, "post_stop"]);
}

#[test]
fn an_identify_that_a_timer_brings_is_logged_as_sent_by_the_actor_and_answers_the_dead_letters() {
  let play = |scene: &mut Scene| {
    scene.start_timer(Message::new(identify()));
    scene.fire_tick();
  };
  plays(Stop, play, &["log Identify(7),self", "answer the dead letters"]);
}

#[test]
fn a_terminated_that_a_timer_brings_goes_nowhere_when_no_notice_waits() {
  let play = |scene: &mut Scene| {
    let terminated = scene.terminated();
    scene.start_timer(terminated);
    scene.fire_tick();
  };
  plays(Stop, play, &[CANCEL, "log Terminated(target),self", SCHEDULE]);
}

#[test]
fn the_tick_of_a_cancelled_timer_goes_nowhere() {
  let play = |scene: &mut Scene| {
    scene.start_timer(Message::new(Kill));
    scene.command(|context, _| context.timers().cancel("tick"));
    scene.fire_tick();
  };
  plays(Stop, play, &[CANCEL, SCHEDULE]);
}

#[test]
fn pre_restart_gets_a_kill_and_its_sender() {
  let killed = [CANCEL, "log Kill,asker", DECIDE, SCHEDULE];
  let restarted = ["pre_restart Kill from asker", CANCEL, SCHEDULE];
  plays(Restart, |scene| scene.tell(Kill), &[&killed[..], &restarted].concat());
}

#[test]
fn pre_restart_gets_the_message_of_a_watch_with_on_which_receive_failed() {
  let play = |scene: &mut Scene| {
    scene.orders.fails.store(true, Ordering::SeqCst);
    scene.command(|context, target| {
      context.watch_with(target, Kill).expect("a first watch is accepted");
    });
    scene.stop_target();
  };
  let failed = [CANCEL, "log Terminated(target),target", "receive Kill from target", DECIDE, SCHEDULE];
  let restarted = ["pre_restart Kill from target", CANCEL, SCHEDULE];
  plays(Restart, play, &[&failed[..], &restarted].concat());
}

#[test]
fn pre_restart_gets_the_message_that_a_timer_brought() {
  let play = |scene: &mut Scene| {
    scene.orders.fails.store(true, Ordering::SeqCst);
    scene.orders.resends.store(true, Ordering::SeqCst);
    scene.start_timer(Message::new("tick"));
    scene.fire_tick();
  };
  let failed = [CANCEL, "receive tick from dead letters", DECIDE, SCHEDULE];
  let restarted = ["pre_restart tick from dead letters", CANCEL, SCHEDULE];
  let again = [CANCEL, "receive tick from dead letters", SCHEDULE];
  plays(Restart, play, &[&failed[..], &restarted, &again].concat());
}

// The new instance drops the envelope of a timer that has ended. The kill
// itself would restart it again, for ever.
#[test]
fn pre_restart_gets_the_envelope_of_the_timer_that_brought_a_kill() {
  let play = |scene: &mut Scene| {
    scene.orders.resends.store(true, Ordering::SeqCst);
    scene.start_timer(Message::new(Kill));
    scene.fire_tick();
  };
  let killed = [CANCEL, "log Kill,self", DECIDE, SCHEDULE];
  let restarted = ["pre_restart InfluenceReceiveTimeoutTimerMsg from dead letters", CANCEL, SCHEDULE];
  plays(Restart, play, &[&killed[..], &restarted, &[CANCEL, SCHEDULE]].concat());
}

/// The notice of the target goes nowhere.
const DROPPED: [&str; 3] = [CANCEL, "log Terminated(target),target", SCHEDULE];

// Only a system that the test runs by hand holds the unwatch before the notice.
#[test]
fn a_terminated_goes_nowhere_once_the_target_is_not_watched() {
  let mut scene = Scene::start(Drive::ByHand, Stop);
  scene.stop_target();
  scene.expect(&[]);
  scene.command(|context, target| {
    context.watch(target).expect("a first watch is accepted");
  });
  scene.command(|context, target| {
    context.unwatch(target);
  });
  scene.expect(&DROPPED);
}

/// Has the subject watch the stopped target with `watch`, so that a notice waits
/// behind the tick that brings a `Terminated`. Only a system that the test runs
/// by hand holds the two in this order.
fn tick_before_a_notice(
  scene: &mut Scene,
  watch: impl Fn(&mut ActorContext<'_>, &ActorRef) -> ActorRef + Send + Sync + 'static,
) {
  let terminated = scene.terminated();
  scene.start_timer(terminated);
  scene.command(move |context, target| {
    watch(context, target);
  });
  scene.fire_tick();
}

fn watch(context: &mut ActorContext<'_>, target: &ActorRef) -> ActorRef {
  context.watch(target).expect("a first watch is accepted")
}

fn watch_with_gone(context: &mut ActorContext<'_>, target: &ActorRef) -> ActorRef {
  context.watch_with(target, "gone").expect("a first watch is accepted")
}

#[test]
fn a_terminated_that_a_timer_brings_takes_the_place_of_a_notice() {
  #[track_caller]
  fn gets(watch: fn(&mut ActorContext<'_>, &ActorRef) -> ActorRef, received: &str) {
    let mut scene = Scene::start(Drive::ByHand, Stop);
    tick_before_a_notice(&mut scene, watch);
    scene.expect(&[&[CANCEL, "log Terminated(target),self", received, SCHEDULE][..], &DROPPED].concat());
  }
  gets(watch, "receive Terminated from dead letters");
  gets(watch_with_gone, "receive gone from dead letters");
  gets(
    |context, target| context.watch_with(target, Kill).expect("a first watch is accepted"),
    "receive Kill from dead letters",
  );
}

// The stash holds the envelope of the timer, which has ended when it arrives
// again. A stashed `Terminated` would reach `receive` twice.
#[test]
fn the_stash_gets_the_envelope_of_the_timer_that_brought_a_terminated() {
  let mut scene = Scene::start(Drive::ByHand, Stop);
  tick_before_a_notice(&mut scene, watch);
  scene.orders.stashes.store(true, Ordering::SeqCst);
  let received = [CANCEL, "log Terminated(target),self", "receive Terminated from dead letters", SCHEDULE];
  scene.expect(&[&received[..], &DROPPED].concat());

  scene.command(|context, _| context.unstash_all());

  scene.expect(&[CANCEL, SCHEDULE]);
}

#[test]
fn the_stash_gets_the_message_of_a_watch_with_that_a_timer_brought() {
  let mut scene = Scene::start(Drive::ByHand, Stop);
  tick_before_a_notice(&mut scene, watch_with_gone);
  scene.orders.stashes.store(true, Ordering::SeqCst);
  let received = [CANCEL, "log Terminated(target),self", "receive gone from dead letters", SCHEDULE];
  scene.expect(&[&received[..], &DROPPED].concat());

  scene.command(|context, _| context.unstash_all());

  scene.expect(&[CANCEL, "receive gone from dead letters", SCHEDULE]);
}

#[test]
fn pre_restart_gets_the_envelope_of_the_timer_that_brought_a_terminated() {
  let mut scene = Scene::start(Drive::ByHand, Restart);
  tick_before_a_notice(&mut scene, watch);
  scene.orders.fails.store(true, Ordering::SeqCst);
  scene.orders.resends.store(true, Ordering::SeqCst);

  let failed = [CANCEL, "log Terminated(target),self", "receive Terminated from dead letters", DECIDE, SCHEDULE];
  let restarted = ["pre_restart InfluenceReceiveTimeoutTimerMsg from dead letters", CANCEL, SCHEDULE];
  let again = [CANCEL, SCHEDULE];
  scene.expect(&[&failed[..], &restarted, &DROPPED, &again].concat());
}

#[test]
fn pre_restart_gets_the_message_of_a_watch_with_that_a_timer_brought() {
  let mut scene = Scene::start(Drive::ByHand, Restart);
  tick_before_a_notice(&mut scene, watch_with_gone);
  scene.orders.fails.store(true, Ordering::SeqCst);
  scene.orders.resends.store(true, Ordering::SeqCst);

  let failed = [CANCEL, "log Terminated(target),self", "receive gone from dead letters", DECIDE, SCHEDULE];
  let restarted = ["pre_restart gone from dead letters", CANCEL, SCHEDULE];
  let again = [CANCEL, "receive gone from dead letters", SCHEDULE];
  scene.expect(&[&failed[..], &restarted, &DROPPED, &again].concat());
}
