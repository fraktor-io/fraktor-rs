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

//! What a `BehaviorTestKit` still holds when a test lets go of it or clears it, if the drops of the
//! values panic (#3948).
//!
//! A second panic while the first one unwinds would abort the test process. So every case runs in a
//! child process of this binary, whose end is part of the check. Pekko leaves such values to the
//! garbage collector, which fails no test.
//!
//! `replay` compares the same kit with `behavior_test_kit_leftover_drop_boundary.qnt`.

mod replay;
mod stage;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Mutex;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, PartialReceive};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;

use super::in_a_child_process;
use replay::another_kit_runs;
use stage::{idle_with, Copied, Frail, Notes, Place, Stage, NEVER};

fn assert_gone(stage: &Stage, places: &[Place]) {
  for place in places {
    assert_eq!(stage.dropped(*place), 2, "{place:?}: every value goes once");
  }
  assert_eq!(stage.escaped(), 0, "no panic of a drop reaches the test");
  assert!(another_kit_runs(), "the test goes on");
}

fn close_with(places: &[Place]) {
  let mut stage = Stage::new();
  places.iter().for_each(|place| stage.hold(*place));
  places.iter().for_each(|place| assert_eq!(stage.dropped(*place), 0, "{place:?}: the kit keeps the values"));
  stage.close();
  assert_gone(&stage, places);
}

fn forget(place: Place) {
  let mut stage = Stage::new();
  stage.hold(place);
  stage.forget(place);
  assert_gone(&stage, &[place]);
  stage.close();
  assert_gone(&stage, &[place]);
}

#[test]
fn effects_that_the_test_never_takes() {
  in_a_child_process("test_kit::effects_that_the_test_never_takes", || close_with(&[Place::Effects]));
}

#[test]
fn messages_in_an_inbox() {
  in_a_child_process("test_kit::messages_in_an_inbox", || close_with(&[Place::Inbox]));
}

#[test]
fn tasks_that_never_run() {
  in_a_child_process("test_kit::tasks_that_never_run", || {
    let mut stage = Stage::new();
    (0..2).for_each(|_| stage.leave_task());
    stage.close();
    assert_gone(&stage, &[Place::Tasks]);
  });
}

/// The late task holds the executor that keeps it, so nothing but the end of the kit drops it.
#[test]
fn a_task_that_comes_as_another_one_goes() {
  in_a_child_process("test_kit::a_task_that_comes_as_another_one_goes", || {
    let mut stage = Stage::new();
    stage.hold(Place::Tasks);
    stage.close();
    assert_gone(&stage, &[Place::Tasks]);
    assert_eq!(stage.dropped_late(), 1, "the late task goes as well");
  });
}

#[test]
fn unhandled_messages() {
  in_a_child_process("test_kit::unhandled_messages", || close_with(&[Place::Unhandled]));
}

#[test]
fn unhandled_messages_of_another_type() {
  in_a_child_process("test_kit::unhandled_messages_of_another_type", || close_with(&[Place::ErasedUnhandled]));
}

#[test]
fn functions_of_message_adapters() {
  in_a_child_process("test_kit::functions_of_message_adapters", || close_with(&[Place::Adapters]));
}

#[test]
fn messages_of_timers() {
  in_a_child_process("test_kit::messages_of_timers", || close_with(&[Place::Timers]));
}

#[test]
fn behaviors_that_are_kept_for_a_failure() {
  in_a_child_process("test_kit::behaviors_that_are_kept_for_a_failure", || close_with(&[Place::Layers]));
}

#[test]
fn behaviors_of_children() {
  in_a_child_process("test_kit::behaviors_of_children", || close_with(&[Place::Children]));
}

#[test]
fn causes_of_log_entries() {
  in_a_child_process("test_kit::causes_of_log_entries", || close_with(&[Place::LogEntries]));
}

#[test]
fn the_key_and_the_message_of_one_timer() {
  in_a_child_process("test_kit::the_key_and_the_message_of_one_timer", || close_with(&[Place::TimerParts]));
}

#[test]
fn the_key_and_the_message_of_one_effect() {
  in_a_child_process("test_kit::the_key_and_the_message_of_one_effect", || close_with(&[Place::EffectParts]));
}

#[test]
fn both_behaviors_of_one_child() {
  in_a_child_process("test_kit::both_behaviors_of_one_child", || close_with(&[Place::ChildBehaviors]));
}

#[test]
fn both_behaviors_of_the_kit() {
  in_a_child_process("test_kit::both_behaviors_of_the_kit", || close_with(&[Place::KitBehaviors, Place::Tasks]));
}

#[test]
fn values_in_every_container_of_one_kit() {
  in_a_child_process("test_kit::values_in_every_container_of_one_kit", || close_with(&Place::TOGETHER));
}

#[test]
fn cleared_unhandled_messages() {
  in_a_child_process("test_kit::cleared_unhandled_messages", || forget(Place::Unhandled));
}

#[test]
fn cleared_unhandled_messages_of_another_type() {
  in_a_child_process("test_kit::cleared_unhandled_messages_of_another_type", || forget(Place::ErasedUnhandled));
}

#[test]
fn cancelled_timers() {
  in_a_child_process("test_kit::cancelled_timers", || forget(Place::Timers));
}

/// A supervisor cancels the timers of the actor through its context.
#[test]
fn timers_that_a_supervisor_cancels() {
  in_a_child_process("test_kit::timers_that_a_supervisor_cancels", || {
    let mut stage = Stage::new();
    stage.hold(Place::Timers);
    stage.clear(|kit| ActorContext::cancel_all_timers(kit.context_mut()));
    assert_gone(&stage, &[Place::Timers]);
  });
}

#[test]
fn cleared_log_entries() {
  in_a_child_process("test_kit::cleared_log_entries", || forget(Place::LogEntries));
}

#[test]
fn forgotten_behaviors_of_a_failure() {
  in_a_child_process("test_kit::forgotten_behaviors_of_a_failure", || forget(Place::Layers));
}

/// The test names the type of the messages only after the child has left them unhandled.
#[test]
fn unhandled_messages_of_a_child_that_the_test_reads() {
  in_a_child_process("test_kit::unhandled_messages_of_a_child_that_the_test_reads", || {
    let notes = Notes::default();
    let kept = notes.clone();
    let mut kit = BehaviorTestKit::new(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let kept = kept.clone();
      let child = Behaviors::setup(move |ctx: &mut dyn ActorContext<Frail>| {
        for _ in 0..2 {
          let unhandled = Behaviors::receive_partial(|_, frail| PartialReceive::Unhandled(frail));
          drop(ctx.delegate(unhandled, Frail::new(&kept, Place::Unhandled)));
        }
        Behaviors::ignore()
      });
      ctx.spawn(child, "child");
      Behaviors::ignore()
    }));
    assert!(!kit.child_inbox_named::<Frail>("child").has_messages(), "the test reads the child");
    assert_eq!(notes.count(Place::Unhandled), 0, "the kit of the child keeps the messages");
    drop(kit);
    assert_eq!(notes.count(Place::Unhandled), 2, "every message goes once");
  });
}

/// The behavior of the child is transformed, and has recorded messages of its own type, whose copies panic
/// as well. Pekko gives the test kit of the child out (`StubbedActorContext.scala:205-209`, #4062). So no
/// panic comes out of the call, although it lets go of the copy that the timer has recorded.
#[test]
fn messages_of_another_type_of_a_child_that_the_test_reads() {
  in_a_child_process("test_kit::messages_of_another_type_of_a_child_that_the_test_reads", || {
    let notes = Notes::default();
    let kept = notes.clone();
    let mut kit = BehaviorTestKit::new(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let kept = kept.clone();
      let inner = Behaviors::setup(move |ctx: &mut dyn ActorContext<Copied>| {
        let other = ActorRef::<()>::ignore();
        for name in ["one", "two"] {
          ctx.watch_with_any(&other, Copied::new(&kept, Place::Effects));
          ctx.set_receive_timeout(NEVER, Copied::new(&kept, Place::EffectParts));
          ctx.on_unhandled(Copied::new(&kept, Place::ErasedUnhandled));
          let timer = Copied::new(&kept, Place::Timers);
          ctx.timer_scheduler().start_single_timer(name, timer, NEVER).expect("the kit takes the timer");
        }
        Behaviors::ignore()
      });
      ctx.spawn(inner.transform_messages(|()| None), "child");
      Behaviors::ignore()
    }));
    let places = [Place::Effects, Place::EffectParts, Place::ErasedUnhandled, Place::Timers];
    assert_eq!(places.map(|place| notes.count(place)), [0; 4], "the start drops no message and no copy");
    assert!(!kit.child_inbox_named::<()>("child").has_messages(), "the test reads the child");
    assert_eq!(places.map(|place| notes.count(place)), [0, 0, 0, 2], "only the copies of the timers go");
    drop(kit);
    assert_eq!(places.map(|place| notes.count(place)), [2, 2, 2, 4], "every message and every copy goes once");
    assert!(another_kit_runs(), "the test goes on");
  });
}

/// Runs `failing`, which panics with `text` while a value of `Place::KitBehaviors` goes.
fn fails_with(text: &'static str, failing: impl FnOnce(Frail)) {
  let notes = Notes::default();
  let frail = Frail::new(&notes, Place::KitBehaviors);
  let failed = catch_unwind(AssertUnwindSafe(|| failing(frail)));
  let panic = failed.expect_err("the test fails");
  let found =
    panic.downcast_ref::<String>().cloned().or_else(|| panic.downcast_ref().map(|text: &&str| (*text).into()));
  assert!(found.as_ref().is_some_and(|found: &String| found.contains(text)), "{found:?}");
  assert_eq!(notes.count(Place::KitBehaviors), 1, "the value goes once");
  assert!(another_kit_runs(), "the test goes on");
}

fn fails_to_start<T: Send + 'static>(frail: Frail) -> Behavior<T> {
  let idle = idle_with::<T>(frail);
  Behaviors::setup(move |_| {
    let _idle = &idle;
    panic!("the start fails (expected)");
  })
}

#[test]
fn a_behavior_whose_start_fails() {
  in_a_child_process("test_kit::a_behavior_whose_start_fails", || {
    fails_with("the start fails (expected)", |frail| drop(BehaviorTestKit::new(fails_to_start::<()>(frail))));
  });
}

/// A kit whose behavior hands `child` over to the context, once for each of `names`.
fn spawn_once(child: Behavior<()>, names: [&'static str; 2]) {
  let children = Mutex::new(vec![child, Behaviors::ignore()]);
  drop(BehaviorTestKit::new(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    for name in names {
      let child = children.lock().expect("no panic comes with the lock").pop().expect("a child for each name");
      ctx.spawn(child, name);
    }
    Behaviors::ignore()
  })));
}

#[test]
fn a_child_whose_start_fails() {
  in_a_child_process("test_kit::a_child_whose_start_fails", || {
    fails_with("the start fails (expected)", |frail| spawn_once(fails_to_start(frail), ["one", "two"]));
  });
}

#[test]
fn a_child_whose_name_is_taken() {
  in_a_child_process("test_kit::a_child_whose_name_is_taken", || {
    fails_with("actor name one is already taken", |frail| spawn_once(idle_with(frail), ["one", "one"]));
  });
}

#[test]
fn the_behavior_of_a_child_that_the_test_cannot_read() {
  in_a_child_process("test_kit::the_behavior_of_a_child_that_the_test_cannot_read", || {
    fails_with("does not take messages of", |frail| {
      let kept = Mutex::new(Some(frail));
      let mut kit = BehaviorTestKit::new(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
        let frail = kept.lock().expect("no panic comes with the lock").take().expect("the kit starts once");
        ctx.spawn(idle_with::<u16>(frail), "child");
        Behaviors::ignore()
      }));
      kit.child_inbox_named::<u8>("child").has_messages();
    });
  });
}

/// The behavior that a supervisor may ask for is the only value here.
#[test]
fn the_behavior_kept_for_a_failure_in_a_failing_test() {
  in_a_child_process("test_kit::the_behavior_kept_for_a_failure_in_a_failing_test", || {
    fails_with("an assertion of the test fails (expected)", |frail| {
      let mut kit = BehaviorTestKit::new(Behaviors::ignore::<()>());
      assert!(ActorContext::keep_behavior_on_failure(kit.context_mut(), &idle_with(frail)));
      panic!("an assertion of the test fails (expected)");
    });
  });
}

/// One value is enough while a failed assertion of the test unwinds.
#[test]
fn values_left_behind_by_a_failing_test() {
  in_a_child_process("test_kit::values_left_behind_by_a_failing_test", || {
    let mut stage = Stage::new();
    Place::TOGETHER.into_iter().for_each(|place| stage.hold(place));
    stage.fail();
    assert_gone(&stage, &Place::TOGETHER);
  });
}
