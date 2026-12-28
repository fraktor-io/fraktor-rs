// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Contract tests for `Behaviors::with_timers`, `TimerScheduler`, and
//! `ActorContext::schedule_once` in `BehaviorTestKit` (#1335).

use fraktor_testkit_typed::TestKitSettings;
use std::{
  sync::{Arc, Barrier, Condvar, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::Behaviors,
  timer::{TimerKey, TimerMode, TimerScheduler},
};
use fraktor_testkit_typed::behavior_test_kit::{effect::Effect, BehaviorTestKit};

use std::fmt;
use std::time::Instant;
#[derive(Clone, Debug, PartialEq, Eq)]
enum Msg {
  StartSingle(&'static str),
  StartFixedDelay(&'static str),
  Cancel(&'static str),
  CancelAll,
  Tick(&'static str),
}

#[test]
fn rescheduling_same_key_sets_overriding_and_cancelling_inactive_is_noop() {
  let behavior = Behaviors::with_timers(|timers| {
    Behaviors::receive(move |_, msg: Msg| {
      match msg {
        | Msg::StartSingle(k) => {
          timers.start_single_timer(k, Msg::Tick(k), Duration::from_secs(1)).expect("the scheduler takes the timer");
        },
        | Msg::StartFixedDelay(k) => {
          timers
            .start_timer_with_fixed_delay(k, Msg::Tick(k), Duration::from_secs(2))
            .expect("the scheduler takes the timer");
        },
        | Msg::Cancel(k) => timers.cancel(k),
        | Msg::CancelAll => timers.cancel_all(),
        | Msg::Tick(_) => {},
      }
      Behaviors::same()
    })
  });

  let mut testkit = BehaviorTestKit::new(behavior);
  testkit.expect_effect(&Effect::NoEffects);

  // Cancelling an inactive timer produces no effect.
  testkit.run(Msg::Cancel("missing"));
  testkit.expect_effect(&Effect::NoEffects);

  // First schedule: overriding = false.
  testkit.run(Msg::StartSingle("k1"));
  let first = testkit.expect_effect_matching(|e| match e {
    | Effect::TimerScheduled(s) => Some(s.clone()),
    | _ => None,
  });
  assert!(!first.overriding());
  assert_eq!(first.mode(), TimerMode::SingleMode);

  // Second schedule with same key: overriding = true.
  testkit.run(Msg::StartFixedDelay("k1"));
  let second = testkit.expect_effect_matching(|e| match e {
    | Effect::TimerScheduled(s) => Some(s.clone()),
    | _ => None,
  });
  assert!(second.overriding());
  assert_eq!(second.mode(), TimerMode::FixedDelayMode);

  // Cancel all cancels k1 and prevents send() from delivering.
  testkit.run(Msg::CancelAll);
  testkit.expect_effect(&Effect::TimerCancelled(TimerKey::from("k1")));
  second.send();
  assert!(!testkit.self_inbox().has_messages());
}

#[test]
fn timer_key_distinguishes_concrete_types() {
  assert_eq!(TimerKey::new(1u32), TimerKey::new(1u32));
  assert_ne!(TimerKey::new(1u32), TimerKey::new(1u64));
  assert_eq!(TimerKey::from("abc"), TimerKey::new("abc".to_owned()));
}

/// `cancel_all` cancels the timers in the order they started, and a restart of
/// a key keeps its place (Pekko's `activeTimers.foreach(cancel)`,
/// `EffectfulActorContext.scala:189`).
#[test]
fn cancel_all_cancels_in_the_order_the_timers_started() {
  let behavior = Behaviors::with_timers(|timers| {
    Behaviors::receive(move |_, msg: Msg| {
      match msg {
        | Msg::StartSingle(k) => {
          timers.start_single_timer(k, Msg::Tick(k), Duration::from_secs(1)).expect("the scheduler takes the timer");
        },
        | Msg::CancelAll => timers.cancel_all(),
        | _ => {},
      }
      Behaviors::same()
    })
  });
  let mut testkit = BehaviorTestKit::new(behavior);
  for key in ["k3", "k1", "k2", "k1", "k4", "k5"] {
    testkit.run(Msg::StartSingle(key));
  }
  testkit.retrieve_all_effects();

  testkit.run(Msg::CancelAll);
  let cancelled: Vec<Effect<Msg>> = testkit.retrieve_all_effects();
  let expected: Vec<Effect<Msg>> =
    ["k3", "k1", "k2", "k4", "k5"].into_iter().map(|key| Effect::TimerCancelled(TimerKey::from(key))).collect();
  assert_eq!(cancelled, expected);
}

/// Every `TimerScheduler` of one actor shares its active timers, as Pekko's
/// context keeps one timer for the actor (`ActorContextImpl.scala:109-126`).
#[test]
fn the_timer_schedulers_of_one_actor_share_the_active_timers() {
  let behavior = Behaviors::setup(|context| {
    let first = context.timer_scheduler();
    let second = context.timer_scheduler();
    first.start_single_timer("k", Msg::Tick("first"), Duration::from_secs(1)).expect("the scheduler takes the timer");
    second.start_single_timer("k", Msg::Tick("second"), Duration::from_secs(1)).expect("the scheduler takes the timer");
    second.cancel("k");
    assert!(!first.is_timer_active("k"));
    Behaviors::ignore()
  });
  let mut testkit = BehaviorTestKit::new(behavior);

  let effects = testkit.retrieve_all_effects();
  let overriding: Vec<bool> = effects
    .iter()
    .filter_map(|effect| match effect {
      | Effect::TimerScheduled(scheduled) => Some(scheduled.overriding()),
      | _ => None,
    })
    .collect();
  assert_eq!(overriding, [false, true]);
  assert_eq!(effects.last(), Some(&Effect::TimerCancelled(TimerKey::from("k"))));
}

// A child runs `with_timers` on its own test kit, as Pekko's
// `StubbedActorContext.spawn` makes a `BehaviorTestKitImpl` for each child,
// whose `EffectfulActorContext.mkTimer` records into the child's own effect
// queue (EffectfulActorContext.scala:163-209). The scheduler the child took
// while it started keeps recording into the child's test kit after the test
// reads the child (#1989).
#[test]
fn a_child_keeps_recording_with_the_timer_scheduler_it_took_while_it_started() {
  let child = Behaviors::with_timers(|timers| {
    Behaviors::receive(move |_, msg: Msg| {
      match msg {
        | Msg::StartSingle(k) => {
          timers.start_single_timer(k, Msg::Tick(k), Duration::from_secs(1)).expect("the scheduler takes the timer");
        },
        | Msg::Cancel(k) => timers.cancel(k),
        | _ => {},
      }
      Behaviors::same()
    })
  });
  let slot: Arc<Mutex<Option<ActorRef<Msg>>>> = Arc::new(Mutex::new(None));
  let slot_in = Arc::clone(&slot);
  let parent = Behaviors::setup(move |context| {
    *slot_in.lock().unwrap() = Some(context.spawn(child.clone(), "child"));
    Behaviors::ignore::<()>()
  });
  let mut testkit = BehaviorTestKit::new(parent);
  let child_ref = slot.lock().unwrap().clone().expect("the child was spawned");
  let child_kit = testkit.child_test_kit(&child_ref);

  child_kit.run(Msg::StartSingle("k"));
  let scheduled = child_kit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled) => Some(scheduled.clone()),
    | _ => None,
  });
  assert_eq!(
    (scheduled.key(), scheduled.msg(), scheduled.overriding()),
    (&TimerKey::from("k"), &Msg::Tick("k"), false)
  );
  scheduled.send();
  assert_eq!(child_kit.self_inbox().receive_all(), vec![Msg::Tick("k")]);

  child_kit.run(Msg::StartSingle("k"));
  child_kit.run(Msg::Cancel("k"));
  let effects = child_kit.retrieve_all_effects();
  assert_eq!(effects.len(), 2, "{effects:?}");
  assert_eq!(effects[1], Effect::TimerCancelled(TimerKey::from("k")));
}

// The timers a child started while it started stay active for the timer
// schedulers its test kit makes later, as all of them share one actor's
// active timers (EffectfulActorContext.scala:164).
#[test]
fn a_child_shares_its_active_timers_between_its_start_and_its_test_kit() {
  let child = Behaviors::setup(|context| {
    context
      .timer_scheduler()
      .start_timer_with_fixed_delay("k", Msg::Tick("k"), Duration::from_secs(1))
      .expect("the scheduler takes the timer");
    Behaviors::receive(|context, msg: Msg| {
      if msg == Msg::CancelAll {
        let timers = context.timer_scheduler();
        assert!(timers.is_timer_active("k"));
        timers
          .start_timer_with_fixed_delay("k", Msg::Tick("again"), Duration::from_secs(1))
          .expect("the scheduler takes the timer");
        timers.cancel_all();
      }
      Behaviors::same()
    })
  });
  let slot: Arc<Mutex<Option<ActorRef<Msg>>>> = Arc::new(Mutex::new(None));
  let slot_in = Arc::clone(&slot);
  let parent = Behaviors::setup(move |context| {
    *slot_in.lock().unwrap() = Some(context.spawn_anonymous(child.clone()));
    Behaviors::ignore::<()>()
  });
  let mut testkit = BehaviorTestKit::new(parent);
  let child_ref = slot.lock().unwrap().clone().expect("the child was spawned");
  let child_kit = testkit.child_test_kit(&child_ref);
  let started = child_kit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled) => Some(scheduled.clone()),
    | _ => None,
  });
  assert_eq!(started.mode(), TimerMode::FixedDelayMode);

  child_kit.run(Msg::CancelAll);
  let effects = child_kit.retrieve_all_effects();
  match effects.as_slice() {
    | [Effect::TimerScheduled(restarted), Effect::TimerCancelled(key)] => {
      assert!(restarted.overriding(), "the restart overrides the timer the child started while it started");
      assert_eq!(key, &TimerKey::from("k"));
    },
    | other => panic!("unexpected effects {other:?}"),
  }
  started.send();
  assert!(!child_kit.self_inbox().has_messages(), "a cancelled timer sends nothing");
}

// A grandchild that a child spawns while the child starts also records its
// timers into its own test kit.
#[test]
fn a_grandchild_spawned_while_its_parent_starts_records_its_timers() {
  let grandchild = Behaviors::with_timers(|timers| {
    timers.start_single_timer("g", Msg::Tick("g"), Duration::from_secs(3)).expect("the scheduler takes the timer");
    Behaviors::ignore::<Msg>()
  });
  let grandchild_slot: Arc<Mutex<Option<ActorRef<Msg>>>> = Arc::new(Mutex::new(None));
  let grandchild_slot_in = Arc::clone(&grandchild_slot);
  let child = Behaviors::setup(move |context| {
    *grandchild_slot_in.lock().unwrap() = Some(context.spawn(grandchild.clone(), "grandchild"));
    Behaviors::ignore::<()>()
  });
  let child_slot: Arc<Mutex<Option<ActorRef<()>>>> = Arc::new(Mutex::new(None));
  let child_slot_in = Arc::clone(&child_slot);
  let parent = Behaviors::setup(move |context| {
    *child_slot_in.lock().unwrap() = Some(context.spawn(child.clone(), "child"));
    Behaviors::ignore::<()>()
  });
  let mut testkit = BehaviorTestKit::new(parent);
  let child_ref = child_slot.lock().unwrap().clone().expect("the child was spawned");
  let child_kit = testkit.child_test_kit(&child_ref);
  let grandchild_ref = grandchild_slot.lock().unwrap().clone().expect("the grandchild was spawned");
  let grandchild_kit = child_kit.child_test_kit(&grandchild_ref);
  let scheduled = grandchild_kit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled) => Some(scheduled.clone()),
    | _ => None,
  });
  assert_eq!(scheduled.msg(), &Msg::Tick("g"));
}

// What a child records while it starts and after its test kit takes it over
// stays in the order the child did it, whichever scheduler or context records
// it, as Pekko's child records everything into one effect queue
// (EffectfulActorContext.scala:163-209).
#[test]
fn a_child_keeps_the_order_of_its_records_across_its_start_scheduler_and_its_context() {
  let child = Behaviors::setup(|context| {
    let timers = context.timer_scheduler();
    timers.start_single_timer("k", Msg::Tick("k"), Duration::from_secs(1)).expect("the scheduler takes the timer");
    let watched = context.self_ref();
    context.watch(&watched);
    Behaviors::receive(move |context, msg: Msg| {
      if msg == Msg::Cancel("k") {
        timers.cancel("k");
        let watched = context.self_ref();
        context.unwatch(&watched);
        timers
          .start_single_timer("k", Msg::Tick("again"), Duration::from_secs(1))
          .expect("the scheduler takes the timer");
      }
      Behaviors::same()
    })
  });
  let slot: Arc<Mutex<Option<ActorRef<Msg>>>> = Arc::new(Mutex::new(None));
  let slot_in = Arc::clone(&slot);
  let parent = Behaviors::setup(move |context| {
    *slot_in.lock().unwrap() = Some(context.spawn(child.clone(), "child"));
    Behaviors::ignore::<()>()
  });
  let mut testkit = BehaviorTestKit::new(parent);
  let child_ref = slot.lock().unwrap().clone().expect("the child was spawned");
  let child_kit = testkit.child_test_kit(&child_ref);
  child_kit.run(Msg::Cancel("k"));

  let order: Vec<&str> = child_kit
    .retrieve_all_effects()
    .iter()
    .map(|effect| match effect {
      | Effect::TimerScheduled(_) => "scheduled",
      | Effect::Watched(_) => "watched",
      | Effect::TimerCancelled(_) => "cancelled",
      | Effect::Unwatched(_) => "unwatched",
      | other => panic!("unexpected effect {other:?}"),
    })
    .collect();
  assert_eq!(order, ["scheduled", "watched", "cancelled", "unwatched", "scheduled"]);
}

#[test]
fn concurrent_timer_scheduling_and_child_take_over_preserves_all_effects_in_order() {
  const ROUNDS: usize = 32;
  const PRE_COUNT: usize = 8;
  const CALLS_PER_ROUND: usize = 64;

  let expected_keys: Vec<TimerKey> = (0..PRE_COUNT)
    .map(|index| TimerKey::from(format!("pre-{index}")))
    .chain((0..CALLS_PER_ROUND).map(|index| TimerKey::from(format!("bg-{index}"))))
    .collect();

  for _ in 0..ROUNDS {
    let timers_slot: Arc<Mutex<Option<TimerScheduler<Msg>>>> = Arc::new(Mutex::new(None));
    let timers_in = Arc::clone(&timers_slot);
    let child = Behaviors::setup(move |context| {
      let timers = context.timer_scheduler();
      for index in 0..PRE_COUNT {
        timers
          .start_single_timer(format!("pre-{index}"), Msg::Tick("pre"), Duration::from_secs(1))
          .expect("the scheduler takes the timer");
      }
      *timers_in.lock().unwrap() = Some(timers);
      Behaviors::ignore::<Msg>()
    });
    let child_slot: Arc<Mutex<Option<ActorRef<Msg>>>> = Arc::new(Mutex::new(None));
    let child_in = Arc::clone(&child_slot);
    let parent = Behaviors::setup(move |context| {
      *child_in.lock().unwrap() = Some(context.spawn(child.clone(), "child"));
      Behaviors::ignore::<()>()
    });
    let mut testkit = BehaviorTestKit::new(parent);
    let child_ref = child_slot.lock().unwrap().clone().expect("the child was spawned");
    let timers = timers_slot.lock().unwrap().take().expect("the child took a timer scheduler");

    let barrier = Arc::new(Barrier::new(2));
    let bg_barrier = Arc::clone(&barrier);
    let handle = thread::spawn(move || {
      bg_barrier.wait();
      for index in 0..CALLS_PER_ROUND {
        timers
          .start_single_timer(format!("bg-{index}"), Msg::Tick("bg"), Duration::from_secs(1))
          .expect("the scheduler takes the timer");
      }
    });

    barrier.wait();
    let child_kit = testkit.child_test_kit(&child_ref);
    handle.join().expect("background scheduler thread did not panic");

    let recorded_keys: Vec<TimerKey> = child_kit
      .retrieve_all_effects()
      .into_iter()
      .map(|effect| match effect {
        | Effect::TimerScheduled(scheduled) => scheduled.key().clone(),
        | other => panic!("unexpected effect {other:?}"),
      })
      .collect();
    assert_eq!(recorded_keys, expected_keys);
  }
}

#[derive(Debug)]
struct BlockingCloneMsg {
  label: &'static str,
  entered: Option<Arc<(Mutex<bool>, Condvar)>>,
  release: Option<Arc<(Mutex<bool>, Condvar)>>,
}

impl Clone for BlockingCloneMsg {
  fn clone(&self) -> Self {
    if let Some(entered) = &self.entered {
      let mut flag = entered.0.lock().unwrap();
      *flag = true;
      entered.1.notify_all();
    }
    if let Some(release) = &self.release {
      let mut allowed = release.0.lock().unwrap();
      while !*allowed {
        allowed = release.1.wait(allowed).unwrap();
      }
    }
    Self { label: self.label, entered: None, release: None }
  }
}

fn signal_flag(flag: &(Mutex<bool>, Condvar)) {
  let mut guard = flag.0.lock().unwrap();
  *guard = true;
  flag.1.notify_all();
}

#[test]
fn completed_cancel_on_start_scheduler_is_not_overtaken_by_following_context_effect() {
  let cancel_entered = Arc::new((Mutex::new(false), Condvar::new()));
  let unwatch_done = Arc::new((Mutex::new(false), Condvar::new()));
  let timers_slot: Arc<Mutex<Option<TimerScheduler<BlockingCloneMsg>>>> = Arc::new(Mutex::new(None));
  let timers_in = Arc::clone(&timers_slot);
  let cancel_entered_in = Arc::clone(&cancel_entered);
  let unwatch_done_in = Arc::clone(&unwatch_done);
  let child = Behaviors::setup(move |context| {
    let timers = context.timer_scheduler();
    timers
      .start_single_timer(
        "k",
        BlockingCloneMsg { label: "initial", entered: None, release: None },
        Duration::from_secs(1),
      )
      .expect("the scheduler takes the timer");
    *timers_in.lock().unwrap() = Some(timers.clone());
    let cancel_entered_cb = Arc::clone(&cancel_entered_in);
    let unwatch_done_cb = Arc::clone(&unwatch_done_in);
    Behaviors::receive(move |context, msg: BlockingCloneMsg| {
      if msg.label == "cancel_and_unwatch" {
        signal_flag(&cancel_entered_cb);
        timers.cancel("k");
        let watched = context.self_ref();
        context.unwatch(&watched);
        signal_flag(&unwatch_done_cb);
      }
      Behaviors::same()
    })
  });
  let child_slot: Arc<Mutex<Option<ActorRef<BlockingCloneMsg>>>> = Arc::new(Mutex::new(None));
  let child_in = Arc::clone(&child_slot);
  let parent = Behaviors::setup(move |context| {
    *child_in.lock().unwrap() = Some(context.spawn(child.clone(), "child"));
    Behaviors::ignore::<()>()
  });
  let mut testkit = BehaviorTestKit::new(parent);
  let child_ref = child_slot.lock().unwrap().clone().expect("the child was spawned");
  let timers = timers_slot.lock().unwrap().take().expect("the child took a timer scheduler");
  let timers_for_releaser = timers.clone();
  let child_kit = testkit.child_test_kit(&child_ref);

  let entered = Arc::new((Mutex::new(false), Condvar::new()));
  let release = Arc::new((Mutex::new(false), Condvar::new()));
  let bg_msg =
    BlockingCloneMsg { label: "tick", entered: Some(Arc::clone(&entered)), release: Some(Arc::clone(&release)) };
  let bg_handle = thread::spawn(move || {
    timers.start_single_timer("bg", bg_msg, Duration::from_secs(1)).expect("the scheduler takes the timer");
  });

  let entered_ok = {
    let is_entered = entered.0.lock().unwrap();
    let (guard, _) = entered
      .1
      .wait_timeout_while(is_entered, TestKitSettings::new().dilated(Duration::from_secs(5)), |flag| !*flag)
      .unwrap();
    *guard
  };
  if !entered_ok {
    signal_flag(&release);
    bg_handle.join().expect("background scheduler thread did not panic");
    panic!("timed out waiting for BlockingCloneMsg::clone to start");
  }

  let release_clone = Arc::clone(&release);
  let cancel_entered_wait = Arc::clone(&cancel_entered);
  let unwatch_done_wait = Arc::clone(&unwatch_done);
  let releaser = thread::spawn(move || {
    let entered_cancel = cancel_entered_wait.0.lock().unwrap();
    drop(
      cancel_entered_wait
        .1
        .wait_timeout_while(entered_cancel, TestKitSettings::new().dilated(Duration::from_secs(5)), |flag| !*flag)
        .unwrap(),
    );
    let deadline = Instant::now() + TestKitSettings::new().dilated(Duration::from_secs(5));
    while timers_for_releaser.is_timer_active("k") && Instant::now() < deadline {
      thread::yield_now();
    }
    let done = unwatch_done_wait.0.lock().unwrap();
    drop(
      unwatch_done_wait
        .1
        .wait_timeout_while(done, TestKitSettings::new().dilated(Duration::from_millis(50)), |flag| !*flag)
        .unwrap(),
    );
    signal_flag(&release_clone);
  });

  child_kit.run(BlockingCloneMsg { label: "cancel_and_unwatch", entered: None, release: None });
  bg_handle.join().expect("background scheduler thread did not panic");
  releaser.join().expect("releaser thread did not panic");

  let order: Vec<&str> = child_kit
    .retrieve_all_effects()
    .iter()
    .map(|effect| match effect {
      | Effect::TimerScheduled(_) => "scheduled",
      | Effect::TimerCancelled(_) => "cancelled",
      | Effect::Unwatched(_) => "unwatched",
      | other => panic!("unexpected effect {other:?}"),
    })
    .collect();
  assert_eq!(order, ["scheduled", "cancelled", "unwatched", "scheduled"]);
}

type ReentrantSchedulerPair = (TimerScheduler<ReentrantCloneMsg>, TimerScheduler<ReentrantCloneMsg>);

struct ReentrantCloneMsg {
  cancel_on_clone: Option<Arc<Mutex<Option<ReentrantSchedulerPair>>>>,
}

impl fmt::Debug for ReentrantCloneMsg {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ReentrantCloneMsg").finish()
  }
}

impl Clone for ReentrantCloneMsg {
  fn clone(&self) -> Self {
    if let Some(slot) = &self.cancel_on_clone {
      if let Some((start_timers, typed_timers)) = slot.lock().unwrap().take() {
        start_timers.cancel("a");
        typed_timers.cancel("b");
      }
    }
    Self { cancel_on_clone: None }
  }
}

#[test]
fn reentrant_cancel_during_message_clone_does_not_deadlock() {
  let start_timers_slot: Arc<Mutex<Option<TimerScheduler<ReentrantCloneMsg>>>> = Arc::new(Mutex::new(None));
  let typed_timers_slot: Arc<Mutex<Option<TimerScheduler<ReentrantCloneMsg>>>> = Arc::new(Mutex::new(None));
  let start_timers_in = Arc::clone(&start_timers_slot);
  let typed_timers_in = Arc::clone(&typed_timers_slot);
  let child = Behaviors::setup(move |context| {
    let start_timers = context.timer_scheduler();
    start_timers
      .start_single_timer("a", ReentrantCloneMsg { cancel_on_clone: None }, Duration::from_secs(1))
      .expect("the scheduler takes the timer");
    *start_timers_in.lock().unwrap() = Some(start_timers);
    let typed_timers_cb = Arc::clone(&typed_timers_in);
    Behaviors::receive(move |context, _msg: ReentrantCloneMsg| {
      let typed_timers = context.timer_scheduler();
      typed_timers
        .start_single_timer("b", ReentrantCloneMsg { cancel_on_clone: None }, Duration::from_secs(1))
        .expect("the scheduler takes the timer");
      *typed_timers_cb.lock().unwrap() = Some(typed_timers);
      Behaviors::same()
    })
  });
  let child_slot: Arc<Mutex<Option<ActorRef<ReentrantCloneMsg>>>> = Arc::new(Mutex::new(None));
  let child_in = Arc::clone(&child_slot);
  let parent = Behaviors::setup(move |context| {
    *child_in.lock().unwrap() = Some(context.spawn(child.clone(), "child"));
    Behaviors::ignore::<()>()
  });
  let mut testkit = BehaviorTestKit::new(parent);
  let child_ref = child_slot.lock().unwrap().clone().expect("the child was spawned");
  let start_timers = start_timers_slot.lock().unwrap().take().expect("the child took a start timer scheduler");
  let child_kit = testkit.child_test_kit(&child_ref);
  child_kit.run(ReentrantCloneMsg { cancel_on_clone: None });
  let typed_timers = typed_timers_slot.lock().unwrap().take().expect("the child took a typed timer scheduler");

  let cancel_slot = Arc::new(Mutex::new(Some((start_timers.clone(), typed_timers))));
  start_timers
    .start_single_timer("trigger", ReentrantCloneMsg { cancel_on_clone: Some(cancel_slot) }, Duration::from_secs(1))
    .expect("the scheduler takes the timer");

  let order: Vec<(&str, TimerKey)> = child_kit
    .retrieve_all_effects()
    .iter()
    .map(|effect| match effect {
      | Effect::TimerScheduled(scheduled) => ("scheduled", scheduled.key().clone()),
      | Effect::TimerCancelled(key) => ("cancelled", key.clone()),
      | other => panic!("unexpected effect {other:?}"),
    })
    .collect();
  assert_eq!(
    order,
    [
      ("scheduled", TimerKey::from("a")),
      ("scheduled", TimerKey::from("b")),
      ("cancelled", TimerKey::from("a")),
      ("cancelled", TimerKey::from("b")),
      ("scheduled", TimerKey::from("trigger")),
    ]
  );
}
