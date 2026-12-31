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

//! Timers of a `BehaviorTestKit` whose key uses the same timers from its own `Eq` (#3928).
//!
//! A call of Pekko looks its key up twice: `keySet(key)` or `get(key)` first, and then `+=` or `-=`, which write
//! back the map that they were called on (`EffectfulActorContext.scala:183-208`). So a case says at which
//! comparison `Eq` uses the timers. With one key in the map, the first comparison is the first lookup, and the
//! second one is the write.
//!
//! Each case runs on a thread of its own, and the test waits for it for a limited time only.

use std::{
  fmt,
  hash::{Hash, Hasher},
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  sync::{
    atomic::{AtomicU32, Ordering},
    mpsc, Arc, Barrier, Mutex, PoisonError,
  },
  thread,
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  behavior::Behaviors,
  timer::{TimerKey, TimerScheduler},
};
use fraktor_testkit_typed::{
  behavior_test_kit::{
    effect::{Effect, TimerScheduled},
    BehaviorTestKit,
  },
  TestError, TestKitSettings,
};

const DELAY: Duration = Duration::from_secs(1);

type Timers = TimerScheduler<Message>;
type Call = Arc<dyn Fn(&Timers, &Arc<Caller>) + Send + Sync>;

/// What the `Eq` of a key calls, up to `depth` calls inside each other.
#[derive(Default)]
struct Caller {
  timers: Mutex<Option<Timers>>,
  call: Mutex<Option<Call>>,
  depth: AtomicU32,
  /// The comparison that makes the call, or 0 for every one.
  at: AtomicU32,
  /// How many comparisons there were since the call was set.
  compared: AtomicU32,
}

impl Caller {
  fn set(&self, call: Option<Call>, depth: u32, at: u32) {
    *self.call.lock().unwrap_or_else(PoisonError::into_inner) = call;
    self.depth.store(depth, Ordering::SeqCst);
    self.at.store(at, Ordering::SeqCst);
    self.compared.store(0, Ordering::SeqCst);
  }

  fn compare(self: &Arc<Self>) {
    let call = self.call.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let depth = self.depth.load(Ordering::SeqCst);
    if depth == 0 {
      return;
    }
    let (at, turn) = (self.at.load(Ordering::SeqCst), self.compared.fetch_add(1, Ordering::SeqCst) + 1);
    if let Some(call) = call.filter(|_| at == 0 || at == turn) {
      self.depth.store(depth - 1, Ordering::SeqCst);
      call(&self.timers(), self);
      self.depth.store(depth, Ordering::SeqCst);
    }
  }

  fn timers(&self) -> Timers {
    self.timers.lock().unwrap_or_else(PoisonError::into_inner).clone().expect("the behavior has started")
  }
}

/// A key that is equal to a key of the same name.
struct CallingKey {
  name: &'static str,
  caller: Arc<Caller>,
}

impl PartialEq for CallingKey {
  fn eq(&self, other: &Self) -> bool {
    self.caller.compare();
    self.name == other.name
  }
}

impl Eq for CallingKey {}

impl Hash for CallingKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.name.hash(state);
  }
}

impl fmt::Debug for CallingKey {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.name)
  }
}

/// A message that makes a call when its timer drops it.
#[derive(Clone)]
struct Message {
  text: &'static str,
  _on_drop: Option<Arc<CallOnDrop>>,
}

impl From<&'static str> for Message {
  fn from(text: &'static str) -> Self {
    Self { text, _on_drop: None }
  }
}

struct CallOnDrop {
  call: Call,
  caller: Arc<Caller>,
}

impl Drop for CallOnDrop {
  fn drop(&mut self) {
    (self.call)(&self.caller.timers(), &self.caller);
  }
}

/// A behavior with timers in a test kit.
struct World {
  kit: BehaviorTestKit<Message>,
  timers: Timers,
  caller: Arc<Caller>,
}

impl World {
  fn new() -> Self {
    let caller = Arc::new(Caller::default());
    let seen = caller.clone();
    let kit = BehaviorTestKit::new(Behaviors::with_timers(move |timers: Timers| {
      *seen.timers.lock().expect("no panic holds the timers") = Some(timers);
      Behaviors::ignore()
    }));
    let timers = caller.timers();
    Self { kit, timers, caller }
  }

  /// Makes `outer`, and has its comparison number `at` call `inner`.
  fn make(&self, outer: &Call, at: u32, inner: Call) {
    self.make_nested(outer, inner, 1, at);
    let compared = self.caller.compared.load(Ordering::SeqCst);
    assert!(at <= compared, "the call compares its key {compared} times only");
  }

  /// `at` is 0 when every comparison calls `inner`.
  fn make_nested(&self, outer: &Call, inner: Call, depth: u32, at: u32) {
    self.caller.set(Some(inner), depth, at);
    self.call(outer);
    self.caller.depth.store(0, Ordering::SeqCst);
  }

  /// How often `call` compares its key.
  fn comparisons(&self, call: &Call) -> u32 {
    self.caller.set(None, 1, 0);
    self.call(call);
    self.caller.depth.store(0, Ordering::SeqCst);
    self.caller.compared.load(Ordering::SeqCst)
  }

  fn call(&self, call: &Call) {
    call(&self.timers, &self.caller);
  }

  /// The timers that are active, each as the test kit cancels it.
  fn active(&mut self) -> Vec<String> {
    let recorded = self.recorded();
    assert!(recorded.is_empty(), "the test looks at the effects first: {recorded:?}");
    self.timers.cancel_all();
    self.recorded()
  }

  fn recorded(&mut self) -> Vec<String> {
    let described = |effect: &Effect<Message>| match effect {
      | Effect::TimerScheduled(timer) => {
        let overriding = if timer.overriding() { " overriding" } else { "" };
        format!("scheduled {} {}{overriding}", timer.key(), timer.msg().text)
      },
      | Effect::TimerCancelled(key) => format!("cancelled {key}"),
      | other => panic!("a timer records no effect like {other:?}"),
    };
    self.kit.retrieve_all_effects().iter().map(described).collect()
  }

  /// Starts a timer twice, and returns the last effect, whose `send` is what a test runs. The map has the key
  /// object of the first start, so the send action compares its own one with it.
  fn restarted(&mut self, start: fn(&'static str, &'static str) -> Call) -> TimerScheduled<Message> {
    self.call(&start("key", "old"));
    self.call(&start("key", "restarted"));
    effect_of(self);
    effect_of(self)
  }

  fn received(&self) -> Vec<&'static str> {
    self.kit.self_inbox().receive_all().iter().map(|message| message.text).collect()
  }
}

impl fmt::Debug for Message {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.text)
  }
}

impl Drop for World {
  /// The timers hold the keys, and the keys the timers.
  fn drop(&mut self) {
    let timers = self.caller.timers.lock().unwrap_or_else(PoisonError::into_inner).take();
    drop(timers);
  }
}

fn key(name: &'static str, caller: &Arc<Caller>) -> TimerKey {
  TimerKey::new(CallingKey { name, caller: caller.clone() })
}

fn start(name: &'static str, text: &'static str) -> Call {
  Arc::new(move |timers, caller| {
    timers.start_single_timer(key(name, caller), text.into(), DELAY).expect("the test kit takes the timer");
  })
}

fn repeat(name: &'static str, text: &'static str) -> Call {
  Arc::new(move |timers, caller| {
    timers.start_timer_with_fixed_delay(key(name, caller), text.into(), DELAY).expect("the test kit takes the timer");
  })
}

fn cancel(name: &'static str) -> Call {
  Arc::new(move |timers, caller| timers.cancel(key(name, caller)))
}

fn ask(name: &'static str) -> Call {
  Arc::new(move |timers, caller| {
    timers.is_timer_active(key(name, caller));
  })
}

/// The next effect, which is a start.
fn effect_of(world: &mut World) -> TimerScheduled<Message> {
  world.kit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(timer) => Some(timer.clone()),
    | _ => None,
  })
}

fn send(timer: TimerScheduled<Message>) -> Call {
  Arc::new(move |_, _| timer.send())
}

/// Runs `case` on a thread, and returns what it returns, or `None` when it panics or does not return
/// in time.
fn in_time<R: Send + 'static>(case: impl FnOnce() -> R + Send + 'static) -> Option<R> {
  let (sender, receiver) = mpsc::channel();
  let _running = thread::spawn(move || sender.send(case()));
  receiver.recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(5))).ok()
}

/// The texts as a vector of strings.
fn texts<const N: usize>(texts: [&str; N]) -> Vec<String> {
  texts.map(str::to_owned).into()
}

/// Runs `outer` while the `Eq` of its key makes each reentrant call, and names those that never end.
fn stuck_calls(outer: fn(&mut World, Call)) -> Vec<&'static str> {
  let calls: [(&str, Call); 5] = [
    ("is_timer_active", ask("key")),
    ("cancel", cancel("key")),
    ("start_single_timer", start("key", "inner")),
    ("start_single_timer of another key", start("other", "other")),
    ("cancel_all", Arc::new(|timers, _| timers.cancel_all())),
  ];
  let stuck = calls.into_iter().filter(|(_, call)| {
    let call = call.clone();
    in_time(move || outer(&mut World::new(), call)).is_none()
  });
  stuck.map(|(name, _)| name).collect()
}

#[test]
fn a_start_ends_when_the_eq_of_its_key_uses_the_timers() {
  let stuck = stuck_calls(|world, inner| {
    world.call(&start("key", "old"));
    world.make_nested(&start("key", "new"), inner, 1, 0);
  });
  assert!(stuck.is_empty(), "`start_single_timer` never returns when `Eq` calls {stuck:?}");
}

#[test]
fn a_cancel_ends_when_the_eq_of_its_key_uses_the_timers() {
  let stuck = stuck_calls(|world, inner| {
    world.call(&start("key", "old"));
    world.make_nested(&cancel("key"), inner, 1, 0);
  });
  assert!(stuck.is_empty(), "`cancel` never returns when `Eq` calls {stuck:?}");
}

#[test]
fn a_question_ends_when_the_eq_of_its_key_uses_the_timers() {
  let stuck = stuck_calls(|world, inner| {
    world.call(&start("key", "old"));
    world.make_nested(&ask("key"), inner, 1, 0);
  });
  assert!(stuck.is_empty(), "`is_timer_active` never returns when `Eq` calls {stuck:?}");
}

#[test]
fn the_send_action_ends_when_the_eq_of_its_key_uses_the_timers() {
  let stuck = stuck_calls(|world, inner| {
    let timer = world.restarted(start);
    world.make_nested(&send(timer), inner, 1, 0);
    assert_eq!(world.received(), ["restarted"]);
  });
  assert!(stuck.is_empty(), "`TimerScheduled::send` never returns when `Eq` calls {stuck:?}");
}

/// Pekko 2.0.0 compares a key this often when the map has one other key object of the same name. A key object is
/// equal to itself without `equals`, and the map keeps the first one when a start replaces the timer.
#[test]
fn a_key_is_compared_once_in_each_lookup() {
  let seen = in_time(|| {
    let mut world = World::new();
    let first = world.comparisons(&start("key", "first"));
    let own = effect_of(&mut world);
    let restart = world.comparisons(&start("key", "second"));
    let replacing = effect_of(&mut world);
    let calls = [ask("key"), send(replacing), start("key", "third")].map(|call| world.comparisons(&call));
    let [ended, sent] = [cancel("key"), send(own)].map(|call| world.comparisons(&call));
    assert_eq!(world.recorded(), ["scheduled key third", "cancelled key"]);
    world.call(&start("key", "fourth"));
    let fourth = effect_of(&mut world);
    let sent_by_its_own_key = world.comparisons(&send(fourth));
    (first, restart, calls, ended, sent, sent_by_its_own_key)
  });
  assert_eq!(seen, Some((0, 2, [1, 2, 0], 2, 0, 0)));
}

/// `activeTimers += (key -> effect)` puts the timer of the outer start in the place of any other one
/// (`EffectfulActorContext.scala:204-208`).
#[test]
fn a_start_replaces_the_timer_that_the_eq_of_its_key_starts() {
  for at in [1, 2] {
    let seen = in_time(move || {
      let mut world = World::new();
      world.call(&start("key", "old"));
      world.make(&start("key", "outer"), at, start("key", "inner"));
      (world.recorded(), world.active())
    });
    let recorded = texts(["scheduled key old", "scheduled key inner overriding", "scheduled key outer overriding"]);
    assert_eq!(seen, Some((recorded, texts(["cancelled key"]))), "at comparison {at}");
  }
}

/// The flag is that of `activeTimers.keySet(key)`, which looks at the timers from before `equals`
/// (`EffectfulActorContext.scala:205`).
#[test]
fn a_start_does_not_override_the_timer_that_the_eq_of_its_key_starts() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("other", "other"));
    world.make(&start("key", "outer"), 1, start("key", "inner"));
    (world.recorded(), world.active())
  });
  let recorded = texts(["scheduled other other", "scheduled key inner", "scheduled key outer"]);
  assert_eq!(seen, Some((recorded, texts(["cancelled other", "cancelled key"]))));
}

/// The first lookup writes nothing back.
#[test]
fn a_start_keeps_the_timer_of_another_key_that_the_eq_starts_in_the_first_lookup() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("key", "old"));
    world.make(&start("key", "new"), 1, start("other", "other"));
    (world.recorded(), world.active())
  });
  let recorded = texts(["scheduled key old", "scheduled other other", "scheduled key new overriding"]);
  assert_eq!(seen, Some((recorded, texts(["cancelled key", "cancelled other"]))));
}

/// `+=` writes back the map that it was called on (`EffectfulActorContext.scala:206`).
#[test]
fn a_start_overwrites_what_the_eq_of_its_key_changes_in_the_second_lookup() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("key", "old"));
    world.make(&start("key", "new"), 2, start("other", "lost"));
    let started = (world.recorded(), world.active());
    world.call(&start("key", "old"));
    world.call(&start("other", "back"));
    world.make(&start("key", "new"), 2, cancel("other"));
    (started, world.recorded(), world.active())
  });
  let started = texts(["scheduled key old", "scheduled other lost", "scheduled key new overriding"]);
  let cancelled =
    texts(["scheduled key old", "scheduled other back", "cancelled other", "scheduled key new overriding"]);
  let active = texts(["cancelled key", "cancelled other"]);
  assert_eq!(seen, Some(((started, texts(["cancelled key"])), cancelled, active)));
}

/// Every start compares its key with the timers of the starts around it, so each finds the next one.
#[test]
fn starts_inside_each_other_leave_the_timer_of_the_outermost_one() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("key", "old"));
    world.make_nested(&start("key", "outer"), start("key", "inner"), 3, 0);
    let recorded = world.recorded();
    let last = recorded.last().cloned();
    (recorded.len() > 4, last, world.active())
  });
  let last = Some("scheduled key outer overriding".to_owned());
  assert_eq!(seen, Some((true, last, texts(["cancelled key"]))));
}

/// The cancel is recorded between its lookups, and `activeTimers -= key` removes whatever the key names in the
/// second one (`EffectfulActorContext.scala:183-187`).
#[test]
fn a_cancel_ends_the_timer_that_the_eq_of_its_key_starts() {
  let recorded = [
    ["scheduled key old", "scheduled key inner overriding", "cancelled key"],
    ["scheduled key old", "cancelled key", "scheduled key inner overriding"],
  ];
  for (at, recorded) in [1, 2].into_iter().zip(recorded) {
    let seen = in_time(move || {
      let mut world = World::new();
      world.call(&start("key", "old"));
      world.make(&cancel("key"), at, start("key", "inner"));
      (world.recorded(), world.active())
    });
    assert_eq!(seen, Some((texts(recorded), vec![])), "nothing of the key is left, at comparison {at}");
  }
}

/// `-=` writes back the map that it was called on (`EffectfulActorContext.scala:186`).
#[test]
fn a_cancel_overwrites_what_the_eq_of_its_key_changes_in_the_second_lookup() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("key", "old"));
    world.make(&cancel("key"), 2, start("other", "lost"));
    (world.recorded(), world.active())
  });
  let recorded = texts(["scheduled key old", "cancelled key", "scheduled other lost"]);
  assert_eq!(seen, Some((recorded, vec![])));
}

/// The cancel has found its timer, and says so (`EffectfulActorContext.scala:183-185`).
#[test]
fn a_cancel_is_recorded_when_the_eq_of_its_key_cancels_first() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("key", "old"));
    world.make(&cancel("key"), 1, cancel("key"));
    (world.recorded(), world.active())
  });
  assert_eq!(seen, Some((texts(["scheduled key old", "cancelled key", "cancelled key"]), vec![])));
}

#[test]
fn a_cancel_that_finds_no_timer_leaves_the_one_that_the_eq_starts() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("other", "other"));
    world.make(&cancel("key"), 1, start("key", "inner"));
    (world.recorded(), world.active())
  });
  let recorded = texts(["scheduled other other", "scheduled key inner"]);
  assert_eq!(seen, Some((recorded, texts(["cancelled other", "cancelled key"]))));
}

/// The answer is that of the timers when the question was asked, as with `activeTimers.isDefinedAt`
/// (`EffectfulActorContext.scala:181`).
#[test]
fn an_answer_is_of_the_timers_before_the_eq_changed_them() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("key", "old"));
    let answer = Arc::new(Mutex::new(None));
    let asked = answer.clone();
    let question: Call = Arc::new(move |timers, caller| {
      *asked.lock().expect("no panic holds the answer") = Some(timers.is_timer_active(key("key", caller)));
    });
    world.make(&question, 1, cancel("key"));
    let answer = answer.lock().expect("no panic holds the answer").take();
    (answer, world.recorded(), world.active())
  });
  assert_eq!(seen, Some((Some(true), texts(["scheduled key old", "cancelled key"]), vec![])));
}

/// The send action has the timer that `activeTimers.get(key)` gave it, and `activeTimers -= key` writes back the
/// map that it was called on (`EffectfulActorContext.scala:191-202`).
#[test]
fn a_send_action_sends_what_it_found_and_ends_the_timer_that_the_eq_starts() {
  for (at, inner) in [(1, "key"), (2, "key"), (2, "other")] {
    let seen = in_time(move || {
      let mut world = World::new();
      let timer = world.restarted(start);
      world.make(&send(timer), at, start(inner, "inner"));
      (world.received(), world.recorded().len(), world.active())
    });
    assert_eq!(seen, Some((vec!["restarted"], 1, vec![])), "a start of {inner} at comparison {at}");
  }
}

#[test]
fn a_send_action_sends_the_message_of_a_timer_that_the_eq_cancels() {
  let seen = in_time(|| {
    let mut world = World::new();
    let timer = world.restarted(start);
    world.make(&send(timer), 1, cancel("key"));
    (world.received(), world.recorded(), world.active())
  });
  assert_eq!(seen, Some((vec!["restarted"], texts(["cancelled key"]), vec![])));
}

#[test]
fn the_send_action_of_a_repeating_timer_keeps_the_timer_that_the_eq_starts() {
  let seen = in_time(|| {
    let mut world = World::new();
    let timer = world.restarted(repeat);
    world.make(&send(timer), 1, start("key", "inner"));
    (world.received(), world.recorded(), world.active())
  });
  let recorded = texts(["scheduled key inner overriding"]);
  assert_eq!(seen, Some((vec!["restarted"], recorded, texts(["cancelled key"]))));
}

/// One start still compares its key when the other one begins and ends.
#[test]
fn a_start_replaces_the_timer_that_another_thread_starts_meanwhile() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("key", "old"));
    let (entered, left) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let (enter, leave) = (entered.clone(), left.clone());
    let meet: Call = Arc::new(move |_, caller| {
      caller.set(None, 0, 0);
      enter.wait();
      leave.wait();
    });
    world.caller.set(Some(meet), 1, 0);
    let (timers, caller) = (world.timers.clone(), world.caller.clone());
    let first = thread::spawn(move || start("key", "first")(&timers, &caller));
    entered.wait();
    world.call(&start("key", "second"));
    left.wait();
    first.join().expect("the start of the other thread returns");
    (world.recorded(), world.active())
  });
  let recorded = texts(["scheduled key old", "scheduled key second overriding", "scheduled key first overriding"]);
  assert_eq!(seen, Some((recorded, texts(["cancelled key"]))));
}

/// Both starts compare their key at the same time, and the one that began first also ends first.
#[test]
fn a_start_replaces_the_timer_of_a_start_that_began_before_it() {
  let seen = in_time(|| {
    let mut world = World::new();
    world.call(&start("key", "old"));
    let [entered, met, left] = [(); 3].map(|()| Arc::new(Barrier::new(2)));
    let (enter, meet, leave, comparisons) = (entered.clone(), met, left.clone(), AtomicU32::new(0));
    let overlap: Call = Arc::new(move |_, _| match comparisons.fetch_add(1, Ordering::SeqCst) {
      | 0 => {
        enter.wait();
        meet.wait();
      },
      | 1 => {
        meet.wait();
        leave.wait();
      },
      | _ => {},
    });
    world.caller.set(Some(overlap), 9, 0);
    let (timers, caller) = (world.timers.clone(), world.caller.clone());
    let first = thread::spawn(move || {
      start("key", "first")(&timers, &caller);
      left.wait();
    });
    entered.wait();
    world.call(&start("key", "second"));
    first.join().expect("the start of the other thread returns");
    world.caller.set(None, 0, 0);
    (world.recorded(), world.active())
  });
  let recorded = texts(["scheduled key old", "scheduled key first overriding", "scheduled key second overriding"]);
  assert_eq!(seen, Some((recorded, texts(["cancelled key"]))));
}

/// A start whose `Eq` panics changes nothing, and does not reach into a later start.
#[test]
fn a_start_whose_eq_panics_leaves_the_timers_as_they_were() {
  for at in [1, 2] {
    let seen = in_time(move || {
      let mut world = World::new();
      world.call(&start("key", "old"));
      let failing: Call = Arc::new(|_, _| panic_any(TestError::new("the keys cannot be compared")));
      let outcome = catch_unwind(AssertUnwindSafe(|| world.make(&start("key", "new"), at, failing)));
      let failed = outcome.is_err_and(|panic| panic.is::<TestError>());
      world.caller.set(None, 0, 0);
      world.call(&start("other", "other"));
      (failed, world.recorded(), world.active())
    });
    let recorded = texts(["scheduled key old", "scheduled other other"]);
    let active = texts(["cancelled key", "cancelled other"]);
    assert_eq!(seen, Some((true, recorded, active)), "at comparison {at}");
  }
}

/// The start has taken effect when the message of the replaced timer is dropped, and the effects say
/// so.
#[test]
fn a_start_is_recorded_before_the_drop_of_the_replaced_message_uses_the_timers() {
  let seen = in_time(|| {
    let mut world = World::new();
    let on_drop = Some(Arc::new(CallOnDrop { call: cancel("key"), caller: world.caller.clone() }));
    world
      .timers
      .start_single_timer(key("key", &world.caller), Message { text: "old", _on_drop: on_drop }, DELAY)
      .expect("the test kit takes the timer");
    // The effect holds a copy of the message.
    assert_eq!(world.recorded(), ["scheduled key old"]);
    world.call(&start("key", "new"));
    (world.recorded(), world.active())
  });
  let recorded = texts(["scheduled key new overriding", "cancelled key"]);
  assert_eq!(seen, Some((recorded, vec![])));
}
