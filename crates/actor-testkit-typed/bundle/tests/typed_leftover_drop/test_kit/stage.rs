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

//! A `BehaviorTestKit` whose containers hold values that panic when they are dropped (#3948).

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::panic::{self, catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, ExtensibleBehavior, PartialReceive, Signal};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_actor_typed_kernel::timer::TimerKey;
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;
use serde::Deserialize;

/// The delay of a timer that never fires.
pub(super) const NEVER: Duration = Duration::from_secs(3600);

/// A container of the kit that keeps values of the user.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum Place {
  Effects,
  Inbox,
  Unhandled,
  /// Unhandled messages of a transformed behavior, whose type is not the one of the kit.
  ErasedUnhandled,
  Adapters,
  Timers,
  /// The behaviors of nested unstashes that a supervisor may ask for after a failure.
  Layers,
  Children,
  LogEntries,
  /// The key and the message of one timer.
  TimerParts,
  /// The key and the message of one recorded timer.
  EffectParts,
  /// The behavior that a child started from, and the one that it runs.
  ChildBehaviors,
  /// The behavior that the kit was made with, and the one that it runs. Its first message replaces
  /// the former.
  KitBehaviors,
  Tasks,
}

impl Place {
  /// Every place that one kit can have at the same time. The tasks come last, because the kit runs
  /// them after its next message.
  pub(super) const TOGETHER: [Self; 13] = [
    Self::Effects,
    Self::Inbox,
    Self::Unhandled,
    Self::ErasedUnhandled,
    Self::Adapters,
    Self::Timers,
    Self::Layers,
    Self::Children,
    Self::LogEntries,
    Self::TimerParts,
    Self::EffectParts,
    Self::ChildBehaviors,
    Self::Tasks,
  ];
}

/// How many values of each place were dropped.
#[derive(Clone, Default)]
pub(super) struct Notes(Arc<Mutex<BTreeMap<Place, usize>>>);

impl Notes {
  fn note(&self, place: Place) {
    *self.0.lock().unwrap_or_else(PoisonError::into_inner).entry(place).or_default() += 1;
  }

  pub(super) fn count(&self, place: Place) -> usize {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).get(&place).copied().unwrap_or_default()
  }
}

/// A value of the user. Its drop is noted, and then panics.
#[derive(Debug)]
pub(super) struct Frail {
  noted: Option<(Notes, Place)>,
}

impl Frail {
  pub(super) fn new(notes: &Notes, place: Place) -> Self {
    Self { noted: Some((notes.clone(), place)) }
  }

  /// A value whose drop is not noted and does not panic.
  pub(super) const fn silent() -> Self {
    Self { noted: None }
  }

  /// Makes a closure own the value.
  fn touch(&self) {
    assert!(self.noted.is_some(), "only the original is kept");
  }
}

/// The copy that an effect records of a message drops in silence, so only the original tells of its
/// container.
impl Clone for Frail {
  fn clone(&self) -> Self {
    Self::silent()
  }
}

impl fmt::Display for Frail {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("a value of the user")
  }
}

impl fmt::Debug for Notes {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("Notes")
  }
}

impl Drop for Frail {
  fn drop(&mut self) {
    if let Some((notes, place)) = self.noted.take() {
      notes.note(place);
      panic!("the drop of a value in {place:?} panics (expected)");
    }
  }
}

/// The key of a timer. Keys of the same name are equal.
#[derive(Debug)]
struct FrailKey {
  name: &'static str,
  _own: Frail,
}

impl PartialEq for FrailKey {
  fn eq(&self, other: &Self) -> bool {
    self.name == other.name
  }
}

impl Eq for FrailKey {}

impl Hash for FrailKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.name.hash(state);
  }
}

/// A message whose copies panic as they are dropped, as the one that an effect records.
#[derive(Debug)]
pub(super) struct Copied {
  notes: Notes,
  place: Place,
  _own: Frail,
}

impl Copied {
  /// A message that panics as it is dropped, as its copies do.
  pub(super) fn new(notes: &Notes, place: Place) -> Self {
    Self { notes: notes.clone(), place, _own: Frail::new(notes, place) }
  }
}

impl Clone for Copied {
  fn clone(&self) -> Self {
    Self::new(&self.notes, self.place)
  }
}

/// A task that hands over another one as it is dropped, and then panics.
struct HandsOver {
  executor: Arc<dyn TaskExecutor>,
  late: Notes,
  _own: Frail,
}

impl Drop for HandsOver {
  fn drop(&mut self) {
    let (executor, late) = (Arc::clone(&self.executor), Frail::new(&self.late, Place::Tasks));
    // The late task holds the executor that keeps it, so only the kit can end it.
    let kept = (late, Arc::clone(&executor));
    executor.execute(Box::new(move || drop(kept))).expect("the executor takes the task");
  }
}

#[derive(Clone, Debug)]
pub(super) enum Msg {
  Hold(Place),
  CancelTimers,
  Keep(Frail),
  Copy(Copied),
}

/// Leaves the message unhandled.
fn leave_unhandled<T: Send + 'static>(ctx: &mut dyn ActorContext<T>, message: T) {
  drop(ctx.delegate(Behaviors::receive_partial(|_, message| PartialReceive::Unhandled(message)), message));
}

/// A behavior of the user that owns a value. The behaviors that `Behaviors::receive` makes keep the
/// panic of a drop inside by themselves, and would hide a kit that does not (#3915).
struct Idle {
  _own: Frail,
}

impl<T: 'static> ExtensibleBehavior<T> for Idle {
  fn receive(&self, _ctx: &mut dyn ActorContext<T>, _message: T) -> Result<Behavior<T>, ActorError> {
    Ok(Behaviors::same())
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<T>, _signal: &Signal) -> Result<Behavior<T>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

pub(super) fn idle_with<T: Send + 'static>(frail: Frail) -> Behavior<T> {
  Behavior::from_extensible(Arc::new(Idle { _own: frail }))
}

/// A behavior that owns `one`, and starts `next` once.
fn starts_with<T: Send + 'static>(one: Frail, next: Behavior<T>) -> Behavior<T> {
  let next = Mutex::new(Some(next));
  Behaviors::setup(move |_| {
    one.touch();
    next.lock().unwrap_or_else(PoisonError::into_inner).take().expect("the behavior starts once")
  })
}

/// Handles the messages of a [`Stage`]. A behavior of the user, as [`Idle`] is.
struct Staged {
  notes: Notes,
  _own: Frail,
}

impl ExtensibleBehavior<Msg> for Staged {
  fn receive(&self, ctx: &mut dyn ActorContext<Msg>, message: Msg) -> Result<Behavior<Msg>, ActorError> {
    let notes = &self.notes;
    match message {
      | Msg::Hold(place @ Place::EffectParts) => {
        let timers = ctx.timer_scheduler();
        let key = FrailKey { name: "recorded", _own: Frail::silent() };
        timers.start_single_timer(TimerKey::new(key), Msg::CancelTimers, NEVER).expect("the kit takes the timer");
        // The active timers stay under the first key, so only the effect keeps the next one.
        let copied = Copied { notes: notes.clone(), place, _own: Frail::silent() };
        let key = FrailKey { name: "recorded", _own: Frail::new(notes, place) };
        timers.start_single_timer(TimerKey::new(key), Msg::Copy(copied), NEVER).expect("the kit takes the timer");
      },
      | Msg::Hold(place) => hold(ctx, place, [Frail::new(notes, place), Frail::new(notes, place)]),
      | Msg::CancelTimers => ctx.timer_scheduler().cancel_all(),
      | Msg::Keep(_) => {},
      | Msg::Copy(copied) => panic!("the timer of {copied:?} never fires"),
    }
    Ok(Behaviors::same())
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<Msg>, _signal: &Signal) -> Result<Behavior<Msg>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

fn staged(notes: Notes, own: Frail) -> Behavior<Msg> {
  Behavior::from_extensible(Arc::new(Staged { notes, _own: own }))
}

fn hold(ctx: &mut dyn ActorContext<Msg>, place: Place, [one, two]: [Frail; 2]) {
  match place {
    | Place::Effects => {
      let other = ActorRef::<()>::ignore();
      [one, two].into_iter().for_each(|frail| ctx.watch_with_any(&other, Msg::Keep(frail)));
    },
    | Place::Inbox => [one, two].into_iter().for_each(|frail| ctx.self_ref().tell(Msg::Keep(frail))),
    | Place::Tasks => panic!("the kit runs the tasks of a message, so the stage hands them over"),
    | Place::EffectParts => panic!("the behavior of the stage makes these values itself"),
    | Place::KitBehaviors => panic!("the kit gets its behaviors as it is made"),
    | Place::TimerParts => {
      let key = TimerKey::new(FrailKey { name: "active", _own: one });
      ctx.timer_scheduler().start_single_timer(key, Msg::Keep(two), NEVER).expect("the kit takes the timer");
    },
    | Place::ChildBehaviors => {
      ctx.spawn(starts_with(one, idle_with::<()>(two)), "both");
    },
    | Place::Unhandled => [one, two].into_iter().for_each(|frail| leave_unhandled(ctx, Msg::Keep(frail))),
    | Place::ErasedUnhandled => {
      let inner: Behavior<Frail> = Behaviors::receive(|ctx, frail| {
        leave_unhandled(ctx, frail);
        Behaviors::same()
      });
      let outer = inner.transform_messages(|message: Msg| match message {
        | Msg::Keep(frail) => Some(frail),
        | _ => None,
      });
      [one, two].into_iter().for_each(|frail| drop(ctx.delegate(outer.clone(), Msg::Keep(frail))));
    },
    | Place::Adapters => {
      ctx.message_adapter(move |_: u8| {
        one.touch();
        Msg::CancelTimers
      });
      ctx.message_adapter(move |_: u16| {
        two.touch();
        Msg::CancelTimers
      });
    },
    | Place::Timers => {
      let timers = ctx.timer_scheduler();
      timers.start_single_timer("one", Msg::Keep(one), NEVER).expect("the kit takes the timer");
      timers.start_single_timer("two", Msg::Keep(two), NEVER).expect("the kit takes the timer");
    },
    | Place::Layers => {
      let layers: Vec<(usize, Box<dyn Any + Send>)> =
        vec![(1, Box::new(idle_with::<u8>(one))), (2, Box::new(idle_with::<u16>(two)))];
      let erased = ctx.as_erased_context().expect("the context of the kit is erased");
      assert!(erased.keep_nested_behavior_on_failure_erased(layers, Box::new(Behaviors::same::<Msg>())));
    },
    | Place::Children => {
      ctx.spawn(idle_with::<()>(one), "one");
      ctx.spawn(idle_with::<()>(two), "two");
    },
    | Place::LogEntries => [one, two].into_iter().for_each(|frail| {
      ctx.log().error_with_cause("failed (expected)", FailureCause::from_actor_error(ActorError::custom(frail)));
    }),
  }
}

/// A kit, and what the test has seen of it.
pub(super) struct Stage {
  kit: Option<BehaviorTestKit<Msg>>,
  notes: Notes,
  late: Notes,
  escaped: usize,
}

impl Stage {
  pub(super) fn new() -> Self {
    let notes = Notes::default();
    let kit = BehaviorTestKit::new(staged(notes.clone(), Frail::silent()));
    Self { kit: Some(kit), notes, late: Notes::default(), escaped: 0 }
  }

  pub(super) fn kit(&mut self) -> &mut BehaviorTestKit<Msg> {
    self.kit.as_mut().expect("the kit is open")
  }

  /// Leaves two values in `place`. The first task hands over a third one as it is dropped.
  pub(super) fn hold(&mut self, place: Place) {
    match place {
      | Place::KitBehaviors => {
        let [one, two] = [Frail::new(&self.notes, place), Frail::new(&self.notes, place)];
        self.kit = Some(BehaviorTestKit::new(starts_with(one, staged(self.notes.clone(), two))));
      },
      | Place::Tasks => self.leave_tasks(),
      | _ => self.kit().run(Msg::Hold(place)),
    }
  }

  fn leave_tasks(&mut self) {
    let executor = ActorContext::execution_context(self.kit().context());
    let own = Frail::new(&self.notes, Place::Tasks);
    let first = HandsOver { executor: Arc::clone(&executor), late: self.late.clone(), _own: own };
    executor.execute(Box::new(move || drop(first))).expect("the executor takes the task");
    self.leave_task();
  }

  /// Leaves a task that never runs.
  pub(super) fn leave_task(&mut self) {
    let frail = Frail::new(&self.notes, Place::Tasks);
    let executor = ActorContext::execution_context(self.kit().context());
    executor.execute(Box::new(move || drop(frail))).expect("the executor takes the task");
  }

  /// Lets the kit forget what it keeps in `place`, by the call that a test or a behavior has for it.
  pub(super) fn forget(&mut self, place: Place) {
    self.clear(|kit| match place {
      | Place::Unhandled | Place::ErasedUnhandled => kit.context_mut().clear_unhandled(),
      | Place::Timers => kit.run(Msg::CancelTimers),
      | Place::Layers => ActorContext::forget_behavior_on_failure(kit.context_mut()),
      | Place::LogEntries => kit.clear_log(),
      | other => panic!("no call empties {other:?}"),
    });
  }

  /// Lets the kit forget something, and counts a panic that reaches the test.
  pub(super) fn clear(&mut self, clear: impl FnOnce(&mut BehaviorTestKit<Msg>)) {
    let outcome = catch_unwind(AssertUnwindSafe(|| clear(self.kit())));
    self.escaped += usize::from(outcome.is_err());
  }

  fn take_kit(&mut self) -> BehaviorTestKit<Msg> {
    self.kit.take().expect("the kit is open")
  }

  pub(super) fn close(&mut self) {
    let kit = self.take_kit();
    let outcome = catch_unwind(AssertUnwindSafe(|| drop(kit)));
    self.escaped += usize::from(outcome.is_err());
  }

  /// Fails the test, so that the kit goes while that panic unwinds. The panic of a drop must not take
  /// its place.
  pub(super) fn fail(&mut self) {
    const FAILURE: &str = "an assertion of the test fails (expected)";
    let kit = self.take_kit();
    let failed = catch_unwind(AssertUnwindSafe(|| {
      let _kit = kit;
      panic::panic_any(FAILURE);
    }));
    let panic = failed.expect_err("the test fails");
    self.escaped += usize::from(panic.downcast_ref() != Some(&FAILURE));
  }

  pub(super) fn dropped(&self, place: Place) -> usize {
    self.notes.count(place)
  }

  /// How many tasks were dropped that came while another one was dropped.
  pub(super) fn dropped_late(&self) -> usize {
    self.late.count(Place::Tasks)
  }

  /// How many panics of a drop have reached the test.
  pub(super) fn escaped(&self) -> usize {
    self.escaped
  }
}
