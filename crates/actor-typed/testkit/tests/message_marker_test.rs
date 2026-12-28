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

//! The kernel's markers on the messages of typed actors.
//!
//! Pekko reads `NotInfluenceReceiveTimeout`, `DeadLetterSuppression` and
//! `ControlMessage` off the message itself (`ReceiveTimeout.scala:53,89`,
//! `ActorRef.scala:681-694`, `Mailbox.scala:902`). fraktor carries a typed
//! message in an envelope, which must not hide the marker. The timeout cases
//! are those of `ReceiveTimeoutSpec.scala:202-242`, on a manual clock. Pekko's
//! typed specs have no case for a marker.

use std::{
  any::Any,
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::{DeadLetter, DeadLetterSuppression, SuppressedDeadLetter},
    dispatch_settings::{DispatchSettings, MailboxKind},
    receive_timeout::NotInfluenceReceiveTimeout,
    supervision::ActorError,
  },
  dispatch::message_queue::ControlMessage,
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, SupervisorStrategy},
  context::ActorContext,
  eventstream::SuppressedDeadLetter as TypedSuppressedDeadLetter,
  props::MailboxSelector,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestError};

const TIMEOUT: Duration = Duration::from_millis(1000);
const TICK: Duration = Duration::from_millis(400);
const BACKOFF: Duration = Duration::from_millis(100);

type Log = Arc<Mutex<Vec<&'static str>>>;

/// A message with every marker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Marked(&'static str);

impl NotInfluenceReceiveTimeout for Marked {}
impl DeadLetterSuppression for Marked {}
impl ControlMessage for Marked {}

/// A message without a marker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Plain(&'static str);

trait Text: Clone + Send + Sync + 'static {
  fn of(text: &'static str) -> Self;
  fn text(&self) -> &'static str;
}

impl Text for Marked {
  fn of(text: &'static str) -> Self {
    Self(text)
  }

  fn text(&self) -> &'static str {
    self.0
  }
}

impl Text for Plain {
  fn of(text: &'static str) -> Self {
    Self(text)
  }

  fn text(&self) -> &'static str {
    self.0
  }
}

fn manual_kit(name: &str) -> (ActorTestKit, ManualTime) {
  let kit = ActorTestKit::with_setup(name, ManualTime::config());
  let time = ManualTime::from_system(kit.system());
  (kit, time)
}

fn taken(log: &Log) -> Vec<&'static str> {
  mem::take(&mut *log.lock().expect("log"))
}

/// Logs its messages, and `timeout` when its receive timeout ends.
fn logging<T: Text>(log: &Log) -> Behavior<T> {
  let log = Arc::clone(log);
  Behaviors::setup(move |ctx: &mut dyn ActorContext<T>| {
    ctx.set_receive_timeout(TIMEOUT, T::of("timeout"));
    let log = Arc::clone(&log);
    Behaviors::receive_message(move |message: T| {
      log.lock().expect("log").push(message.text());
      Behaviors::same()
    })
  })
}

/// Tells the actor a tick every 400 ms, and returns what it logged by 1200 ms.
fn told_ticks<T: Text>(name: &str) -> Vec<&'static str> {
  let (kit, time) = manual_kit(name);
  kit.system().classic().register_not_influence_receive_timeout::<Marked>();
  let log = Log::default();
  let actor = kit.spawn(logging::<T>(&log));
  time.time_passes(Duration::ZERO);
  for _ in 0..2 {
    time.time_passes(TICK);
    actor.tell(T::of("tick"));
    time.time_passes(Duration::ZERO);
  }
  time.time_passes(TICK);
  time.time_passes(Duration::ZERO);
  taken(&log)
}

#[test]
fn a_marked_typed_message_does_not_influence_the_receive_timeout() {
  assert_eq!(told_ticks::<Marked>("marked-told"), ["tick", "tick", "timeout"]);
  assert_eq!(told_ticks::<Plain>("plain-told"), ["tick", "tick"]);
}

/// Lets a timer send the actor a tick every 400 ms, and returns what it logged
/// by 1100 ms.
fn timer_ticks<T: Text>(name: &str) -> Vec<&'static str> {
  let (kit, time) = manual_kit(name);
  kit.system().classic().register_not_influence_receive_timeout::<Marked>();
  let log = Log::default();
  let inner = Arc::clone(&log);
  kit.spawn(Behaviors::with_timers(move |timers| {
    timers.start_timer_with_fixed_delay("tick", T::of("tick"), TICK).expect("the scheduler takes the timer");
    logging::<T>(&inner)
  }));
  for step in [TICK, TICK, Duration::from_millis(300)] {
    time.time_passes(Duration::ZERO);
    time.time_passes(step);
  }
  time.time_passes(Duration::ZERO);
  taken(&log)
}

// `TimerSchedulerImpl.scala:120-123` puts the marker of the message on the
// `TimerMsg`.
#[test]
fn a_marked_message_of_a_typed_timer_does_not_influence_the_receive_timeout() {
  assert_eq!(timer_ticks::<Marked>("marked-timer"), ["tick", "tick", "timeout"]);
  assert_eq!(timer_ticks::<Plain>("plain-timer"), ["tick", "tick"]);
}

// `TimerSchedulerImpl.scala:124-128` inspects the runtime message, so a
// type-erased timer message carrying a marked value still does not influence
// the receive timeout.
#[test]
fn a_marked_erased_message_of_a_typed_timer_does_not_influence_the_receive_timeout() {
  let run = |name: &str, tick: Arc<dyn Any + Send + Sync>| {
    let (kit, time) = manual_kit(name);
    kit.system().classic().register_not_influence_receive_timeout::<Marked>();
    let log = Log::default();
    let inner = Arc::clone(&log);
    kit.spawn(Behaviors::with_timers(move |timers: TimerScheduler<Arc<dyn Any + Send + Sync>>| {
      timers.start_timer_with_fixed_delay("tick", Arc::clone(&tick), TICK).expect("the scheduler takes the timer");
      let log = Arc::clone(&inner);
      Behaviors::setup(move |ctx: &mut dyn ActorContext<Arc<dyn Any + Send + Sync>>| {
        ctx.set_receive_timeout(TIMEOUT, Arc::new(Plain("timeout")) as Arc<dyn Any + Send + Sync>);
        let log = Arc::clone(&log);
        Behaviors::receive_message(move |message: Arc<dyn Any + Send + Sync>| {
          let text = message
            .downcast_ref::<Marked>()
            .map(Text::text)
            .or_else(|| message.downcast_ref::<Plain>().map(Text::text))
            .unwrap_or("other");
          log.lock().expect("log").push(text);
          Behaviors::same()
        })
      })
    }));
    for step in [TICK, TICK, Duration::from_millis(300)] {
      time.time_passes(Duration::ZERO);
      time.time_passes(step);
    }
    time.time_passes(Duration::ZERO);
    taken(&log)
  };
  assert_eq!(run("marked-erased-timer", Arc::new(Marked("tick"))), ["tick", "tick", "timeout"]);
  assert_eq!(run("plain-erased-timer", Arc::new(Plain("tick"))), ["tick", "tick"]);
}

/// Logs the type of each dead letter that `system` publishes: `dead`, or
/// `suppressed` with the text of a [`Marked`] in it.
fn dead_letter_log(kit: &ActorTestKit) -> Log {
  let log = Log::default();
  let system = kit.system().classic();
  let written = Arc::clone(&log);
  let listener = system.downgrade().function_ref("dead-letters", move |_: Option<&ClassicActorRef>, event: Message| {
    let entry = match event.downcast_ref::<SuppressedDeadLetter>() {
      | Some(suppressed) => TypedSuppressedDeadLetter::from_classic(suppressed.clone())
        .with_message(|message: &Marked| message.0)
        .unwrap_or("suppressed"),
      | None => "dead",
    };
    written.lock().expect("log").push(entry);
  });
  for class in [EventClass::of::<DeadLetter>(), EventClass::of::<SuppressedDeadLetter>()] {
    assert!(system.event_stream().subscribe(Some(listener.clone()), class), "the system publishes dead letters");
  }
  log
}

fn stopped<T: Send + 'static>(kit: &ActorTestKit) -> ActorRef<T> {
  let actor = kit.spawn(Behaviors::ignore::<T>());
  kit.stop(&actor);
  actor
}

#[test]
fn a_marked_typed_message_to_a_stopped_actor_is_a_suppressed_dead_letter() {
  let (kit, time) = manual_kit("marked-dead-letter");
  kit.system().classic().register_dead_letter_suppression::<Marked>();
  let marked = stopped::<Marked>(&kit);
  let plain = stopped::<Plain>(&kit);
  let log = dead_letter_log(&kit);

  marked.tell(Marked("marked"));
  plain.tell(Plain("plain"));
  time.time_passes(Duration::ZERO);

  assert_eq!(taken(&log), ["marked", "dead"]);
}

/// Hands each `Plain` on as `Any`, so the behavior below it also takes the
/// messages of other types that reach the actor.
struct PlainToAny;

impl BehaviorInterceptor<Plain, Box<dyn Any + Send>> for PlainToAny {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Plain>,
    message: Plain,
    target: &ReceiveTarget<'_, Box<dyn Any + Send>>,
  ) -> Result<PartialReceive<Box<dyn Any + Send>>, ActorError> {
    target.apply(ctx, Box::new(message))
  }
}

// `Mailbox.scala:902`: a control-aware mailbox reads the marker off the message.
#[test]
fn a_marked_typed_message_goes_ahead_in_a_control_aware_mailbox() {
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind("control-aware", MailboxKind::UnboundedControlAware);
  let kit = ActorTestKit::with_setup("marked-control", ManualTime::config().with_setup(settings));
  let time = ManualTime::from_system(kit.system());
  kit.system().classic().register_control_message::<Marked>();
  let log = Log::default();
  let inner = Arc::clone(&log);
  let any = Behaviors::receive_message(move |message: Box<dyn Any + Send>| {
    let text = message.downcast_ref::<Plain>().map_or("marked", Text::text);
    inner.lock().expect("log").push(text);
    Behaviors::same()
  });
  let actor =
    kit.spawn_with_props(Behaviors::intercept(|| PlainToAny, any), MailboxSelector::from_config("control-aware"));
  time.time_passes(Duration::ZERO);

  actor.tell(Plain("first"));
  actor.tell(Plain("second"));
  actor.unsafe_upcast::<Marked>().tell(Marked("control"));
  time.time_passes(Duration::ZERO);

  assert_eq!(taken(&log), ["marked", "first", "second"]);
}

fn failing() -> Behavior<Plain> {
  Behaviors::try_receive_message(|_message: Plain| Err(ActorError::from(TestError::new("fail"))))
    .on_failure::<TestError>(SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0))
}

// `Supervision.scala:202-207`: `ScheduledRestart` and `ResetRestartCount` have
// `DeadLetterSuppression`.
#[test]
fn the_timers_of_a_supervisor_are_suppressed_dead_letters_once_the_actor_has_stopped() {
  for (name, wait) in [("scheduled-restart", Duration::ZERO), ("reset-restart-count", BACKOFF)] {
    let (kit, time) = manual_kit(name);
    let actor = kit.spawn(failing());
    actor.tell(Plain("fail"));
    time.time_passes(Duration::ZERO);
    time.time_passes(wait);
    time.time_passes(Duration::ZERO);
    let log = dead_letter_log(&kit);
    kit.stop(&actor);

    time.time_passes(BACKOFF);
    time.time_passes(Duration::ZERO);

    assert_eq!(taken(&log), ["suppressed"], "{name}");
  }
}
