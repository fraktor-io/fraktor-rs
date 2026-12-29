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

use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::time::Duration;
use portable_atomic::{AtomicUsize, Ordering};
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, RepeatControl, ScheduleError, Scheduler, SchedulerTask, TaskExecutor, TaskHolder,
};
use crate::kernel::actor::{dead_letter::DeadLetter, Actor, ActorContext, Props};
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::ChannelBoundary;

use crate::kernel::actor::supervision::ActorError;
use core::mem;
struct RecordingScheduler {
  scheduled: Mutex<Vec<Arc<TaskHolder>>>,
  repeating: Mutex<Vec<Arc<dyn SchedulerTask>>>,
}

impl RecordingScheduler {
  fn new() -> Self {
    Self { scheduled: Mutex::new(Vec::new()), repeating: Mutex::new(Vec::new()) }
  }

  fn recorded(&self) -> Vec<Arc<TaskHolder>> {
    self.scheduled.lock().clone()
  }

  fn record_repeating(&self, task: Arc<dyn SchedulerTask>, executor: Arc<dyn TaskExecutor>) -> Arc<TaskHolder> {
    self.repeating.lock().push(Arc::clone(&task));
    let holder = Arc::new(TaskHolder::new(task, 1, executor));
    self.scheduled.lock().push(Arc::clone(&holder));
    holder
  }

  /// Runs one round of every repeating reservation and keeps only those whose
  /// round returned [`RepeatControl::Continue`]. Returns how many rounds ran.
  fn run_repeating_round(&self) -> usize {
    let tasks: Vec<Arc<dyn SchedulerTask>> = mem::take(&mut *self.repeating.lock());
    let ran = tasks.len();
    let continuing =
      tasks.into_iter().filter(|task| task.run_repeating() == RepeatControl::Continue).collect::<Vec<_>>();
    self.repeating.lock().extend(continuing);
    ran
  }
}

impl Scheduler for RecordingScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let holder = Arc::new(TaskHolder::new(task, 1, executor));
    self.scheduled.lock().push(Arc::clone(&holder));
    Ok(holder)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(self.record_repeating(task, executor))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(self.record_repeating(task, executor))
  }

  fn max_frequency(&self) -> f64 {
    100.0
  }
}

#[test]
fn schedule_error_formats_variants_without_losing_message() {
  let invalid = ScheduleError::InvalidPeriod(String::from("interval must be positive"));
  let too_long = ScheduleError::DelayTooLong(String::from("delay exceeds max"));
  let shut_down = ScheduleError::SchedulerShutDown(String::from("cannot enqueue after timer shutdown"));

  assert_eq!(invalid.to_string(), "interval must be positive");
  assert_eq!(too_long.to_string(), "delay exceeds max");
  assert_eq!(shut_down.to_string(), "cannot enqueue after timer shutdown");
  assert_ne!(invalid, too_long);
  assert_ne!(too_long, shut_down);
}

#[test]
fn default_message_helpers_delegate_to_core_methods_and_wire_cancellation() {
  let system = ActorSystem::new("SchedulerTraitUnit", Arc::new(ChannelBoundary::new()));
  let scheduler = RecordingScheduler::new();
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let receiver = system.dead_letters();
  let sender = system.dead_letters();

  let once = scheduler
    .schedule_once_message(
      Duration::from_millis(10),
      receiver.clone(),
      Message::new("once"),
      sender.clone(),
      Arc::clone(&executor),
    )
    .expect("schedule_once_message");
  let fixed_delay = scheduler
    .schedule_with_fixed_delay_message(
      Duration::from_millis(10),
      Duration::from_millis(20),
      receiver.clone(),
      Message::new("delay"),
      sender.clone(),
      Arc::clone(&executor),
    )
    .expect("schedule_with_fixed_delay_message");
  let fixed_rate = scheduler
    .schedule_at_fixed_rate_message(
      Duration::from_millis(10),
      Duration::from_millis(20),
      receiver,
      Message::new("rate"),
      sender,
      executor,
    )
    .expect("schedule_at_fixed_rate_message");

  let recorded = scheduler.recorded();
  assert_eq!(recorded.len(), 3);

  assert!(once.cancel());
  assert!(recorded[0].is_cancelled());

  assert!(fixed_delay.cancel());
  assert!(recorded[1].is_cancelled());

  assert!(fixed_rate.cancel());
  assert!(recorded[2].is_cancelled());
  assert!((scheduler.max_frequency() - 100.0).abs() < f64::EPSILON);
}

#[test]
fn repeating_message_helpers_do_not_form_arc_cycles_when_dropped_uncancelled() {
  let system = ActorSystem::new("SchedulerNoCycle", Arc::new(ChannelBoundary::new()));
  let scheduler = RecordingScheduler::new();
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let receiver = system.dead_letters();
  let sender = system.dead_letters();

  let fixed_delay = scheduler
    .schedule_with_fixed_delay_message(
      Duration::from_millis(10),
      Duration::from_millis(20),
      receiver.clone(),
      Message::new("delay"),
      sender.clone(),
      Arc::clone(&executor),
    )
    .expect("schedule_with_fixed_delay_message");
  let fixed_rate = scheduler
    .schedule_at_fixed_rate_message(
      Duration::from_millis(10),
      Duration::from_millis(20),
      receiver,
      Message::new("rate"),
      sender,
      executor,
    )
    .expect("schedule_at_fixed_rate_message");

  let weak_handles: Vec<Weak<TaskHolder>> = {
    let mut guard = scheduler.scheduled.lock();
    let weaks = guard.iter().map(Arc::downgrade).collect();
    guard.clear();
    weaks
  };

  drop(fixed_delay);
  drop(fixed_rate);

  for weak in weak_handles {
    assert!(weak.upgrade().is_none(), "repeating message handle leaked via Arc cycle");
  }
}

struct NoopActor;

impl Actor for NoopActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn repeating_message_helpers_send_then_stop_for_terminated_receiver() {
  let mut system = ActorSystem::new("SchedulerTerminatedOrder", Arc::new(ChannelBoundary::new()));
  let dead_letter_count = Arc::new(AtomicUsize::new(0));
  let counter_for_probe = Arc::clone(&dead_letter_count);
  let probe = system.function_ref("dead-letter-probe", move |_: Option<&ActorRef>, message: Message| {
    if message.downcast_ref::<DeadLetter>().is_some() {
      counter_for_probe.fetch_add(1, Ordering::SeqCst);
    }
  });
  assert!(system.event_stream().subscribe(Some(probe), EventClass::of::<DeadLetter>()));

  let target = system.actor_of(Props::new(|| NoopActor));
  system.stop(&target);
  system.run_until_idle();
  assert!(target.mailbox_is_closed());

  let scheduler = RecordingScheduler::new();
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let sender = system.dead_letters();

  let _fixed_delay = scheduler
    .schedule_with_fixed_delay_message(
      Duration::from_millis(10),
      Duration::from_millis(20),
      target.clone(),
      Message::new("tick-delay"),
      sender.clone(),
      Arc::clone(&executor),
    )
    .expect("schedule_with_fixed_delay_message");
  let _fixed_rate = scheduler
    .schedule_at_fixed_rate_message(
      Duration::from_millis(10),
      Duration::from_millis(20),
      target,
      Message::new("tick-rate"),
      sender,
      executor,
    )
    .expect("schedule_at_fixed_rate_message");

  // Each reservation delivers once (to dead letters for the stopped actor) and then
  // stops, matching Pekko's `receiver ! message; if (receiver.isTerminated) throw SchedulerException`.
  assert_eq!(scheduler.run_repeating_round(), 2);
  assert_eq!(scheduler.run_repeating_round(), 0);

  system.run_until_idle();
  assert_eq!(dead_letter_count.load(Ordering::SeqCst), 2);
}
