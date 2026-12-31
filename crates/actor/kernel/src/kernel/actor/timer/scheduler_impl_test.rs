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

use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;
use spin::Mutex;

use super::{
  InfluenceReceiveTimeoutTimerMsg, NotInfluenceReceiveTimeoutTimerMsg, TimerInterceptOutcome, TimerScheduler,
  TimerSchedulerImpl,
};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::receive_timeout::NotInfluenceReceiveTimeout;
use crate::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor, TaskHolder,
};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

use crate::kernel::actor::scheduler::FnSchedulerTask;
use core::mem;
use std::panic::{catch_unwind, AssertUnwindSafe};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecordedKind {
  Once { delay: Duration },
  FixedDelay { initial_delay: Duration, delay: Duration },
  FixedRate { initial_delay: Duration, interval: Duration },
}

struct RecordedSchedule {
  kind: RecordedKind,
  receiver: ActorRef,
  message: Message,
  sender: ActorRef,
  handle: Arc<TaskHolder>,
}

struct MockScheduler {
  records: Mutex<Vec<RecordedSchedule>>,
  next_error: Mutex<Option<ScheduleError>>,
  /// Whether its tasks panic as they are cancelled.
  is_stuck: bool,
}

struct StuckTask;

impl Cancellable for StuckTask {
  fn cancel(&self) -> bool {
    panic!("the cancel of a task panics (expected)");
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

impl MockScheduler {
  fn new() -> Self {
    Self { records: Mutex::new(Vec::new()), next_error: Mutex::new(None), is_stuck: false }
  }

  fn fail_next(&self, error: ScheduleError) {
    *self.next_error.lock() = Some(error);
  }

  fn take_records(&self) -> Vec<RecordedSchedule> {
    mem::take(&mut *self.records.lock())
  }

  fn record_message(
    &self,
    kind: RecordedKind,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if let Some(error) = self.next_error.lock().take() {
      return Err(error);
    }
    if self.is_stuck {
      return Ok(Arc::new(StuckTask));
    }
    let receiver_for_task = receiver.clone();
    let message_for_task = message.clone();
    let sender_for_task = sender.clone();
    let task: Arc<dyn SchedulerTask> = Arc::new(FnSchedulerTask::new(move || {
      receiver_for_task.send_message(message_for_task.clone(), sender_for_task.clone());
    }));
    let handle = Arc::new(TaskHolder::new(task, 1, executor));
    self.records.lock().push(RecordedSchedule { kind, receiver, message, sender, handle: Arc::clone(&handle) });
    Ok(handle)
  }
}

impl Scheduler for MockScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if let Some(error) = self.next_error.lock().take() {
      return Err(error);
    }
    Ok(Arc::new(TaskHolder::new(task, 1, executor)))
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if let Some(error) = self.next_error.lock().take() {
      return Err(error);
    }
    Ok(Arc::new(TaskHolder::new(task, 1, executor)))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if let Some(error) = self.next_error.lock().take() {
      return Err(error);
    }
    Ok(Arc::new(TaskHolder::new(task, 1, executor)))
  }

  fn schedule_once_message(
    &self,
    delay: Duration,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.record_message(RecordedKind::Once { delay }, receiver, message, sender, executor)
  }

  fn schedule_with_fixed_delay_message(
    &self,
    initial_delay: Duration,
    delay: Duration,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.record_message(RecordedKind::FixedDelay { initial_delay, delay }, receiver, message, sender, executor)
  }

  fn schedule_at_fixed_rate_message(
    &self,
    initial_delay: Duration,
    interval: Duration,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.record_message(RecordedKind::FixedRate { initial_delay, interval }, receiver, message, sender, executor)
  }

  fn max_frequency(&self) -> f64 {
    100.0
  }
}

struct SilentTick;

impl NotInfluenceReceiveTimeout for SilentTick {}

fn build_fixture(
  system: &ActorSystem,
  mock: Arc<MockScheduler>,
  not_influence: Arc<dyn Fn(&Message) -> bool + Send + Sync>,
) -> TimerSchedulerImpl {
  let self_ref = system.dead_letters();
  let dead_letters = system.dead_letters();
  let task_executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  TimerSchedulerImpl::new(self_ref, dead_letters, mock, task_executor, not_influence)
}

#[test]
fn single_timer_delivers_at_most_once_and_deactivates() {
  let system = ActorSystem::new("TimerSingleUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let mut timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));

  timers
    .start_single_timer("T", Message::new("tick-1"), Duration::from_millis(10))
    .expect("the scheduler takes the timer");
  assert!(timers.is_timer_active("T"));

  let records = mock.take_records();
  assert_eq!(records.len(), 1);
  assert_eq!(records[0].kind, RecordedKind::Once { delay: Duration::from_millis(10) });
  assert_eq!(records[0].receiver, system.dead_letters());
  assert_eq!(records[0].sender, system.dead_letters());
  assert!(records[0].message.downcast_ref::<InfluenceReceiveTimeoutTimerMsg>().is_some());

  let header = TimerSchedulerImpl::extract_timer_msg(&records[0].message).expect("timer header").clone();
  assert_eq!(header.key, "T");
  assert_eq!(header.owner, timers.owner);
  assert_eq!(header.generation, 1);

  let TimerInterceptOutcome::Deliver(unwrapped) = timers.intercept_timer_msg(&header) else {
    panic!("first delivery must unwrap");
  };
  assert_eq!(unwrapped.downcast_ref::<&str>(), Some(&"tick-1"));
  assert!(!timers.is_timer_active("T"));

  assert!(matches!(timers.intercept_timer_msg(&header), TimerInterceptOutcome::Removed));
}

#[test]
fn fixed_delay_and_fixed_rate_timers_repeat_and_forward_delays() {
  let system = ActorSystem::new("TimerRepeatUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let mut timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));

  timers
    .start_timer_with_fixed_delay("D2", Message::new("d2"), Duration::from_millis(15))
    .expect("the scheduler takes the timer");
  timers
    .start_timer_with_fixed_delay_with_initial(
      "D3",
      Message::new("d3"),
      Duration::from_millis(5),
      Duration::from_millis(25),
    )
    .expect("the scheduler takes the timer");
  timers
    .start_timer_at_fixed_rate("R2", Message::new("r2"), Duration::from_millis(20))
    .expect("the scheduler takes the timer");
  timers
    .start_timer_at_fixed_rate_with_initial(
      "R3",
      Message::new("r3"),
      Duration::from_millis(7),
      Duration::from_millis(30),
    )
    .expect("the scheduler takes the timer");

  let records = mock.take_records();
  assert_eq!(records.len(), 4);
  assert_eq!(
    records[0].kind,
    RecordedKind::FixedDelay { initial_delay: Duration::from_millis(15), delay: Duration::from_millis(15) }
  );
  assert_eq!(
    records[1].kind,
    RecordedKind::FixedDelay { initial_delay: Duration::from_millis(5), delay: Duration::from_millis(25) }
  );
  assert_eq!(
    records[2].kind,
    RecordedKind::FixedRate { initial_delay: Duration::from_millis(20), interval: Duration::from_millis(20) }
  );
  assert_eq!(
    records[3].kind,
    RecordedKind::FixedRate { initial_delay: Duration::from_millis(7), interval: Duration::from_millis(30) }
  );

  for (record, expected) in records.iter().zip(["d2", "d3", "r2", "r3"]) {
    let header = TimerSchedulerImpl::extract_timer_msg(&record.message).expect("timer header");
    let TimerInterceptOutcome::Deliver(first) = timers.intercept_timer_msg(header) else {
      panic!("first repeat tick");
    };
    let TimerInterceptOutcome::Deliver(second) = timers.intercept_timer_msg(header) else {
      panic!("second repeat tick");
    };
    assert_eq!(first.downcast_ref::<&str>(), Some(&expected));
    assert_eq!(second.downcast_ref::<&str>(), Some(&expected));
    assert!(timers.is_timer_active(&header.key));
  }
}

#[test]
fn replacing_timer_cancels_old_handle_and_discards_old_generation() {
  let system = ActorSystem::new("TimerReplaceUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let mut timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));

  timers
    .start_single_timer("T", Message::new("gen-1"), Duration::from_millis(10))
    .expect("the scheduler takes the timer");
  timers
    .start_single_timer("T", Message::new("gen-2"), Duration::from_millis(20))
    .expect("the scheduler takes the timer");

  let records = mock.take_records();
  assert_eq!(records.len(), 2);
  assert!(records[0].handle.is_cancelled());
  assert!(!records[1].handle.is_cancelled());

  let old_header = TimerSchedulerImpl::extract_timer_msg(&records[0].message).expect("old header");
  let new_header = TimerSchedulerImpl::extract_timer_msg(&records[1].message).expect("new header");
  assert_eq!(old_header.generation, 1);
  assert_eq!(new_header.generation, 2);

  assert!(matches!(timers.intercept_timer_msg(old_header), TimerInterceptOutcome::OldGeneration { expected: 2 }));
  assert!(timers.is_timer_active("T"));

  let TimerInterceptOutcome::Deliver(unwrapped) = timers.intercept_timer_msg(new_header) else {
    panic!("new generation must deliver");
  };
  assert_eq!(unwrapped.downcast_ref::<&str>(), Some(&"gen-2"));
  assert!(!timers.is_timer_active("T"));
}

#[test]
fn cancel_deactivates_cancels_handle_discards_enqueued_and_is_idempotent() {
  let system = ActorSystem::new("TimerCancelUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let mut timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));

  timers
    .start_single_timer("T", Message::new("tick"), Duration::from_millis(10))
    .expect("the scheduler takes the timer");
  let records = mock.take_records();
  assert_eq!(records.len(), 1);

  timers.cancel("T");
  assert!(!timers.is_timer_active("T"));
  assert!(records[0].handle.is_cancelled());

  let header = TimerSchedulerImpl::extract_timer_msg(&records[0].message).expect("header");
  assert!(matches!(timers.intercept_timer_msg(header), TimerInterceptOutcome::Removed));

  timers.cancel("T");
  timers.cancel("missing");
  assert!(!timers.is_timer_active("T"));
}

#[test]
fn stale_timer_from_old_owner_is_discarded_even_with_same_key_and_generation() {
  let system = ActorSystem::new("TimerOwnerUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let mut old_timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));
  let mut new_timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));

  assert_ne!(old_timers.owner, new_timers.owner);

  old_timers
    .start_single_timer("T", Message::new("old"), Duration::from_millis(10))
    .expect("the scheduler takes the timer");
  new_timers
    .start_single_timer("T", Message::new("new"), Duration::from_millis(10))
    .expect("the scheduler takes the timer");

  let records = mock.take_records();
  assert_eq!(records.len(), 2);

  let old_header = TimerSchedulerImpl::extract_timer_msg(&records[0].message).expect("old header");
  let new_header = TimerSchedulerImpl::extract_timer_msg(&records[1].message).expect("new header");
  assert_eq!(old_header.key, new_header.key);
  assert_eq!(old_header.generation, new_header.generation);
  assert_ne!(old_header.owner, new_header.owner);

  assert!(matches!(new_timers.intercept_timer_msg(old_header), TimerInterceptOutcome::OldInstance));
  assert!(new_timers.is_timer_active("T"));

  let TimerInterceptOutcome::Deliver(unwrapped) = new_timers.intercept_timer_msg(new_header) else {
    panic!("new owner must deliver");
  };
  assert_eq!(unwrapped.downcast_ref::<&str>(), Some(&"new"));
  // Once no timer has the key, an old-owner tick reports `Removed`, matching Pekko's key-first check.
  assert!(matches!(new_timers.intercept_timer_msg(old_header), TimerInterceptOutcome::Removed));
}

#[test]
fn cancel_all_and_drop_cancel_every_active_timer() {
  let system = ActorSystem::new("TimerCancelAllUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());

  {
    let mut timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));
    timers
      .start_single_timer("A", Message::new("a"), Duration::from_millis(10))
      .expect("the scheduler takes the timer");
    timers
      .start_timer_with_fixed_delay("B", Message::new("b"), Duration::from_millis(10))
      .expect("the scheduler takes the timer");
    let first_batch = mock.take_records();
    assert_eq!(first_batch.len(), 2);

    timers.cancel_all();
    assert!(!timers.is_timer_active("A"));
    assert!(!timers.is_timer_active("B"));
    assert!(first_batch[0].handle.is_cancelled());
    assert!(first_batch[1].handle.is_cancelled());

    timers
      .start_single_timer("C", Message::new("c"), Duration::from_millis(10))
      .expect("the scheduler takes the timer");
    timers
      .start_timer_at_fixed_rate("D", Message::new("d"), Duration::from_millis(10))
      .expect("the scheduler takes the timer");
  }

  let dropped_batch = mock.take_records();
  assert_eq!(dropped_batch.len(), 2);
  assert!(dropped_batch[0].handle.is_cancelled());
  assert!(dropped_batch[1].handle.is_cancelled());
}

/// A message whose drop panics.
struct Frail(Arc<Mutex<usize>>);

impl Drop for Frail {
  fn drop(&mut self) {
    *self.0.lock() += 1;
    panic!("the drop of a message panics (expected)");
  }
}

/// Three timers of `mock` with a [`Frail`] message each, and how many of those are gone.
fn frail_timers(system: &ActorSystem, mock: &Arc<MockScheduler>) -> (TimerSchedulerImpl, Arc<Mutex<usize>>) {
  let mut timers = build_fixture(system, Arc::clone(mock), Arc::new(|_| false));
  let drops = Arc::new(Mutex::new(0));
  for key in ["A", "B", "C"] {
    let message = Message::new(Frail(Arc::clone(&drops)));
    timers.start_single_timer(key, message, Duration::from_millis(10)).expect("the scheduler takes the timer");
  }
  (timers, drops)
}

/// A second panic during the unwind of the first one would end the process (#3871).
#[test]
fn cancel_all_cancels_and_drops_every_timer_before_a_panic_goes_on() {
  let system = ActorSystem::new("TimerFrailUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let (mut timers, drops) = frail_timers(&system, &mock);

  let unwound = catch_unwind(AssertUnwindSafe(|| timers.cancel_all()));

  assert!(unwound.is_err(), "the caller hears of the panic");
  assert_eq!(*drops.lock(), 3, "every message is dropped once");
  assert!(mock.take_records().iter().all(|record| record.handle.is_cancelled()));
  assert!(!timers.is_timer_active("A") && !timers.is_timer_active("B") && !timers.is_timer_active("C"));
}

/// `cancelAll` forgets the timers behind the last cancel (`TimerSchedulerImpl.scala:126-131`).
#[test]
fn cancel_all_keeps_the_timers_when_a_task_fails_to_cancel() {
  let system = ActorSystem::new("TimerStuckUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler { is_stuck: true, ..MockScheduler::new() });
  let (mut timers, drops) = frail_timers(&system, &mock);

  let unwound = catch_unwind(AssertUnwindSafe(|| timers.cancel_all()));

  assert!(unwound.is_err(), "the caller hears of the panic");
  assert_eq!(*drops.lock(), 0, "no message is dropped during the unwind");
  assert!(["A", "B", "C"].iter().all(|key| timers.is_timer_active(key)));
  drop(timers);
  assert_eq!(*drops.lock(), 3, "the drop of the scheduler keeps every panic inside");
}

#[test]
fn classifies_not_influence_receive_timeout_messages_at_start_boundary() {
  let system = ActorSystem::new("TimerNotInfluenceUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let predicate: Arc<dyn Fn(&Message) -> bool + Send + Sync> =
    Arc::new(|message| message.downcast_ref::<SilentTick>().is_some());
  let mut timers = build_fixture(&system, Arc::clone(&mock), predicate);

  timers
    .start_single_timer("silent", Message::new(SilentTick), Duration::from_millis(10))
    .expect("the scheduler takes the timer");
  timers
    .start_single_timer("loud", Message::new("loud"), Duration::from_millis(10))
    .expect("the scheduler takes the timer");

  let records = mock.take_records();
  assert_eq!(records.len(), 2);

  assert!(records[0].message.downcast_ref::<NotInfluenceReceiveTimeoutTimerMsg>().is_some());
  assert!(records[0].message.downcast_ref::<InfluenceReceiveTimeoutTimerMsg>().is_none());

  assert!(records[1].message.downcast_ref::<InfluenceReceiveTimeoutTimerMsg>().is_some());
  assert!(records[1].message.downcast_ref::<NotInfluenceReceiveTimeoutTimerMsg>().is_none());

  let silent_header = TimerSchedulerImpl::extract_timer_msg(&records[0].message).expect("silent header");
  let loud_header = TimerSchedulerImpl::extract_timer_msg(&records[1].message).expect("loud header");
  assert_eq!(silent_header.key, "silent");
  assert_eq!(loud_header.key, "loud");
  assert!(TimerSchedulerImpl::extract_timer_msg(&Message::new("plain")).is_none());

  let TimerInterceptOutcome::Deliver(unwrapped_silent) = timers.intercept_timer_msg(silent_header) else {
    panic!("silent unwrapped");
  };
  assert!(unwrapped_silent.downcast_ref::<SilentTick>().is_some());
}

#[test]
fn schedule_failure_cancels_existing_timer_and_leaves_no_invalid_entry() {
  let system = ActorSystem::new("TimerFailureUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let mut timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));

  timers
    .start_single_timer("T", Message::new("initial"), Duration::from_millis(10))
    .expect("the scheduler takes the timer");
  let initial_records = mock.take_records();
  assert_eq!(initial_records.len(), 1);

  mock.fail_next(ScheduleError::DelayTooLong(String::from("delay exceeds max")));
  let outcome = timers.start_single_timer("T", Message::new("failing"), Duration::from_secs(999_999));
  assert_eq!(outcome, Err(ScheduleError::DelayTooLong(String::from("delay exceeds max"))));

  assert!(initial_records[0].handle.is_cancelled());
  assert!(!timers.is_timer_active("T"));

  let old_header = TimerSchedulerImpl::extract_timer_msg(&initial_records[0].message).expect("old header");
  assert!(matches!(timers.intercept_timer_msg(old_header), TimerInterceptOutcome::Removed));
}

/// One of the five ways to start a timer.
type TimerStart = fn(&mut dyn TimerScheduler) -> Result<(), ScheduleError>;

/// Pekko throws out of `startTimer` before it adds the new timer (`TimerSchedulerImpl.scala:98-108`).
#[test]
fn every_start_returns_the_refusal_and_keeps_the_other_timers() {
  const PERIOD: Duration = Duration::from_millis(10);
  let starts: [TimerStart; 5] = [
    |timers| timers.start_single_timer("T", Message::new("refused"), PERIOD),
    |timers| timers.start_timer_with_fixed_delay("T", Message::new("refused"), PERIOD),
    |timers| timers.start_timer_with_fixed_delay_with_initial("T", Message::new("refused"), PERIOD, PERIOD),
    |timers| timers.start_timer_at_fixed_rate("T", Message::new("refused"), PERIOD),
    |timers| timers.start_timer_at_fixed_rate_with_initial("T", Message::new("refused"), PERIOD, PERIOD),
  ];
  let system = ActorSystem::new("TimerRefusalUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let mut timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));
  timers.start_single_timer("other", Message::new("kept"), PERIOD).expect("the scheduler takes the timer");
  let kept = mock.take_records();

  for start in starts {
    let refusal = ScheduleError::SchedulerShutDown(String::from("cannot enqueue after timer shutdown"));
    mock.fail_next(refusal.clone());
    assert_eq!(start(&mut timers), Err(refusal));
    assert_eq!(timers.timers.keys().collect::<Vec<_>>(), ["other"]);
    assert!(!kept[0].handle.is_cancelled());
    assert!(mock.take_records().is_empty());
  }

  assert_eq!(timers.start_single_timer("T", Message::new("later"), PERIOD), Ok(()));
  assert!(timers.is_timer_active("T"));
}

#[test]
fn timer_scheduler_trait_is_object_safe() {
  let system = ActorSystem::new("TimerObjectSafeUnit", Arc::new(ChannelBoundary::new()));
  let mock = Arc::new(MockScheduler::new());
  let mut timers = build_fixture(&system, Arc::clone(&mock), Arc::new(|_| false));

  let dyn_scheduler: &mut dyn TimerScheduler = &mut timers;
  dyn_scheduler
    .start_single_timer("T", Message::new("via-dyn"), Duration::from_millis(10))
    .expect("the scheduler takes the timer");
  assert!(dyn_scheduler.is_timer_active("T"));
  dyn_scheduler.cancel("T");
  assert!(!dyn_scheduler.is_timer_active("T"));
}
