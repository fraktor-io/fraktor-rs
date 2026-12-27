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

//! Replays the repeating message scheduler traces on a real scheduler.

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::{
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex, Weak,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::scheduler::{Cancellable, FnSchedulerTask, InlineTaskExecutor, Scheduler},
  actor::{dead_letter::DeadLetter, Actor, ActorContext, Props},
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::Clock;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const PERIOD: Duration = Duration::from_millis(100);

#[derive(Default)]
struct PeriodClock(AtomicU64);

impl Clock for PeriodClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::Relaxed) * 100)
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
struct Deliveries {
  live: usize,
  dead: usize,
}

struct Scheduled;

struct ObserveDeliveries(Arc<Mutex<Deliveries>>);

impl Actor for ObserveDeliveries {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Scheduled>() {
      self.0.lock().unwrap().live += 1;
    } else if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().is::<Scheduled>()) {
      self.0.lock().unwrap().dead += 1;
    };
    Ok(())
  }
}

#[derive(Deserialize)]
struct Snapshot {
  rate: bool,
  deliveries: Deliveries,
  idle: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  s: Snapshot,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  fixed_delay_dropped_handle_test: Vec<Step>,
  fixed_rate_dropped_handle_test: Vec<Step>,
  retained_handle_test: Option<Vec<Step>>,
  explicit_cancellation_test: Option<Vec<Step>>,
}

impl Runs {
  fn dropped_handle_traces(&self) -> [(&str, &[Step]); 2] {
    [
      ("fixedDelayDroppedHandleTest", &self.fixed_delay_dropped_handle_test),
      ("fixedRateDroppedHandleTest", &self.fixed_rate_dropped_handle_test),
    ]
  }
}

struct World {
  system: ActorSystem,
  receiver: ActorRef,
  clock: Arc<PeriodClock>,
  deliveries: Arc<Mutex<Deliveries>>,
  handle: Option<Arc<dyn Cancellable>>,
  rate: bool,
}

impl World {
  fn new(rate: bool) -> Self {
    let clock = Arc::new(PeriodClock::default());
    let mut system = ActorSystem::with_setup(
      "RepeatingMessage",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    let deliveries = Arc::new(Mutex::new(Deliveries::default()));
    let observed = Arc::clone(&deliveries);
    let props = Props::new(move || ObserveDeliveries(Arc::clone(&observed)));
    let receiver = system.actor_of(props.clone());
    let dead_letter_listener = system.actor_of(props);
    system.event_stream().subscribe(Some(dead_letter_listener), EventClass::of::<DeadLetter>());
    system.run_until_idle();
    Self { system, receiver, clock, deliveries, handle: None, rate }
  }

  fn schedule(&self, message: Message) -> Arc<dyn Cancellable> {
    let scheduler = self.system.scheduler();
    let receiver = self.receiver.clone();
    let sender = self.system.dead_letters();
    let executor = self.system.default_task_executor();
    if self.rate {
      scheduler.schedule_at_fixed_rate_message(PERIOD, PERIOD, receiver, message, sender, executor)
    } else {
      scheduler.schedule_with_fixed_delay_message(PERIOD, PERIOD, receiver, message, sender, executor)
    }
    .expect("a repeating reservation")
  }

  fn apply(&mut self, action: &str) -> Deliveries {
    match action {
      | "schedule" => self.handle = Some(self.schedule(Message::new(Scheduled))),
      | "dropHandle" => drop(self.handle.take().expect("the caller holds the handle")),
      | "cancel" => assert!(self.handle.as_ref().expect("the caller holds the handle").cancel()),
      | "terminate" => self.system.stop(&self.receiver),
      | "advancePeriod" => {
        self.clock.0.fetch_add(1, Ordering::Relaxed);
      },
      | "checkTermination" | "endRound" => {},
      | _ => panic!("unknown action {action}"),
    }
    self.system.run_until_idle();
    if action == "terminate" {
      assert!(self.system.is_actor_terminated(&self.receiver));
    }
    *self.deliveries.lock().unwrap()
  }
}

#[derive(Debug, Eq, PartialEq)]
struct Mismatch<'a> {
  index: usize,
  action: &'a str,
  expected: Deliveries,
  observed: Deliveries,
}

/// Compares the deliveries at the end of each round. A reschedule after the
/// detected stop shows up as the second dead letter of the next round, which
/// each run that detects the stop takes; the release of the message is checked
/// by `stopped_receiver_releases_message_with_reentrant_drop`.
fn replay(steps: &[Step]) -> Result<(), Mismatch<'_>> {
  let mut world = World::new(steps[0].s.rate);
  for (index, step) in steps.iter().enumerate().skip(1) {
    let observed = world.apply(&step.action);
    let expected = step.s.deliveries;
    if step.s.idle && observed != expected {
      return Err(Mismatch { index, action: &step.action, expected, observed });
    }
  }
  Ok(())
}

#[test]
fn repeating_message_scheduler_matches_quint() {
  let runs: Runs = itf::from_str(include_str!("repeating_message_scheduler_traces.json")).unwrap();
  let failures: Vec<_> = runs
    .dropped_handle_traces()
    .into_iter()
    .filter_map(|(name, steps)| replay(steps).err().map(|failure| (name, failure)))
    .collect();
  assert!(failures.is_empty(), "{failures:?}");
  assert_eq!(replay(&runs.retained_handle_test.expect("the retained handle")), Ok(()));
  assert_eq!(replay(&runs.explicit_cancellation_test.expect("the cancellation control")), Ok(()));
}

#[test]
fn repeating_message_scheduler_rejects_a_second_dead_letter() {
  let runs: Runs =
    itf::from_str(include_str!("repeating_message_scheduler_requires_retained_handle_traces.json")).unwrap();
  for (name, steps) in runs.dropped_handle_traces() {
    assert_eq!(
      replay(steps),
      Err(Mismatch {
        index: 15,
        action: "endRound",
        expected: Deliveries { live: 2, dead: 2 },
        observed: Deliveries { live: 2, dead: 1 },
      }),
      "{name}",
    );
  }
}

struct ScheduleOnDrop {
  scheduler: Weak<dyn Scheduler>,
  fired: Arc<AtomicUsize>,
}

impl Drop for ScheduleOnDrop {
  fn drop(&mut self) {
    if let Some(scheduler) = self.scheduler.upgrade() {
      let fired = Arc::clone(&self.fired);
      let task = FnSchedulerTask::new(move || {
        fired.fetch_add(1, Ordering::Relaxed);
      });
      drop(scheduler.schedule_once(PERIOD, Arc::new(task), Arc::new(InlineTaskExecutor::new())));
    }
  }
}

#[test]
fn stopped_receiver_releases_message_with_reentrant_drop() {
  for rate in [false, true] {
    let mut world = World::new(rate);
    let fired = Arc::new(AtomicUsize::new(0));
    let payload =
      Arc::new(ScheduleOnDrop { scheduler: Arc::downgrade(&world.system.scheduler()), fired: Arc::clone(&fired) });
    let weak = Arc::downgrade(&payload);
    drop(world.schedule(Message::new(payload)));

    world.apply("terminate");
    world.apply("advancePeriod");
    world.apply("advancePeriod");
    world.apply("advancePeriod");
    assert!(weak.upgrade().is_none());
    assert_eq!(fired.load(Ordering::Relaxed), 1);
  }
}
