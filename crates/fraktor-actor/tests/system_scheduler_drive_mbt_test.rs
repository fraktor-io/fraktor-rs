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

// Replays the runs of `specs/system_scheduler_drive.qnt` (#1421) from the
// fixture `system_scheduler_drive_traces.json` (written by
// scripts/quint_run_fixtures.py) on a real `ActorSystem` with a clock the test
// moves.
//
// One actor records every payload it handles and, on `Start(m)`, starts a
// single timer of its `timers()` that sends `Payload(m)`. The steps:
// - `scheduleWork(m)`: `ActorSystem::scheduler()` takes a message for the
//   actor, `DELAY` ahead.
// - `tellStart(m)`, `tell(m)`: the message goes to the actor's mailbox.
// - `elapse`: the clock moves past the deadline of every task a drive has
//   taken into the wheel (all have the same delay). The runs drive once
//   after scheduling before the clock moves, as the spec leaves out a task
//   the wheel has not taken (#1488).
// - `runOne(d)`, `runUntilIdle(d)`: the drive of `ActorSystem` (`System`) or
//   of `WeakActorSystem` (`Weak`).
//
// After each step the test compares the payloads the actor has handled, in
// order, and what the last `run_one` returned.
//
// The negative control replays runs of two mutants of the spec: a drive that
// does not move the scheduler (the code before #962, #938), and a drive that
// fires the due work after it delivers, so the messages the work sends wait
// for the next call. The system must reject both at a drive.

use core::time::Duration;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use serde::Deserialize;

/// The delay of every task; a multiple of the default tick of 10 ms.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const DELAY: Duration = Duration::from_millis(50);
/// How far `elapse` moves the clock: past every deadline, with two ticks to
/// spare for the wheel's rounding.
const ELAPSE: Duration = Duration::from_millis(70);

#[derive(Clone, Default)]
struct ControlledClock(Arc<AtomicU64>);

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

#[derive(Clone, Copy)]
struct Start(u32);
#[derive(Clone, Copy)]
struct Payload(u32);

struct Recorder(Arc<Mutex<Vec<u32>>>);

impl Actor for Recorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Start(m)) = message.downcast_ref::<Start>().copied() {
      context.timers().start_single_timer(&format!("t{m}"), Message::new(Payload(m)), DELAY);
    } else if let Some(Payload(m)) = message.downcast_ref::<Payload>().copied() {
      self.0.lock().unwrap().push(m);
    };
    Ok(())
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  delivered: Vec<u32>,
  last_delivered: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  delivered: Vec<u32>,
  last_delivered: bool,
}

/// The runs of a fixture; a mutant keeps only the runs it can take.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  scheduled_work_fires_on_run_until_idle_test: Option<Vec<Row>>,
  timer_fires_on_run_one_test: Option<Vec<Row>>,
  weak_driver_fires_test: Option<Vec<Row>>,
  waiting_message_goes_before_fired_work_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the system scheduler drive traces");
  [
    ("scheduledWorkFiresOnRunUntilIdleTest", runs.scheduled_work_fires_on_run_until_idle_test),
    ("timerFiresOnRunOneTest", runs.timer_fires_on_run_one_test),
    ("weakDriverFiresTest", runs.weak_driver_fires_test),
    ("waitingMessageGoesBeforeFiredWorkTest", runs.waiting_message_goes_before_fired_work_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

struct World {
  system: ActorSystem,
  clock: ControlledClock,
  actor: ActorRef,
  delivered: Arc<Mutex<Vec<u32>>>,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("SystemSchedulerDrive", Arc::new(ChannelBoundary::new()));
    let clock = ControlledClock::default();
    system.set_clock(Arc::new(clock.clone()));
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&delivered);
    let actor = system.actor_of(Props::new(move || Recorder(Arc::clone(&recorded))));
    system.run_until_idle();
    Self { system, clock, actor, delivered }
  }

  /// Runs one step and answers what a `run_one` returned (false otherwise).
  fn apply(&mut self, action: &str) -> bool {
    let (name, argument) = match action.split_once('(') {
      | Some((name, rest)) => (name, rest.trim_end_matches(')')),
      | None => (action, ""),
    };
    let id = || argument.parse::<u32>().unwrap_or_else(|_| panic!("`{action}` names no message"));
    let weak = || match argument {
      | "System" => false,
      | "Weak" => true,
      | other => panic!("`{action}` names the driver `{other}`"),
    };
    match name {
      | "init" => {},
      | "scheduleWork" => {
        self
          .system
          .scheduler()
          .schedule_once_message(
            DELAY,
            self.actor.clone(),
            Message::new(Payload(id())),
            self.system.dead_letters(),
            self.system.default_task_executor(),
          )
          .expect("the system scheduler takes the message");
      },
      | "tellStart" => self.actor.tell(Start(id()), self.system.dead_letters()),
      | "tell" => self.actor.tell(Payload(id()), self.system.dead_letters()),
      | "elapse" => {
        self.clock.0.fetch_add(ELAPSE.as_nanos() as u64, Ordering::SeqCst);
      },
      | "runOne" if weak() => return self.system.downgrade().run_one(),
      | "runOne" => return self.system.run_one(),
      | "runUntilIdle" if weak() => self.system.downgrade().run_until_idle(),
      | "runUntilIdle" => self.system.run_until_idle(),
      | other => panic!("unexpected step `{other}`"),
    }
    false
  }

  fn observe(&self, last_delivered: bool) -> Observed {
    Observed { delivered: self.delivered.lock().unwrap().clone(), last_delivered }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// The first step at which the system differs from the run, with the action,
/// what the run expects, and what the system shows.
type Departure = (usize, String, Observed, Observed);

fn replay(rows: Vec<Row>) -> Result<(), Departure> {
  let mut world = World::new();
  for (index, row) in rows.into_iter().enumerate() {
    let last_delivered = world.apply(&row.action);
    let observed = world.observe(last_delivered);
    let expected = Observed { delivered: row.delivered, last_delivered: row.last_delivered };
    if observed != expected {
      return Err((index, row.action, expected, observed));
    }
  }
  Ok(())
}

#[test]
fn system_scheduler_drive_replays_the_runs() {
  let runs = runs(include_str!("system_scheduler_drive_traces.json"));
  assert_eq!(runs.len(), 4, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

#[test]
fn system_scheduler_drive_rejects_each_mutant() {
  for (mutant, json) in [
    ("drive_skips_scheduler", include_str!("system_scheduler_drive_drive_skips_scheduler_traces.json")),
    ("fired_after_delivery", include_str!("system_scheduler_drive_fired_after_delivery_traces.json")),
  ] {
    let runs = runs(json);
    let cases = [
      ("scheduledWorkFiresOnRunUntilIdleTest", 4, "runUntilIdle(System)", false),
      ("timerFiresOnRunOneTest", 5, "runOne(System)", true),
      ("weakDriverFiresTest", 4, "runOne(Weak)", true),
    ];
    assert_eq!(runs.len(), cases.len(), "{mutant}");
    for ((run, rows), (name, index, action, last_delivered)) in runs.into_iter().zip(cases) {
      assert_eq!(run, name, "{mutant}");
      let model = Observed { delivered: Vec::new(), last_delivered: false };
      let actual = Observed { delivered: vec![1], last_delivered };
      assert_eq!(replay(rows), Err((index, action.to_string(), model, actual)), "{mutant} {run}");
    }
  }
}
