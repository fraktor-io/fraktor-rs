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

// Replays the runs of `specs/fsm_timer_cadence.qnt` from the fixture
// `fsm_timer_cadence_traces.json` (written by scripts/quint_run_fixtures.py)
// on a real `Fsm` behind a `TestFsmRef`, with a clock the test moves.
//
// - `startSingleTimer`, `startTimerWithFixedDelay`, `startTimerAtFixedRate`: `TestFsmRef` starts
//   the named timer "T" with the spec's DELAY.
// - `fireTimer`: the clock moves a tick at a time to the spec's `now`, and the system runs after
//   each tick, so the executor fires the timer and the machine handles its message. One tick
//   before, the machine must not have handled it yet.
// - `fireTimerLate`: as `fireTimer`, but the clock jumps from a tick before the timer is due to the
//   spec's `now`, LAG later, before the system runs.
//
// After each step the test compares the clock, how many timer messages the
// state function handled, and whether the timer "T" is active.
//
// The negative control replays the runs of each broken mode of the spec. The
// system must reject each at the step where the mode changes what the machine
// shows, with the field, the value the run expects, and the value it shows.

use core::{fmt::Debug, time::Duration};
use std::sync::{
  atomic::{AtomicU64, Ordering},
  Arc,
};

use fraktor_actor::{adaptor, adaptor::ChannelBoundary};
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    fsm::{Fsm, FsmState, FsmView},
    setup::ActorSystemSetup,
    ActorContext,
  },
  dispatch::{DispatcherConfig, DispatcherKind, Dispatchers},
  message::Message,
};
use fraktor_actor_port::Clock;
use fraktor_testkit::{test_actor_ref::CALLING_THREAD_DISPATCHER_ID, test_fsm_ref::TestFsmRef};
use serde::Deserialize;

const TICK: Duration = Duration::from_millis(10);
/// The spec's unit of time, a multiple of the tick.
const UNIT: Duration = Duration::from_millis(100);
/// The spec's `DELAY`: the delay or interval of every timer.
const DELAY: Duration = Duration::from_millis(200);
/// The spec's `LAG`: how late a late scheduler runs a task.
const LAG: Duration = UNIT;
const NAME: &str = "T";

#[derive(Clone, Default)]
struct ControlledClock(Arc<AtomicU64>);

impl ControlledClock {
  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }

  fn jump(&self, to: Duration) {
    self.0.store(to.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

#[derive(Clone, Copy)]
struct Tick;

#[derive(Deserialize)]
struct Row {
  action: String,
  w: State,
}

#[derive(Deserialize)]
struct State {
  now: u32,
  delivered: u64,
  active: bool,
}

/// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  fixed_rate_keeps_its_cadence_after_a_late_run_test: Option<Vec<Row>>,
  fixed_delay_counts_from_the_late_run_test: Option<Vec<Row>>,
  single_timer_leaves_the_table_test: Option<Vec<Row>>,
  single_timer_replaces_a_repeating_one_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the fsm timer cadence traces");
  [
    ("fixedRateKeepsItsCadenceAfterALateRunTest", runs.fixed_rate_keeps_its_cadence_after_a_late_run_test),
    ("fixedDelayCountsFromTheLateRunTest", runs.fixed_delay_counts_from_the_late_run_test),
    ("singleTimerLeavesTheTableTest", runs.single_timer_leaves_the_table_test),
    ("singleTimerReplacesARepeatingOneTest", runs.single_timer_replaces_a_repeating_one_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  field: &'static str,
  expected: String,
  actual: String,
}

impl Mismatch {
  fn new(field: &'static str, expected: impl Debug, actual: impl Debug) -> Self {
    Self { field, expected: format!("{expected:?}"), actual: format!("{actual:?}") }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Departure {
  step: usize,
  action: String,
  mismatch: Mismatch,
}

impl Departure {
  fn new(step: usize, action: &str, field: &'static str, expected: &str, actual: &str) -> Self {
    Self {
      step,
      action: String::from(action),
      mismatch: Mismatch { field, expected: String::from(expected), actual: String::from(actual) },
    }
  }
}

struct World {
  system: ActorSystem,
  clock: ControlledClock,
  fsm: TestFsmRef<u8, ()>,
  delivered: Arc<AtomicU64>,
}

impl World {
  fn new() -> Self {
    // A `TestFsmRef` runs its machine on the calling-thread dispatcher.
    let calling_thread =
      DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
    let setup = ActorSystemSetup::empty().and(Dispatchers::new(vec![calling_thread]));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "FsmTimerCadenceMbt",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    adaptor::attach_wait_driver(&system);
    let clock = ControlledClock::default();
    system.set_clock(Arc::new(clock.clone()));
    let delivered = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&delivered);
    let fsm = TestFsmRef::new(&mut system, move || {
      let counted = Arc::clone(&counted);
      let mut fsm = Fsm::new();
      fsm.start_with(0_u8, ());
      fsm.when(0, move |_: &mut ActorContext<'_>, _: &FsmView<u8>, message: &Message, _: &()| {
        if message.is::<Tick>() {
          counted.fetch_add(1, Ordering::SeqCst);
        }
        Some(FsmState::stay())
      });
      fsm.initialize();
      fsm
    });
    system.run_until_idle();
    Self { system, clock, fsm, delivered }
  }

  fn delivered(&self) -> u64 {
    self.delivered.load(Ordering::SeqCst)
  }

  /// Moves the clock by a tick-aligned duration, running the system after
  /// every tick.
  fn elapse(&mut self, mut left: Duration) {
    self.system.run_until_idle();
    while !left.is_zero() {
      self.clock.advance(TICK);
      left -= TICK;
      self.system.run_until_idle();
    }
  }

  /// Moves the clock to `at`, the spec's `now` after the timer fired, LAG
  /// after it was due if `late`. One tick before it was due, the machine must
  /// not have handled the message yet.
  fn fire(&mut self, at: Duration, late: bool) -> Result<(), Mismatch> {
    let now = self.clock.monotonic();
    let due = if late { at - LAG } else { at };
    let before = self.delivered();
    self.elapse(due - TICK - now);
    if self.delivered() != before {
      return Err(Mismatch::new("deliveredBeforeDue", before, self.delivered()));
    }
    if late {
      self.clock.jump(at);
      self.system.run_until_idle();
    } else {
      self.elapse(TICK);
    }
    Ok(())
  }

  fn apply(&mut self, action: &str, now: u32) -> Result<(), Mismatch> {
    match action {
      | "init" => {},
      | "startSingleTimer" => self.fsm.start_single_timer(NAME, Message::new(Tick), DELAY),
      | "startTimerWithFixedDelay" => self.fsm.start_timer_with_fixed_delay(NAME, Message::new(Tick), DELAY),
      | "startTimerAtFixedRate" => self.fsm.start_timer_at_fixed_rate(NAME, Message::new(Tick), DELAY),
      | "fireTimer" | "fireTimerLate" => {
        let at = UNIT * now;
        if at > self.clock.monotonic() {
          self.fire(at, action == "fireTimerLate")?;
        }
      },
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn compare(&self, expected: &State) -> Option<Mismatch> {
    let now = self.clock.monotonic();
    let at = UNIT * expected.now;
    if now != at {
      return Some(Mismatch::new("now", at, now));
    }
    if self.delivered() != expected.delivered {
      return Some(Mismatch::new("delivered", expected.delivered, self.delivered()));
    }
    let active = self.fsm.is_timer_active(NAME);
    (active != expected.active).then(|| Mismatch::new("active", expected.active, active))
  }
}

fn replay(rows: Vec<Row>) -> Result<(), Box<Departure>> {
  let mut world = World::new();
  for (index, row) in rows.into_iter().enumerate() {
    let departs = |mismatch| Box::new(Departure { step: index, action: row.action.clone(), mismatch });
    world.apply(&row.action, row.w.now).map_err(departs)?;
    if let Some(mismatch) = world.compare(&row.w) {
      return Err(departs(mismatch));
    }
  }
  Ok(())
}

#[test]
fn fsm_timer_cadence_replays_the_runs() {
  let runs = runs(include_str!("fsm_timer_cadence_traces.json"));
  assert_eq!(runs.len(), 4, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

#[test]
fn fsm_timer_cadence_rejects_each_mutant() {
  // Each mutant with its run and the step at which it departs from the
  // system: its index, its action, the field, the value the run expects, and
  // the value the system shows.
  let expected = [
    // The mutant keeps the single timer in the table after its message; the
    // machine removes it.
    (
      "BugSingleKept",
      include_str!("fsm_timer_cadence_BugSingleKept_traces.json"),
      "singleTimerLeavesTheTableTest",
      Departure::new(2, "fireTimer", "active", "true", "false"),
    ),
    // The mutant drops the fixed-rate timer after its first message; the
    // machine keeps it.
    (
      "BugRepeatDropped",
      include_str!("fsm_timer_cadence_BugRepeatDropped_traces.json"),
      "fixedRateKeepsItsCadenceAfterALateRunTest",
      Departure::new(2, "fireTimerLate", "active", "false", "true"),
    ),
    // After the late run the system's fixed-rate timer fires one interval
    // after the late message was due, LAG before the mutant's, which drifts.
    (
      "BugRateDrifts",
      include_str!("fsm_timer_cadence_BugRateDrifts_traces.json"),
      "fixedRateKeepsItsCadenceAfterALateRunTest",
      Departure::new(3, "fireTimer", "deliveredBeforeDue", "1", "2"),
    ),
    // After the late run the mutant's fixed-delay timer fires one delay after
    // the late message was due, LAG before the system's.
    (
      "BugDelayKeepsRate",
      include_str!("fsm_timer_cadence_BugDelayKeepsRate_traces.json"),
      "fixedDelayCountsFromTheLateRunTest",
      Departure::new(3, "fireTimer", "delivered", "2", "1"),
    ),
  ];
  for (mutant, json, run, departure) in expected {
    let runs = runs(json);
    assert_eq!(
      runs.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
      vec![run],
      "{mutant}: the fixture holds the run"
    );
    let (_, rows) = runs.into_iter().next().expect("the run");
    assert_eq!(replay(rows).err(), Some(Box::new(departure)), "{mutant} {run}");
  }
}
