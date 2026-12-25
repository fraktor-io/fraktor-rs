// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `supervisor_signal_order.qnt` on a supervised actor in a running
//! system.
//!
//! The clock is manual, and only the replay moves it. `tick` moves it without
//! running the actor first, so the timers end behind the messages that wait.

use std::{
  any::Any,
  collections::BTreeSet,
  io,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::ActorSystem,
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    supervision::ActorError,
    Dropped,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  eventstream::{DeadLetter as TypedDeadLetter, Dropped as TypedDropped},
};
use fraktor_testkit::manual_scheduler::ManualScheduler;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestException};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../typed/specs/interface/supervisor_signal_order_contract.qnt";
const STEPS: usize = 10;
const TICK: Duration = Duration::from_millis(100);
const MAX_RESTARTS: u32 = 2;

/// Fields of the spec's `actor` that the actor and its system show.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  handled: BTreeSet<i64>,
  dropped: BTreeSet<i64>,
  dead: BTreeSet<i64>,
  suppressed: i64,
  starts: i64,
  stopped: bool,
}

#[derive(Clone, Debug)]
struct Input {
  id: i64,
  fails: bool,
}

impl Observed {
  /// Adds `id` to `seen`. No message overtakes another one, so the ids grow in
  /// each set, which the spec keeps without an order.
  fn note(seen: &mut BTreeSet<i64>, id: i64) {
    assert!(seen.last().is_none_or(|last| *last < id), "message {id} came after {seen:?}");
    seen.insert(id);
  }
}

#[derive(Clone, Default)]
struct Record(Arc<Mutex<Observed>>);

impl Record {
  fn lock(&self) -> MutexGuard<'_, Observed> {
    self.0.lock().expect("no panic holds the record")
  }

  fn supervised(&self) -> Behavior<Input> {
    let record = self.clone();
    let strategy = SupervisorStrategy::restart_with_backoff(TICK, TICK, 0.0)
      .with_reset_backoff_after(TICK)
      .with_max_restarts(MAX_RESTARTS)
      .with_stash_capacity(1);
    Behaviors::setup(move |_ctx| {
      record.lock().starts += 1;
      let record = record.clone();
      Behaviors::try_receive_message(move |input: Input| {
        Observed::note(&mut record.lock().handled, input.id);
        if input.fails {
          Err(ActorError::from(TestException::new("fail")))
        } else {
          Ok(Behaviors::same())
        }
      })
    })
    .on_failure::<TestException>(strategy)
  }

  /// Records what `system` publishes, on the thread that publishes it.
  fn listen(&self, system: &ActorSystem) {
    let record = self.clone();
    let listener = system.downgrade().function_ref("events", move |_: Option<&ClassicActorRef>, event: Message| {
      let id = |input: &Input| input.id;
      let mut record = record.lock();
      if let Some(letter) = event.downcast_ref::<DeadLetter>() {
        if let Some(id) = TypedDeadLetter::from_classic(letter.clone()).with_message(id) {
          Observed::note(&mut record.dead, id);
        }
      } else if let Some(dropped) = event.downcast_ref::<Dropped>() {
        if let Some(id) = TypedDropped::from_classic(dropped.clone()).with_message(id) {
          Observed::note(&mut record.dropped, id);
        }
      } else {
        record.suppressed += 1;
      }
    });
    let classes =
      [EventClass::of::<DeadLetter>(), EventClass::of::<Dropped>(), EventClass::of::<SuppressedDeadLetter>()];
    for class in classes {
      assert!(system.event_stream().subscribe(Some(listener.clone()), class), "the system publishes what is lost");
    }
  }

  fn watcher(&self, actor: ActorRef<Input>) -> Behavior<()> {
    let record = self.clone();
    Behaviors::setup(move |ctx| {
      ctx.watch(&actor);
      let record = record.clone();
      Behaviors::receive_signal(move |_ctx, signal| {
        record.lock().stopped |= signal.terminated().is_some();
        Behaviors::same()
      })
    })
  }
}

struct Run {
  kit: ActorTestKit,
  time: ManualTime,
  clock: ManualScheduler,
  actor: ActorRef<Input>,
  record: Record,
  sent: i64,
}

impl Run {
  fn start() -> Self {
    let kit = ActorTestKit::with_setup("SupervisorSignalOrderReplay", ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let clock = kit.system().scheduler().to_classic();
    let clock = (clock.as_ref() as &dyn Any).downcast_ref::<ManualScheduler>().expect("a manual clock").clone();
    let record = Record::default();
    record.listen(kit.system().classic());
    let actor = kit.spawn(record.supervised());
    kit.spawn(record.watcher(actor.clone()));
    let run = Self { kit, time, clock, actor, record, sent: 0 };
    run.settle();
    run
  }

  /// Runs the system until nothing is left, at the same time.
  fn settle(&self) {
    self.time.time_passes(Duration::ZERO);
    self.time.time_passes(Duration::ZERO);
  }

  fn queue(&mut self, fails: bool) {
    self.sent += 1;
    self.actor.tell(Input { id: self.sent, fails });
  }

  fn tell(&mut self, fails: bool) {
    self.queue(fails);
    self.settle();
  }

  fn tick(&self) {
    self.clock.time_passes(TICK);
    self.settle();
  }

  fn stop(&self) {
    self.kit.stop(&self.actor);
    self.settle();
  }
}

#[derive(Default)]
struct SupervisorSignalOrder(Option<Run>);

impl ReplayDriver for SupervisorSignalOrder {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["actor"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.0 = Some(Run::start());
      return Ok(());
    }
    let run = self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    match action {
      | "tellWork" => run.tell(false),
      | "tellFail" => run.tell(true),
      | "queueWork" => run.queue(false),
      | "queueFail" => run.queue(true),
      | "tick" => run.tick(),
      | "stop" => run.stop(),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SupervisorSignalOrder {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SupervisorSignalOrder> for Observed {
  fn from_driver(driver: &SupervisorSignalOrder) -> Result<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(run.record.lock().clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(SupervisorSignalOrder::default());
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config {
          test_name: format!("supervisor_signal_order {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        }),
        recorder,
      )
    } else {
      run_test(
        recorder,
        Config {
          test_name: format!("supervisor_signal_order {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        },
      )
    }
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervisor_signal_order_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the actor diverges at {:?}", walks.divergences);
  let expected = ["init", "queueFail", "queueWork", "stop", "tellFail", "tellWork", "tick"];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the actor, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervisor_signal_order_rejects_each_mutant() {
  // The action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  // A signal that overtakes the messages in the mailbox shows when both wait:
  // - A restart empties the stash first, so a message that the full stash would
  //   drop is handled, stashed for the next restart, or, when the stashed one
  //   ends the restarts, a dead letter. It may itself end the restarts.
  // - A reset forgives the failures before the one that waits, so the actor
  //   goes on where that failure ends the restarts, in this step or a later
  //   one, and takes the signals and messages that a stopped actor does not.
  let signals_first: &[Way] = &[
    ("tick", &["dropped"]),
    ("tick", &["dropped", "handled"]),
    ("tick", &["dropped", "handled", "stopped"]),
    ("tick", &["dead", "dropped"]),
    ("tick", &["stopped", "suppressed"]),
    ("tellFail", &["dead", "stopped"]),
  ];
  // A cancelled reset shows when the actor has stopped before it would end: its
  // signal is then missing among the suppressed dead letters. While the actor
  // runs, the reset that a later failure outdates changes nothing.
  let cancels_reset: &[Way] = &[("tick", &["suppressed"])];
  let expected = [("initSignalsFirst", signals_first), ("initCancelsReset", cancels_reset)];
  for (mutant, ways) in expected {
    let found = replay(mutant).divergences;
    let listed = |(action, fields): &Divergence| ways.iter().any(|way| way.0 == action && way.1 == fields);
    assert!(!found.is_empty(), "`{mutant}` agrees with the actor");
    let unexpected: Vec<_> = found.iter().filter(|way| !listed(way)).collect();
    assert!(unexpected.is_empty(), "`{mutant}` diverges at {unexpected:?}, but only {ways:?} show its broken rule");
  }
}
