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

//! Replays `mailbox_throughput_deadline_contract.qnt` against two actors on a dispatcher with one thread. The
//! time of the system is a clock that moves only when the model lets a message end.

use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::DispatchSettings,
    setup::{ActorSystemSetup, ClockSetup},
  },
  dispatch::{Throughput, DEFAULT_DISPATCHER_ID},
};
use fraktor_actor_port::{executor::ExecutorSettings, Clock};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Result,
};
use serde::Deserialize;

use crate::{
  activity::Activity,
  cast::{Answers, Command, Event, House, Pool, Work, Worker},
  replay::{Observation, Outcome, Pending, Picks, Replay, SharedLog, Stage, Walks},
};

const TIMED: &str = "timed";
/// `THROUGHPUT`, `DEADLINE` and `MESSAGES` of the spec.
const THROUGHPUT: u32 = 3;
const DEADLINE: Duration = Duration::from_millis(10);
const MESSAGES: i64 = 5;

/// What the section of a dispatcher says about `throughput-deadline-time`.
#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Section {
  Unset,
  Zero,
  Positive,
}

impl Section {
  fn settings(self) -> ExecutorSettings {
    match self {
      | Self::Unset => ExecutorSettings::empty(),
      | Self::Zero => ExecutorSettings::empty().with_throughput_deadline_time(Duration::ZERO),
      | Self::Positive => ExecutorSettings::empty().with_throughput_deadline_time(DEADLINE),
    }
  }
}

/// A clock in milliseconds that only the replay moves.
#[derive(Default)]
struct HandClock(AtomicU64);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::SeqCst))
  }
}

#[derive(Deserialize)]
struct Turns {
  began: Vec<String>,
}

#[derive(Deserialize)]
pub(crate) struct Model {
  state: Turns,
}

/// The actors in the order in which they began a message.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Began(Vec<String>);

impl Observation for Began {
  type Model = Model;

  /// The stage waits for each message that begins, so nothing else may show up.
  fn of_spec(Model { state }: Model) -> (Self, Vec<Pending>) {
    (Self(state.began), Vec::new())
  }

  fn differences(&self, other: &Self) -> Vec<&'static str> {
    if self == other {
      Vec::new()
    } else {
      vec!["began"]
    }
  }
}

struct Scene {
  clock: Arc<HandClock>,
  control: Option<Answers<Command>>,
  busy: ActorRef,
  rival: ActorRef,
  house: House,
}

impl Scene {
  fn open(own: Section, inherited: Section) -> Result<Self> {
    let clock = Arc::<HandClock>::default();
    let pool = Pool::ThreadPool;
    let activity = Arc::<Activity>::default();
    let dispatchers = pool
      .dispatchers(&activity)
      .with_executor(TIMED, pool.factory(1, &activity), Throughput::new(THROUGHPUT))
      .with_executor_settings(TIMED, own.settings())
      .with_executor_settings(DEFAULT_DISPATCHER_ID, inherited.settings());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
    let mut house = House::open_with(setup, dispatchers, DispatchSettings::new(), activity);
    let props = Worker::props(&house.reports).with_dispatcher(TIMED);
    let [busy, rival] = [(); 2].map(|()| house.system.actor_of(props.clone()));
    // An actor that starts later than its messages are sent gets into the line later as well.
    house.await_rest()?;
    Ok(Self { clock, control: None, busy, rival, house })
  }

  fn send(actor: &ActorRef, name: &str, nth: i64) {
    actor.tell(Work { name: name.to_owned(), nth }, actor.no_sender());
  }

  /// Takes the message that has begun, if any, and returns the name of its actor.
  fn next_begun(&mut self) -> Result<Option<String>> {
    let Some(Event::Began { actor, work, control }) =
      self.house.pick_event(|event| matches!(event, Event::Began { .. }))?
    else {
      return Ok(None);
    };
    assert_eq!(self.name_of(&actor), work.name, "a message goes to its receiver");
    self.control = Some(control);
    Ok(Some(work.name))
  }

  fn name_of(&self, actor: &ActorRef) -> &'static str {
    if *actor == self.busy {
      "busy"
    } else {
      assert_eq!(*actor, self.rival, "the actor is known");
      "rival"
    }
  }
}

#[derive(Default)]
struct TimedThread {
  began: Vec<String>,
  scene: Option<Scene>,
}

impl TimedThread {
  fn scene(&mut self) -> &mut Scene {
    self.scene.as_mut().expect("a walk starts with `init`")
  }

  fn note_next(&mut self) -> Result<()> {
    let next = self.scene().next_begun()?;
    self.began.extend(next);
    Ok(())
  }
}

impl Stage for TimedThread {
  type Observation = Began;

  /// The first step of a walk opens the system that the walk is about.
  fn start(&mut self) -> Result<()> {
    self.began.clear();
    self.scene = Some(Scene::open(Section::Unset, Section::Unset)?);
    Ok(())
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()> {
    match action {
      | "openSystem" => {
        let scene = self.scene.insert(Scene::open(picks.value("own"), picks.value("inherited"))?);
        Scene::send(&scene.busy, "busy", 0);
        self.note_next()?;
        let scene = self.scene();
        for nth in 1..MESSAGES {
          Scene::send(&scene.busy, "busy", nth);
        }
        Scene::send(&scene.rival, "rival", 0);
      },
      | "finishMessage" | "mutantGoesOnAfterTheDeadline" | "mutantZeroIsNotASetting" => {
        let spent = u64::try_from(picks.value::<i64>("spent")).expect("time goes forward");
        let scene = self.scene();
        scene.clock.0.fetch_add(spent, Ordering::SeqCst);
        scene.control.take().expect("a message runs").send(Command::Return)?;
        self.note_next()?;
      },
      | "rest" => {},
      | other => panic!("no actor performs `{other}`"),
    }
    Ok(())
  }

  fn observation(&self) -> Began {
    Began(self.began.clone())
  }

  fn house(&mut self) -> &mut House {
    &mut self.scene().house
  }

  fn name_of(&self, actor: &ActorRef) -> Option<String> {
    self.scene.as_ref().map(|scene| scene.name_of(actor).to_owned())
  }
}

const SPEC: &str = "../kernel/specs/interface/mailbox_throughput_deadline_contract.qnt";
const MAIN: &str = "mailbox_throughput_deadline_contract";
const STEPS: usize = 9;

/// Replays `samples` walks that take `step`.
fn replay(step: &'static str, samples: usize) -> Outcome {
  let log = SharedLog::default();
  let driver = Replay::new(TimedThread::default(), &log);
  let config = Config {
    test_name: format!("{MAIN} by {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: "0x2403".to_owned(),
    },
  };
  let replayed = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  Outcome::new(Walks { spec: MAIN, init: "init", step, count: samples, steps: STEPS }, replayed, &log)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_turn_ends_after_the_message_in_which_its_deadline_passed() {
  replay("step", 80).assert_agreement(&["init", "openSystem", "finishMessage", "rest"]);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_timed_turn_differs_from_each_broken_one() {
  replay("mutantStepGoesOn", 80).assert_divergence(&[("mutantGoesOnAfterTheDeadline", &["began"])]);
  replay("mutantStepZero", 200).assert_divergence(&[("mutantZeroIsNotASetting", &["began"])]);
}
