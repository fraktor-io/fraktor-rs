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

//! Replays `default_dispatcher_concurrency_contract.qnt` on systems that `spawn_system` starts on a
//! Tokio runtime with one worker, or with no worker of its own (#3601).
//!
//! Each actor stays inside `receive` until the replay lets it go. It also spawns a task on the
//! runtime, which has to run while all these actors block. The negative controls go both ways: a
//! model in which an actor waits for the other ones, and a dispatcher with one thread.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{spawn_system, SpawnedActorSystem};
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props},
  dispatch::{Dispatchers, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::executor::ExecutorSettings;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;
use support::{differences_after, Compared, Differences, Fields, Trail};
use tokio::{
  runtime::{Builder, Runtime},
  sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
  task,
  time::timeout,
};

const SPEC: &str = "../kernel/specs/interface/default_dispatcher_concurrency_contract.qnt";
const MODEL: &str = "default_dispatcher_concurrency_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (20, 14);
const ACTORS: i64 = 8;

#[derive(Clone, Debug, Deserialize)]
struct Observed {
  received: BTreeMap<i64, usize>,
  processed: BTreeMap<i64, usize>,
  inside: BTreeSet<i64>,
}

impl Fields for Observed {
  /// The counters say which actors have a message, so the number of those inside is enough.
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("received", format!("{:?}", self.received)),
      ("processed", format!("{:?}", self.processed)),
      ("inside", self.inside.len().to_string()),
    ]
  }
}

/// How the setup of a system changes the default dispatcher.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DefaultDispatcher {
  /// The setup says nothing about it.
  Unset,
  /// It has one thread.
  OneThread,
}

impl DefaultDispatcher {
  fn setup(self) -> ActorSystemSetup {
    match self {
      | Self::Unset => ActorSystemSetup::empty(),
      | Self::OneThread => {
        let one = ExecutorSettings::empty().with_parallelism_min(1).with_parallelism_max(1);
        let dispatchers = Dispatchers::with_defaults().with_executor_settings(DEFAULT_DISPATCHER_ID, one);
        ActorSystemSetup::empty().with_setup(dispatchers)
      },
    }
  }

  /// How long an actor may need to get inside `receive`. One of a broken dispatcher never does.
  fn limit(self) -> Duration {
    TestTimeFactor::from_env().dilated(match self {
      | Self::Unset => Duration::from_secs(5),
      | Self::OneThread => Duration::from_millis(20),
    })
  }
}

enum Event {
  Entered(i64),
  Returned(i64),
  /// The runtime ran the task that an actor spawned inside `receive`.
  Ran,
}

struct Stays {
  number: i64,
  events: UnboundedSender<Event>,
  go: Arc<Mutex<Receiver<()>>>,
}

impl Actor for Stays {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let events = self.events.clone();
    drop(task::spawn(async move { events.send(Event::Ran) }));
    self.events.send(Event::Entered(self.number)).ok();
    self.go.lock().expect("one actor waits here").recv().ok();
    self.events.send(Event::Returned(self.number)).ok();
    Ok(())
  }
}

/// A system whose actors tell when they are inside `receive`.
struct World {
  runtime: Runtime,
  running: Option<SpawnedActorSystem>,
  limit: Duration,
  actors: BTreeMap<i64, ActorRef>,
  sender: ActorRef,
  /// An actor returns for each unit, and for each message once its sender is gone.
  go: BTreeMap<i64, Sender<()>>,
  released: BTreeMap<i64, usize>,
  events: UnboundedReceiver<Event>,
  entered: usize,
  ran: usize,
  seen: Observed,
}

impl World {
  fn new(workers: usize, dispatcher: DefaultDispatcher) -> Self {
    let runtime = match workers {
      | 0 => Builder::new_current_thread().enable_time().build(),
      | workers => Builder::new_multi_thread().worker_threads(workers).enable_time().build(),
    }
    .expect("a runtime");
    let none = || (1..=ACTORS).map(|number| (number, 0)).collect::<BTreeMap<_, _>>();
    let (reports, events) = unbounded_channel();
    let (go, gates): (BTreeMap<_, _>, Vec<_>) = (1..=ACTORS)
      .map(|number| {
        let (go, gate) = channel();
        ((number, go), (number, Arc::new(Mutex::new(gate))))
      })
      .unzip();
    let (running, (actors, sender)) =
      spawn_system(runtime.handle(), "TokioTogether", dispatcher.setup(), move |system| {
        let actors = gates.into_iter().map(|(number, go)| {
          let events = reports.clone();
          let props = Props::new(move || Stays { number, events: events.clone(), go: Arc::clone(&go) });
          (number, system.actor_of(props))
        });
        (actors.collect(), system.dead_letters())
      });
    Self {
      runtime,
      running: Some(running),
      limit: dispatcher.limit(),
      actors,
      sender,
      go,
      released: none(),
      events,
      entered: 0,
      ran: 0,
      seen: Observed { received: none(), processed: none(), inside: BTreeSet::new() },
    }
  }

  fn send(&mut self, actor: i64) {
    *self.seen.received.get_mut(&actor).expect("an actor of the model") += 1;
    self.actors[&actor].tell((), self.sender.clone());
  }

  fn finish(&mut self, actor: i64) {
    *self.released.get_mut(&actor).expect("an actor of the model") += 1;
    self.go[&actor].send(()).expect("the actor waits");
  }

  fn note(&mut self, event: Event) {
    match event {
      | Event::Entered(actor) => {
        assert!(self.seen.inside.insert(actor), "actor {actor} handles two messages at the same time");
        self.entered += 1;
      },
      | Event::Returned(actor) => {
        assert!(self.seen.inside.remove(&actor), "actor {actor} returns twice");
        *self.seen.processed.get_mut(&actor).expect("an actor of the model") += 1;
      },
      | Event::Ran => self.ran += 1,
    }
  }

  /// Whether each actor with a message is inside `receive`, and the runtime ran what they spawned.
  fn is_at_rest(&self) -> bool {
    self.ran == self.entered
      && self.released == self.seen.processed
      && self
        .released
        .iter()
        .all(|(actor, released)| self.seen.inside.contains(actor) == (self.seen.received[actor] > *released))
  }

  /// Notes what the actors tell until nothing more has to come, or until the limit.
  fn await_rest(&mut self) {
    while !self.is_at_rest() {
      let limit = self.limit;
      let events = &mut self.events;
      let Ok(event) = self.runtime.block_on(async { timeout(limit, events.recv()).await }) else { return };
      self.note(event.expect("the actors live"));
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    self.go.clear();
    if let Some(running) = self.running.take() {
      let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
      let ended = self.runtime.block_on(async { timeout(limit, running.shutdown()).await });
      ended.expect("the system ends within the limit").expect("the driver joins");
    }
  }
}

struct Together {
  workers: usize,
  dispatcher: DefaultDispatcher,
  trail: Rc<RefCell<Trail>>,
  /// The largest number of actors that were inside `receive` together.
  most: Rc<RefCell<usize>>,
  world: Option<World>,
}

impl ReplayDriver for Together {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.world = Some(World::new(self.workers, self.dispatcher));
      return Ok(());
    }
    let world = self.world.as_mut().expect("a walk starts with init");
    let actor = i64::deserialize(step.nondet_pick("actor").expect("each step picks an actor").clone())?;
    match action {
      | "send" | "mutantSendWaits" => world.send(actor),
      | "finish" => world.finish(actor),
      | other => panic!("the replay has no action {other}"),
    }
    world.await_rest();
    let mut most = self.most.borrow_mut();
    *most = world.seen.inside.len().max(*most);
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let seen = self.world.as_ref().expect("a walk starts with init").seen.clone();
    Ok(Compared::observed(seen, &self.trail))
  }
}

impl State<Together> for Compared<Observed> {
  fn from_driver(driver: &Together) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Together {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step` on a runtime with `workers` threads of its own. Returns how many actors
/// were inside `receive` together, and where the system leaves the model.
fn replay(step: &str, mode: ReplayMode, workers: usize, dispatcher: DefaultDispatcher) -> (usize, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let most = Rc::<RefCell<usize>>::default();
  let driver = Together { workers, dispatcher, trail: Rc::clone(&trail), most: Rc::clone(&most), world: None };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x3601".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "{step}: every step of every walk is replayed");
  (most.take(), differences)
}

const RUNTIMES: [usize; 2] = [0, 1];

fn assert_matches_the_model(mode: ReplayMode) {
  for workers in RUNTIMES {
    let (most, differences) = replay("step", mode, workers, DefaultDispatcher::Unset);
    assert!(differences.is_empty(), "{workers} workers: the system left the model: {differences:#?}");
    assert!(most > 2, "{workers} workers: only {most} actors were inside receive together");
  }
}

fn assert_rejects_each_flaw(mode: ReplayMode) {
  for workers in RUNTIMES {
    let one_thread = replay("step", mode, workers, DefaultDispatcher::OneThread).1;
    let no_second_actor = differences_after("send", &[("inside", "2", "1")]);
    assert_eq!(one_thread, no_second_actor, "one thread has no place for the second actor");

    let waits = replay("mutantStepSendWaits", mode, workers, DefaultDispatcher::Unset).1;
    assert_eq!(waits.keys().collect::<Vec<_>>(), ["mutantSendWaits"], "only the actor that waits differs");
    for (field, model, system) in &waits["mutantSendWaits"] {
      let one_more = model.parse::<usize>().expect("a count of actors") + 1;
      assert_eq!((*field, system), ("inside", &one_more.to_string()), "the actor of the system does not wait");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actors_of_the_default_dispatcher_run_together() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actors_that_wait_for_each_other_leave_the_model() {
  assert_rejects_each_flaw(mode_of_the_run());
}

#[test]
fn actors_of_the_default_dispatcher_run_together_in_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn actors_that_wait_for_each_other_leave_the_cached_walks() {
  assert_rejects_each_flaw(ReplayMode::Cache);
}
