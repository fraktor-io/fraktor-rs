// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Creates real systems as the walks of `actor_system_creation_contract.qnt` do.
//!
//! The caller of a walk keeps one set of setups, and changes it or creates a
//! classic or a typed system from it. The boundary that the new system posts to
//! tells which runtime it took.
//!
//! `fraktor-actor` registers a default runtime and defines the execution host. These
//! replays choose the number of defaults, so they are tests of a crate that does not use
//! `fraktor-actor`, and have a host and a boundary of their own.

use std::{
  any::Any,
  collections::{BTreeSet, VecDeque},
  io,
  panic::{self, AssertUnwindSafe},
  result::Result as StdResult,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem as ClassicActorSystem,
    error::ConfigurationError,
    setup::{ActorSystemSetup, Setup},
    ClassicActorSystemProvider,
  },
  executor::ShardBoundary,
  message::Envelope,
  runtime_setup::{BoundaryRuntimeSetup, PreparedBoundary, RuntimeSource, DEFAULT_RUNTIMES},
};
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  props::Props,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

const NAME: &str = "ActorSystemCreation";

struct Host;

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> StdResult<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: Box<dyn Any + Send>) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
  }
}

define_execution_host!(Host);

/// A mailbox that only the caller empties, and a clock that stands still.
#[derive(Default)]
struct Queue(Mutex<VecDeque<Envelope>>);

impl ShardBoundary for Queue {
  fn post(&self, envelope: Envelope) {
    self.0.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().unwrap().is_empty()
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }
}

/// Every boundary that the replay made, and what it is for. It stays here, so no
/// two of them ever have the same address.
static BOUNDARIES: Mutex<Vec<(Arc<dyn ShardBoundary>, Place)>> = Mutex::new(Vec::new());

fn boundary_for(place: Place) -> Arc<dyn ShardBoundary> {
  let boundary: Arc<dyn ShardBoundary> = Arc::new(Queue::default());
  BOUNDARIES.lock().unwrap().push((Arc::clone(&boundary), place));
  boundary
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub enum Place {
  #[default]
  Nowhere,
  OnPassedBoundary,
  OnBoundaryRuntime,
  OnOwnRuntime,
  OnDefaultRuntime,
}

/// The runtime that the set brings, `Runtime` in the spec.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Brought {
  #[default]
  #[serde(rename = "NoRuntime")]
  Nothing,
  #[serde(rename = "BoundaryRuntime")]
  Boundary,
  #[serde(rename = "OwnRuntime")]
  Own,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Guardian {
  Classic,
  TypedAlive,
  TypedStopped,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub enum Answer {
  #[default]
  NotAsked,
  Created,
  RefusedName,
  RefusedGuardian,
  RefusedNoRuntime,
  RefusedAmbiguousDefault,
  RefusedTwoRuntimes,
  RefusedUsedRuntime,
}

impl Answer {
  fn of_refusal(text: &str) -> Self {
    [
      ("invalid ActorSystem name", Self::RefusedName),
      ("has already stopped", Self::RefusedGuardian),
      ("no default runtime is linked", Self::RefusedNoRuntime),
      ("2 default runtimes are linked", Self::RefusedAmbiguousDefault),
      ("its setup brings a runtime as well", Self::RefusedTwoRuntimes),
      ("already belongs to another system", Self::RefusedUsedRuntime),
    ]
    .into_iter()
    .find_map(|(part, answer)| text.contains(part).then_some(answer))
    .unwrap_or_else(|| panic!("no answer of the spec refuses a system with {text:?}"))
  }
}

/// A runtime that makes a boundary for every system.
#[derive(Debug)]
pub struct FreshBoundaries(pub Place);

impl RuntimeSource for FreshBoundaries {
  fn prepare(&self, setup: ActorSystemSetup) -> StdResult<PreparedBoundary, ConfigurationError> {
    Ok(PreparedBoundary::new(boundary_for(self.0), setup))
  }
}

impl Setup for FreshBoundaries {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}

/// The `DummySetup` of Pekko's `ActorSystemSetupSpec`.
#[derive(Debug)]
struct Dummy(i64);

impl Setup for Dummy {}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct Observed {
  defaults: usize,
  dummy: i64,
  runtime: Brought,
  answer: Answer,
  place: Place,
  seen: i64,
}

/// Every answer that the caller got, over all walks.
pub type Answers = Arc<Mutex<BTreeSet<Answer>>>;

/// The caller of one walk.
#[derive(Default)]
pub struct Creation {
  answers: Answers,
  setup: ActorSystemSetup,
  /// How many systems the caller has asked for.
  calls: usize,
  answer: Answer,
  place: Place,
  seen: i64,
}

impl Creation {
  /// Returns a caller that writes every answer it gets into `answers`.
  pub fn noting(answers: &Answers) -> Self {
    Self { answers: Arc::clone(answers), ..Self::default() }
  }

  fn runtime_setup(runtime: Brought) -> Arc<dyn Setup> {
    match runtime {
      | Brought::Boundary => Arc::new(BoundaryRuntimeSetup::new(boundary_for(Place::OnBoundaryRuntime))),
      | Brought::Own => Arc::new(FreshBoundaries(Place::OnOwnRuntime)),
      | Brought::Nothing => panic!("the spec adds a runtime"),
    }
  }

  fn change(&mut self, setup: ActorSystemSetup) {
    *self = Self { setup, calls: self.calls, ..Self::noting(&self.answers) };
  }

  fn add_runtime(&mut self, runtime: Brought) {
    let setup = self.setup.clone();
    self.change(match runtime {
      | Brought::Boundary => setup.with_setup(BoundaryRuntimeSetup::new(boundary_for(Place::OnBoundaryRuntime))),
      | Brought::Own => setup.with_setup(FreshBoundaries(Place::OnOwnRuntime)),
      | Brought::Nothing => panic!("the spec adds a runtime"),
    });
  }

  /// Gives the whole list at once, with an earlier setup of each kind for the later
  /// one to replace.
  fn set_all(&mut self, dummy: i64, runtime: Brought) {
    let earlier = if runtime == Brought::Own { Brought::Boundary } else { Brought::Own };
    self.change(ActorSystemSetup::from_setups([
      Self::runtime_setup(earlier),
      Arc::new(Dummy(dummy + 1)),
      Self::runtime_setup(runtime),
      Arc::new(Dummy(dummy)),
    ]));
  }

  fn create(&mut self, guardian: Guardian, passes_boundary: bool, valid_name: bool) {
    self.ask(guardian, passes_boundary, valid_name);
    self.answers.lock().unwrap().insert(self.answer);
  }

  fn ask(&mut self, guardian: Guardian, passes_boundary: bool, valid_name: bool) {
    let name = if valid_name { NAME } else { "not a name" };
    let boundary = passes_boundary.then(|| boundary_for(Place::OnPassedBoundary));
    let setup = self.setup.clone();
    self.calls += 1;
    // Every second call takes the other constructor. With a boundary, that one panics where the
    // first returns an error. Without one, both return it.
    let is_fallible = self.calls.is_multiple_of(2);
    let started = panic::catch_unwind(AssertUnwindSafe(|| match guardian {
      | Guardian::Classic => Self::classic(name, boundary, setup, is_fallible).map(Self::look_at),
      | Guardian::TypedAlive => Self::typed(Behaviors::empty(), name, boundary, setup, is_fallible).map(Self::look_at),
      | Guardian::TypedStopped => {
        Self::typed(Behaviors::stopped(), name, boundary, setup, is_fallible).map(Self::look_at)
      },
    }));
    let refusal = match started {
      | Ok(Ok((place, seen))) => {
        (self.answer, self.place, self.seen) = (Answer::Created, place, seen);
        return;
      },
      | Ok(Err(refusal)) => refusal,
      | Err(_) if !passes_boundary => panic!("a constructor without a boundary panics"),
      | Err(panic) => *panic.downcast::<String>().expect("a constructor panics with a text"),
    };
    (self.answer, self.place, self.seen) = (Answer::of_refusal(&refusal), Place::Nowhere, 0);
  }

  fn classic(
    name: &str,
    boundary: Option<Arc<dyn ShardBoundary>>,
    setup: ActorSystemSetup,
    is_fallible: bool,
  ) -> StdResult<ClassicActorSystem, String> {
    match (boundary, is_fallible) {
      | (Some(boundary), true) => ClassicActorSystem::try_with_setup(name, boundary, setup),
      | (Some(boundary), false) => Ok(ClassicActorSystem::with_setup(name, boundary, setup)),
      | (None, true) => ClassicActorSystem::try_create_with_setup(name, setup),
      | (None, false) => ClassicActorSystem::create_with_setup(name, setup),
    }
    .map_err(|error| error.to_string())
  }

  fn typed(
    guardian: Behavior<()>,
    name: &str,
    boundary: Option<Arc<dyn ShardBoundary>>,
    setup: ActorSystemSetup,
    is_fallible: bool,
  ) -> StdResult<ActorSystem<()>, String> {
    match (boundary, is_fallible) {
      | (Some(boundary), true) => ActorSystem::try_with_setup(guardian, name, boundary, setup),
      | (Some(boundary), false) => Ok(ActorSystem::with_setup(guardian, name, boundary, setup)),
      | (None, true) => ActorSystem::try_create_with_setup(guardian, name, setup),
      | (None, false) => ActorSystem::create_with_setup_and_props(guardian, name, setup, Props::empty()),
    }
    .map_err(|error| error.to_string())
  }

  /// Returns where `system` runs and the dummy that it holds, and ends it.
  fn look_at(mut system: impl ClassicActorSystemProvider) -> (Place, i64) {
    let system = system.classic_system_mut();
    let key = system.shard_key();
    let place = BOUNDARIES
      .lock()
      .unwrap()
      .iter()
      .find_map(|(boundary, place)| (Arc::as_ptr(boundary).cast::<()>().addr() == key).then_some(*place))
      .expect("the replay made the boundary of the system");
    let seen = system.settings().setup().get::<Dummy>().map_or(0, |dummy| dummy.0);
    drop(system.terminate_and_run());
    (place, seen)
  }

  fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
    let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
    Ok(T::deserialize(value.clone())?)
  }
}

impl ReplayDriver for Creation {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" | "initOneDefault" | "initTwoDefaults" => *self = Self::noting(&self.answers),
      | "withDummy" => self.change(self.setup.clone().with_setup(Dummy(Self::pick(step, "value")?))),
      | "withRuntime" | "mutantFirstRuntimeStays" => self.add_runtime(Self::pick(step, "runtime")?),
      | "fromSetups" => self.set_all(Self::pick(step, "value")?, Self::pick(step, "runtime")?),
      | "create" => {
        self.create(Self::pick(step, "guardian")?, Self::pick(step, "passesBoundary")?, Self::pick(step, "validName")?)
      },
      | "createFromSetup" => self.create(Self::pick(step, "guardian")?, false, true),
      | "mutantBothAccepted" => self.create(Guardian::Classic, true, true),
      | "mutantBoundaryUsedAgain" | "mutantAnyDefault" => self.create(Guardian::Classic, false, true),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Creation {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Creation> for Observed {
  fn from_driver(caller: &Creation) -> Result<Self> {
    let held = (caller.setup.get::<BoundaryRuntimeSetup>().is_some(), caller.setup.get::<FreshBoundaries>().is_some());
    Ok(Self {
      defaults: DEFAULT_RUNTIMES.len(),
      dummy: caller.setup.get::<Dummy>().map_or(0, |dummy| dummy.0),
      runtime: match held {
        | (false, false) => Brought::Nothing,
        | (true, false) => Brought::Boundary,
        | (false, true) => Brought::Own,
        | (true, true) => return Err(io::Error::other("the set holds two runtimes").into()),
      },
      answer: caller.answer,
      place: caller.place,
      seen: caller.seen,
    })
  }
}
