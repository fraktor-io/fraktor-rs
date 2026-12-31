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

//! Replays `receptionist_setup_contract.qnt` on running systems (#2502).
//!
//! A system of the typed constructors stands for a loaded one, and a classic system that did not select
//! `Receptionist::preparation` for an unloaded one. The supplied receptionist is a probe. For a creation
//! that takes time, the factory waits on the thread of the first caller, and others call from threads of
//! their own.

use std::{
  io,
  panic::{self, AssertUnwindSafe},
  result,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex, Weak,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem as ClassicActorSystem, extension::ExtensionError, setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::{classic::ClassicActorSystemOps, PropsAdapter},
  behavior::Behaviors,
  props::Props,
  receptionist::{Receptionist, ReceptionistCommand, ReceptionistSetup, ServiceKey},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{test_probe::TestProbe, TestKitSettings};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/receptionist_setup_contract.qnt";
const SAMPLES: usize = 200;
const STEPS: usize = 10;
const SYSTEM: &str = "ReceptionistSetupReplay";
const FACTORY_ERROR: &str = "TestException";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum SetupKind {
  #[default]
  NoSetup,
  SuppliesActor,
  FailsToCreate,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum SystemPhase {
  #[default]
  Unstarted,
  Running,
  StartFailed,
  Ended,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Kept {
  #[default]
  Absent,
  InCreation,
  SuppliedActor,
  LocalActor,
  CreationFailed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Outcome {
  #[default]
  NoAnswer,
  FromSetup,
  FromLocal,
  FactoryError,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  system: SystemPhase,
  setup: SetupKind,
  receptionist: Kept,
  factory_calls: usize,
  local_runs: bool,
  waiting: usize,
  registered: usize,
  answer: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "Variables")]
struct Observed {
  #[serde(flatten)]
  seen: Seen,
}

#[derive(Deserialize)]
struct Variables {
  state: Seen,
}

impl From<Variables> for Observed {
  fn from(variables: Variables) -> Self {
    Self { seen: variables.state }
  }
}

/// Holds the next call of the factory until the test lets it go.
struct Hold {
  entered: Sender<()>,
  release: Receiver<()>,
}

/// What the factory of the setup shares with the replay.
#[derive(Default)]
struct Factory {
  calls: AtomicUsize,
  hold: Mutex<Option<Hold>>,
  probe: Mutex<Option<TestProbe<ReceptionistCommand>>>,
}

impl Factory {
  fn setup(self: &Arc<Self>, kind: SetupKind) -> ActorSystemSetup {
    let factory = Arc::clone(self);
    let create = move |system: &ActorSystem<_>| {
      factory.calls.fetch_add(1, Ordering::SeqCst);
      let hold = factory.hold.lock().expect("no panic holds it").take();
      if let Some(hold) = hold {
        hold.entered.send(()).expect("the replay waits for the factory");
        // The replay drops its end when a walk stops here.
        match hold.release.recv() {
          | Ok(()) | Err(_) => {},
        }
      }
      if kind == SetupKind::FailsToCreate {
        return Err(ExtensionError::new(FACTORY_ERROR, "no receptionist"));
      }
      let probe = TestProbe::new(system);
      let receptionist = Receptionist::new(probe.actor_ref().clone());
      drop(factory.probe.lock().expect("no panic holds it").replace(probe));
      Ok(receptionist)
    };
    match kind {
      | SetupKind::NoSetup => ActorSystemSetup::empty(),
      | _ => ActorSystemSetup::empty().with_setup(ReceptionistSetup::new(create)),
    }
  }

  fn supplied(&self) -> Option<ActorRef<ReceptionistCommand>> {
    self.probe.lock().expect("no panic holds it").as_ref().map(|probe| probe.actor_ref().clone())
  }
}

type Access = result::Result<Arc<Receptionist>, String>;

fn access(system: &ClassicActorSystem) -> Access {
  panic::catch_unwind(AssertUnwindSafe(|| Receptionist::get(system)))
    .map_err(|payload| *payload.downcast::<String>().expect("the failure is a text"))
}

enum Subject {
  Loaded(Box<ActorSystem<()>>),
  Unloaded(Arc<ClassicActorSystem>),
}

impl Subject {
  fn classic(&self) -> &ClassicActorSystem {
    match self {
      | Self::Loaded(system) => system.classic(),
      | Self::Unloaded(system) => system,
    }
  }

  fn close(&mut self) {
    match self {
      | Self::Loaded(system) => system.close(),
      | Self::Unloaded(system) => Arc::get_mut(system).expect("no caller is left").close(),
    }
    .expect("the system ends");
  }
}

/// The callers of a creation that has not ended, the first of them in the factory.
struct Creation {
  release: Sender<()>,
  callers: Vec<JoinHandle<Access>>,
}

#[derive(Default)]
struct Run {
  setup: SetupKind,
  factory: Arc<Factory>,
  subject: Option<Subject>,
  start_failed: bool,
  creation: Option<Creation>,
  extension: Weak<Receptionist>,
  failed: bool,
  registered: usize,
  /// How many actors have asked for the receptionist.
  asked: usize,
  answer: Outcome,
}

impl Run {
  fn load(setup: SetupKind) -> Self {
    let mut run = Self::default();
    run.setup = setup;
    let boundary = Arc::new(ChannelBoundary::new());
    match ActorSystem::try_with_setup(Behaviors::empty(), SYSTEM, boundary, run.factory.setup(setup)) {
      | Ok(system) => {
        run.subject = Some(Subject::Loaded(Box::new(system)));
        run.access();
      },
      | Err(error) => {
        assert_eq!(error.cause_name(), FACTORY_ERROR, "the constructor returns the error of the factory");
        run.start_failed = true;
        run.answer = Outcome::FactoryError;
      },
    }
    run
  }

  fn unloaded(setup: SetupKind) -> Self {
    let mut run = Self::default();
    run.setup = setup;
    let boundary = Arc::new(ChannelBoundary::new());
    let system = ClassicActorSystem::with_setup(SYSTEM, boundary, run.factory.setup(setup));
    run.subject = Some(Subject::Unloaded(Arc::new(system)));
    run
  }

  fn classic(&self) -> &ClassicActorSystem {
    self.subject.as_ref().expect("the system runs").classic()
  }

  /// The first access of an unloaded system comes from an actor that `PropsAdapter` starts alone, so that
  /// the context of the actor makes the typed adapter (`ActorContextAdapter.scala:65`).
  fn access(&mut self) {
    let from_actor = matches!(self.subject, Some(Subject::Unloaded(_))).then(|| self.access_from_an_actor());
    let access = access(self.classic());
    if let Some(from_actor) = from_actor {
      let outside = access.as_ref().map(|receptionist| receptionist.actor_ref().clone()).map_err(Clone::clone);
      assert_eq!(from_actor, outside, "the actor and the outside caller get the same answer");
    }
    self.keep(access);
  }

  fn access_from_an_actor(&mut self) -> result::Result<ActorRef<ReceptionistCommand>, String> {
    let (tell, told) = mpsc::channel();
    let asks = Behaviors::setup(move |context| {
      let answer = panic::catch_unwind(AssertUnwindSafe(|| context.system().receptionist()));
      tell.send(answer.map_err(|payload| *payload.downcast::<String>().expect("a text"))).expect("the replay listens");
      Behaviors::stopped::<()>()
    });
    let props = PropsAdapter::props(asks, &Props::empty());
    let name = format!("asks-{}", self.asked);
    let Some(Subject::Unloaded(system)) = &mut self.subject else { panic!("only an unloaded system creates late") };
    let system = Arc::get_mut(system).expect("no caller is left");
    let _actor = system.actor_of_named(props, name.as_str()).expect("the actor starts");
    system.run_until_idle();
    self.asked += 1;
    told.recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(10))).expect("the actor answers")
  }

  fn keep(&mut self, access: Access) {
    self.answer = match access {
      | Ok(receptionist) => {
        self.extension = Arc::downgrade(&receptionist);
        let supplied = self.factory.supplied().is_some_and(|actor| receptionist.actor_ref() == &actor);
        if supplied {
          Outcome::FromSetup
        } else {
          assert_eq!(receptionist.actor_ref().path().name(), "localReceptionist");
          Outcome::FromLocal
        }
      },
      | Err(message) => {
        assert!(message.starts_with(FACTORY_ERROR), "{message}");
        self.failed = true;
        Outcome::FactoryError
      },
    };
  }

  fn call(&self) -> JoinHandle<Access> {
    let Some(Subject::Unloaded(system)) = &self.subject else { panic!("only an unloaded system creates late") };
    let system = Arc::clone(system);
    thread::spawn(move || access(&system))
  }

  fn begin(&mut self) {
    let (entered, entering) = mpsc::channel();
    let (release, released) = mpsc::channel();
    drop(self.factory.hold.lock().expect("no panic holds it").replace(Hold { entered, release: released }));
    let callers = vec![self.call()];
    let limit = TestKitSettings::new().dilated(Duration::from_secs(10));
    entering.recv_timeout(limit).expect("the first caller reaches the factory");
    self.creation = Some(Creation { release, callers });
  }

  fn join(&mut self) {
    let caller = self.call();
    self.creation.as_mut().expect("a creation runs").callers.push(caller);
  }

  /// Lets the factory go on, and takes the answers of all callers, which must agree.
  fn finish(&mut self) {
    let Creation { release, callers } = self.creation.take().expect("a creation runs");
    release.send(()).expect("the factory waits");
    let answers: Vec<_> = callers
      .into_iter()
      .map(|caller| {
        self.keep(caller.join().expect("the caller returns"));
        self.answer
      })
      .collect();
    assert!(answers.iter().all(|answer| *answer == answers[0]), "the callers got {answers:?}");
  }

  /// An actor registers itself through its context, and the probe receives the command.
  fn register(&mut self) {
    let key = ServiceKey::<()>::new("service");
    let itself = key.clone();
    let service = Behaviors::setup(move |context| {
      context.system().receptionist().tell(Receptionist::register(&itself, context.self_ref()));
      Behaviors::empty::<()>()
    });
    let typed = self.classic().to_typed().expect("the system has a typed view");
    let service = typed.system_actor_of(service, &format!("service-{}", self.registered)).expect("the actor starts");
    let probe = self.factory.probe.lock().expect("no panic holds it");
    probe.as_ref().expect("the setup supplied it").expect_message(Receptionist::register(&key, service));
    drop(probe);
    self.registered += 1;
  }

  fn end(&mut self) {
    self.subject.take().expect("the system runs").close();
  }

  fn observe(&self) -> Seen {
    let system = match &self.subject {
      | Some(_) => SystemPhase::Running,
      | None if self.start_failed => SystemPhase::StartFailed,
      | None => SystemPhase::Ended,
    };
    let local_runs = self.subject.as_ref().is_some_and(|subject| {
      let path = subject.classic().system_guardian().path().with_child("localReceptionist");
      !subject.classic().resolve_actor_ref(&path).is_terminated()
    });
    let receptionist = match self.extension.upgrade() {
      | Some(_) if self.answer == Outcome::FromSetup => Kept::SuppliedActor,
      | Some(_) => Kept::LocalActor,
      | None if self.creation.is_some() => Kept::InCreation,
      | None if self.failed && self.subject.is_some() => Kept::CreationFailed,
      | None => Kept::Absent,
    };
    let callers = self.creation.as_ref().map_or(&[][..], |creation| &creation.callers);
    Seen {
      system,
      setup: self.setup,
      receptionist,
      factory_calls: self.factory.calls.load(Ordering::SeqCst),
      local_runs,
      // The first caller is in the factory.
      waiting: callers.iter().skip(1).filter(|caller| !caller.is_finished()).count(),
      registered: self.registered,
      answer: self.answer,
    }
  }
}

impl Drop for Run {
  fn drop(&mut self) {
    if self.creation.is_some() {
      self.finish();
    }
    if let Some(mut subject) = self.subject.take() {
      subject.close();
    }
  }
}

/// Starts a system with a setup.
type Start = fn(SetupKind) -> Run;

#[derive(Default)]
struct Replacement {
  run: Option<Run>,
}

impl ReplayDriver for Replacement {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let start: Option<(Start, SetupKind)> = match step.action_taken() {
      | "init" => {
        self.run = None;
        return Ok(());
      },
      | "startLoadedPlain" => Some((Run::load, SetupKind::NoSetup)),
      | "startLoadedSupplied" => Some((Run::load, SetupKind::SuppliesActor)),
      | "startLoadedFailing" => Some((Run::load, SetupKind::FailsToCreate)),
      | "startUnloadedPlain" => Some((Run::unloaded, SetupKind::NoSetup)),
      | "startUnloadedSupplied" => Some((Run::unloaded, SetupKind::SuppliesActor)),
      | "startUnloadedFailing" => Some((Run::unloaded, SetupKind::FailsToCreate)),
      | _ => None,
    };
    if let Some((start, setup)) = start {
      self.run = Some(start(setup));
      return Ok(());
    }
    let run = self.run.as_mut().ok_or_else(|| io::Error::other("a walk starts a system first"))?;
    // A mutant does what the rule that it breaks is about.
    match step.action_taken() {
      | "access" | "mutantIgnoresSetup" | "mutantFallsBack" | "mutantRetriesFailure" => run.access(),
      | "beginAccess" => run.begin(),
      | "joinAccess" | "mutantCreatesTwice" => run.join(),
      | "finishAccess" => run.finish(),
      | "registerService" => run.register(),
      | "end" | "mutantOutlivesSystem" => run.end(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replacement {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replacement> for Observed {
  fn from_driver(driver: &Replacement) -> Result<Self> {
    Ok(Self { seen: driver.run.as_ref().map_or_else(Seen::default, Run::observe) })
  }
}

/// Replays the walks that take the steps of the action `step` of the spec.
fn replay(step: &str) -> Walks {
  let (recorder, walks) = Recorder::over(Replacement::default());
  let config = Config {
    test_name: format!("receptionist_setup_contract {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receptionist_setup_matches_quint_spec() {
  let expected = [
    "init",
    "startLoadedPlain",
    "startLoadedSupplied",
    "startLoadedFailing",
    "startUnloadedPlain",
    "startUnloadedSupplied",
    "startUnloadedFailing",
    "access",
    "beginAccess",
    "joinAccess",
    "finishAccess",
    "registerService",
    "end",
    "rest",
  ];
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the system diverges at {:?}", walks.divergences);
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the system at its own action, and only in the fields that it breaks.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receptionist_setup_rejects_each_mutant() {
  for (mutant, fields) in [
    // The setup wins over the default.
    ("mutantIgnoresSetup", &["answer", "factoryCalls", "localRuns", "receptionist"][..]),
    // A caller that meets the creation waits for it.
    ("mutantCreatesTwice", &["factoryCalls"]),
    // The error of the factory stays, and no other receptionist takes its place.
    ("mutantFallsBack", &["answer", "localRuns", "receptionist"]),
    ("mutantRetriesFailure", &["factoryCalls"]),
    // The end of the system releases the supplied receptionist.
    ("mutantOutlivesSystem", &["receptionist"]),
  ] {
    let walks = replay(&format!("{mutant}Step"));
    let fields = fields.iter().map(|field| (*field).to_owned()).collect();
    assert_eq!(walks.divergences, [(mutant.to_owned(), fields)].into(), "`{mutant}` must diverge on its own rule");
  }
}
