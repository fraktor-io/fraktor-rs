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

//! One setup of the kernel whose values panic as they are dropped, and the system that starts with
//! it (#4028).

use std::collections::BTreeSet;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{CustomRouterRegistry, DeploymentSection};
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, ProviderSelection};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::CustomRouterConfig;
use fraktor_actor_kernel::kernel::serialization::setup::SerializationSetup;
use fraktor_actor_kernel::kernel::serialization::NullSerializer;
use serde::Deserialize;

use super::panicking_value::{Drops, PanickingValue};

const POOL: &str = "pool-dispatcher";
const CALLER: &str = "caller-dispatcher";

/// The kind of a setup.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub enum Kind {
  Bootstrap,
  Prerequisites,
  Serialization,
  DispatcherTable,
  RouterNames,
  Loggers,
}

/// A call of a builder method.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub enum Call {
  GiveContext,
  GiveProvider,
  /// Selects a provider without a factory in the place of one with a factory.
  SelectOtherProvider,
  GiveLocks,
  NameSerializer,
  /// Combines the setup with a later one, which has a serializer of the same name.
  MergeLater,
  RegisterExecutor,
  InterceptPool,
  InterceptCaller,
  /// Gives an interceptor for a dispatcher that the table does not have.
  InterceptUnknown,
  NameOneRouter,
  NameOtherRouter,
  /// Gives a list of two loggers.
  ListLoggers,
}

/// Where a setup is in its life.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub enum Phase {
  Unmade,
  Building,
  Running,
  /// Its owner has lost it without a system.
  Unused,
  /// Its owner has panicked.
  Unwound,
  /// The system that held it was dropped.
  SystemGone,
}

/// The panic of the owner of a setup.
struct OwnPanic;

/// A setup under construction.
enum Made {
  Bootstrap(BootstrapSetup),
  Prerequisites(DispatcherPrerequisites),
  Serialization(SerializationSetup),
  DispatcherTable(Dispatchers),
  RouterNames(CustomRouterRegistry),
  Loggers(LoggersSetup),
}

impl Made {
  fn new(kind: Kind, values: &mut Values) -> Self {
    match kind {
      | Kind::Bootstrap => Self::Bootstrap(BootstrapSetup::new()),
      | Kind::Prerequisites => Self::Prerequisites(DispatcherPrerequisites::new(values.shared())),
      | Kind::Serialization => Self::Serialization(creator(values.next())),
      | Kind::DispatcherTable => {
        let caller = DispatcherConfig { id: CALLER.to_string(), kind: DispatcherKind::CallingThread };
        Self::DispatcherTable(Dispatchers::new(vec![caller]))
      },
      | Kind::RouterNames => Self::RouterNames(CustomRouterRegistry::new()),
      | Kind::Loggers => Self::Loggers(LoggersSetup::defaults()),
    }
  }

  fn called(self, call: Call, values: &mut Values) -> Self {
    match (self, call) {
      | (Self::Bootstrap(setup), Call::GiveContext) => {
        Self::Bootstrap(setup.with_default_execution_context(values.shared()))
      },
      | (Self::Bootstrap(setup), Call::GiveProvider) => {
        Self::Bootstrap(setup.with_actor_ref_provider_factory(ProviderSelection::Remote, values.shared()))
      },
      | (Self::Bootstrap(setup), Call::SelectOtherProvider) => {
        Self::Bootstrap(setup.with_actor_ref_provider(ProviderSelection::Local))
      },
      | (Self::Prerequisites(setup), Call::GiveLocks) => Self::Prerequisites(setup.with_lock_factory(values.shared())),
      | (Self::Serialization(setup), Call::NameSerializer) => Self::Serialization(named(setup, values.next())),
      | (Self::Serialization(setup), Call::MergeLater) => {
        let later = creator(values.next());
        Self::Serialization(setup.then(named(later, values.next())))
      },
      | (Self::DispatcherTable(setup), Call::RegisterExecutor) => {
        Self::DispatcherTable(setup.with_executor(POOL, values.shared(), Throughput::new(1)))
      },
      | (Self::DispatcherTable(setup), Call::InterceptPool) => {
        Self::DispatcherTable(setup.with_interceptor(POOL, values.shared()))
      },
      | (Self::DispatcherTable(setup), Call::InterceptCaller) => {
        Self::DispatcherTable(setup.with_interceptor(CALLER, values.shared()))
      },
      | (Self::DispatcherTable(setup), Call::InterceptUnknown) => {
        Self::DispatcherTable(setup.with_interceptor("unknown-dispatcher", values.shared()))
      },
      | (Self::RouterNames(names), Call::NameOneRouter) => Self::RouterNames(router(names, "one", values.next())),
      | (Self::RouterNames(names), Call::NameOtherRouter) => Self::RouterNames(router(names, "other", values.next())),
      | (Self::Loggers(setup), Call::ListLoggers) => {
        Self::Loggers(setup.with_loggers(vec![values.next().into_logger(), values.next().into_logger()]))
      },
      | (_, call) => panic!("the setup has no builder method for {call:?}"),
    }
  }

  /// Starts a system with this setup on top of `platform`.
  fn start(self, platform: ActorSystemSetup) -> ActorSystem {
    let setup = match self {
      | Self::Bootstrap(setup) => platform.with_setup(setup),
      | Self::Prerequisites(setup) => platform.with_setup(setup),
      | Self::Serialization(setup) => platform.with_setup(setup),
      | Self::DispatcherTable(setup) => platform.with_setup(setup),
      | Self::Loggers(setup) => platform.with_setup(setup),
      | Self::RouterNames(_) => panic!("no system starts with the names of the routers"),
    };
    ActorSystem::with_setup("SetupFieldsDrop", Arc::new(ChannelBoundary::new()), setup)
  }
}

/// A `SerializationSetup` whose function owns `value`.
fn creator(value: PanickingValue) -> SerializationSetup {
  SerializationSetup::new(move |_| {
    PanickingValue::stay(&value);
    Vec::new()
  })
}

/// Adds the factory of a serializer, which owns `value`.
fn named(setup: SerializationSetup, value: PanickingValue) -> SerializationSetup {
  setup.with_named_factory("serializer", move |_| {
    PanickingValue::stay(&value);
    Arc::new(NullSerializer)
  })
}

/// Adds the factory of the router `name`, which owns `value`.
fn router(names: CustomRouterRegistry, name: &str, value: PanickingValue) -> CustomRouterRegistry {
  names.with_router(name, move |_: &DeploymentSection| -> Result<Arc<dyn CustomRouterConfig>, ActorError> {
    PanickingValue::stay(&value);
    Err(ActorError::message("no router"))
  })
}

/// Makes the values of the user, which it numbers from 1.
#[derive(Default)]
struct Values {
  made: usize,
  drops: Drops,
}

impl Values {
  fn next(&mut self) -> PanickingValue {
    self.made += 1;
    PanickingValue::new(self.made, &self.drops)
  }

  fn shared(&mut self) -> Arc<PanickingValue> {
    Arc::new(self.next())
  }
}

/// Counts what it receives.
struct Counter(Arc<AtomicUsize>);

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
}

/// A system beside the setup, which has nothing to do with it.
struct Bystander {
  system: ActorSystem,
  counter: ActorRef,
  received: Arc<AtomicUsize>,
}

impl Bystander {
  fn new() -> Self {
    let received = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&received);
    let mut system = ActorSystem::new("Bystander", Arc::new(ChannelBoundary::new()));
    let counter = system.actor_of(Props::new(move || Counter(Arc::clone(&counted))));
    system.run_until_idle();
    Self { system, counter, received }
  }

  /// Returns whether an actor of the system still receives a message.
  fn runs(&mut self) -> bool {
    let before = self.received.load(Ordering::Relaxed);
    self.counter.tell((), self.counter.no_sender());
    self.system.run_until_idle();
    self.received.load(Ordering::Relaxed) == before + 1
  }
}

/// The owner of a setup, and what it sees.
pub struct Stage {
  platform: ActorSystemSetup,
  phase: Phase,
  setup: Option<Made>,
  system: Option<ActorSystem>,
  bystander: Bystander,
  values: Values,
  caller_panics: usize,
  own_panics: usize,
}

impl Stage {
  /// Nobody has made a setup yet. The system will start with it on top of `platform`.
  pub fn new(platform: ActorSystemSetup) -> Self {
    Self {
      platform,
      phase: Phase::Unmade,
      setup: None,
      system: None,
      bystander: Bystander::new(),
      values: Values::default(),
      caller_panics: 0,
      own_panics: 0,
    }
  }

  /// Runs `body` as the owner of the setup does, and notes the panic that comes back.
  fn guarded<R>(&mut self, body: impl FnOnce(&mut Values) -> R) -> Option<R> {
    let values = &mut self.values;
    match catch_unwind(AssertUnwindSafe(|| body(values))) {
      | Ok(result) => return Some(result),
      | Err(payload) if payload.is::<OwnPanic>() => self.own_panics += 1,
      | Err(_) => self.caller_panics += 1,
    }
    None
  }

  fn take_setup(&mut self) -> Made {
    self.setup.take().expect("the owner has the setup")
  }

  pub fn make(&mut self, kind: Kind) {
    self.setup = self.guarded(|values| Made::new(kind, values));
    self.phase = Phase::Building;
  }

  /// Calls a builder method. Its owner loses the setup if the method panics.
  pub fn call(&mut self, call: Call) {
    let setup = self.take_setup();
    self.setup = self.guarded(|values| setup.called(call, values));
    if self.setup.is_none() {
      self.phase = Phase::Unused;
    }
  }

  pub fn start(&mut self) {
    let (setup, platform) = (self.take_setup(), self.platform.clone());
    self.system = self.guarded(|_| setup.start(platform));
    self.phase = Phase::Running;
  }

  /// Brings the setup to its end.
  pub fn end(&mut self, end: Phase) {
    match end {
      | Phase::Unused => {
        let setup = self.take_setup();
        self.guarded(|_| drop(setup));
      },
      | Phase::Unwound => {
        let setup = self.take_setup();
        self.guarded(|_| {
          let _held = setup;
          panic_any(OwnPanic)
        });
      },
      | Phase::SystemGone => {
        let system = self.system.take();
        self.guarded(|_| drop(system));
      },
      | other => panic!("{other:?} is no end of a setup"),
    }
    self.phase = end;
  }

  pub fn phase(&self) -> Phase {
    self.phase
  }

  /// The numbers of the values that are gone. A thread of the system may drop the last ones.
  pub fn dropped(&self) -> BTreeSet<usize> {
    let all_go = matches!(self.phase, Phase::Unused | Phase::Unwound | Phase::SystemGone);
    self.values.drops.after(if all_go { self.values.made } else { 0 }).into_iter().collect()
  }

  /// How many drops failed the owner of the setup.
  pub fn caller_panics(&self) -> usize {
    self.caller_panics
  }

  /// How many panics of its own the owner got back.
  pub fn own_panics(&self) -> usize {
    self.own_panics
  }

  /// Returns whether a system beside the setup still works.
  pub fn others_run(&mut self) -> bool {
    self.bystander.runs()
  }
}
