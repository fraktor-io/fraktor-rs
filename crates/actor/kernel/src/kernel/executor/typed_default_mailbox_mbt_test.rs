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

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::dispatch_settings::MailboxKind;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::dispatch::DispatcherConfig;
use crate::kernel::dispatch::DispatcherKind;
use crate::kernel::dispatch::Dispatchers;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::assert_rejects_run_mutants;
use crate::kernel::tests::named_mbt_config;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::RunMutant;
use alloc::{string::String, vec, vec::Vec};
use core::result;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::Deserialize;
use spin::Mutex;
use std::io;

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/typed_default_mailbox_boundary.qnt";
const SEED: &str = "0x139";
const TYPED_DEFAULT: &str = "pekko.actor.typed.default-mailbox";
const BALANCING_ID: &str = "balancing";

#[derive(Default, Debug, Deserialize, PartialEq, Eq, Clone)]
#[serde(rename_all = "camelCase")]
struct Observation {
  accepted: bool,
  bounded: bool,
  received: Vec<i32>,
  overflow: Vec<i32>,
}

struct Recorder(Arc<Mutex<Observation>>);

impl Actor for Recorder {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    self.0.lock().received.push(*message.downcast_ref::<i32>().unwrap());
    Ok(())
  }
}

#[derive(Default)]
struct Replay {
  system: Option<ActorSystem>,
  actor: Option<ActorRef>,
  observed: Arc<Mutex<Observation>>,
}

impl Replay {
  fn select(&mut self, balancing: bool, mailbox: Option<&str>, override_typed_default: bool, bounded: bool) {
    let mut settings = DispatchSettings::new();
    if override_typed_default {
      settings.set_mailbox_kind(TYPED_DEFAULT, MailboxKind::Unbounded);
    }
    let dispatchers = if balancing {
      Dispatchers::new(vec![DispatcherConfig { id: String::from(BALANCING_ID), kind: DispatcherKind::Balancing }])
    } else {
      Dispatchers::default()
    };
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("TypedDefaultMailbox", Arc::new(ChannelBoundary::new()), setup);
    let observed = self.observed.clone();
    let listener = system.function_ref("overflow", move |_: Option<&ActorRef>, message: Message| {
      if let Some(id) = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<i32>()) {
        observed.lock().overflow.push(*id);
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

    let observed = self.observed.clone();
    let mut props = Props::new(move || Recorder(observed.clone()));
    if balancing {
      props = props.with_dispatcher(BALANCING_ID);
    }
    if let Some(name) = mailbox {
      props = props.with_mailbox(name);
    }
    match system.actor_of_named(props, "candidate") {
      | Ok(actor) => {
        self.observed.lock().accepted = true;
        self.observed.lock().bounded = bounded;
        self.actor = Some(actor);
      },
      | Err(ActorCreationError::Configuration(_)) => {
        self.observed.lock().accepted = false;
        self.observed.lock().bounded = bounded;
        self.actor = None;
      },
      | Err(error) => panic!("unexpected creation error: {error}"),
    }
    self.system = Some(system);
  }

  fn deliver(&mut self) {
    let Some(actor) = self.actor.clone() else {
      return;
    };
    let system = self.system.as_mut().unwrap();
    system.run_until_idle();
    actor.tell(1i32, actor.no_sender());
    actor.tell(2i32, actor.no_sender());
    system.run_until_idle();
  }
}

impl ReplayDriver for Replay {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "TypedDefaultNormal" => self.select(false, Some(TYPED_DEFAULT), false, false),
      | "TypedDefaultBalancing" => self.select(true, Some(TYPED_DEFAULT), false, false),
      | "TypedExplicitUnboundedBalancing" => self.select(true, Some("unbounded"), false, false),
      | "TypedExplicitBoundedBalancing" => self.select(true, Some("bounded-capacity:1"), false, true),
      | "TypedOverrideUnboundedBalancing" => self.select(true, Some(TYPED_DEFAULT), true, false),
      | "ClassicDefaultBalancing" => self.select(true, None, false, false),
      | "Deliver" => self.deliver(),
      | _ => return Err(io::Error::other("unknown typed default mailbox command").into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Observation {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observed.lock().clone())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_default_mailbox_matches_quint_spec() {
  for run in [
    "typedDefaultNormalTest",
    "typedDefaultBalancingTest",
    "typedExplicitUnboundedBalancingTest",
    "typedExplicitBoundedBalancingTest",
    "typedOverrideUnboundedBalancingTest",
    "classicDefaultBalancingTest",
  ] {
    {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_mbt_config(SPEC, run, SEED)), Replay::default())
      } else {
        run_test(Replay::default(), named_mbt_config(SPEC, run, SEED))
      }
    }
    .unwrap();
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_default_mailbox_rejects_each_mutant() {
  assert_rejects_run_mutants::<Replay>(
    SPEC,
    SEED,
    &[
      RunMutant {
        name: "typed-default-allows-balancing",
        from: ".then(selectCase(TypedDefaultBalancing, false, false))",
        to: ".then(selectCase(TypedDefaultBalancing, true, false))",
        run: "typedDefaultBalancingTest",
        at: "TypedDefaultBalancing",
        differs: |model, rust| model.accepted != rust.accepted,
      },
      RunMutant {
        name: "classic-default-rejects-balancing",
        from: ".then(selectCase(ClassicDefaultBalancing, true, false))",
        to: ".then(selectCase(ClassicDefaultBalancing, false, false))",
        run: "classicDefaultBalancingTest",
        at: "ClassicDefaultBalancing",
        differs: |model, rust| model.accepted != rust.accepted,
      },
      RunMutant {
        name: "explicit-unbounded-rejects-balancing",
        from: ".then(selectCase(TypedExplicitUnboundedBalancing, true, false))",
        to: ".then(selectCase(TypedExplicitUnboundedBalancing, false, false))",
        run: "typedExplicitUnboundedBalancingTest",
        at: "TypedExplicitUnboundedBalancing",
        differs: |model, rust| model.accepted != rust.accepted,
      },
      RunMutant {
        name: "override-unbounded-rejects-balancing",
        from: ".then(selectCase(TypedOverrideUnboundedBalancing, true, false))",
        to: ".then(selectCase(TypedOverrideUnboundedBalancing, false, false))",
        run: "typedOverrideUnboundedBalancingTest",
        at: "TypedOverrideUnboundedBalancing",
        differs: |model, rust| model.accepted != rust.accepted,
      },
      RunMutant {
        name: "the-actor-bounds-the-shared-queue",
        from: "if (not(accepted)) [] else [1, 2]",
        to: "if (not(accepted)) [] else if (bounded) [1] else [1, 2]",
        run: "typedExplicitBoundedBalancingTest",
        at: "Deliver",
        differs: |model, rust| model.received != rust.received,
      },
    ],
    Replay::default,
  );
}
