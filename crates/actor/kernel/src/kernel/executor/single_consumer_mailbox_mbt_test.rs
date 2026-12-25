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

use super::{BOUNDED, UNBOUNDED};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    dispatch_settings::{
      CapacityLimit, DispatchSettings, MailboxDefinition, MailboxRequirement, MailboxSemantics, PushTimeout,
    },
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
  sync::Arc,
  tests::{assert_rejects_run_mutants, named_mbt_config, ChannelBoundary, RunMutant},
};
use alloc::{vec, vec::Vec};
use core::result;
use fraktor_actor_port::executor::ExecutorSettings;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::Deserialize;
use spin::Mutex;
use std::io;

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/single_consumer_mailbox_boundary.qnt";
const SEED: &str = "0x60";

#[derive(Default, Debug, Deserialize, PartialEq, Eq, Clone)]
#[serde(rename_all = "camelCase")]
struct Observation {
  bounded: bool,
  accepts_unbounded: bool,
  accepts_bounded: bool,
  rejects_sharing: bool,
  received: Vec<i32>,
  overflow: Vec<i32>,
  stopped: Vec<bool>,
}

struct Recorder(Arc<Mutex<Observation>>);

impl Actor for Recorder {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    self.0.lock().received.push(*message.downcast_ref::<i32>().unwrap());
    Ok(())
  }
}

struct Peer(u8);

impl Actor for Peer {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, _: Message) -> result::Result<(), ActorError> {
    ctx.sender().tell((), ctx.self_ref());
    self.0 -= 1;
    if self.0 == 0 {
      ctx.stop(&ctx.self_ref());
    }
    Ok(())
  }
}

#[derive(Default)]
struct Replay {
  system: Option<ActorSystem>,
  observed: Arc<Mutex<Observation>>,
}

impl Replay {
  fn configure(&mut self, name: &str) {
    let mut settings = DispatchSettings::new();
    let kind = DispatchSettings::builtin_mailbox_kind(name).unwrap();
    settings
      .define_dispatcher("one", MailboxDefinition::bounded(1, 0))
      .set_dispatcher_mailbox_kind("one", kind.clone())
      .set_dispatcher_executor_settings("one", ExecutorSettings::empty().with_throughput(1));
    let dispatcher = settings.dispatcher_mailbox_kind("one", CapacityLimit::from_count(1));
    let requirement = settings.dispatcher_mailbox_requirement("one", true).unwrap();
    let shared =
      settings.select_mailbox(None, dispatcher, None, requirement, CapacityLimit::from_count(1), PushTimeout::DEFAULT);
    self.observed.lock().rejects_sharing = shared.is_err();
    self.observed.lock().bounded = kind.is_bounded_builtin();
    self.observed.lock().accepts_unbounded =
      kind.semantics().satisfies(&MailboxRequirement::Semantics(MailboxSemantics::Unbounded));
    self.observed.lock().accepts_bounded =
      kind.semantics().satisfies(&MailboxRequirement::Semantics(MailboxSemantics::Bounded));
    drop(shared);
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("PrivateQueue", Arc::new(ChannelBoundary::new()), setup);
    let observed = self.observed.clone();
    let listener = system.function_ref("overflow", move |_: Option<&ActorRef>, message: Message| {
      if let Some(id) = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<i32>()) {
        observed.lock().overflow.push(*id);
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
    self.system = Some(system);
  }

  fn burst(&mut self) {
    let system = self.system.as_mut().unwrap();
    let observed = self.observed.clone();
    let actor = system.actor_of(Props::new(move || Recorder(observed.clone())).with_dispatcher("one"));
    system.run_until_idle();
    actor.tell(1i32, actor.no_sender());
    actor.tell(2i32, actor.no_sender());
    system.run_until_idle();
  }

  fn ping(&mut self) {
    let system = self.system.as_mut().unwrap();
    let props = Props::new(|| Peer(2)).with_dispatcher("one");
    let a = system.actor_of(props.clone());
    let b = system.actor_of(props);
    a.tell((), b.clone());
    system.run_until_idle();
    self.observed.lock().stopped = vec![a.is_terminated(), b.is_terminated()];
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
      | "Bounded" => self.configure(BOUNDED),
      | "Unbounded" => self.configure(UNBOUNDED),
      | "Burst" => self.burst(),
      | "Ping" => self.ping(),
      | _ => return Err(io::Error::other("unknown mailbox command").into()),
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
fn single_consumer_matches_quint_spec() {
  for run in ["boundedTest", "unboundedTest"] {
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
fn single_consumer_rejects_each_mutant() {
  assert_rejects_run_mutants::<Replay>(
    SPEC,
    SEED,
    &[
      RunMutant {
        name: "missing-unbounded-marker",
        from: "acceptsUnbounded' = not(limit)",
        to: "acceptsUnbounded' = false",
        run: "unboundedTest",
        at: "Unbounded",
        differs: |model, rust| model.accepts_unbounded != rust.accepts_unbounded,
      },
      RunMutant {
        name: "unbounded-capacity",
        from: "bounded' = limit,",
        to: "bounded' = false,",
        run: "boundedTest",
        at: "Bounded",
        differs: |model, rust| model.bounded != rust.bounded,
      },
      RunMutant {
        name: "sharing",
        from: "rejectsSharing' = not(limit)",
        to: "rejectsSharing' = true",
        run: "boundedTest",
        at: "Bounded",
        differs: |model, rust| model.rejects_sharing != rust.rejects_sharing,
      },
      RunMutant {
        name: "lost-overflow",
        from: "if (bounded) [2] else []",
        to: "[]",
        run: "boundedTest",
        at: "Burst",
        differs: |model, rust| model.overflow != rust.overflow,
      },
      RunMutant {
        name: "reverse",
        from: "else [1, 2]",
        to: "else [2, 1]",
        run: "unboundedTest",
        at: "Burst",
        differs: |model, rust| model.received != rust.received,
      },
      RunMutant {
        name: "peer-running",
        from: "stopped' = [true, true]",
        to: "stopped' = [true, false]",
        run: "unboundedTest",
        at: "Ping",
        differs: |model, rust| model.stopped != rust.stopped,
      },
    ],
    Replay::default,
  );
}
