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

//! Replays `specs/event_bus_cleanup.qnt` against the actor bus and stream.
//! Checked against Pekko v2.0.0 for subscriber watches and unhandled-message forwarding.

use alloc::{format, string::ToString};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::super::{ActorEventBus, SharedMappings};
use super::mpsc;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::{logging::Debug, UnhandledMessage},
  event::{EventClass, EventStream},
  sync::{Arc, Weak},
  tests::{assert_rejects_run_mutants, run_mbt, ChannelBoundary, RunMutant},
};

use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/event_bus_cleanup_impl.qnt";
const SEED: &str = "0x889";
const DROPPED_ACTOR_BUS: &str = "droppedActorBusTest";
const FORWARDER_RELEASES_STREAM: &str = "forwarderReleasesStreamTest";

struct ActorBusFixture {
  bus: Option<ActorEventBus<()>>,
  _system: ActorSystem,
  classifier: ActorRef,
  subscriber: ActorRef,
  registration: Weak<SharedMappings>,
}

impl ActorBusFixture {
  fn new() -> Self {
    let mut system = ActorSystem::new("ActorBusCleanup", Arc::new(ChannelBoundary::new()));
    let subscriber = system.function_ref("subscriber", |_, _| {});
    let classifier = system.dead_letters();
    let bus = ActorEventBus::new(system.downgrade(), system.event_stream(), "bus", false, {
      let classifier = classifier.clone();
      move |_: &()| classifier.clone()
    });
    let registration = Arc::downgrade(&bus.mappings);
    Self { bus: Some(bus), _system: system, classifier, subscriber, registration }
  }

  fn register(&mut self) {
    let bus = self.bus.as_mut().expect("the trace owns the actor bus");
    assert!(bus.subscribe(self.subscriber.clone(), self.classifier.clone()));
  }

  fn registration_alive(&self) -> bool {
    self.registration.upgrade().is_some_and(|mappings| mappings.get().watches(&self.subscriber))
  }
}

struct StreamFixture {
  events: EventStream,
  system: ActorSystem,
}

struct World {
  actor: ActorBusFixture,
  stream: Option<StreamFixture>,
  stream_subscriber: Weak<mpsc::Sender<()>>,
  debug_events: mpsc::Receiver<()>,
  debug_deliveries: usize,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("StreamCleanup", Arc::new(ChannelBoundary::new()));
    let events = EventStream::new(system.downgrade(), false);
    let (sender, debug_events) = mpsc::channel();
    let sender = Arc::new(sender);
    let stream_subscriber = Arc::downgrade(&sender);
    let subscriber = system.function_ref("debugObserver", move |_, message| {
      if message.is::<Debug>() {
        sender.send(()).expect("the replay is recording debug events");
      }
    });
    assert!(events.subscribe(Some(subscriber), EventClass::of::<Debug>()));
    Self {
      actor: ActorBusFixture::new(),
      stream: Some(StreamFixture { events, system }),
      stream_subscriber,
      debug_events,
      debug_deliveries: 0,
    }
  }

  fn stream(&self) -> &StreamFixture {
    self.stream.as_ref().expect("the trace owns the stream and its system")
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "RegisterSubscriber" => self.actor.register(),
      | "DropActorBus" => self.actor.bus = None,
      | "StartForwarder" => self.stream().events.start_unhandled_message_forwarder(),
      | "PublishUnhandled" => {
        let stream = self.stream();
        let endpoint = stream.system.dead_letters();
        stream.events.publish(UnhandledMessage::new("unhandled", endpoint.clone(), endpoint));
      },
      | "DropStreamSystem" => self.stream = None,
      | other => return Err(io::Error::other(format!("unexpected event bus action `{other}`")).into()),
    }
    self.debug_deliveries = self.debug_events.try_iter().count();
    Ok(())
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  actor_registration_alive: bool,
  stream_subscriber_alive: bool,
  debug_deliveries: usize,
}

#[derive(Default)]
struct CleanupDriver(Option<World>);

impl ReplayDriver for CleanupDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig::from(quint_connect::Config { state: &["observed"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.0 = Some(World::new());
      return Ok(());
    }
    self.0.as_mut().expect("the trace initializes the world").step(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CleanupDriver {
  type State = Observation;

  fn config() -> quint_connect::Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<CleanupDriver> for Observation {
  fn from_driver(driver: &CleanupDriver) -> Result<Self> {
    let world = driver.0.as_ref().expect("the trace initializes the world");
    Ok(Self {
      actor_registration_alive: world.actor.registration_alive(),
      stream_subscriber_alive: world.stream_subscriber.upgrade().is_some(),
      debug_deliveries: world.debug_deliveries,
    })
  }
}

fn replay(test: &str) {
  let config = Config {
    test_name: test.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: test.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, CleanupDriver::default())
    } else {
      run_test(CleanupDriver::default(), config)
    }
  }
  .unwrap();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_bus_cleanup_matches_quint() {
  run_mbt("event_bus_cleanup", SPEC, None, SEED, 80, 20, CleanupDriver::default());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dropping_actor_bus_releases_registration() {
  replay(DROPPED_ACTOR_BUS);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dropping_stream_system_releases_forwarder_subscription_table() {
  replay(FORWARDER_RELEASES_STREAM);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_bus_cleanup_rejects_each_mutant() {
  assert_rejects_run_mutants(
    SPEC,
    SEED,
    &[
      RunMutant {
        name: "dropped-bus-keeps-registration",
        from: "owned: false, registered: false",
        to: "owned: false, registered: actorBus.registered",
        run: DROPPED_ACTOR_BUS,
        at: "DropActorBus",
        differs: |model: &Observation, rust| {
          model.actor_registration_alive
            && !rust.actor_registration_alive
            && model.stream_subscriber_alive == rust.stream_subscriber_alive
            && model.debug_deliveries == rust.debug_deliveries
        },
      },
      RunMutant {
        name: "forwarder-owns-stream-table",
        from: "pure val forwarderStrongRefs = 0",
        to: "pure val forwarderStrongRefs = 1",
        run: FORWARDER_RELEASES_STREAM,
        at: "DropStreamSystem",
        differs: |model: &Observation, rust| {
          model.stream_subscriber_alive
            && !rust.stream_subscriber_alive
            && model.actor_registration_alive == rust.actor_registration_alive
            && model.debug_deliveries == rust.debug_deliveries
        },
      },
    ],
    CleanupDriver::default,
  );
}
