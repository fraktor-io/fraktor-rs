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

//! Model-based tests that replay `specs/router_delivery_paths.qnt` traces
//! against real production routers and actors via `quint-connect` (#148).
//!
//! Covers two routing paths:
//! 1. `ScatterGatherFirstCompleted` group receiving a `Broadcast` ask after one routee stops
//!    (`ScatterGatherFirstCompletedSpec.scala`): the surviving routee answers the ask directly.
//! 2. `NoRouter` connection delivery (`RoutingSpec.scala:222-235`): messages sent to a
//!    `NoRouter.props` actor arrive at the underlying actor in FIFO order.

use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{result, time::Duration};
use std::io;

use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::deploy::GroupKind;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::message::Message;
use crate::kernel::routing::router_config::GroupRouterConfig;
use crate::kernel::routing::Broadcast;
use crate::kernel::sync::Arc;
use crate::kernel::tests::assert_rejects_mutants_at;
use crate::kernel::tests::dilated;
use crate::kernel::tests::finishes_within;
use crate::kernel::tests::pick_value;
use crate::kernel::tests::run_mbt;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::TraceMutant;

const SPEC: &str = "../../crates/actor/kernel/specs/interface/router_delivery_paths_contract.qnt";
const SEED: &str = "0x148";
const SAMPLES: usize = 50;
const STEPS: usize = 10;
const DEADLINE: Duration = Duration::from_secs(60);
const WITHIN: Duration = Duration::from_secs(3);

#[derive(Default)]
struct ManualClock;

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

struct Stop(Option<i32>);

struct NumberedActor {
  id: i32,
  stopped: Arc<spin::Mutex<Vec<i32>>>,
}

impl Actor for NumberedActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(stop) = message.downcast_ref::<Stop>() {
      if stop.0.is_none_or(|id| id == self.id) {
        context.stop(&context.self_ref());
      }
    } else if message.downcast_ref::<i32>() != Some(&self.id) {
      context.tell(&context.sender(), self.id);
    }
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.stopped.lock().push(self.id);
    Ok(())
  }
}

struct ForwardingActor {
  probe: ActorRef,
}

impl Actor for ForwardingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    self.probe.forward(message, context);
    Ok(())
  }
}

struct Fixture {
  system: ActorSystem,
  group: ActorRef,
  probe: ActorRef,
  stopped: Arc<spin::Mutex<Vec<i32>>>,
  ask_answered: bool,
  ask_reply: i64,
  conn_system: ActorSystem,
  conn_probe: ActorRef,
  connection: ActorRef,
  conn_sent: Vec<String>,
  conn_delivered: Arc<spin::Mutex<Vec<String>>>,
}

impl Fixture {
  fn new() -> Self {
    let mut system = ActorSystem::with_setup(
      "RouterDeliveryPaths",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(ManualClock))),
    );

    let stopped = Arc::new(spin::Mutex::new(Vec::new()));
    let workers = [(1, "actor-one"), (14, "actor-fourteen")].map(|(id, name)| {
      let stopped = Arc::clone(&stopped);
      system
        .actor_of_named(Props::new(move || NumberedActor { id, stopped: Arc::clone(&stopped) }), name)
        .expect("numbered routee spawns")
    });
    let group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
      GroupKind::ScatterGatherFirstCompleted { within: WITHIN },
      workers.iter().map(|actor| actor.path().to_string()).collect(),
    )));
    let probe = system.function_ref("probe", |_, _| {});
    system.run_until_idle();

    let mut conn_system = ActorSystem::with_setup(
      "RouterDeliveryPathsConn",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(ManualClock))),
    );
    let conn_delivered = Arc::new(spin::Mutex::new(Vec::new()));
    let delivered_sink = Arc::clone(&conn_delivered);
    let conn_probe = conn_system.function_ref("probe", move |_, message| {
      if let Some(text) = message.downcast_ref::<String>() {
        delivered_sink.lock().push(text.clone());
      }
    });
    let connection = conn_system.actor_of(Props::new({
      let probe = conn_probe.clone();
      move || ForwardingActor { probe: probe.clone() }
    }));
    conn_system.run_until_idle();

    Self {
      system,
      group,
      probe,
      stopped,
      ask_answered: false,
      ask_reply: 0,
      conn_system,
      conn_probe,
      connection,
      conn_sent: Vec::new(),
      conn_delivered,
    }
  }

  fn stop_routee(&mut self, id: i32) {
    self.group.tell(Broadcast::new(Stop(Some(id))), self.probe.clone());
    self.system.run_until_idle();
    self.ask_answered = false;
    self.ask_reply = 0;
  }

  fn broadcast_ask(&mut self) {
    let ask = self.group.ask(Broadcast::new(0_i32));
    self.system.run_until_idle();
    if let Ok(reply) = ask.try_await_result(Duration::ZERO) {
      self.ask_answered = true;
      self.ask_reply = i64::from(*reply.downcast_ref::<i32>().expect("numbered actor replies with i32"));
    } else {
      self.ask_answered = false;
      self.ask_reply = 0;
    }
  }

  fn send_connection(&mut self, msg: String) {
    self.conn_sent.push(msg.clone());
    self.connection.tell(msg, self.conn_probe.clone());
  }

  fn drain_connection(&mut self) {
    self.conn_system.run_until_idle();
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeliveryPathsState {
  alive1: bool,
  alive14: bool,
  ask_answered: bool,
  ask_reply: i64,
  conn_sent: Vec<String>,
  conn_delivered: Vec<String>,
}

#[derive(Default)]
struct DeliveryPathsDriver {
  fixture: Option<Fixture>,
}

impl DeliveryPathsDriver {
  fn fixture(&self) -> Result<&Fixture> {
    self.fixture.as_ref().ok_or_else(|| io::Error::other("a step before init").into())
  }

  fn fixture_mut(&mut self) -> Result<&mut Fixture> {
    self.fixture.as_mut().ok_or_else(|| io::Error::other("a step before init").into())
  }
}

impl State<DeliveryPathsDriver> for DeliveryPathsState {
  fn from_driver(driver: &DeliveryPathsDriver) -> Result<Self> {
    let fixture = driver.fixture()?;
    let stopped = fixture.stopped.lock();
    Ok(Self {
      alive1: !stopped.contains(&1),
      alive14: !stopped.contains(&14),
      ask_answered: fixture.ask_answered,
      ask_reply: fixture.ask_reply,
      conn_sent: fixture.conn_sent.clone(),
      conn_delivered: fixture.conn_delivered.lock().clone(),
    })
  }
}

impl ReplayDriver for DeliveryPathsDriver {
  type State = DeliveryPathsState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.fixture = None;
        self.fixture = Some(Fixture::new());
        Ok(())
      },
      | "stopRoutee1" => {
        self.fixture_mut()?.stop_routee(1);
        Ok(())
      },
      | "stopRoutee14" => {
        self.fixture_mut()?.stop_routee(14);
        Ok(())
      },
      | "broadcastAsk" => {
        self.fixture_mut()?.broadcast_ask();
        Ok(())
      },
      | "sendConnection" => {
        let msg: String = pick_value(step, "msg")?;
        self.fixture_mut()?.send_connection(msg);
        Ok(())
      },
      | "drainConnection" => {
        self.fixture_mut()?.drain_connection();
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected delivery path action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DeliveryPathsDriver {
  type State = DeliveryPathsState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_delivery_paths_mbt() {
  finishes_within(dilated(DEADLINE), "the replay of router_delivery_paths", || {
    run_mbt("router_delivery_paths_mbt", SPEC, None, SEED, SAMPLES, STEPS, DeliveryPathsDriver::default());
  });
}

type Mutant = TraceMutant<'static, DeliveryPathsState>;

// Negative controls: each mutant states a broken delivery rule, and the real
// router/actor rejects its traces at the named action.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_delivery_paths_mbt_rejects_each_mutant() {
  finishes_within(dilated(DEADLINE), "the mutants of router_delivery_paths", || {
    assert_rejects_mutants_at(
      "router_delivery_paths",
      SPEC,
      None,
      (SEED, SAMPLES, STEPS),
      &[
        // A ScatterGather Broadcast ask that fails to answer whenever one routee is stopped.
        (
          Mutant {
            name: "broadcast-ask-fails-when-stopped",
            from: "    askAnswered' = (alive1 or alive14),\n    askReply' = if (alive1) 1 else if (alive14) 14 else 0,",
            to: "    askAnswered' = (alive1 and alive14),\n    askReply' = if (alive1 and alive14) 1 else 0,",
            differs: |model, rust| model.ask_answered != rust.ask_answered || model.ask_reply != rust.ask_reply,
          },
          "broadcastAsk",
        ),
        // A ScatterGather Broadcast ask that reports stopped routee 1 instead of surviving routee
        // 14.
        (
          Mutant {
            name: "broadcast-ask-picks-stopped",
            from: "    askReply' = if (alive1) 1 else if (alive14) 14 else 0,",
            to: "    askReply' = if (alive1 or alive14) 1 else 0,",
            differs: |model, rust| model.ask_reply != rust.ask_reply,
          },
          "broadcastAsk",
        ),
        // A NoRouter connection that drops pending messages on drain.
        (
          Mutant {
            name: "no-router-drops-message",
            from: "    connPending' = [],\n    connDelivered' = connDelivered.concat(connPending),",
            to: "    connPending' = [],\n    connDelivered' = connDelivered,",
            differs: |model, rust| model.conn_delivered != rust.conn_delivered,
          },
          "drainConnection",
        ),
        // A NoRouter connection that reverses pending messages on drain.
        (
          Mutant {
            name: "no-router-reorders-message",
            from: "    connPending' = [],\n    connDelivered' = connDelivered.concat(connPending),",
            to: "    connPending' = [],\n    connDelivered' = connDelivered.concat(connPending.foldl([], (acc, m) => [m].concat(acc))),",
            differs: |model, rust| model.conn_delivered != rust.conn_delivered,
          },
          "drainConnection",
        ),
      ],
      DeliveryPathsDriver::default,
    );
  });
}
