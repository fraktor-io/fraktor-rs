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

use std::{
  net::{Ipv4Addr, SocketAddr, TcpListener},
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  address::AddressFromUriString,
  extension::ExtensionId,
  scheduler::Scheduler,
  setup::{ActorSystemSetup, SchedulerSetup},
};
use fraktor_remote_testkit::{
  testconductor::{
    extension::{Pending, TestConductor, TestConductorExt, TestConductorSetup},
    network::SimulatedNetwork,
    RoleName, TestConductorSettings,
  },
  FakeClock,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, manual_scheduler::ManualScheduler};
use serde::Deserialize;

/// The time between two attempts to connect, which is one step of the model.
const RECONNECT_BACKOFF: Duration = Duration::from_secs(60);
/// One and a half steps of the model.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(90);
/// Two and a half steps of the model.
const BARRIER_TIMEOUT: Duration = Duration::from_secs(150);

const PARTICIPANTS: u32 = 3;

/// What `start_client` has returned.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub(crate) enum Startup {
  #[default]
  NotAsked,
  Pending,
  Done,
  Refused,
}

/// What the test on the node `b` sees after a step.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct View {
  pub(crate) startup: Startup,
  /// Whether the step has asked the client for an address and got it.
  pub(crate) answered: bool,
}

/// An actor system with its test conductor and a clock that only the test moves.
struct Node {
  spec: FraktorSpec,
  scheduler: Arc<ManualScheduler>,
  conductor: Arc<TestConductorExt>,
}

/// The nodes `a` with the controller, `b` with the client of the model, and `c`.
pub(crate) struct ClientHost {
  nodes: Vec<Node>,
  /// Which of the nodes is `b`.
  client: Option<usize>,
  network: SimulatedNetwork,
  settings: TestConductorSettings,
  /// Where the controller will listen, and what keeps the port free for it.
  controller: SocketAddr,
  reserved: Option<TcpListener>,
  /// The startup of `b` while it is pending, and that of the other nodes, which nobody reads.
  starting: Option<Pending<()>>,
  others: Vec<Pending<()>>,
  view: View,
  /// The cause that the startup of `b` has failed with.
  pub(crate) refusal: Option<String>,
}

impl ClientHost {
  pub(crate) fn new(reconnects: u32) -> Self {
    let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free port");
    Self {
      nodes: Vec::new(),
      client: None,
      network: SimulatedNetwork::new(Arc::new(FakeClock::new(0))),
      settings: TestConductorSettings::new(BARRIER_TIMEOUT).with_connect(
        CONNECT_TIMEOUT,
        reconnects,
        RECONNECT_BACKOFF,
      ),
      controller: reserved.local_addr().expect("the listener is bound"),
      reserved: Some(reserved),
      starting: None,
      others: Vec::new(),
      view: View::default(),
      refusal: None,
    }
  }

  fn add_node(&mut self, name: &str) -> Arc<TestConductorExt> {
    let scheduler = Arc::new(ManualScheduler::new());
    let supplied = Arc::clone(&scheduler);
    let clock = SchedulerSetup::new(move |_, _, _| Arc::clone(&supplied) as Arc<dyn Scheduler>);
    let address = AddressFromUriString::apply(&format!("pekko://{name}@{name}:1"));
    let setup = TestConductorSetup::new(address, self.network.clone(), self.settings);
    let mut spec = FraktorSpec::with_setup(name, ActorSystemSetup::empty().with_setup(clock).with_setup(setup));
    let conductor = TestConductor.get(spec.system_mut()).expect("the setup is complete");
    self.nodes.push(Node { spec, scheduler, conductor: Arc::clone(&conductor) });
    conductor
  }

  /// Runs all systems until none has anything left to do for another one.
  fn settle(&mut self) {
    // A hello and its answer cross between two systems four times.
    for _ in 0..8 {
      self.nodes.iter_mut().for_each(|node| node.spec.system_mut().run_until_idle());
    }
  }

  pub(crate) fn start_controller(&mut self) {
    let conductor = self.add_node("a");
    drop(self.reserved.take());
    let started = conductor.start_controller(PARTICIPANTS, RoleName::new("a"), self.controller);
    drop(started.expect("the port is free"));
    self.observe(false);
  }

  pub(crate) fn start_client(&mut self) {
    self.client = Some(self.nodes.len());
    let started = self.add_node("b").start_client(RoleName::new("b"), self.controller);
    self.starting = Some(started.expect("no client runs"));
    self.observe(false);
  }

  /// The client of the node `c` starts as the participant `name`.
  pub(crate) fn join(&mut self, name: RoleName) {
    let started = self.add_node("c").start_client(name, self.controller);
    self.others.push(started.expect("no client runs"));
    self.observe(false);
  }

  /// Lets one step of the model pass. The limits of the client end in the middle of it.
  pub(crate) fn later(&mut self) {
    for _ in 0..2 {
      self.nodes.iter().for_each(|node| node.scheduler.time_passes(RECONNECT_BACKOFF / 2));
      self.settle();
    }
    self.observe(false);
  }

  /// Asks the client of `b` for the address of `b`.
  pub(crate) fn ask(&mut self) {
    let client = &self.nodes[self.client.expect("the client has started")];
    let asked = client.conductor.get_address_for(RoleName::new("b")).expect("the client runs");
    self.settle();
    let address = asked.is_completed().then(|| asked.wait(Duration::ZERO));
    if let Some(Ok(address)) = &address {
      assert_eq!(address, &AddressFromUriString::apply("pekko://b@b:1"));
    }
    self.observe(matches!(address, Some(Ok(_))));
  }

  fn observe(&mut self, answered: bool) {
    self.settle();
    self.view.answered = answered;
    let Some(starting) = self.starting.take() else { return };
    if !starting.is_completed() {
      self.view.startup = Startup::Pending;
      self.starting = Some(starting);
      return;
    }
    let outcome = starting.wait(Duration::ZERO);
    self.view.startup = if outcome.is_ok() { Startup::Done } else { Startup::Refused };
    self.refusal = outcome.err().map(|cause| cause.to_string());
  }

  pub(crate) const fn view(&self) -> View {
    self.view
  }

  pub(crate) fn finish(&mut self) {
    self.nodes.iter_mut().for_each(|node| node.spec.terminate());
  }
}
