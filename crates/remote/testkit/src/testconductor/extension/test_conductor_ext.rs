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
  collections::BTreeSet,
  net::SocketAddr,
  sync::{Mutex, PoisonError},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::WeakActorSystem, extension::Extension},
  message::Message,
  pattern::{AskError, AskFuture},
  timing::timeout::Timeout,
};
use fraktor_actor_kernel_domain::actor::Address;

use super::{Pending, TestConductorError, TestConductorSetup};
use crate::testconductor::{
  conductor::ClientDisconnectedError,
  controller::{Controller, ControllerQuery},
  messages::{CommandOp, EnterBarrier, FailBarrier, GetAddress, RemoveNode, ServerOp, Termination, ToServer},
  network::NodeKey,
  player::{ClientFsm, Waiter},
  throttle_domain::Direction,
  RoleName,
};

const NO_CONTROLLER: TestConductorError = TestConductorError::IllegalState("TestConductorServer was not started");
const NO_CLIENT: TestConductorError = TestConductorError::IllegalState("TestConductor client not yet started");

/// The conductor and the player of an actor system (`Extension.scala:62-104`).
pub struct TestConductorExt {
  system: WeakActorSystem,
  setup: TestConductorSetup,
  controller: Mutex<Option<ActorRef>>,
  client: Mutex<Option<ActorRef>>,
}

impl Extension for TestConductorExt {}

impl TestConductorExt {
  pub(super) const fn new(system: WeakActorSystem, setup: TestConductorSetup) -> Self {
    Self { system, setup, controller: Mutex::new(None), client: Mutex::new(None) }
  }
}

/// `Conductor.scala:60-253`.
impl TestConductorExt {
  /// Starts the controller of the test, and the client of this node, which is a participant as well.
  /// The answer is where the controller listens, once all participants are there.
  ///
  /// # Errors
  ///
  /// Fails when the controller runs already, or does not listen at `address`.
  pub fn start_controller(
    &self,
    participants: u32,
    name: RoleName,
    address: SocketAddr,
  ) -> Result<Pending<SocketAddr>, TestConductorError> {
    let controller = {
      let mut slot = self.controller.lock().unwrap_or_else(PoisonError::into_inner);
      if slot.is_some() {
        return Err(TestConductorError::IllegalState("TestConductorServer was already started"));
      }
      let props = Controller::props(participants, address, *self.setup.settings());
      slot.insert(self.system.system_actor_of(props, "controller")?).clone()
    };
    let limit = self.setup.settings().barrier_timeout();
    let address = Self::ask_sock_addr(&controller, limit).wait(limit)?;
    self.setup.network().publish_controller(Self::key(address), &controller);
    let client = self.start_client(name, address)?;
    Ok(client.map(move |()| address))
  }

  /// Returns where the controller listens.
  ///
  /// # Errors
  ///
  /// Fails when the controller does not run.
  pub fn sock_addr(&self) -> Result<Pending<SocketAddr>, TestConductorError> {
    Ok(Self::ask_sock_addr(&self.running_controller()?, self.setup.settings().query_timeout()))
  }

  fn ask_sock_addr(controller: &ActorRef, limit: Duration) -> Pending<SocketAddr> {
    let answer = controller.ask_with_timeout(ControllerQuery::GetSockAddr, Timeout::new(limit));
    Pending::of_type(answer)
  }

  /// Lets `node` throttle what it exchanges with `target` to `rate_mbit` megabits per second.
  ///
  /// # Errors
  ///
  /// Fails when the failure injector is off, or the controller does not run.
  pub fn throttle(
    &self,
    node: RoleName,
    target: RoleName,
    direction: Direction,
    rate_mbit: f32,
  ) -> Result<Pending<()>, TestConductorError> {
    if !self.setup.is_test_transport() {
      return Err(TestConductorError::NoTestTransport);
    }
    self.command(CommandOp::Throttle { node, target, direction, rate_mbit })
  }

  /// Lets `node` lose what it exchanges with `target`.
  ///
  /// # Errors
  ///
  /// Fails as [`throttle`](Self::throttle) does.
  pub fn blackhole(
    &self,
    node: RoleName,
    target: RoleName,
    direction: Direction,
  ) -> Result<Pending<()>, TestConductorError> {
    self.throttle(node, target, direction, 0.0)
  }

  /// Ends what [`throttle`](Self::throttle) and [`blackhole`](Self::blackhole) have started.
  ///
  /// # Errors
  ///
  /// Fails as [`throttle`](Self::throttle) does.
  pub fn pass_through(
    &self,
    node: RoleName,
    target: RoleName,
    direction: Direction,
  ) -> Result<Pending<()>, TestConductorError> {
    self.throttle(node, target, direction, -1.0)
  }

  /// Tells `node` to end its connections to `target`. As in Pekko (`Player.scala:284-286`) the node
  /// ignores it, so the answer never comes.
  ///
  /// # Errors
  ///
  /// Fails when the controller does not run.
  pub fn disconnect(&self, node: RoleName, target: RoleName) -> Result<Pending<()>, TestConductorError> {
    self.command(CommandOp::Disconnect { node, target, abort: false })
  }

  /// Tells `node` to reset its connections to `target`. The node ignores it like
  /// [`disconnect`](Self::disconnect).
  ///
  /// # Errors
  ///
  /// Fails when the controller does not run.
  pub fn abort(&self, node: RoleName, target: RoleName) -> Result<Pending<()>, TestConductorError> {
    self.command(CommandOp::Disconnect { node, target, abort: true })
  }

  /// Ends the process of `node` with `code`.
  ///
  /// # Errors
  ///
  /// Fails when the controller does not run.
  pub fn exit(&self, node: RoleName, code: i32) -> Result<Pending<()>, TestConductorError> {
    self.terminate(node, Termination::Exit(code))
  }

  /// Terminates the actor system of `node`, without its coordinated shutdown if `abort` is set.
  ///
  /// # Errors
  ///
  /// Fails when the controller does not run.
  pub fn shutdown(&self, node: RoleName, abort: bool) -> Result<Pending<()>, TestConductorError> {
    self.terminate(node, if abort { Termination::Abort } else { Termination::Shutdown })
  }

  /// Returns the nodes that have registered.
  ///
  /// # Errors
  ///
  /// Fails when the controller does not run.
  pub fn get_nodes(&self) -> Result<Pending<BTreeSet<RoleName>>, TestConductorError> {
    Ok(Pending::of_type(self.question(&self.running_controller()?, ControllerQuery::GetNodes)))
  }

  /// Takes `node` out of the test, so that no barrier waits for it. As in Pekko, the controller does
  /// not answer.
  ///
  /// # Errors
  ///
  /// Fails when the controller does not run.
  pub fn remove_node(&self, node: RoleName) -> Result<Pending<()>, TestConductorError> {
    Ok(Pending::new(self.question(&self.running_controller()?, RemoveNode { node }), confirmed))
  }

  /// A client that has gone before it confirms its end has ended (`Conductor.scala:196-198`).
  fn terminate(&self, node: RoleName, termination: Termination) -> Result<Pending<()>, TestConductorError> {
    let answer = self.question(&self.running_controller()?, CommandOp::Terminate { node, termination });
    Ok(Pending::new(answer, |answer| match answer {
      | Err(AskError::Failed(cause)) if cause.is::<ClientDisconnectedError>() => Ok(()),
      | other => confirmed(other),
    }))
  }

  fn command(&self, command: CommandOp) -> Result<Pending<()>, TestConductorError> {
    Ok(Pending::new(self.question(&self.running_controller()?, command), confirmed))
  }

  fn question<M: Send + Sync + 'static>(&self, target: &ActorRef, message: M) -> AskFuture {
    target.ask_with_timeout(message, Timeout::new(self.setup.settings().query_timeout()))
  }

  fn running_controller(&self) -> Result<ActorRef, TestConductorError> {
    self.controller.lock().unwrap_or_else(PoisonError::into_inner).clone().ok_or(NO_CONTROLLER)
  }

  fn key(address: SocketAddr) -> NodeKey {
    NodeKey::new(address.ip().to_string(), address.port())
  }
}

/// `Player.scala:75-139`.
impl TestConductorExt {
  /// Starts the client of this node, which looks for the controller at `controller`. The answer comes
  /// once all participants are there.
  ///
  /// # Errors
  ///
  /// Fails when the client runs already.
  pub fn start_client(&self, name: RoleName, controller: SocketAddr) -> Result<Pending<()>, TestConductorError> {
    let client = {
      let mut slot = self.client.lock().unwrap_or_else(PoisonError::into_inner);
      if slot.is_some() {
        return Err(TestConductorError::IllegalState("TestConductorClient already started"));
      }
      let props = ClientFsm::props(name, Self::key(controller), self.setup.clone());
      slot.insert(self.system.system_actor_of(props, "TestConductorClient")?).clone()
    };
    let waiter = self.system.system_actor_of(Waiter::props(), "TestConductorWaiter")?;
    let limit = Timeout::new(self.setup.settings().barrier_timeout());
    Ok(Pending::new(waiter.ask_with_timeout(client, limit), confirmed))
  }

  /// Enters the barriers one after the other, all within the barrier timeout of the settings.
  ///
  /// # Errors
  ///
  /// Fails when a barrier fails or waits too long.
  pub fn enter(&self, names: &[&str]) -> Result<(), TestConductorError> {
    self.enter_within(self.setup.settings().barrier_timeout(), names)
  }

  /// Enters the barriers one after the other, all within `timeout`.
  ///
  /// # Errors
  ///
  /// Fails when a barrier fails or waits too long.
  pub fn enter_within(&self, timeout: Duration, names: &[&str]) -> Result<(), TestConductorError> {
    let start = Instant::now();
    names.iter().try_for_each(|name| {
      let client = self.running_client()?;
      let Some(left) = timeout.checked_sub(start.elapsed()) else {
        return Err(Self::fail_barrier(&client, name, "Server"));
      };
      let limit = left + self.setup.settings().query_timeout();
      let enter = EnterBarrier { name: (*name).to_owned(), timeout: Some(left) };
      let answer = client.ask_with_timeout(ToServer(ServerOp::EnterBarrier(enter)), Timeout::new(limit));
      match answer.try_await_result(Duration::MAX) {
        | Ok(_) => Ok(()),
        | Err(AskError::AskTimedOut(_)) => Err(Self::fail_barrier(&client, name, "Client")),
        | Err(cause) => Err(cause.into()),
      }
    })
  }

  fn fail_barrier(client: &ActorRef, name: &str, side: &str) -> TestConductorError {
    client.tell(ToServer(ServerOp::FailBarrier(FailBarrier { name: name.to_owned() })), client.no_sender());
    TestConductorError::Timeout(format!("{side} timed out while waiting for barrier {name}"))
  }

  /// Returns the address of `node`, once the node has registered.
  ///
  /// # Errors
  ///
  /// Fails when the client does not run.
  pub fn get_address_for(&self, node: RoleName) -> Result<Pending<Address>, TestConductorError> {
    let get = ToServer(ServerOp::GetAddress(GetAddress { node }));
    Ok(Pending::of_type(self.question(&self.running_client()?, get)))
  }

  fn running_client(&self) -> Result<ActorRef, TestConductorError> {
    self.client.lock().unwrap_or_else(PoisonError::into_inner).clone().ok_or(NO_CLIENT)
  }
}

fn confirmed(answer: Result<Message, AskError>) -> Result<(), TestConductorError> {
  if answer?.is::<ServerOp>() {
    Ok(())
  } else {
    Err(TestConductorError::UnexpectedAnswer)
  }
}
