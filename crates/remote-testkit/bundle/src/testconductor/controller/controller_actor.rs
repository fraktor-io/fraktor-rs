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
  collections::{BTreeMap, BTreeSet},
  net::{SocketAddr, TcpListener},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    supervision::{ActorError, Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy},
    Actor, ActorContext, Props, Status,
  },
  message::Message,
};

use super::{ClientDisconnected, ControllerBindError, ControllerQuery, NodeInfo};
use crate::testconductor::{
  barrier::{BarrierCoordinator, BarrierData},
  barrier_domain::{StartupGate, StartupOutcome},
  conductor::{CreateServerFsm, ServerFsm},
  fault::{
    BarrierEmptyError, BarrierTimeoutError, ClientLostError, DuplicateNodeError, FailedBarrierError, WrongBarrierError,
  },
  messages::{ClientOp, CommandOp, EnterBarrier, FailBarrier, GetAddress, RemoveClient, RemoveNode, ToClient},
  RoleName, TestConductorSettings,
};

const INITIAL_STARTUP: &str = "initial startup";

/// Keeps the clients of a multi-node test, holds them back until all participants are there, and
/// tells them when a barrier fails (`Conductor.scala:436-543`).
pub struct Controller {
  self_ref: ActorRef,
  barrier: ActorRef,
  startup: StartupGate,
  nodes: BTreeMap<RoleName, NodeInfo>,
  /// Who waits for the address of a node that has not registered.
  addr_interest: BTreeMap<RoleName, Vec<ActorRef>>,
  /// How many clients have connected.
  generation: u64,
  /// The socket of the controller until it stops.
  listener: Option<TcpListener>,
  /// Where the controller listens, or why it does not.
  bound: Result<SocketAddr, ControllerBindError>,
}

impl Controller {
  /// Returns how to start a controller that waits for `initial_participants` and listens at `address`.
  #[must_use]
  pub fn props(initial_participants: u32, address: SocketAddr, settings: TestConductorSettings) -> Props {
    Props::with_context(move |ctx| Self::new(ctx, initial_participants, address, settings))
  }

  fn new(
    ctx: &mut ActorContext<'_>,
    initial_participants: u32,
    address: SocketAddr,
    settings: TestConductorSettings,
  ) -> Self {
    let listener = TcpListener::bind(address);
    let bound = listener
      .as_ref()
      .map_err(|error| ControllerBindError::new(address, error))
      .and_then(|listener| listener.local_addr().map_err(|error| ControllerBindError::new(address, &error)));
    let barrier =
      ctx.actor_of(BarrierCoordinator::props(settings), "barriers").expect("the first child has a free name");
    let startup = StartupGate::new(initial_participants);
    Self {
      self_ref: ctx.self_ref(),
      barrier,
      startup,
      nodes: BTreeMap::new(),
      addr_interest: BTreeMap::new(),
      generation: 0,
      listener: listener.ok(),
      bound,
    }
  }

  fn on_register(&mut self, ctx: &mut ActorContext<'_>, node: &NodeInfo) {
    self.barrier.forward(Message::new(node.clone()), ctx);
    let others = u32::try_from(self.nodes.len()).unwrap_or(u32::MAX);
    let (startup, outcome) = self.startup.register(self.nodes.contains_key(&node.name), others);
    self.startup = startup;
    let failed = ToClient::barrier_result(INITIAL_STARTUP, false);
    match outcome {
      | StartupOutcome::RejectAll => {
        self.tell_all(ctx, &failed);
        ctx.tell(&node.fsm, failed);
        return;
      },
      | StartupOutcome::RejectNew => {
        ctx.tell(&node.fsm, failed);
        return;
      },
      | StartupOutcome::Admit => ctx.tell(&node.fsm, ToClient(ClientOp::Done)),
      | StartupOutcome::ReleaseAll | StartupOutcome::Wait => {},
    }
    self.nodes.insert(node.name.clone(), node.clone());
    if outcome == StartupOutcome::ReleaseAll {
      self.tell_all(ctx, &ToClient(ClientOp::Done));
    }
    for asker in self.addr_interest.remove(&node.name).unwrap_or_default() {
      ctx.tell(&asker, Self::address_reply(node));
    }
  }

  fn address_reply(node: &NodeInfo) -> ToClient {
    ToClient(ClientOp::AddressReply { node: node.name.clone(), addr: node.addr.clone() })
  }

  /// `Conductor.scala:475-482`.
  fn on_connect(&mut self, ctx: &mut ActorContext<'_>, create: &CreateServerFsm) -> Result<(), ActorError> {
    self.generation += 1;
    let name = format!("in-memory-server{}", self.generation);
    ctx.actor_of(ServerFsm::props(ctx.self_ref(), create.client.clone()), &name)?;
    Ok(())
  }

  /// `Conductor.scala:510-512`.
  fn on_get_address(&mut self, ctx: &mut ActorContext<'_>, node: &RoleName) {
    let sender = ctx.sender();
    if let Some(node) = self.nodes.get(node) {
      ctx.tell(&sender, Self::address_reply(node));
      return;
    }
    let askers = self.addr_interest.entry(node.clone()).or_default();
    if !askers.contains(&sender) {
      askers.push(sender);
    }
  }

  fn registered(&self, node: &RoleName) -> Result<&NodeInfo, ActorError> {
    self.nodes.get(node).ok_or_else(|| ActorError::message(format!("key not found: {node}")))
  }

  /// `Conductor.scala:515-526`. A node that has not registered fails the controller, as `nodes(node)` does.
  fn on_command(&mut self, ctx: &mut ActorContext<'_>, command: CommandOp) -> Result<(), ActorError> {
    let (node, operation) = match command {
      | CommandOp::Throttle { node, target, direction, rate_mbit } => {
        let target = self.registered(&target)?.addr.clone();
        (node, ClientOp::Throttle { target, direction, rate_mbit })
      },
      | CommandOp::Disconnect { node, target, abort } => {
        let target = self.registered(&target)?.addr.clone();
        (node, ClientOp::Disconnect { target, abort })
      },
      | CommandOp::Terminate { node, termination } => {
        ctx.tell(&self.barrier, RemoveClient { name: node.clone() });
        (node, ClientOp::Terminate(termination))
      },
    };
    let is_end = matches!(operation, ClientOp::Terminate(_));
    self.registered(&node)?.fsm.forward(Message::new(ToClient(operation)), ctx);
    if is_end {
      self.nodes.remove(&node);
    }
    Ok(())
  }

  fn tell_all(&self, ctx: &mut ActorContext<'_>, message: &ToClient) {
    for node in self.nodes.values() {
      ctx.tell(&node.fsm, message.clone());
    }
  }

  fn on_query(&self, ctx: &mut ActorContext<'_>, query: ControllerQuery) {
    let sender = ctx.sender();
    match query {
      | ControllerQuery::GetNodes => ctx.tell(&sender, self.nodes.keys().cloned().collect::<BTreeSet<_>>()),
      | ControllerQuery::GetSockAddr => match self.bound.clone() {
        | Ok(address) => ctx.tell(&sender, address),
        | Err(error) => ctx.tell(&sender, Status::failure(error)),
      },
    }
  }

  /// Returns what a failure of the barrier coordinator leads to, and tells the clients.
  fn decide(controller: &ActorRef, cause: &FailureCause) -> Directive {
    if cause.is::<BarrierEmptyError>() {
      return Directive::Resume;
    }
    if let Some(wrong) = Self::fault(cause, WrongBarrierError::clone) {
      wrong.client.tell(ToClient::barrier_result(wrong.barrier, false), controller.clone());
      return Self::fail_barrier(controller, &wrong.data);
    }
    let data = Self::fault(cause, |fault: &BarrierTimeoutError| fault.data.clone())
      .or_else(|| Self::fault(cause, |fault: &FailedBarrierError| fault.data.clone()))
      .or_else(|| Self::fault(cause, |fault: &ClientLostError| fault.data.clone()))
      .or_else(|| Self::fault(cause, |fault: &DuplicateNodeError| fault.data.clone()));
    data.map_or(Directive::Escalate, |data| Self::fail_barrier(controller, &data))
  }

  fn fault<T: 'static, R>(cause: &FailureCause, read: impl FnOnce(&T) -> R) -> Option<R> {
    cause.with_ref(read).expect("only the supervisor reads the failure")
  }

  fn fail_barrier(controller: &ActorRef, data: &BarrierData) -> Directive {
    for client in &data.arrived {
      client.tell(ToClient::barrier_result(&*data.barrier, false), controller.clone());
    }
    Directive::Restart
  }
}

impl Actor for Controller {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(node) = message.downcast_ref::<NodeInfo>() {
      self.on_register(ctx, node);
    } else if let Some(gone) = message.downcast_ref::<ClientDisconnected>() {
      self.nodes.remove(&gone.name);
      self.barrier.forward(Message::new(gone.clone()), ctx);
    } else if message.downcast_ref::<EnterBarrier>().is_some() || message.downcast_ref::<FailBarrier>().is_some() {
      self.barrier.forward(message, ctx);
    } else if let Some(remove) = message.downcast_ref::<RemoveNode>() {
      ctx.tell(&self.barrier, RemoveClient { name: remove.node.clone() });
    } else if let Some(create) = message.downcast_ref::<CreateServerFsm>() {
      self.on_connect(ctx, create)?;
    } else if let Some(get) = message.downcast_ref::<GetAddress>() {
      self.on_get_address(ctx, &get.node);
    } else if let Some(command) = message.downcast_ref::<CommandOp>() {
      self.on_command(ctx, command.clone())?;
    } else if let Some(query) = message.downcast_ref::<ControllerQuery>() {
      self.on_query(ctx, *query);
    } else {
      ctx.unhandled(message);
    }
    Ok(())
  }

  /// Closes the socket (`Conductor.scala:540-542`). The default `pre_restart` calls this before the
  /// next controller is made, which can then listen at the same port.
  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.listener = None;
    Ok(())
  }

  /// `Conductor.scala:454-466`.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let controller = self.self_ref.clone();
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
      .with_decider(move |_, cause| Self::decide(&controller, cause))
  }
}
