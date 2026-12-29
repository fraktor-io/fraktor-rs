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

use std::{collections::BTreeMap, mem, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::Warning,
    scheduler::Cancellable,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  message::Message,
};

use super::{BarrierData, BarrierTimeoutTick};
use crate::testconductor::{
  barrier_domain::{BarrierEffect, BarrierInput, BarrierMachine, BarrierPhase, CoordinationFault},
  controller::{ClientDisconnected, NodeInfo},
  fault::{
    BarrierEmptyError, BarrierTimeoutError, ClientLostError, DuplicateNodeError, FailedBarrierError, WrongBarrierError,
  },
  messages::{EnterBarrier, FailBarrier, RemoveClient, ToClient},
  RoleName, TestConductorSettings,
};

/// Lets all registered clients pass a barrier once the last of them has entered it.
///
/// It fails when a client is lost, names a wrong barrier, gives up, or is late. A coordinator that
/// was restarted fails all later barriers (`Conductor.scala:594-692`).
pub struct BarrierCoordinator {
  settings: TestConductorSettings,
  machine: BarrierMachine,
  clients: BTreeMap<RoleName, NodeInfo>,
  barrier: String,
  arrived: Vec<ActorRef>,
  deadline: Option<Duration>,
  timer: Option<Arc<dyn Cancellable>>,
  generation: u64,
}

impl BarrierCoordinator {
  /// Returns how to start a coordinator.
  #[must_use]
  pub fn props(settings: TestConductorSettings) -> Props {
    Props::new(move || Self::new(settings))
  }

  fn new(settings: TestConductorSettings) -> Self {
    Self {
      settings,
      machine: BarrierMachine::new(),
      clients: BTreeMap::new(),
      barrier: String::new(),
      arrived: Vec::new(),
      deadline: None,
      timer: None,
      generation: 0,
    }
  }

  /// Returns how many clients there are.
  fn registered(&self) -> u64 {
    self.clients.values().map(|_| 1).sum()
  }

  /// Returns how many clients have arrived, with those of the connection `entering`.
  fn arrived_with(&self, entering: Option<&ActorRef>) -> u64 {
    let has_arrived = |node: &&NodeInfo| entering == Some(&node.fsm) || self.arrived.contains(&node.fsm);
    self.clients.values().filter(has_arrived).map(|_| 1).sum()
  }

  /// Returns the number of the barrier `name`, which is the one of the open barrier or a new one.
  fn number_of(&self, name: &str) -> u32 {
    let is_open = self.machine.phase == BarrierPhase::Waiting && self.barrier == name;
    if is_open {
      self.machine.barrier
    } else {
      self.machine.barrier.wrapping_add(1)
    }
  }

  fn data(&self) -> BarrierData {
    BarrierData {
      clients: self.clients.values().cloned().collect(),
      barrier: self.barrier.clone(),
      arrived: self.arrived.clone(),
      deadline: self.deadline,
    }
  }

  fn arm(&mut self, ctx: &mut ActorContext<'_>, delay: Duration) -> Result<(), ActorError> {
    self.disarm();
    let (receiver, tick) = (ctx.self_ref(), Message::new(BarrierTimeoutTick { generation: self.generation }));
    let sender = receiver.no_sender();
    self.timer = Some(ctx.scheduler().schedule_once_message(delay, receiver, tick, sender, ctx.dispatcher())?);
    Ok(())
  }

  /// Stops the timer. A tick that is already on its way is out of date.
  fn disarm(&mut self) {
    self.generation += 1;
    if let Some(timer) = self.timer.take() {
      timer.cancel();
    }
  }

  fn close(&mut self) -> Vec<ActorRef> {
    self.disarm();
    self.barrier.clear();
    mem::take(&mut self.arrived)
  }

  fn on_register(&mut self, node: &NodeInfo) -> Result<(), ActorError> {
    let step = self.machine.step(BarrierInput::RegisterNode { is_known: self.clients.contains_key(&node.name) });
    if let BarrierEffect::RaiseFault { .. } = step.effect {
      return Err(DuplicateNodeError { data: self.data(), node: node.clone() }.into());
    }
    self.machine = step.next;
    self.clients.insert(node.name.clone(), node.clone());
    Ok(())
  }

  fn on_enter(&mut self, ctx: &mut ActorContext<'_>, enter: &EnterBarrier) -> Result<(), ActorError> {
    let now = ctx.monotonic_time().ok_or_else(|| ActorError::message("the actor system has no clock"))?;
    let timeout = enter.timeout.unwrap_or(self.settings.barrier_timeout());
    let deadline = now.saturating_add(timeout);
    let (sender, barrier) = (ctx.sender(), self.number_of(&enter.name));
    let is_known = self.clients.values().any(|node| node.fsm == sender);
    let step = self.machine.step(BarrierInput::EnterBarrier {
      barrier,
      is_known,
      registered: self.registered(),
      arrived: self.arrived_with(Some(&sender)),
      deadline_nanos: u64::try_from(deadline.as_nanos()).unwrap_or(u64::MAX),
    });
    match step.effect {
      | BarrierEffect::ReplyBarrierResult { success } => {
        ctx.tell(&sender, ToClient::barrier_result(&*enter.name, success));
        return Ok(());
      },
      | BarrierEffect::RaiseFault { .. } => {
        return Err(WrongBarrierError { barrier: enter.name.clone(), client: sender, data: self.data() }.into());
      },
      | BarrierEffect::ArmTimeout { .. } => {
        self.barrier.clone_from(&enter.name);
        self.deadline = Some(deadline);
        self.arm(ctx, timeout)?;
      },
      | BarrierEffect::ReArmTimeout { .. } => {
        self.deadline = Some(deadline);
        self.arm(ctx, timeout)?;
      },
      | _ => {},
    }
    self.machine = step.next;
    if is_known {
      self.arrived.insert(0, sender);
    }
    self.finish(ctx, step.effect);
    Ok(())
  }

  /// Ends the open barrier when the last step has done so (`Conductor.scala:676-686`).
  fn finish(&mut self, ctx: &mut ActorContext<'_>, effect: BarrierEffect) {
    match effect {
      | BarrierEffect::CompleteBarrier => {
        let passed = ToClient::barrier_result(&*self.barrier, true);
        for client in self.close() {
          ctx.tell(&client, passed.clone());
        }
      },
      | BarrierEffect::CancelTimeout => {
        self.close();
      },
      | _ => {},
    }
  }

  fn on_remove(&mut self, ctx: &mut ActorContext<'_>, name: &RoleName) -> Result<(), ActorError> {
    let is_known = self.forget(name);
    let (registered, arrived) = (self.registered(), self.arrived_with(None));
    let step = self.machine.step(BarrierInput::RemoveClient { is_known, registered, arrived });
    if let BarrierEffect::RaiseFault { .. } = step.effect {
      let message = format!("cannot remove {name}: no client to remove");
      return Err(BarrierEmptyError { data: self.data(), message }.into());
    }
    self.machine = step.next;
    self.finish(ctx, step.effect);
    Ok(())
  }

  fn on_disconnected(&mut self, name: &RoleName) -> Result<(), ActorError> {
    let is_known = self.forget(name);
    match self.machine.step(BarrierInput::ClientDisconnected { is_known }).effect {
      | BarrierEffect::RaiseFault { .. } => Err(ClientLostError { data: self.data(), client: name.clone() }.into()),
      | _ => Ok(()),
    }
  }

  /// Removes the client `name` and its connection. Returns whether there was one.
  fn forget(&mut self, name: &RoleName) -> bool {
    let gone = self.clients.remove(name);
    if let Some(gone) = &gone {
      self.arrived.retain(|client| *client != gone.fsm);
    }
    gone.is_some()
  }

  fn on_fail(&mut self, ctx: &ActorContext<'_>, name: &str, message: &Message) -> Result<(), ActorError> {
    match self.machine.step(BarrierInput::FailBarrier { barrier: self.number_of(name) }).effect {
      | BarrierEffect::RaiseFault { fault: CoordinationFault::WrongBarrier, .. } => {
        Err(WrongBarrierError { barrier: name.to_owned(), client: ctx.sender(), data: self.data() }.into())
      },
      | BarrierEffect::RaiseFault { .. } => Err(FailedBarrierError { data: self.data() }.into()),
      | _ => {
        self.warn_unhandled(ctx, message);
        Ok(())
      },
    }
  }

  fn on_tick(&self, tick: BarrierTimeoutTick) -> Result<(), ActorError> {
    if tick.generation != self.generation {
      return Ok(());
    }
    match self.machine.step(BarrierInput::StateTimeout).effect {
      | BarrierEffect::RaiseFault { .. } => Err(BarrierTimeoutError { data: self.data() }.into()),
      | _ => Ok(()),
    }
  }

  /// `FSM.scala:766-772`.
  fn warn_unhandled(&self, ctx: &ActorContext<'_>, message: &Message) {
    if let Some(events) = ctx.event_stream() {
      let text = format!("unhandled event {} in state {:?}", message.display_text(), self.machine.phase);
      events.publish(Warning::new(ctx.self_ref().path().to_string(), 0, &text));
    }
  }
}

impl Actor for BarrierCoordinator {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(node) = message.downcast_ref::<NodeInfo>() {
      self.on_register(node)
    } else if let Some(enter) = message.downcast_ref::<EnterBarrier>() {
      self.on_enter(ctx, enter)
    } else if let Some(fail) = message.downcast_ref::<FailBarrier>() {
      self.on_fail(ctx, &fail.name, &message)
    } else if let Some(remove) = message.downcast_ref::<RemoveClient>() {
      self.on_remove(ctx, &remove.name)
    } else if let Some(gone) = message.downcast_ref::<ClientDisconnected>() {
      self.on_disconnected(&gone.name)
    } else if let Some(tick) = message.downcast_ref::<BarrierTimeoutTick>() {
      self.on_tick(*tick)
    } else {
      self.warn_unhandled(ctx, &message);
      Ok(())
    }
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.disarm();
    Ok(())
  }

  /// `Conductor.scala:607`.
  fn pre_restart(&mut self, _: &mut ActorContext<'_>, _: &FailureCause, _: Option<&Message>) -> Result<(), ActorError> {
    self.disarm();
    Ok(())
  }

  /// `Conductor.scala:608`.
  fn post_restart(&mut self, _: &mut ActorContext<'_>, _: &FailureCause) -> Result<(), ActorError> {
    self.machine = BarrierMachine::after_restart();
    Ok(())
  }
}
