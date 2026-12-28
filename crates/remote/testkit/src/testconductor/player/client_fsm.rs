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
  io, process,
  sync::{atomic::AtomicU32, Arc},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    fsm::{Fsm, FsmState, StateTimeout},
    ActorContext, Props, Status,
  },
  message::Message,
};
use fraktor_actor_kernel_domain::actor::Address;

use super::{ClientData, ClientState, Connected, ConnectionFailure, PlayerHandler};
use crate::testconductor::{
  conductor::Hello,
  extension::TestConductorSetup,
  messages::{BarrierResult, ClientOp, ServerOp, Termination, ToServer},
  network::NodeKey,
  throttle_domain::{Direction, ThrottleMode},
  RoleName,
};

type Step = Option<FsmState<ClientState, ClientData>>;

/// One megabit per second in bits per second.
const BITS_PER_MEGABIT: f64 = 1_000_000.0;

/// Takes part in a test for its actor system (`Player.scala:159-322`).
pub(in crate::testconductor) struct ClientFsm {
  name: RoleName,
  setup: TestConductorSetup,
}

impl ClientFsm {
  pub(in crate::testconductor) fn props(name: RoleName, controller: NodeKey, setup: TestConductorSetup) -> Props {
    Props::with_context(move |ctx| Self { name: name.clone(), setup: setup.clone() }.machine(ctx, controller.clone()))
  }

  fn machine(self, ctx: &mut ActorContext<'_>, controller: NodeKey) -> Fsm<ClientState, ClientData> {
    let settings = *self.setup.settings();
    let handler = Arc::new(PlayerHandler {
      system: ctx.system(),
      dispatcher: ctx.dispatcher(),
      network: self.setup.network().clone(),
      controller,
      client: ctx.self_ref(),
      settings,
      reconnects: AtomicU32::new(settings.client_reconnects()),
    });
    let mut machine = Fsm::new(ctx);
    machine.start_with(ClientState::Connecting, ClientData::default());
    let hello = Hello { name: self.name.clone(), addr: self.setup.address().clone() };
    machine.when_with_state_timeout(
      ClientState::Connecting,
      Some(settings.connect_timeout()),
      move |_, _, message, _| Ok(Self::connecting(message, &hello)),
    );
    machine.when_with_state_timeout(ClientState::AwaitDone, Some(settings.barrier_timeout()), |_, _, message, _| {
      Ok(Self::await_done(message))
    });
    machine.when(ClientState::Connected, move |ctx, _, message, data| Ok(self.connected(ctx, message, data)));
    machine.when(ClientState::Failed, |_, _, message, _| {
      Ok(
        message
          .downcast_ref::<ClientOp>()
          .map(|operation| FsmState::stay().replying(refusal(format!("cannot do {operation:?} while Failed")))),
      )
    });
    machine.on_termination(|_, _, _, data| {
      if let Some(channel) = &data.channel {
        channel.close_from_client();
      }
    });
    machine.initialize(ctx).expect("the machine enters its first state");
    handler.connect();
    machine
  }

  /// `Player.scala:179-191`.
  fn connecting(message: &Message, hello: &Hello) -> Step {
    if let Some(Connected(channel)) = message.downcast_ref::<Connected>() {
      channel.introduce(hello.clone());
      let data = ClientData { channel: Some(channel.clone()), running: None };
      return Some(FsmState::goto(ClientState::AwaitDone).using(data));
    }
    if message.is::<ClientOp>() {
      return Some(FsmState::stay().replying(refusal("not connected yet".to_owned())));
    }
    let is_over = message.is::<ConnectionFailure>() || message.is::<StateTimeout>();
    is_over.then(|| FsmState::goto(ClientState::Failed))
  }

  /// `Player.scala:193-205`.
  fn await_done(message: &Message) -> Step {
    if let Some(operation) = message.downcast_ref::<ClientOp>() {
      let is_done = *operation == ClientOp::Done;
      return Some(FsmState::goto(if is_done { ClientState::Connected } else { ClientState::Failed }));
    }
    if let Some(operation) = message.downcast_ref::<ServerOp>() {
      return Some(FsmState::stay().replying(refusal(format!("not connected yet but received {operation:?}"))));
    }
    message.is::<StateTimeout>().then(|| FsmState::goto(ClientState::Failed))
  }

  /// `Player.scala:207-297`.
  fn connected(&self, ctx: &mut ActorContext<'_>, message: &Message, data: &ClientData) -> Step {
    if let Some(ToServer(operation)) = message.downcast_ref::<ToServer>() {
      return Some(Self::ask_server(ctx, operation, data));
    }
    let idle = || FsmState::stay().using(ClientData { running: None, ..data.clone() });
    match message.downcast_ref::<ClientOp>()? {
      | ClientOp::BarrierResult(result) => {
        if let Some((waited, asker)) = &data.running {
          answer_barrier(ctx, asker, result, waited);
        }
        Some(idle())
      },
      | ClientOp::AddressReply { addr, .. } => {
        if let Some((_, asker)) = &data.running {
          ctx.tell(asker, addr.clone());
        }
        Some(idle())
      },
      | ClientOp::Throttle { target, direction, rate_mbit } => {
        self.throttle(ctx, target, *direction, *rate_mbit);
        Some(FsmState::stay())
      },
      // `Player.scala:284-286`: Pekko ignores it too, so nobody confirms it.
      | ClientOp::Disconnect { .. } | ClientOp::Done => Some(FsmState::stay()),
      | ClientOp::Terminate(Termination::Exit(code)) => process::exit(*code),
      // `Player.scala:287-292`.
      | ClientOp::Terminate(Termination::Shutdown) => {
        ctx.system().terminate();
        Some(FsmState::stop())
      },
      | ClientOp::Terminate(Termination::Abort) => {
        ctx.system().abort();
        Some(FsmState::stop())
      },
    }
  }

  /// `Player.scala:211-224`.
  fn ask_server(ctx: &ActorContext<'_>, operation: &ServerOp, data: &ClientData) -> FsmState<ClientState, ClientData> {
    let Some(channel) = &data.channel else { return FsmState::stay() };
    if data.running.is_some() && *operation != ServerOp::Done {
      return FsmState::stay();
    }
    channel.write_to_server(operation.clone());
    let token = match operation {
      | ServerOp::Done => return FsmState::stay(),
      | ServerOp::EnterBarrier(enter) => Some(enter.name.clone()),
      | ServerOp::GetAddress(get) => Some(get.node.to_string()),
      | ServerOp::FailBarrier(_) => None,
    };
    FsmState::stay().using(ClientData { running: token.map(|token| (token, ctx.sender())), ..data.clone() })
  }

  /// `Player.scala:253-283`. Without the failure injector nobody confirms it, as in Pekko.
  fn throttle(&self, ctx: &ActorContext<'_>, target: &Address, direction: Direction, rate_mbit: f32) {
    if !self.setup.is_test_transport() {
      return;
    }
    let (node, target) = (NodeKey::of(self.setup.address()), NodeKey::of(target));
    let mode = ThrottleMode::from_bits_per_second(bits_per_second(rate_mbit));
    self.setup.network().set_throttle(&node, &target, direction, mode);
    ctx.self_ref().tell(ToServer(ServerOp::Done), ctx.self_ref().no_sender());
  }
}

/// The whole bits per second of a rate. A rate that is not 0 stays below or above it.
fn bits_per_second(rate_mbit: f32) -> i64 {
  let bits = (f64::from(rate_mbit) * BITS_PER_MEGABIT).round() as i64;
  match bits {
    | 0 if rate_mbit > 0.0 => 1,
    | 0 if rate_mbit < 0.0 => -1,
    | bits => bits,
  }
}

fn refusal(text: String) -> Status {
  Status::failure(io::Error::other(text))
}

/// `Player.scala:227-241`.
fn answer_barrier(ctx: &mut ActorContext<'_>, asker: &ActorRef, result: &BarrierResult, waited: &str) {
  if result.name != waited {
    let text = format!("wrong barrier {} received while waiting for {waited}", result.name);
    ctx.tell(asker, refusal(text));
  } else if result.success {
    ctx.tell(asker, result.name.clone());
  } else {
    ctx.tell(asker, refusal(format!("barrier failed: {}", result.name)));
  }
}
