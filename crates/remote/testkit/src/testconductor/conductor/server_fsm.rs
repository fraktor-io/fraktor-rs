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

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    fsm::{Fsm, FsmState, StateTimeout},
    ActorContext, Props, Status,
  },
  message::Message,
};

use super::{ClientDisconnectedError, ClientGone, ControlChannel, Hello, ServerData, ServerState};
use crate::testconductor::{
  controller::{ClientDisconnected, NodeInfo},
  messages::{ServerOp, ToClient},
  player::Connected,
};

type Step = Option<FsmState<ServerState, ServerData>>;

/// Has the connection to one client, and lets one operation at a time wait for the client to confirm it
/// (`Conductor.scala:326-427`).
pub(in crate::testconductor) struct ServerFsm;

impl ServerFsm {
  pub(in crate::testconductor) fn props(controller: ActorRef, client: ActorRef) -> Props {
    Props::with_context(move |ctx| Self::machine(ctx, &controller, &client))
  }

  fn machine(ctx: &mut ActorContext<'_>, controller: &ActorRef, client: &ActorRef) -> Fsm<ServerState, ServerData> {
    let channel = ControlChannel::new(ctx.self_ref(), client.clone());
    let mut machine = Fsm::new(ctx);
    machine.start_with(ServerState::Initial, ServerData::default());
    let to = controller.clone();
    // `Conductor.scala:374-390`: anything but a hello, or none within 10 seconds, ends the connection.
    machine.when_with_state_timeout(ServerState::Initial, Some(Duration::from_secs(10)), move |ctx, _, message, _| {
      Ok(Self::initial(ctx, message, &to))
    });
    let (to, link) = (controller.clone(), channel.clone());
    machine.when(ServerState::Ready, move |ctx, _, message, data| Ok(Self::ready(ctx, message, data, &to, &link)));
    machine.when_unhandled(|ctx, view, message, data| {
      if !message.is::<ClientGone>() {
        return Ok(None);
      }
      if let Some(waiting) = &data.awaits_ack {
        let text = format!("client disconnected in state {:?}", view.state_name());
        ctx.tell(waiting, Status::failure(ClientDisconnectedError(text)));
      }
      Ok(Some(FsmState::stop()))
    });
    let (to, link) = (controller.clone(), channel.clone());
    machine.on_termination(move |ctx, _, _, data| {
      if let Some(name) = data.role.clone() {
        ctx.tell(&to, ClientDisconnected { name });
      }
      link.close_from_server();
    });
    machine.initialize(ctx).expect("the machine enters its first state");
    ctx.tell(client, Connected(channel));
    machine
  }

  fn initial(ctx: &mut ActorContext<'_>, message: &Message, controller: &ActorRef) -> Step {
    if let Some(hello) = message.downcast_ref::<Hello>() {
      let fsm = ctx.self_ref();
      ctx.tell(controller, NodeInfo { name: hello.name.clone(), addr: hello.addr.clone(), fsm });
      let data = ServerData { role: Some(hello.name.clone()), awaits_ack: None };
      return Some(FsmState::goto(ServerState::Ready).using(data));
    }
    if message.is::<ToClient>() {
      return Some(FsmState::stay());
    }
    (message.is::<ServerOp>() || message.is::<StateTimeout>()).then(FsmState::stop)
  }

  /// `Conductor.scala:392-415`.
  fn ready(
    ctx: &mut ActorContext<'_>,
    message: &Message,
    data: &ServerData,
    controller: &ActorRef,
    channel: &ControlChannel,
  ) -> Step {
    if let Some(ToClient(operation)) = message.downcast_ref::<ToClient>() {
      if !operation.is_confirmed() {
        channel.write_to_client(operation.clone());
      } else if data.awaits_ack.is_none() {
        channel.write_to_client(operation.clone());
        return Some(FsmState::stay().using(ServerData { awaits_ack: Some(ctx.sender()), ..data.clone() }));
      }
      return Some(FsmState::stay());
    }
    if message.is::<Hello>() {
      return Some(FsmState::stop());
    }
    match message.downcast_ref::<ServerOp>()? {
      | ServerOp::Done => {
        if let Some(waiting) = &data.awaits_ack {
          ctx.tell(waiting, ServerOp::Done);
        }
        return Some(FsmState::stay().using(ServerData { awaits_ack: None, ..data.clone() }));
      },
      | ServerOp::EnterBarrier(enter) => ctx.tell(controller, enter.clone()),
      | ServerOp::FailBarrier(fail) => ctx.tell(controller, fail.clone()),
      | ServerOp::GetAddress(get) => ctx.tell(controller, get.clone()),
    }
    Some(FsmState::stay())
  }
}
