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

//! Completes peer registration and drops unknown origins (Handshake.scala:247-335).
use super::{
  handshake_envelope::{filter, IN, OUT},
  HandshakeEnvelope, HandshakePeer,
};
use crate::kernel::{
  control::{HandshakeReq, HandshakeRsp},
  handshake::HandshakeMessage,
};
use fraktor_remote_kernel_domain::artery_handshake_stage::{decide_inbound_gate, InboundGateAction};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// Completes peer registration and drops unknown origins (Handshake.scala:247-335).
#[derive(Clone)]
pub struct InboundHandshakeStage {
  peer: HandshakePeer,
  control: bool,
}

impl InboundHandshakeStage {
  /// Creates a reusable filter for one peer.
  #[must_use]
  pub const fn new(peer: HandshakePeer, control: bool) -> Self {
    Self { peer, control }
  }
}

impl TypedFlowStage for InboundHandshakeStage {
  type In = HandshakeEnvelope;
  type Out = HandshakeEnvelope;
}

impl FlowStage for InboundHandshakeStage {
  type Mat = NotUsed;
  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let logic = filter("InboundHandshakeStage", input, output, cx, self.clone());
    Ok((logic, NotUsed))
  }
}

impl InHandler for InboundHandshakeStage {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let env = cx.grab::<HandshakeEnvelope>(IN)?;

    let request = env.message.downcast_ref::<HandshakeReq>();
    let response = env.message.downcast_ref::<HandshakeRsp>().filter(|_| self.control);
    let handshake =
      request.cloned().map(HandshakeMessage::Request).or_else(|| response.cloned().map(HandshakeMessage::Response));
    match decide_inbound_gate(self.peer.known(env.origin_uid), handshake.is_some(), false, self.control) {
      | InboundGateAction::CompleteHandshake => {
        if let Some(message) = handshake {
          self.peer.complete(&message, self.control);
        }
      },
      | InboundGateAction::Forward => return cx.push(OUT, env).map_err(StreamError::from_protocol),
      | _ => self.peer.events.unknown_origin(&env),
    }

    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}
