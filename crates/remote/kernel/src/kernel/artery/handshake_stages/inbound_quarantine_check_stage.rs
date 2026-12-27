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

//! Filters retired origins without causing notification loops (InboundQuarantineCheck.scala:43-84).
use super::{
  handshake_envelope::{filter, IN, OUT},
  HandshakeEnvelope, HandshakePeer,
};
use crate::kernel::{
  control::UniqueAddress,
  serialization::artery::{ArteryHeartbeat, Quarantined},
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_remote_kernel_domain::artery_handshake_stage::notify_quarantine;
use fraktor_remote_kernel_domain::artery_handshake_stage::{decide_inbound_gate, InboundGateAction};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// Filters retired origins without causing notification loops (InboundQuarantineCheck.scala:43-84).
#[derive(Clone)]
pub struct InboundQuarantineCheckStage {
  peer: HandshakePeer,
  propagate_harmless: bool,
}

impl InboundQuarantineCheckStage {
  /// Creates a reusable filter for one peer.
  #[must_use]
  pub const fn new(peer: HandshakePeer, propagate_harmless: bool) -> Self {
    Self { peer, propagate_harmless }
  }
}

impl TypedFlowStage for InboundQuarantineCheckStage {
  type In = HandshakeEnvelope;
  type Out = HandshakeEnvelope;
}

impl FlowStage for InboundQuarantineCheckStage {
  type Mat = NotUsed;
  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let logic = filter("InboundQuarantineCheckStage", input, output, cx, self.clone());
    Ok((logic, NotUsed))
  }
}

impl InHandler for InboundQuarantineCheckStage {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let env = cx.grab::<HandshakeEnvelope>(IN)?;

    let (retired, harmless) = self.peer.isolation(env.origin_uid);
    if decide_inbound_gate(true, false, retired, false) == InboundGateAction::Forward {
      return cx.push(OUT, env).map_err(StreamError::from_protocol);
    }
    let heartbeat =
      env.message.downcast_ref::<ArteryHeartbeat>().is_some() || self.peer.events.is_heartbeat(&env.message);
    let notice = env.message.downcast_ref::<Quarantined>().is_some();
    if notify_quarantine(harmless, self.propagate_harmless, heartbeat, notice) {
      let target = UniqueAddress::new(self.peer.remote.clone(), env.origin_uid);
      self.peer.events.send_control(Message::new(Quarantined::new(self.peer.local.clone(), target)));
    }

    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}
