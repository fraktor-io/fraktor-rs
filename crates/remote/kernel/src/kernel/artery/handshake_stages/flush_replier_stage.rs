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

//! Acknowledges each lane with the configured lane count (ArteryTransport.scala:945-958).
use super::{
  handshake_envelope::{filter, IN, OUT},
  HandshakeEnvelope, HandshakePeer,
};
use crate::kernel::serialization::artery::{Flush, FlushAck};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// Acknowledges each lane with the configured lane count (ArteryTransport.scala:945-958).
#[derive(Clone)]
pub struct FlushReplierStage {
  peer: HandshakePeer,
  expected_acks: i32,
}

impl FlushReplierStage {
  /// Creates a reusable filter for one peer.
  #[must_use]
  pub const fn new(peer: HandshakePeer, expected_acks: i32) -> Self {
    Self { peer, expected_acks }
  }
}

impl TypedFlowStage for FlushReplierStage {
  type In = HandshakeEnvelope;
  type Out = HandshakeEnvelope;
}

impl FlowStage for FlushReplierStage {
  type Mat = NotUsed;
  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let logic = filter("FlushReplierStage", input, output, cx, self.clone());
    Ok((logic, NotUsed))
  }
}

impl InHandler for FlushReplierStage {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let env = cx.grab::<HandshakeEnvelope>(IN)?;

    if env.message.downcast_ref::<Flush>().is_none() {
      return cx.push(OUT, env).map_err(StreamError::from_protocol);
    }
    if let Some(sender) = &env.sender {
      sender.tell(FlushAck::new(self.expected_acks), sender.no_sender());
    } else {
      self.peer.events.missing_sender(&env);
    }

    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}
