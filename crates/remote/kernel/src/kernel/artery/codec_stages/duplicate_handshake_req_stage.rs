// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Fanout of initial handshake requests before partitioning (Codecs.scala:725-857).

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

use super::encoder_stage as logic;
use crate::kernel::{
  association::DuplicateHandshakeStage as Router,
  control::{HandshakeReq, UniqueAddress},
  envelope::{LaneEnvelope, PooledFrame},
  serialization::MarkerIdentity,
};
use alloc::vec::Vec;
use fraktor_actor_kernel::kernel::{actor::actor_system::WeakActorSystem, message::Message};

/// Copies initial handshake requests for every lane, draining copies before pulling another input.
pub struct DuplicateHandshakeReqStage {
  inner: Router,
  system: WeakActorSystem,
}

impl DuplicateHandshakeReqStage {
  /// Creates a fanout stage with at least one lane.
  ///
  /// The serialization of `system` says how a handshake request looks.
  #[must_use]
  pub fn new(lanes: usize, system: WeakActorSystem) -> Self {
    Self { inner: Router::new(lanes), system }
  }
}

impl FlowStage for DuplicateHandshakeReqStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let stage = self.inner;
    let address = self.system.dead_letters().path().root().address().clone();
    let from = UniqueAddress::new(address.clone(), self.system.uid() as u64);
    let marker = MarkerIdentity::of(&self.system, &Message::new(HandshakeReq::new(from, address)))?;
    Ok(logic::stage("Artery.DuplicateHandshakeReq", input, output, cx, move |env: LaneEnvelope<PooledFrame>, cx| {
      if env.association.is_none() && marker.matches(&env.header) {
        let copies: Vec<_> = stage.initial_lanes().map(|lane| env.copy_for_lane(lane)).collect();
        cx.emit_multiple(logic::OUT, copies).map_err(StreamError::from_protocol)
      } else {
        logic::forward(cx, Some(env))
      }
    }))
  }
}

impl TypedFlowStage for DuplicateHandshakeReqStage {
  type In = LaneEnvelope<PooledFrame>;
  type Out = LaneEnvelope<PooledFrame>;
}
