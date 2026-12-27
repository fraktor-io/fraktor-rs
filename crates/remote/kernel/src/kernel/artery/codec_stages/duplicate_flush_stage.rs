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

//! Fanout of flush markers before partitioning (Codecs.scala:725-857).

use fraktor_remote_kernel_domain::artery_codec_stage::duplication_count;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

use super::encoder_stage as logic;
use crate::kernel::{
  envelope::{LaneEnvelope, PooledFrame},
  flush::{DuplicateFlushStage as Router, FlushItem},
  serialization::{artery::Flush, MarkerIdentity},
};
use alloc::vec::Vec;
use fraktor_actor_kernel::kernel::{actor::actor_system::WeakActorSystem, message::Message};

/// Copies flush markers for every lane, draining copies before pulling another input.
pub struct DuplicateFlushStage {
  inner: Router,
  system: WeakActorSystem,
}

impl DuplicateFlushStage {
  /// Creates a fanout stage with at least one lane.
  ///
  /// The serialization of `system` says how a flush looks.
  #[must_use]
  pub fn new(lanes: usize, system: WeakActorSystem) -> Self {
    Self { inner: Router::new(duplication_count(lanes, false, true)), system }
  }
}

impl FlowStage for DuplicateFlushStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut stage = self.inner.clone();
    let marker = MarkerIdentity::of(&self.system, &Message::new(Flush))?;
    Ok(logic::stage("Artery.DuplicateFlush", input, output, cx, move |env: LaneEnvelope<PooledFrame>, cx| {
      if marker.matches(&env.header) {
        stage.push(FlushItem::Flush { lane: env.lane });
        let mut copies = Vec::new();
        while let Some(FlushItem::Flush { lane }) = stage.pull() {
          copies.push(env.copy_for_lane(lane));
        }
        cx.emit_multiple(logic::OUT, copies).map_err(StreamError::from_protocol)
      } else {
        logic::forward(cx, Some(env))
      }
    }))
  }
}

impl TypedFlowStage for DuplicateFlushStage {
  type In = LaneEnvelope<PooledFrame>;
  type Out = LaneEnvelope<PooledFrame>;
}
