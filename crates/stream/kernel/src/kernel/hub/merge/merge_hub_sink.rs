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

//! The sink that a [`MergeHub`](super::MergeHub) materializes.

use fraktor_stream_kernel_domain::hub::ProducerDemand;

use super::{hub_queue::HubQueue, producer_logic};
use crate::kernel::{
  attributes::{Attributes, LogLevelsAttribute},
  error::StreamError,
  operators::SinkStage,
  stage::{CreateContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

/// Attaches one more producer to its hub each time it is materialized.
pub struct MergeHubSink<T> {
  queue: Arc<HubQueue<T>>,
  demand: ProducerDemand,
  /// The log levels of the hub, which count for its producers too (`Hub.scala:438-442`).
  log_levels: Option<LogLevelsAttribute>,
}

impl<T> Clone for MergeHubSink<T> {
  fn clone(&self) -> Self {
    Self { queue: self.queue.clone(), demand: self.demand, log_levels: self.log_levels }
  }
}

impl<T> MergeHubSink<T> {
  pub(super) fn new(queue: Arc<HubQueue<T>>, demand: ProducerDemand, hub: &Attributes) -> Self {
    Self { queue, demand, log_levels: hub.get::<LogLevelsAttribute>().copied() }
  }
}

impl<T: Send + 'static> SinkStage for MergeHubSink<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new([in_conn].into(), [].into());
    logic.set_label("MergeHubSink");
    match self.log_levels {
      | Some(levels) => logic.set_attributes(&cx.inherited().and_attribute(levels)),
      | None => logic.set_attributes(cx.inherited()),
    }
    producer_logic::install(&mut logic, &self.queue, self.demand);
    Ok((logic, NotUsed))
  }
}
