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

//! How a hub was configured (`Hub.scala:189-201`).

use fraktor_stream_kernel_domain::hub::{DemandSignal, ProducerDemand};

use super::{hub_logic, hub_queue::HubQueue, MergeHubSink};
use crate::kernel::{
  stage::{callback::AsyncCallback, CreateContext, StageLogic},
  sync::Arc,
};

#[derive(Clone, Copy)]
pub(super) struct HubSettings {
  demand: ProducerDemand,
  signal: DemandSignal,
  max_total_buffer_size: usize,
}

impl HubSettings {
  /// The settings, or `None` for producers without a buffer.
  pub(super) const fn new(per_producer_buffer_size: usize, max_total_buffer_size: usize) -> Option<Self> {
    let Some(signal) = DemandSignal::new(per_producer_buffer_size) else {
      return None;
    };
    Some(Self { demand: ProducerDemand::new(per_producer_buffer_size), signal, max_total_buffer_size })
  }

  /// Creates a hub of its own, the sink for its producers, and the callback that starts its draining.
  pub(super) fn create_hub<T: Send + 'static>(
    self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> (StageLogic, MergeHubSink<T>, AsyncCallback<()>) {
    let mut logic = StageLogic::new([].into(), [out_conn].into());
    logic.set_label("MergeHub");
    logic.set_attributes(cx.inherited());
    let queue = Arc::new(HubQueue::new(self.max_total_buffer_size));
    let drain = hub_logic::install(&mut logic, queue.clone(), self.signal);
    (logic, MergeHubSink::new(queue, self.demand, cx.inherited()), drain)
  }
}
