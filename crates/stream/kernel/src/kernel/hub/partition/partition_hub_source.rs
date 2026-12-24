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

//! The source that a [`PartitionHub`](super::PartitionHub) materializes.

use fraktor_stream_kernel_domain::hub::PartitionIntake;

use super::{consumer_logic, consumer_queues::SharedQueues};
use crate::kernel::{
  error::StreamError,
  operators::SourceStage,
  stage::{CreateContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

/// Attaches one more consumer to its hub each time it is materialized.
pub struct PartitionHubSource<T> {
  hub: Arc<SharedQueues<T>>,
  intake: PartitionIntake,
}

impl<T> Clone for PartitionHubSource<T> {
  fn clone(&self) -> Self {
    Self { hub: self.hub.clone(), intake: self.intake }
  }
}

impl<T> PartitionHubSource<T> {
  pub(super) const fn new(hub: Arc<SharedQueues<T>>, intake: PartitionIntake) -> Self {
    Self { hub, intake }
  }
}

impl<T: Send + 'static> SourceStage for PartitionHubSource<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new([].into(), [out_conn].into());
    logic.set_label("PartitionHubSource");
    logic.set_attributes(cx.inherited());
    consumer_logic::install(&mut logic, &self.hub, self.intake);
    Ok((logic, NotUsed))
  }
}
