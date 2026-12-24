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

//! The source that a [`BroadcastHub`](super::BroadcastHub) materializes.

use super::{consumer_logic, hub_logic::HubSettings, hub_shared::HubShared};
use crate::kernel::{
  error::StreamError,
  operators::SourceStage,
  stage::{CreateContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

/// Attaches one more consumer to its hub each time it is materialized.
pub struct BroadcastHubSource<T> {
  hub: Arc<HubShared<T>>,
  settings: HubSettings,
}

impl<T> Clone for BroadcastHubSource<T> {
  fn clone(&self) -> Self {
    Self { hub: self.hub.clone(), settings: self.settings }
  }
}

impl<T> BroadcastHubSource<T> {
  pub(super) const fn new(hub: Arc<HubShared<T>>, settings: HubSettings) -> Self {
    Self { hub, settings }
  }
}

impl<T: Clone + Send + Sync + 'static> SourceStage for BroadcastHubSource<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new([].into(), [out_conn].into());
    logic.set_label("BroadcastHubSource");
    logic.set_attributes(cx.inherited());
    consumer_logic::install(&mut logic, &self.hub, self.settings.demand_threshold());
    Ok((logic, NotUsed))
  }
}
