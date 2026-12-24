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

//! A hub that can be ended from the outside (`MergeHub.sourceWithDraining`).

use core::marker::PhantomData;

use super::{hub_settings::HubSettings, DrainingControl, MergeHubSink};
use crate::kernel::{
  error::StreamError,
  operators::SourceStage,
  stage::{CreateContext, StageLogic},
};

/// A [`MergeHub`](super::MergeHub) that also materializes a [`DrainingControl`].
///
/// Created with [`MergeHub::with_draining`](super::MergeHub::with_draining).
pub struct DrainingMergeHub<T> {
  settings: HubSettings,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for DrainingMergeHub<T> {
  fn clone(&self) -> Self {
    Self::new(self.settings)
  }
}

impl<T> DrainingMergeHub<T> {
  pub(super) const fn new(settings: HubSettings) -> Self {
    Self { settings, _element: PhantomData }
  }
}

impl<T: Send + 'static> SourceStage for DrainingMergeHub<T> {
  type Mat = (MergeHubSink<T>, DrainingControl);

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, sink, drain) = self.settings.create_hub(out_conn, cx);
    Ok((logic, (sink, DrainingControl::new(drain))))
  }
}
