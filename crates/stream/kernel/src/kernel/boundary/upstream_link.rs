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

//! What feeds the input boundary of an island.

use alloc::boxed::Box;
use core::any::Any;

use super::{
  downstream_boundary_event::DownstreamBoundaryEvent, upstream_boundary_event::UpstreamBoundaryEvent, Publisher,
  Subscription,
};
use crate::kernel::{error::StreamError, stage::callback::AsyncCallback, sync::Arc};

/// The upstream side of an input boundary.
#[derive(Clone)]
pub(crate) enum UpstreamLink {
  /// The output boundary of another island.
  Island(AsyncCallback<UpstreamBoundaryEvent>),
  /// The publisher of a source module, to which the boundary subscribes when its stage starts, with the
  /// callback that takes the signals of the publisher into the stage.
  Publisher(Arc<dyn Publisher<Box<dyn Any + Send>>>, AsyncCallback<DownstreamBoundaryEvent>),
  /// The subscription that the publisher granted.
  Subscription(Arc<dyn Subscription>),
}

impl UpstreamLink {
  pub(crate) fn request_more(&self, n: u32) -> Result<(), StreamError> {
    match self {
      | Self::Island(callback) => callback.invoke_boundary(UpstreamBoundaryEvent::RequestMore(n)),
      | Self::Subscription(subscription) => subscription.request(i64::from(n))?,
      | Self::Publisher(..) => {},
    }
    Ok(())
  }

  pub(crate) fn cancel(&self, cause: Option<StreamError>) -> Result<(), StreamError> {
    match self {
      | Self::Island(callback) => callback.invoke_boundary(UpstreamBoundaryEvent::Cancel(cause)),
      | Self::Subscription(subscription) => subscription.cancel()?,
      | Self::Publisher(..) => {},
    }
    Ok(())
  }
}
