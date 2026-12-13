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

//! Recorded materialized-value operations executed in embedding order on every materialization.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_stream_kernel_domain::graph_ops::MatOwnerCheck;

use crate::kernel::{error::StreamError, sync::Arc};

pub(crate) type AnyMat = Box<dyn Any + Send>;
pub(crate) type BoxedMapMatFn = Box<dyn Fn(AnyMat) -> Result<AnyMat, StreamError> + Send + Sync>;
pub(crate) type BoxedCombineMatFn = Box<dyn Fn(AnyMat, AnyMat) -> Result<AnyMat, StreamError> + Send + Sync>;
pub(crate) type MapMatFn = Arc<dyn Fn(AnyMat) -> Result<AnyMat, StreamError> + Send + Sync>;
pub(crate) type CombineMatFn = Arc<dyn Fn(AnyMat, AnyMat) -> Result<AnyMat, StreamError> + Send + Sync>;

#[derive(Clone)]
pub(crate) enum MatOp {
  Create { node: usize, slot: usize },
  Map { from: usize, to: usize, f: MapMatFn },
  Combine { left: usize, right: usize, to: usize, f: CombineMatFn },
  Discard { slot: usize },
  NotUsed { slot: usize },
}

impl MatOp {
  pub(crate) fn reindex(&self, node_offset: usize, slot_offset: usize) -> Option<Self> {
    match self {
      | Self::Create { node, slot } => Some(Self::Create {
        node: MatOwnerCheck::reindex(*node, node_offset)?,
        slot: MatOwnerCheck::reindex(*slot, slot_offset)?,
      }),
      | Self::Map { from, to, f } => Some(Self::Map {
        from: MatOwnerCheck::reindex(*from, slot_offset)?,
        to: MatOwnerCheck::reindex(*to, slot_offset)?,
        f: f.clone(),
      }),
      | Self::Combine { left, right, to, f } => Some(Self::Combine {
        left: MatOwnerCheck::reindex(*left, slot_offset)?,
        right: MatOwnerCheck::reindex(*right, slot_offset)?,
        to: MatOwnerCheck::reindex(*to, slot_offset)?,
        f: f.clone(),
      }),
      | Self::Discard { slot } => Some(Self::Discard { slot: MatOwnerCheck::reindex(*slot, slot_offset)? }),
      | Self::NotUsed { slot } => Some(Self::NotUsed { slot: MatOwnerCheck::reindex(*slot, slot_offset)? }),
    }
  }
}
