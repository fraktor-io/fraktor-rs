// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `Flow.grouped` for the junction specs.

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{dsl::Flow, traversal::NotUsed},
};

/// `Flow[Int].grouped(size)`.
///
/// `grouped` is a typed operator of `FlowWithContext` only, so the elements carry an empty context.
pub(crate) fn grouped(size: usize) -> Flow<i32, Vec<i32>, NotUsed> {
  let groups = FlowWithContext::as_source_with_context(|_: &i32| ()).grouped(size);
  groups.as_flow().via(Flow::from_function(|(group, _)| group))
}
