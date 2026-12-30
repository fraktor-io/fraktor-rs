// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `Sink.head`, which the kernel offers as a stage only.

use fraktor_stream_kernel::kernel::{
  dsl::Sink,
  graph_ops::GraphFragment,
  operators::basic_sources_sinks::{HeadSink, SinkValue},
};

use super::SinkOf;

/// Materializes the first element.
pub(crate) fn head_sink<T: Send + 'static>() -> Sink<T, SinkValue<T>> {
  Sink::from_graph(GraphFragment::from_stage(SinkOf::new(HeadSink::new())))
}
