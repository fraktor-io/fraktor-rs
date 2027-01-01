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

//! Upstream kinds of Pekko's `BaseGraphTwoStreamsSetup` (#1891).

use std::sync::LazyLock;

use fraktor_stream_kernel::kernel::{error::StreamError, graph_ops::GraphDsl, shape::Outlet};

use super::{GraphTerminalSource, GraphVecSource};

/// `val TestException` (`BaseTwoStreamsSetup.scala:31`), the one instance that every failing upstream raises.
static TEST_EXCEPTION: LazyLock<StreamError> = LazyLock::new(|| StreamError::from_message("test"));

/// One upstream of a two-stream junction test (`BaseGraphTwoStreamsSetup.scala:31-45`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphTwoStreamsPublisher {
  /// Completes at once (`completedPublisher`).
  Completed,
  /// Completes at its first pull (`soonToCompletePublisher`).
  SoonToComplete,
  /// Fails with [`test_exception`](Self::test_exception) at once (`failedPublisher`).
  Failed,
  /// Fails with [`test_exception`](Self::test_exception) at its first pull (`soonToFailPublisher`).
  SoonToFail,
  /// Emits the elements and completes (`nonemptyPublisher`).
  Nonempty(Vec<i32>),
}

impl GraphTwoStreamsPublisher {
  /// `BaseTwoStreamsSetup.TestException`, always the same instance.
  #[must_use]
  pub fn test_exception() -> StreamError {
    TEST_EXCEPTION.clone()
  }

  /// Adds the upstream stage to `b` and returns its outlet.
  pub fn add_to(self, b: &mut GraphDsl) -> Outlet<i32> {
    match self {
      | Self::Completed => b.add(GraphTerminalSource::completed(false)),
      | Self::SoonToComplete => b.add(GraphTerminalSource::completed(true)),
      | Self::Failed => b.add(GraphTerminalSource::failed(Self::test_exception(), false)),
      | Self::SoonToFail => b.add(GraphTerminalSource::failed(Self::test_exception(), true)),
      | Self::Nonempty(elements) => b.add(GraphVecSource::new(elements)),
    }
  }
}
