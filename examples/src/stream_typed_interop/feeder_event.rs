// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Events of `StreamFeeder` (`#actor-source-with-backpressure`).

use fraktor_stream_kernel::kernel::error::StreamError;

/// What the feeder actor tells the stream it feeds.
#[derive(Clone, Debug)]
pub enum FeederEvent {
  /// Carries one stream element.
  Element(String),
  /// Completes the stream after the buffered element is emitted.
  ReachedEnd,
  /// Fails the stream.
  FailureOccurred(StreamError),
}
