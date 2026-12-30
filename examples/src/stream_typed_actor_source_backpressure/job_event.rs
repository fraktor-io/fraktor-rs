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

//! Messages of the feeder to its stream (`Event` of `#actor-source-with-backpressure`).

use fraktor_stream_kernel::kernel::error::StreamError;

/// What the feeder tells the stream it feeds.
#[derive(Clone, Debug)]
pub enum JobEvent {
  /// Carries one stream element.
  Job(String),
  /// Completes the stream after the job that still waits for demand.
  NoMoreJobs,
  /// Completes the stream at once, without the job that still waits for demand.
  ClosedNow,
  /// Fails the stream at once.
  Lost(StreamError),
}
