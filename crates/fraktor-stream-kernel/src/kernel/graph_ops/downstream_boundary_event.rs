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

//! Signals sent from an upstream island output boundary to a downstream island input boundary
//! (`ActorGraphInterpreter.scala:153-325`).

use alloc::boxed::Box;
use core::any::Any;

use crate::kernel::error::StreamError;

/// Asynchronous signal crossing from an upstream island to a downstream island.
pub(crate) enum DownstreamBoundaryEvent {
  /// One element emitted by the upstream island.
  Next(Box<dyn Any + Send>),
  /// Upstream island completed normally.
  Complete,
  /// Upstream island failed with `StreamError`.
  Error(StreamError),
}
