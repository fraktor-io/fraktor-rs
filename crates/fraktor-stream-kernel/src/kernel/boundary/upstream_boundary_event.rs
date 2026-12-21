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

//! Signals sent from a downstream island input boundary to an upstream island output boundary
//! (`ActorGraphInterpreter.scala:426-607`).

use crate::kernel::error::StreamError;

/// Asynchronous signal crossing from a downstream island back to an upstream island.
pub(crate) enum UpstreamBoundaryEvent {
  /// Downstream requests `n` additional elements.
  RequestMore(u32),
  /// Downstream cancelled, optionally carrying a failure cause (`akka#29194`).
  Cancel(Option<StreamError>),
}
