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

//! Trait for resizers that collect routee utilization and throughput metrics.

use super::{Resizer, Routee};
use crate::kernel::actor::supervision::ActorError;

/// A [`Resizer`] that collects routee message counts before each resize.
///
/// Mirrors `org.apache.pekko.routing.OptimalSizeExploringResizer`
/// (`routing/OptimalSizeExploringResizer.scala:30-42`).
pub trait OptimalSizeExploringResizer: Resizer {
  /// Reports `message_counter` and `current_routees` so the resizer can collect
  /// utilization and throughput metrics.
  ///
  /// Mirrors `OptimalSizeExploringResizer.reportMessageCount`.
  ///
  /// # Errors
  ///
  /// It is part of the resize that follows it, so an error is handled as one
  /// of [`Resizer::resize`].
  fn report_message_count(&self, current_routees: &[Routee], message_counter: u64) -> Result<(), ActorError>;
}
