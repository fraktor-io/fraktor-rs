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

//! Routing logic that sends backup requests at `interval` until a reply or `within`.

use alloc::boxed::Box;
use core::time::Duration;

use super::TailChoppingRoutees;
use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::{CustomRoutee, Routee, RoutingLogic};
use crate::kernel::sync::Arc;

/// Routing logic that shuffles routees, sends to the first, and retries on
/// subsequent routees every `interval` until the first reply arrives or
/// `within` expires.
///
/// Mirrors `org.apache.pekko.routing.TailChoppingRoutingLogic`
/// (`routing/TailChopping.scala:60-69`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct TailChoppingRoutingLogic {
  within: Duration,
  interval: Duration,
}

impl TailChoppingRoutingLogic {
  /// Creates a `TailChoppingRoutingLogic` with overall deadline `within` and
  /// backup-request delay `interval`.
  #[must_use]
  pub const fn new(within: Duration, interval: Duration) -> Self {
    Self { within, interval }
  }

  /// Returns the overall deadline.
  #[must_use]
  pub const fn within(&self) -> Duration {
    self.within
  }

  /// Returns the interval between backup requests.
  #[must_use]
  pub const fn interval(&self) -> Duration {
    self.interval
  }
}

impl RoutingLogic for TailChoppingRoutingLogic {
  fn select<'a>(&self, _message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if routees.is_empty() {
      SelectedRoutee::None
    } else {
      SelectedRoutee::Owned(Routee::Custom(Arc::from(Box::new(TailChoppingRoutees::new(
        routees,
        self.within,
        self.interval,
        None,
      )) as Box<dyn CustomRoutee>)))
    }
  }
}
