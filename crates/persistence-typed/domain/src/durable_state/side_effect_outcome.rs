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

//! What the side effects of one effect add up to.

use crate::event_sourcing::effect_bridge::SideEffectKind;

/// What the host does after the side effects have run (`Running.scala:374-407`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SideEffectOutcome {
  /// The actor stops.
  pub stops: bool,
  /// The commands in the user stash get their turns.
  pub unstashes: bool,
}

impl SideEffectOutcome {
  /// The outcome without a side effect.
  pub const NONE: Self = Self { stops: false, unstashes: false };

  /// The outcome once `step` has run as well. Nothing takes back a stop or an unstash.
  #[must_use]
  pub const fn after<F>(self, step: &SideEffectKind<F>) -> Self {
    match step {
      | SideEffectKind::Callback(_) | SideEffectKind::Reply(_) => self,
      | SideEffectKind::UnstashAll => Self { stops: self.stops, unstashes: true },
      | SideEffectKind::Stop => Self { stops: true, unstashes: self.unstashes },
    }
  }
}
