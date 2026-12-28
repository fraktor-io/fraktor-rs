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

//! A decision about the reply that a stop may follow (`Effect.scala:230-240`).

use fraktor_persistence_typed_domain::event_sourcing::effect_bridge::SideEffectKind;

use super::{Effect, ReplyEffect};

/// A [`ReplyEffect`] that can also stop the aggregate.
#[must_use]
pub struct ReplyEffectWithStop<S>(pub(super) Effect<S>);

impl<S> ReplyEffectWithStop<S> {
  /// Gives the commands in the stash their turns.
  pub fn then_unstash_all(mut self) -> Self {
    self.0.steps.push(SideEffectKind::UnstashAll);
    self
  }

  /// Stops the aggregate after all side effects. The next command that waits goes to the dead
  /// letters, and the others are discarded.
  pub fn then_stop(mut self) -> Self {
    self.0.steps.push(SideEffectKind::Stop);
    self
  }
}

impl<S> From<ReplyEffectWithStop<S>> for Effect<S> {
  fn from(value: ReplyEffectWithStop<S>) -> Self {
    value.0
  }
}

impl<S> From<ReplyEffectWithStop<S>> for ReplyEffect<S> {
  fn from(value: ReplyEffectWithStop<S>) -> Self {
    Self(value.0)
  }
}
