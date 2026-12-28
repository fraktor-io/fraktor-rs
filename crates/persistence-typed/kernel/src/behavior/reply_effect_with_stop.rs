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

//! Reply decisions that can end the actor.

use super::{Effect, ReplyEffect};
use fraktor_persistence_typed_domain::event_sourcing::effect_bridge::SideEffectKind;

/// A reply or explicit non-reply that may be followed by a stop.
#[must_use]
pub struct ReplyEffectWithStop<E, S>(pub(super) Effect<E, S>);
impl<E, S> ReplyEffectWithStop<E, S> {
  /// Release the commands currently waiting in the user stash.
  pub fn then_unstash_all(mut self) -> Self {
    self.0.steps.push(SideEffectKind::UnstashAll);
    self
  }
  /// Stop after running the continuations. A pending unstash sends its oldest
  /// command to dead letters. The remaining commands are discarded on stop.
  pub fn then_stop(mut self) -> Self {
    self.0.steps.push(SideEffectKind::Stop);
    self
  }
}
impl<E, S> From<ReplyEffectWithStop<E, S>> for Effect<E, S> {
  fn from(value: ReplyEffectWithStop<E, S>) -> Self {
    value.0
  }
}
impl<E, S> From<ReplyEffectWithStop<E, S>> for ReplyEffect<E, S> {
  fn from(value: ReplyEffectWithStop<E, S>) -> Self {
    Self(value.0)
  }
}
