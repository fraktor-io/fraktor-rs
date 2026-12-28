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

//! The effects of a handler that must not forget a reply (`Effect.scala:189-199`).

use fraktor_persistence_typed_domain::event_sourcing::effect_bridge::SideEffectKind;

use super::Effect;

/// An effect with a decision about the reply. It cannot stop the aggregate any more:
///
/// ```compile_fail,E0599
/// use fraktor_persistence_typed_kernel::durable_state::{Effect, ReplyEffect};
/// let effect: ReplyEffect<i32> = Effect::no_reply().into();
/// effect.then_stop();
/// ```
#[must_use]
pub struct ReplyEffect<S>(pub(super) Effect<S>);

impl<S> ReplyEffect<S> {
  /// Gives the commands in the stash their turns.
  pub fn then_unstash_all(mut self) -> Self {
    self.0.steps.push(SideEffectKind::UnstashAll);
    self
  }
}

impl<S> From<ReplyEffect<S>> for Effect<S> {
  fn from(value: ReplyEffect<S>) -> Self {
    value.0
  }
}
