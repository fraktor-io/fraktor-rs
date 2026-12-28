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

//! Reply decisions including stashing.

use super::Effect;
use fraktor_persistence_typed_domain::event_sourcing::effect_bridge::SideEffectKind;

/// A reply decision without permission to stop.
///
/// ```compile_fail,E0599
/// use fraktor_persistence_typed_kernel::behavior::{Effect,ReplyEffect};
/// let decision:ReplyEffect<i32,i32> = Effect::no_reply().into();
/// decision.then_stop();
/// ```
#[must_use]
pub struct ReplyEffect<E, S>(pub(super) Effect<E, S>);
impl<E, S> ReplyEffect<E, S> {
  /// Release the commands currently waiting in the user stash.
  pub fn then_unstash_all(mut self) -> Self {
    self.0.steps.push(SideEffectKind::UnstashAll);
    self
  }
}
impl<E, S> From<ReplyEffect<E, S>> for Effect<E, S> {
  fn from(value: ReplyEffect<E, S>) -> Self {
    value.0
  }
}
