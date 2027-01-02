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

//! The `completionMatcher` of an actor-ref source (`PartialFunction[Any, CompletionStrategy]`).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{message::Message, UserValue};

use super::CompletionStrategy;
use crate::kernel::sync::Arc;

type BoxedMatchFn = Box<dyn Fn(&Message) -> Option<CompletionStrategy> + Send + Sync>;
type MatchFn = Arc<dyn Fn(&Message) -> Option<CompletionStrategy> + Send + Sync>;

/// Decides which messages complete an actor-ref source, and how.
///
/// A source holds two matchers side by side, and the last owner drops what both of them captured. A panic
/// of such a drop stays inside the matcher (#4178).
pub struct CompletionMatcher {
  matcher: UserValue<MatchFn>,
}

impl Clone for CompletionMatcher {
  fn clone(&self) -> Self {
    Self { matcher: UserValue::new(self.matcher.clone()) }
  }
}

impl CompletionMatcher {
  /// Wraps `matcher`; `None` means the message is not a completion message.
  #[must_use]
  pub fn new(matcher: impl Fn(&Message) -> Option<CompletionStrategy> + Send + Sync + 'static) -> Self {
    let boxed: BoxedMatchFn = Box::new(matcher);
    Self { matcher: UserValue::new(Arc::from(boxed)) }
  }

  /// Matches no message (`PartialFunction.empty`).
  #[must_use]
  pub fn empty() -> Self {
    Self::new(|_| None)
  }

  /// Returns the strategy for `message`, if it is a completion message.
  #[must_use]
  pub fn matches(&self, message: &Message) -> Option<CompletionStrategy> {
    (self.matcher)(message)
  }
}
