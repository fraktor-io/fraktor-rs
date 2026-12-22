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

//! The `failureMatcher` of an actor-ref source (`PartialFunction[Any, Throwable]`).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::message::Message;

use crate::kernel::{error::StreamError, sync::Arc};

type BoxedMatchFn = Box<dyn Fn(&Message) -> Option<StreamError> + Send + Sync>;
type MatchFn = Arc<dyn Fn(&Message) -> Option<StreamError> + Send + Sync>;

/// Decides which messages fail an actor-ref source, and with what.
#[derive(Clone)]
pub struct FailureMatcher {
  matcher: MatchFn,
}

impl FailureMatcher {
  /// Wraps `matcher`; `None` means the message is not a failure message.
  #[must_use]
  pub fn new(matcher: impl Fn(&Message) -> Option<StreamError> + Send + Sync + 'static) -> Self {
    let boxed: BoxedMatchFn = Box::new(matcher);
    Self { matcher: Arc::from(boxed) }
  }

  /// Matches no message (`PartialFunction.empty`).
  #[must_use]
  pub fn empty() -> Self {
    Self::new(|_| None)
  }

  /// Returns the failure for `message`, if it is a failure message.
  #[must_use]
  pub fn matches(&self, message: &Message) -> Option<StreamError> {
    (self.matcher)(message)
  }
}
