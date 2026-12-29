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

//! The message that replaces the ignore filter of the test actor.

use std::sync::Mutex;

use crate::test_kit::actor::Ignore;

/// Replaces the ignore filter of the test actor from its place in the
/// mailbox on.
///
/// Mirrors `TestActor.SetIgnore`, whose `None` ends the ignoring. The filter sits behind a lock only so the
/// message can be shared as a [`Message`](fraktor_actor_kernel::kernel::message::Message);
/// the test actor takes it out once.
pub(crate) struct SetIgnore {
  filter: Mutex<Option<Ignore>>,
}

impl SetIgnore {
  pub(crate) fn new(filter: Ignore) -> Self {
    Self { filter: Mutex::new(Some(filter)) }
  }

  /// The message that takes the filter away, as `SetIgnore(None)` does.
  pub(crate) fn none() -> Self {
    Self { filter: Mutex::new(None) }
  }

  /// Takes the filter out of the message.
  pub(crate) fn take(&self) -> Option<Ignore> {
    self.filter.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take()
  }
}
