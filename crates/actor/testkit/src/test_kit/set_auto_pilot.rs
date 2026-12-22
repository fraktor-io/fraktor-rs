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

//! The message that installs the auto pilot of the test actor.

use std::sync::Mutex;

use crate::test_kit::AutoPilot;

/// Installs the auto pilot of the test actor from its place in the mailbox
/// on.
///
/// Mirrors `TestActor.SetAutoPilot`. The pilot sits behind a lock only so the
/// message can be shared as a [`Message`](fraktor_actor_kernel::kernel::message::Message);
/// the test actor takes it out once.
pub(crate) struct SetAutoPilot {
  pilot: Mutex<Option<Box<dyn AutoPilot>>>,
}

impl SetAutoPilot {
  pub(crate) fn new(pilot: Box<dyn AutoPilot>) -> Self {
    Self { pilot: Mutex::new(Some(pilot)) }
  }

  /// Takes the pilot out of the message.
  pub(crate) fn take(&self) -> Option<Box<dyn AutoPilot>> {
    self.pilot.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take()
  }
}
