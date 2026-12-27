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

//! An admitted deployment whose actor is being created.

use super::daemon_core::DaemonCore;

/// Ends the creation when the host fails or unwinds: a termination hook that waits for it would
/// otherwise never be done.
pub(super) struct OpenCreation<'a> {
  pub(super) core: &'a DaemonCore,
  pub(super) has_actor: bool,
}

impl Drop for OpenCreation<'_> {
  fn drop(&mut self) {
    if !self.has_actor {
      self.core.abandon_creation();
    }
  }
}
