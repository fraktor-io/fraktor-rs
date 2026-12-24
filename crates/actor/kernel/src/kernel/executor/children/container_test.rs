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

//! Test-only inspection helpers for [`ChildrenState`].

use core::mem;

use super::{ChildrenState, WaitReason};
use crate::kernel::actor::actor_ref::ActorRef;

impl ChildrenState {
  /// Returns an installed child at `name`, including one still noted inside
  /// its reservation before `initChild`.
  pub(in super::super) fn installed_child(&self, name: &str) -> Option<&ActorRef> {
    self.by_name.get(name)?.record().map(|record| &record.child)
  }

  /// Replaces the wait reason directly (used only by tests).
  pub(in super::super) fn set_waiting(&mut self, reason: Option<WaitReason>) -> Option<WaitReason> {
    mem::replace(&mut self.waiting, reason)
  }
}
