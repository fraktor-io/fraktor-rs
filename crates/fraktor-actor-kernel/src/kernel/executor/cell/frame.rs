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

use super::activity::CellActivity;

/// One frame of a message delivery of an actor, counted in its
/// [`CellActivity`] from [`enter`](Self::enter) until the guard is dropped,
/// unwinding included.
pub(in super::super) struct CellFrame<'a> {
  activity: &'a CellActivity,
}

impl<'a> CellFrame<'a> {
  pub(in super::super) fn enter(activity: &'a CellActivity) -> Self {
    activity.enter_frame();
    Self { activity }
  }
}

impl Drop for CellFrame<'_> {
  fn drop(&mut self) {
    self.activity.exit_frame();
  }
}
