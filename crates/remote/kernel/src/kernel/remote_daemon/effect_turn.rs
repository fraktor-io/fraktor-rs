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

//! The turn of one call to run the effects of the remote daemon.

use super::daemon_table::DaemonTable;
use crate::kernel::sync::LockCell;

/// Gives the turn back when an effect unwinds, so that the next message goes on with the others.
pub(super) struct EffectTurn<'a> {
  pub(super) table: &'a LockCell<DaemonTable>,
  pub(super) is_over: bool,
}

impl Drop for EffectTurn<'_> {
  fn drop(&mut self) {
    if !self.is_over {
      self.table.with(DaemonTable::abort_effects);
    }
  }
}
