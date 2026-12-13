// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use core::mem;

use crate::kernel::sync::LockCell;

/// Returns borrowed operator state to its slot even when the handler unwinds.
pub(super) struct SharedCoreGuard<'a, C> {
  cell: &'a LockCell<Option<C>>,
  core: Option<C>,
}

impl<'a, C> SharedCoreGuard<'a, C> {
  pub(super) const fn new(cell: &'a LockCell<Option<C>>, core: C) -> Self {
    Self { cell, core: Some(core) }
  }

  pub(super) fn core_mut(&mut self) -> &mut C {
    self.core.as_mut().expect("the handler holds its core until the guard drops")
  }
}

impl<C> Drop for SharedCoreGuard<'_, C> {
  fn drop(&mut self) {
    let core = self.core.take();
    let previous = self.cell.with(|slot| mem::replace(slot, core));
    drop(previous);
  }
}
